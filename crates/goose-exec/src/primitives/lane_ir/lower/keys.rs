// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Lower raw grouping expressions and partial key fields into a common
//! packed key, hash register and validity checks.

use goose_ir::DataType;

use crate::expr_compile::dag::Op;
use crate::primitives::hash::DEFAULT_HASH_SEED;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKeyKind;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::lower::LaneLowerer;
use crate::primitives::lane_ir::lower::LaneRegion;
use crate::primitives::lane_ir::lower::LoweredVal;

/// A partial frame stores the bound key results in its leading columns.
pub(in crate::primitives) enum KeySource<'a, 'b> {
    Input(&'a mut LaneRegion<'b>, &'a [usize]),
    Partial,
}

pub(in crate::primitives) struct KeyRegisters {
    pub key: Reg,
    pub hash: Reg,
    direct: bool,
    non_null: Vec<Reg>,
}

impl KeyRegisters {
    pub(in crate::primitives) fn registers(&mut self) -> impl Iterator<Item = &mut Reg> {
        [&mut self.key, &mut self.hash]
            .into_iter()
            .chain(&mut self.non_null)
    }

    /// Direct keys keep the whole word. Pass a separate validity mask
    /// only when this tile actually contains a live NULL.
    pub(in crate::primitives) fn validity(
        &self,
        regs: &TileRegisterFile,
        active: u64,
    ) -> Option<u64> {
        let valid = regs.valid[self.key.0 as usize];
        (self.direct && active & !valid != 0).then_some(valid)
    }

    /// An untagged NULL in a composite key would alias the zero payload.
    pub(in crate::primitives) fn fits(&self, regs: &TileRegisterFile, active: u64) -> bool {
        self.non_null
            .iter()
            .all(|r| active & !regs.valid[r.0 as usize] == 0)
    }
}

impl LaneLowerer {
    pub(in crate::primitives) fn lower_group_keys(
        &mut self,
        layout: &KeyPackLayout,
        mut source: KeySource<'_, '_>,
    ) -> Option<KeyRegisters> {
        let mut values = Vec::with_capacity(layout.fields.len());
        let mut non_null = Vec::new();
        for (i, field) in layout.fields.iter().enumerate() {
            let value = match &mut source {
                KeySource::Input(region, keys) => {
                    let id = *keys.get(i)?;
                    let node = &region.block.nodes[id];
                    if node.output_type != field.data_type {
                        return None;
                    }
                    if field.inline_str_max_bytes == 0 {
                        self.lower_output(region, id)?
                    } else {
                        let Op::Column(slot) = node.op.as_ref() else {
                            return None;
                        };
                        self.lower_str_column(*slot, field.inline_str_max_bytes)?
                    }
                }
                KeySource::Partial if field.inline_str_max_bytes == 0 => {
                    self.lower_column(i, &field.data_type)?
                }
                KeySource::Partial => self.lower_str_column(i, field.inline_str_max_bytes)?,
            };
            if !layout.kind.is_direct() && !field.has_null_bit {
                non_null.push(value.reg);
            }
            values.push(value);
        }
        let key = match layout.kind {
            PackedKeyKind::Direct64 if values[0].data_type != DataType::Float64 => {
                self.key_word(&values[0])?
            }
            PackedKeyKind::Direct128 => values[0].reg,
            // Direct floats also need SQL equality for signed zeros and NaNs.
            PackedKeyKind::Direct64 | PackedKeyKind::BitPacked(PackedKeyWidth::U64) => {
                self.emit_pack64_word(layout, &values, 0, 64)?
            }
            PackedKeyKind::BitPacked(PackedKeyWidth::W128) => {
                let lo_reg = self.emit_pack64_word(layout, &values, 0, 64)?;
                let hi_reg = self.emit_pack64_word(layout, &values, 64, 128)?;
                let dst = self.alloc_reg(LaneType::Wide128)?;
                self.emit(LaneInst::PackKey128 {
                    dst,
                    lo_reg,
                    hi_reg,
                });
                dst
            }
        };
        let hash = self.alloc_reg(LaneType::U64)?;
        self.emit(LaneInst::HashMix64 {
            dst: hash,
            src: key,
            src_is_128: layout.width() == PackedKeyWidth::W128,
            seed: DEFAULT_HASH_SEED,
        });
        Some(KeyRegisters {
            key,
            hash,
            direct: layout.kind.is_direct(),
            non_null,
        })
    }

    fn key_word(&mut self, value: &LoweredVal) -> Option<Reg> {
        if value.data_type.is_narrow_decimal() && value.lane_ty == LaneType::Wide128 {
            let dst = self.alloc_reg(LaneType::I64)?;
            self.emit(LaneInst::Narrow128To64 {
                dst,
                src: value.reg,
                to: LaneType::I64,
                from_precision: None,
                decimal_scale: 0,
                try_cast: false,
            });
            Some(dst)
        } else {
            Some(value.reg)
        }
    }

    fn emit_pack64_word(
        &mut self,
        layout: &KeyPackLayout,
        key_vals: &[LoweredVal],
        min_bit: u8,
        max_bit: u8,
    ) -> Option<Reg> {
        let mut parts = [Reg(0); 4];
        let mut shifts = [0u8; 4];
        let mut payload_masks = [0u64; 4];
        let mut null_bits = [0u64; 4];
        let mut is_float = [0u8; 4];
        let mut count = 0usize;

        for (field, val) in layout.fields.iter().zip(key_vals.iter()) {
            if field.bit_offset < min_bit || field.bit_offset >= max_bit {
                continue;
            }
            if count >= 4 {
                return None;
            }
            parts[count] = self.key_word(val)?;
            shifts[count] = field.bit_offset - min_bit;
            // Inline strings already carry their tag from LoadStrPack64.
            let bits = if field.inline_str_max_bytes > 0 {
                field.bit_width
            } else {
                field.payload_bits()
            };
            payload_masks[count] = if bits >= 64 {
                u64::MAX
            } else {
                (1u64 << bits) - 1
            };
            if bits < field.bit_width {
                null_bits[count] = 1u64 << bits;
            }
            is_float[count] = match field.data_type {
                DataType::Float32 => 1,
                DataType::Float64 => 2,
                _ => 0,
            };
            count += 1;
        }
        if count == 0 {
            return self.const64(0, LaneType::U64);
        }
        let dst = self.alloc_reg(LaneType::U64)?;
        self.emit(LaneInst::PackKey64 {
            dst,
            parts,
            shifts,
            payload_masks,
            null_bits,
            is_float,
            count: count as u8,
        });
        Some(dst)
    }
}
