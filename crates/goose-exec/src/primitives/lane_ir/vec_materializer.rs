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

//! Batch-level output materializer for [`crate::primitives::lane_ir::LaneType::Vector`]
//! (`Utf8`, `Binary`, `Variant`, `Null`) projection slots across 64-lane tiles.

use goose_ir::DataType;
use goose_vector::BinaryViewBuilder;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::host_call::TileVecValue;
use crate::primitives::lane_ir::host_call::append_vec_lane_binary;
use crate::primitives::lane_ir::host_call::append_vec_lane_utf8;
use crate::primitives::lane_ir::host_call::append_vec_lane_variant;
use crate::primitives::lane_ir::operators::TileRegView;

enum VecOutBuilder {
    Null,
    Utf8(StringViewBuilder),
    Binary(BinaryViewBuilder),
    Variant(VariantVectorBuilder),
}

/// Monotone append-only materializer for variable-width and `Null` lane outputs.
///
/// Works uniformly across dense batch projection, compacted filtered projection, and
/// strictly-ascending sparse `SelectivityVector` projection.
pub(crate) struct VecMaterializer {
    builder: VecOutBuilder,
    cursor: usize,
}

impl VecMaterializer {
    pub(crate) fn try_with_capacity(dt: &DataType, cap: usize) -> exn::Result<Self, ExecError> {
        let builder = match dt {
            DataType::Null => VecOutBuilder::Null,
            DataType::Utf8 => VecOutBuilder::Utf8(
                StringViewBuilder::try_with_capacity(cap).map_err(ExecError::from_vector)?,
            ),
            DataType::Binary => VecOutBuilder::Binary(
                BinaryViewBuilder::try_with_capacity(cap).map_err(ExecError::from_vector)?,
            ),
            DataType::Variant => VecOutBuilder::Variant(
                VariantVectorBuilder::try_with_capacity(cap).map_err(ExecError::from_vector)?,
            ),
            other => exn::bail!(ExecError::type_mismatch(format!(
                "VecMaterializer only supports non-fixed types, got {other}"
            ))),
        };
        Ok(Self { builder, cursor: 0 })
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        match &mut self.builder {
            VecOutBuilder::Null => {}
            VecOutBuilder::Utf8(b) => {
                for _ in 0..count {
                    b.append_null();
                }
            }
            VecOutBuilder::Binary(b) => {
                for _ in 0..count {
                    b.append_null();
                }
            }
            VecOutBuilder::Variant(b) => {
                for _ in 0..count {
                    b.append_null();
                }
            }
        }
        self.cursor += count;
    }

    #[inline]
    fn push_lane(
        &mut self,
        val: &TileVecValue,
        lane: usize,
        is_valid: bool,
    ) -> exn::Result<(), ExecError> {
        if !is_valid {
            self.push_nulls(1);
            return Ok(());
        }
        match &mut self.builder {
            VecOutBuilder::Null => {}
            VecOutBuilder::Utf8(b) => append_vec_lane_utf8(b, val, lane)?,
            VecOutBuilder::Binary(b) => append_vec_lane_binary(b, val, lane)?,
            VecOutBuilder::Variant(b) => append_vec_lane_variant(b, val, lane)?,
        }
        self.cursor += 1;
        Ok(())
    }

    /// Pads trailing skipped dense tiles with NULLs up to `rows`.
    #[inline]
    pub(crate) fn pad_to(&mut self, rows: usize) {
        if rows > self.cursor {
            self.push_nulls(rows - self.cursor);
        }
    }

    #[inline]
    pub(crate) fn append_tile(
        &mut self,
        out_pos: usize,
        mask: u64,
        lanes: Option<&[u8]>,
        tile: TileRegView<'_>,
        reg: Reg,
    ) -> exn::Result<(), ExecError> {
        debug_assert_eq!(self.cursor, out_pos);
        let vecs = tile.vecs.expect("vector output requires TileVecFile");
        let vmask = tile.regs.valid[reg.0 as usize] & mask;
        let val = &vecs.slots[tile.program.vec_slot(reg)];
        match lanes {
            None => {
                if vmask == 0 {
                    self.push_nulls(TILE_LANES);
                    return Ok(());
                }
                for lane in 0..TILE_LANES {
                    self.push_lane(val, lane, ((vmask >> lane) & 1) != 0)?;
                }
            }
            Some(active_lanes) => {
                if vmask == 0 {
                    self.push_nulls(active_lanes.len());
                    return Ok(());
                }
                for &lane in active_lanes {
                    let l = lane as usize;
                    self.push_lane(val, l, ((vmask >> l) & 1) != 0)?;
                }
            }
        }
        Ok(())
    }

    /// Appends rows from a strictly-ascending sparse selection slice, filling gaps with NULL.
    #[inline]
    pub(crate) fn write_sparse_tile(
        &mut self,
        sel_tile: &[u32],
        full_mask: u64,
        tile: TileRegView<'_>,
        reg: Reg,
    ) -> exn::Result<(), ExecError> {
        let vecs = tile.vecs.expect("vector output requires TileVecFile");
        let vmask = tile.regs.valid[reg.0 as usize] & full_mask;
        let val = &vecs.slots[tile.program.vec_slot(reg)];
        for (i, &row_u32) in sel_tile.iter().enumerate() {
            let row = row_u32 as usize;
            debug_assert!(
                row >= self.cursor,
                "sparse selection indices must be strictly ascending"
            );
            if row > self.cursor {
                self.push_nulls(row - self.cursor);
            }
            self.push_lane(val, i, ((vmask >> i) & 1) != 0)?;
        }
        Ok(())
    }

    pub(crate) fn into_vector(mut self, len: usize) -> exn::Result<Vector, ExecError> {
        if len > self.cursor {
            self.push_nulls(len - self.cursor);
        }
        debug_assert_eq!(self.cursor, len);
        Ok(match self.builder {
            VecOutBuilder::Null => Vector::new_null(DataType::Null, len),
            VecOutBuilder::Utf8(b) => Vector::Flat(b.finish()),
            VecOutBuilder::Binary(b) => Vector::Flat(b.finish()),
            VecOutBuilder::Variant(b) => {
                Vector::Flat(b.try_finish().map_err(ExecError::from_vector)?)
            }
        })
    }
}
