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

//! Late reads of hash-build payloads. A missing build row is represented by
//! an invalid handle; it never reaches the row arena or a column take.

use goose_ir::ScalarValue;
use goose_vector::Vector;

use super::KernelErrorKind;
use super::LaneProgram;
use super::LaneType;
use super::Reg;
use super::TILE_LANES;
use super::TileHostEnv;
use super::WIDE_DEC64_BOUND;
use super::eval::TileStepCtx;
use super::host_call::TileVecValue;
use super::host_call::record_host_error;
use crate::operators::hash_join::HashJoinTable;
use crate::primitives::compact::decode_mask_lanes;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::domain::to_i64;
use crate::primitives::key_pack::domain_key_width;
use crate::primitives::key_pack::with_i64_int_slice;
use crate::primitives::tuple_arena::RowColKind;
use crate::primitives::tuple_arena::layout::fixed_scalar_raw_word;
use crate::primitives::tuple_arena::layout::slot_is_valid;
use crate::primitives::tuple_arena::read_fixed_word;
use crate::primitives::tuple_arena::read_string_view_at;

pub(super) struct TupleRead {
    pub dst: Reg,
    pub slot: Reg,
    pub field: usize,
    pub ty: LaneType,
    pub pack: Option<u8>,
}

impl TupleRead {
    pub(super) fn eval(
        &self,
        program: &LaneProgram,
        ctx: &mut TileStepCtx<'_>,
        host: Option<&mut TileHostEnv<'_>>,
        table: &HashJoinTable,
    ) {
        let d = usize::from(self.dst.0);
        let s = usize::from(self.slot.0);
        let mut mask = ctx.active_mask & ctx.regs.valid[s];
        if self.ty == LaneType::Vector {
            self.load_vector(
                program,
                ctx,
                host.expect("vector gather requires host"),
                table,
                mask,
            );
            return;
        }
        let field = self.field;
        // Narrow columnar builds are already in the lane's native domain.
        // Dispatch on the physical type once for the whole gather.
        if table.tuple_store.is_none()
            && self.pack.is_none()
            && matches!(self.ty, LaneType::I64 | LaneType::U64 | LaneType::Wide128)
            && let Vector::Flat(flat) = table.build_batch.column(field)
            && domain_key_width(&flat.data_type()).is_some()
        {
            let nulls = flat.nulls();
            let mut valid = mask;
            let mut bound = 0u64;
            with_i64_int_slice!(flat, |values| {
                while mask != 0 {
                    let lane = mask.trailing_zeros() as usize;
                    mask &= mask - 1;
                    let row = ctx.regs.lo[s][lane] as usize;
                    if nulls.is_some_and(|n| !n.is_set(row)) {
                        valid &= !(1 << lane);
                        continue;
                    }
                    let v = to_i64(values[row]);
                    ctx.regs.lo[d][lane] = v as u64;
                    if self.ty == LaneType::Wide128 {
                        ctx.regs.hi[d][lane] = v >> 63;
                        bound = bound.max(v.unsigned_abs());
                    }
                }
            });
            ctx.regs.valid[d] = valid;
            if self.ty == LaneType::Wide128 {
                ctx.regs.dec64_bound[d] = if bound > i64::MAX as u64 {
                    WIDE_DEC64_BOUND
                } else {
                    bound
                };
            }
            return;
        }
        let kind = RowColKind::from_data_type(&table.build_batch.schema.field(field).data_type);
        let mut valid = 0;
        let mut booleans = 0;
        let mut bound = 0;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let row = ctx.regs.lo[s][lane] as usize;
            let word = if let Some(store) = &table.tuple_store {
                let tuple = store.rows.row_bytes(row);
                if !slot_is_valid::<true>(tuple, field) {
                    continue;
                }
                let offset = store.layout.col_offsets[field];
                if let Some(max) = self.pack {
                    let view = read_string_view_at(tuple, offset);
                    let bytes = view.as_bytes(&store.var_buffers);
                    let Some(word) = KeyPackLayout::encode_inline_str(bytes, max) else {
                        ctx.errors.record_mask(
                            1 << lane,
                            KernelErrorKind::InlineStringTooLong,
                            None,
                        );
                        continue;
                    };
                    u128::from(word)
                } else {
                    read_fixed_word(tuple, offset, kind)
                }
            } else {
                let value = table.build_batch.column(field).get_scalar(row);
                if value.is_null() {
                    continue;
                }
                match (self.pack, &value) {
                    (Some(max), ScalarValue::Utf8(v)) => {
                        let Some(word) = KeyPackLayout::encode_inline_str(v.as_bytes(), max) else {
                            ctx.errors.record_mask(
                                1 << lane,
                                KernelErrorKind::InlineStringTooLong,
                                None,
                            );
                            continue;
                        };
                        u128::from(word)
                    }
                    (None, ScalarValue::Int64(v))
                        if matches!(kind, RowColKind::Decimal128 { .. }) =>
                    {
                        (*v as i128) as u128
                    }
                    _ => fixed_scalar_raw_word(kind, &value).expect("typed join payload"),
                }
            };
            valid |= 1 << lane;
            ctx.regs.lo[d][lane] = match kind {
                RowColKind::Boolean => {
                    booleans |= (word as u64) << lane;
                    0
                }
                RowColKind::Int8 => word as i8 as u64,
                RowColKind::Int16 => word as i16 as u64,
                RowColKind::Int32 | RowColKind::Date32 => word as i32 as u64,
                RowColKind::Float32 => (f32::from_bits(word as u32) as f64).to_bits(),
                RowColKind::Decimal128 { .. } if self.ty == LaneType::Wide128 => {
                    ctx.regs.hi[d][lane] = (word >> 64) as i64;
                    let abs = (word as i128).unsigned_abs();
                    bound = bound.max(if abs > i64::MAX as u128 {
                        WIDE_DEC64_BOUND
                    } else {
                        abs as u64
                    });
                    word as u64
                }
                _ => word as u64,
            };
        }
        ctx.regs.valid[d] = valid;
        if self.ty == LaneType::Bool {
            ctx.regs.lo[d][0] = booleans;
        }
        if self.ty == LaneType::Wide128 {
            ctx.regs.dec64_bound[d] = bound;
        }
    }

    fn load_vector(
        &self,
        program: &LaneProgram,
        ctx: &mut TileStepCtx<'_>,
        host: &mut TileHostEnv<'_>,
        table: &HashJoinTable,
        mask: u64,
    ) {
        let slot = program.vec_slot(self.dst);
        let mut lanes = [0; TILE_LANES];
        let count = decode_mask_lanes(mask, &mut lanes);
        let mut rows = [0; TILE_LANES];
        for (row, &lane) in rows.iter_mut().zip(&lanes[..count]) {
            *row = ctx.regs.lo[self.slot.0 as usize][lane as usize] as u32;
        }
        let d = self.dst.0 as usize;
        ctx.regs.valid[d] = 0;
        if count == 0 {
            host.vecs.slots[slot] = TileVecValue::AllNull;
            return;
        }
        match table.gather_field(self.field, &rows[..count]) {
            Err(err) => record_host_error(ctx, host.vecs, err),
            Ok(values) => {
                for (i, &lane) in lanes[..count].iter().enumerate() {
                    if !values.is_null(i) {
                        ctx.regs.valid[d] |= 1 << lane;
                    }
                }
                host.vecs.slots[slot] = TileVecValue::Sparse {
                    lanes_mask: mask,
                    values,
                    exact_nulls: true,
                };
            }
        }
    }
}
