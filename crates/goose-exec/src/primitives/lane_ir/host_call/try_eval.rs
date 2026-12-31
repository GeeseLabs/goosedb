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

//! Lane-isolated `TRY(expr)` subprogram execution with binary bitmask recovery.

use goose_ir::DataType;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;

use crate::error::ExecError;
use crate::primitives::compact::decode_mask_lanes;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::eval::TileStepCtx;
use crate::primitives::lane_ir::eval::eval_tile_masked_with_host;
use crate::primitives::lane_ir::host_call::TileHostEnv;
use crate::primitives::lane_ir::host_call::TileVecFile;
use crate::primitives::lane_ir::host_call::TileVecValue;
use crate::primitives::lane_ir::host_call::convert::build_merged_vec;
use crate::primitives::lane_ir::host_call::record_host_error;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::ColumnSpan;

fn split_bitmask_half(mask: u64) -> (u64, u64) {
    let half = mask.count_ones() / 2;
    let mut left = 0u64;
    let mut rem = mask;
    for _ in 0..half {
        let lsb = rem.isolate_lowest_one();
        left |= lsb;
        rem ^= lsb;
    }
    (left, rem)
}

struct TryFixedAccum {
    lo: [u64; TILE_LANES],
    hi: [i64; TILE_LANES],
    valid: u64,
    lane_ty: LaneType,
}

enum TryResultAccum {
    Fixed(Box<TryFixedAccum>),
    Vec {
        pieces: Vec<(u64, u64, TileVecValue)>,
        valid: u64,
    },
}

pub(crate) struct TrySubSpec<'a> {
    pub(crate) sub_program: &'a LaneProgram,
    pub(crate) result_reg: Reg,
    pub(crate) result_lane_ty: LaneType,
    pub(crate) result_dt: &'a DataType,
    pub(crate) captured: &'a [(Reg, LaneType, DataType)],
}

struct TryExecParams<'a> {
    sub_program: &'a LaneProgram,
    result_reg: Reg,
    captured: &'a [(Reg, LaneType, DataType)],
    cols: &'a [ColumnSpan],
    slice: TileSlice<'a>,
    parent_program: &'a LaneProgram,
    outer_regs: &'a TileRegisterFile,
    outer_vecs: &'a TileVecFile,
    batch: &'a RowVector,
}

fn eval_try_recursive(
    p: &TryExecParams<'_>,
    mask: u64,
    sub_regs: &mut TileRegisterFile,
    sub_vecs: &mut TileVecFile,
    accum: &mut TryResultAccum,
) -> exn::Result<(), ExecError> {
    if mask == 0 {
        return Ok(());
    }
    if QueryDeadline::current().remaining_ms() == Some(0) {
        exn::bail!(ExecError::cancelled("Query deadline exceeded"));
    }

    for (i, &(outer_reg, lane_ty, _)) in p.captured.iter().enumerate() {
        let o = outer_reg.0 as usize;
        sub_regs.valid[i] = p.outer_regs.valid[o] & mask;
        if lane_ty == LaneType::Vector {
            let outer_slot = p.parent_program.vec_slot(outer_reg);
            let sub_slot = p.sub_program.vec_slot(Reg(i as u16));
            let keep_exact = sub_regs.valid[i] == p.outer_regs.valid[o];
            sub_vecs.slots[sub_slot] = p.outer_vecs.slots[outer_slot]
                .clone()
                .with_exact_nulls(keep_exact);
        } else {
            sub_regs.lo[i] = p.outer_regs.lo[o];
            if lane_ty == LaneType::Wide128 {
                sub_regs.dec64_bound[i] = p.outer_regs.dec64_bound[o];
                if !p.outer_regs.is_dec64(o) {
                    sub_regs.hi[i] = p.outer_regs.hi[o];
                }
            }
        }
    }
    sub_vecs.host_error = None;

    let mark = goose_vector::eval_memory::held_bytes();
    let sub_slice = TileSlice {
        sel: p.slice.sel,
        base_idx: p.slice.base_idx,
        tile_len: p.slice.tile_len,
        active_mask: mask,
    };
    let mut sub_host = TileHostEnv {
        batch: p.batch,
        vecs: sub_vecs,
    };
    // SAFETY: Caller guarantees `p.cols` and `p.slice` are valid for the tile rows.
    let outcome = unsafe {
        eval_tile_masked_with_host(
            p.sub_program,
            p.cols,
            &mut [],
            sub_slice,
            sub_regs,
            Some(&mut sub_host),
        )
    };

    if outcome.error_mask == 0 {
        let r = p.result_reg.0 as usize;
        let sub_valid = sub_regs.valid[r] & mask;
        match accum {
            TryResultAccum::Fixed(acc) => {
                acc.valid |= sub_valid;
                if acc.lane_ty == LaneType::Bool {
                    acc.lo[0] |= sub_regs.lo[r][0] & sub_valid;
                } else {
                    let mut rem = sub_valid;
                    while rem != 0 {
                        let lane = rem.trailing_zeros() as usize;
                        if acc.lane_ty == LaneType::Wide128 {
                            let w = sub_regs.wide_lane(r, lane);
                            acc.lo[lane] = w.lo;
                            acc.hi[lane] = w.hi;
                        } else {
                            acc.lo[lane] = sub_regs.lo[r][lane];
                        }
                        rem &= rem - 1;
                    }
                }
            }
            TryResultAccum::Vec { pieces, valid } => {
                if sub_valid != 0 {
                    let slot = p.sub_program.vec_slot(p.result_reg);
                    pieces.push((mask, sub_valid, sub_vecs.slots[slot].clone()));
                    *valid |= sub_valid;
                }
            }
        }
        return Ok(());
    }

    let recoverable = if let Some(err) = sub_vecs.take_host_error() {
        if err.code.is_try_recoverable() {
            true
        } else {
            sub_vecs.clear_tile();
            let now = goose_vector::eval_memory::held_bytes();
            goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(mark));
            return Err(err);
        }
    } else {
        matches!(
            outcome.error_kind,
            KernelErrorKind::DivisionByZero
                | KernelErrorKind::Overflow
                | KernelErrorKind::InvalidCast
                | KernelErrorKind::DecimalOverflow
        )
    };

    sub_vecs.clear_tile();
    let now = goose_vector::eval_memory::held_bytes();
    goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(mark));

    if !recoverable {
        exn::bail!(ExecError::internal(format!(
            "Non-recoverable kernel error {:?} inside TRY",
            outcome.error_kind
        )));
    }
    if mask.count_ones() <= 1 {
        return Ok(());
    }
    let (left, right) = split_bitmask_half(mask);
    eval_try_recursive(p, left, sub_regs, sub_vecs, accum)?;
    eval_try_recursive(p, right, sub_regs, sub_vecs, accum)
}

pub(crate) fn eval_try_subprogram(
    program: &LaneProgram,
    ctx: &mut TileStepCtx<'_>,
    host: &mut TileHostEnv<'_>,
    cols: &[ColumnSpan],
    slice: TileSlice<'_>,
    dst: Reg,
    spec: TrySubSpec<'_>,
) -> bool {
    let TrySubSpec {
        sub_program,
        result_reg,
        result_lane_ty,
        result_dt,
        captured,
    } = spec;
    let active = ctx.active_mask & tile_mask_for_len(ctx.tile_len);
    let d = dst.0 as usize;
    if active == 0 {
        ctx.regs.valid[d] = 0;
        if result_lane_ty == LaneType::Vector {
            let slot = program.vec_slot(dst);
            host.vecs.slots[slot] = TileVecValue::AllNull;
        } else if result_lane_ty == LaneType::Wide128 {
            ctx.regs.lo[d][..ctx.tile_len].fill(0);
            ctx.regs.dec64_bound[d] = 0;
        } else {
            ctx.regs.lo[d][0] = 0;
        }
        return false;
    }

    let mut sub_regs = TileRegisterFile::for_program(sub_program);
    let mut sub_vecs = TileVecFile::for_program(sub_program);
    let mut accum = if result_lane_ty == LaneType::Vector {
        TryResultAccum::Vec {
            pieces: Vec::new(),
            valid: 0,
        }
    } else {
        TryResultAccum::Fixed(Box::new(TryFixedAccum {
            lo: [0u64; TILE_LANES],
            hi: [0i64; TILE_LANES],
            valid: 0,
            lane_ty: result_lane_ty,
        }))
    };

    let params = TryExecParams {
        sub_program,
        result_reg,
        captured,
        cols,
        slice,
        parent_program: program,
        outer_regs: ctx.regs,
        outer_vecs: host.vecs,
        batch: host.batch,
    };

    if let Err(err) = eval_try_recursive(&params, active, &mut sub_regs, &mut sub_vecs, &mut accum)
    {
        record_host_error(ctx, host.vecs, err);
        return true;
    }

    match accum {
        TryResultAccum::Fixed(acc) => {
            ctx.regs.valid[d] = acc.valid;
            if acc.lane_ty == LaneType::Bool {
                ctx.regs.lo[d][0] = acc.lo[0];
            } else {
                ctx.regs.lo[d] = acc.lo;
                if acc.lane_ty == LaneType::Wide128 {
                    ctx.regs.hi[d] = acc.hi;
                    ctx.regs.mark_wide(d);
                }
            }
        }
        TryResultAccum::Vec { mut pieces, valid } => {
            let slot = program.vec_slot(dst);
            ctx.regs.valid[d] = valid;
            if valid == 0 || pieces.is_empty() {
                host.vecs.slots[slot] = TileVecValue::AllNull;
            } else if pieces.len() == 1 {
                let (piece_mask, _, val) = pieces.pop().unwrap();
                host.vecs.slots[slot] = val.with_exact_nulls(piece_mask == active);
            } else {
                let mut lane_buf = [0u8; TILE_LANES];
                let k = decode_mask_lanes(valid, &mut lane_buf);
                let lanes = &lane_buf[..k];
                match build_merged_vec(result_dt, lanes, |i| {
                    let lane = lanes[i] as usize;
                    pieces
                        .iter()
                        .find(|(_, m, _)| (*m >> lane) & 1 != 0)
                        .map(|(_, _, v)| (v, lane))
                }) {
                    Ok(values) => {
                        host.vecs.slots[slot] = TileVecValue::Sparse {
                            lanes_mask: valid,
                            values,
                            exact_nulls: true,
                        };
                    }
                    Err(err) => {
                        record_host_error(ctx, host.vecs, err);
                        return true;
                    }
                }
            }
        }
    }
    false
}
