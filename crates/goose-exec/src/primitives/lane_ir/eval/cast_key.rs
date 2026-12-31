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

//! Numeric casts, 64/128-bit widening & narrowing, key packing, and hash-mixing tile kernels.

use crate::primitives::hash::hash_mix64;
use crate::primitives::hash::hash_mix128;
use crate::primitives::key_pack::KeyScalar;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::WIDE_DEC64_BOUND;
use crate::primitives::lane_ir::eval::TileStepCtx;
use crate::primitives::lane_ir::eval::decimal128::pow10_u128;
use crate::primitives::lane_ir::eval::decimal128::rescale_i128;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::Wide128;

#[inline(always)]
pub(crate) fn eval_cast64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    src: Reg,
    from: LaneType,
    to: LaneType,
    try_cast: bool,
) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let mut vmask = ctx.regs.valid[s] & ctx.active_mask;
    for i in 0..ctx.tile_len {
        let ok = match (from, to) {
            (LaneType::I64, LaneType::F64) => {
                ctx.regs.lo[d][i] = (ctx.regs.lo[s][i] as i64 as f64).to_bits();
                true
            }
            (LaneType::U64, LaneType::F64) => {
                ctx.regs.lo[d][i] = (ctx.regs.lo[s][i] as f64).to_bits();
                true
            }
            (LaneType::I64, LaneType::U64) => {
                let v = ctx.regs.lo[s][i] as i64;
                if v < 0 {
                    ctx.regs.lo[d][i] = 0;
                    false
                } else {
                    ctx.regs.lo[d][i] = v as u64;
                    true
                }
            }
            (LaneType::U64, LaneType::I64) => {
                let v = ctx.regs.lo[s][i];
                if v > i64::MAX as u64 {
                    ctx.regs.lo[d][i] = 0;
                    false
                } else {
                    ctx.regs.lo[d][i] = v;
                    true
                }
            }
            (LaneType::F64, LaneType::I64) => {
                let f = f64::from_bits(ctx.regs.lo[s][i]);
                match goose_ir::types::rounded_integer(f, &goose_ir::DataType::Int64)
                    .ok()
                    .and_then(|v| i64::try_from(v).ok())
                {
                    Some(n) => {
                        ctx.regs.lo[d][i] = n as u64;
                        true
                    }
                    None => {
                        ctx.regs.lo[d][i] = 0;
                        false
                    }
                }
            }
            (LaneType::F64, LaneType::U64) => {
                let f = f64::from_bits(ctx.regs.lo[s][i]);
                match goose_ir::types::rounded_integer(f, &goose_ir::DataType::UInt64)
                    .ok()
                    .and_then(|v| u64::try_from(v).ok())
                {
                    Some(n) => {
                        ctx.regs.lo[d][i] = n;
                        true
                    }
                    None => {
                        ctx.regs.lo[d][i] = 0;
                        false
                    }
                }
            }
            _ => {
                ctx.regs.lo[d][i] = ctx.regs.lo[s][i];
                true
            }
        };
        if !ok {
            if try_cast {
                vmask &= !(1u64 << i);
            } else {
                ctx.errors
                    .record(i, vmask, KernelErrorKind::InvalidCast, Some(d));
            }
        }
    }
    ctx.regs.valid[d] = vmask;
}

#[inline(always)]
pub(crate) fn eval_widen64_to_128(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    src: Reg,
    signed: bool,
    scale_pow10: i8,
) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let vmask = ctx.regs.valid[s] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let all_valid = vmask == tile_mask_for_len(ctx.tile_len);
    if scale_pow10 == 0 {
        if signed {
            let mut mag_or = 0u64;
            for i in 0..ctx.tile_len {
                let v = if all_valid || ((vmask >> i) & 1) != 0 {
                    ctx.regs.lo[s][i] as i64
                } else {
                    0
                };
                ctx.regs.lo[d][i] = v as u64;
                mag_or |= v.unsigned_abs();
            }
            if (mag_or as i64) >= 0 {
                ctx.regs.dec64_bound[d] = mag_or;
            } else {
                for i in 0..ctx.tile_len {
                    ctx.regs.hi[d][i] = (ctx.regs.lo[d][i] as i64) >> 63;
                }
                ctx.regs.dec64_bound[d] = WIDE_DEC64_BOUND;
            }
        } else {
            let mut mag_or = 0u64;
            for i in 0..ctx.tile_len {
                let v = if all_valid || ((vmask >> i) & 1) != 0 {
                    ctx.regs.lo[s][i]
                } else {
                    0
                };
                ctx.regs.lo[d][i] = v;
                mag_or |= v;
            }
            if (mag_or as i64) >= 0 {
                ctx.regs.dec64_bound[d] = mag_or;
            } else {
                ctx.regs.hi[d][..ctx.tile_len].fill(0);
                ctx.regs.dec64_bound[d] = WIDE_DEC64_BOUND;
            }
        }
    } else {
        for i in 0..ctx.tile_len {
            let base = if signed {
                i128::from(ctx.regs.lo[s][i] as i64)
            } else {
                i128::from(ctx.regs.lo[s][i])
            };
            match rescale_i128(base, i16::from(scale_pow10)) {
                Some(v) if v.unsigned_abs() < pow10_u128(38) => {
                    let w = Wide128::from_i128(v);
                    ctx.regs.lo[d][i] = w.lo;
                    ctx.regs.hi[d][i] = w.hi;
                }
                _ => {
                    ctx.regs.lo[d][i] = 0;
                    ctx.regs.hi[d][i] = 0;
                    ctx.errors
                        .record(i, vmask, KernelErrorKind::DecimalOverflow, None);
                }
            }
        }
        ctx.regs.mark_wide(d);
    }
}

#[inline(always)]
pub(crate) fn eval_narrow128_to_64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    src: Reg,
    to: LaneType,
    decimal_scale: i8,
    try_cast: bool,
) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let mut vmask = ctx.regs.valid[s] & ctx.active_mask;
    if ctx.regs.is_dec64(s) && to == LaneType::I64 {
        for i in 0..ctx.tile_len {
            ctx.regs.lo[d][i] = ctx.regs.lo[s][i];
        }
        ctx.regs.valid[d] = vmask;
        return;
    }
    for i in 0..ctx.tile_len {
        let v = ctx.regs.wide_lane(s, i).to_i128();
        let ok = match to {
            LaneType::I64 => match i64::try_from(v) {
                Ok(n) => {
                    ctx.regs.lo[d][i] = n as u64;
                    true
                }
                Err(_) => {
                    ctx.regs.lo[d][i] = 0;
                    false
                }
            },
            LaneType::U64 => match u64::try_from(v) {
                Ok(n) => {
                    ctx.regs.lo[d][i] = n;
                    true
                }
                Err(_) => {
                    ctx.regs.lo[d][i] = 0;
                    false
                }
            },
            LaneType::F64 => {
                ctx.regs.lo[d][i] = goose_ir::decimal::to_f64(v, decimal_scale).to_bits();
                true
            }
            _ => {
                ctx.regs.lo[d][i] = v as u64;
                true
            }
        };
        if !ok {
            if try_cast {
                vmask &= !(1u64 << i);
            } else {
                ctx.errors
                    .record(i, vmask, KernelErrorKind::Overflow, Some(d));
            }
        }
    }
    ctx.regs.valid[d] = vmask;
}

#[inline(always)]
pub(crate) fn eval_pack_key64(ctx: &mut TileStepCtx<'_>, reg_types: &[LaneType], inst: &LaneInst) {
    let LaneInst::PackKey64 {
        dst,
        parts,
        shifts,
        payload_masks,
        null_bits,
        is_float,
        count,
    } = *inst
    else {
        unreachable!()
    };
    let d = dst.0 as usize;
    ctx.regs.valid[d] = if count == 1 && null_bits[0] == 0 {
        ctx.regs.valid[parts[0].0 as usize] & ctx.active_mask
    } else {
        ctx.active_mask
    };
    // Fast fused path for 2 non-null integer/inline-string key parts (e.g. two short codes).
    if count == 2 {
        let r0 = parts[0].0 as usize;
        let r1 = parts[1].0 as usize;
        if is_float[0] == 0
            && is_float[1] == 0
            && reg_types[r0] != LaneType::Bool
            && reg_types[r1] != LaneType::Bool
            && (ctx.regs.valid[r0] & ctx.active_mask) == ctx.active_mask
            && (ctx.regs.valid[r1] & ctx.active_mask) == ctx.active_mask
        {
            let (s0, m0, n0) = (shifts[0], payload_masks[0], null_bits[0]);
            let (s1, m1, n1) = (shifts[1], payload_masks[1], null_bits[1]);
            for i in 0..ctx.tile_len {
                let p0 = ((ctx.regs.lo[r0][i] & m0) | n0) << s0;
                let p1 = ((ctx.regs.lo[r1][i] & m1) | n1) << s1;
                ctx.regs.lo[d][i] = p0 | p1;
            }
            return;
        }
    }
    ctx.regs.lo[d][..ctx.tile_len].fill(0);
    for p in 0..(count as usize) {
        let src_r = parts[p].0 as usize;
        let sv = ctx.regs.valid[src_r];
        let shift = shifts[p];
        let pmask = payload_masks[p];
        let nbit = null_bits[p];
        let fmode = is_float[p];
        let is_bool_reg = reg_types[src_r] == LaneType::Bool;
        if is_bool_reg {
            let bbits = ctx.regs.lo[src_r][0];
            for (i, dst_slot) in ctx.regs.lo[d][..ctx.tile_len].iter_mut().enumerate() {
                if ((sv >> i) & 1) != 0 {
                    let v = ((bbits >> i) & 1) | nbit;
                    *dst_slot |= v << shift;
                }
            }
        } else if (sv & ctx.active_mask) == ctx.active_mask && fmode == 0 {
            let src_lanes = ctx.regs.lo[src_r];
            for (dst_slot, &src_val) in ctx.regs.lo[d][..ctx.tile_len]
                .iter_mut()
                .zip(&src_lanes[..ctx.tile_len])
            {
                let v = (src_val & pmask) | nbit;
                *dst_slot |= v << shift;
            }
        } else {
            let src_lanes = ctx.regs.lo[src_r];
            for (i, (dst_slot, &src_val)) in ctx.regs.lo[d][..ctx.tile_len]
                .iter_mut()
                .zip(&src_lanes[..ctx.tile_len])
                .enumerate()
            {
                if ((sv >> i) & 1) != 0 {
                    let raw = match fmode {
                        1 => u64::from((f64::from_bits(src_val) as f32).key_bits()),
                        2 => f64::from_bits(src_val).key_bits(),
                        _ => src_val,
                    };
                    let v = (raw & pmask) | nbit;
                    *dst_slot |= v << shift;
                }
            }
        }
    }
}

#[inline(always)]
pub(crate) fn eval_pack_key128(ctx: &mut TileStepCtx<'_>, dst: Reg, lo_reg: Reg, hi_reg: Reg) {
    let (d, l, h) = (dst.0 as usize, lo_reg.0 as usize, hi_reg.0 as usize);
    ctx.regs.valid[d] = ctx.active_mask;
    for i in 0..ctx.tile_len {
        ctx.regs.lo[d][i] = ctx.regs.lo[l][i];
        ctx.regs.hi[d][i] = ctx.regs.lo[h][i] as i64;
    }
    ctx.regs.mark_wide(d);
}

#[inline(always)]
pub(crate) fn eval_hash_mix64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    src: Reg,
    src_is_128: bool,
    seed: u64,
) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    ctx.regs.valid[d] = ctx.active_mask;
    if src_is_128 {
        for i in 0..ctx.tile_len {
            let w = ctx.regs.wide_lane(s, i);
            ctx.regs.lo[d][i] = hash_mix128(w, seed);
        }
    } else {
        for i in 0..ctx.tile_len {
            ctx.regs.lo[d][i] = hash_mix64(ctx.regs.lo[s][i], seed);
        }
    }
}
