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

//! 64-bit integer and IEEE-754 floating-point tile arithmetic kernels.

use goose_ir::types::canonicalize_f64_nan;

use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::eval::TileStepCtx;
use crate::primitives::lane_ir::eval::record_err;
use crate::primitives::lane_ir::eval::reg_bin_refs;
use crate::primitives::lane_ir::eval::reg_un_refs;

#[inline(always)]
pub(crate) fn eval_add64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    ty: LaneType,
    checked: bool,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let (al, ar, dst) = reg_bin_refs(&mut ctx.regs.lo, d, l, r);
    match ty {
        LaneType::I64 => {
            if !checked {
                for i in 0..TILE_LANES {
                    dst[i] = (al[i] as i64).wrapping_add(ar[i] as i64) as u64;
                }
            } else {
                // Two's-complement bitmask overflow accumulation unlocks SIMD vpaddq.
                let mut ov_sign = 0u64;
                for i in 0..TILE_LANES {
                    let a = al[i];
                    let b = ar[i];
                    let s = a.wrapping_add(b);
                    dst[i] = s;
                    ov_sign |= (s ^ a) & (s ^ b);
                }
                if (ov_sign as i64) < 0 {
                    for i in 0..ctx.tile_len {
                        if (al[i] as i64).overflowing_add(ar[i] as i64).1 {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
            }
        }
        LaneType::U64 => {
            if !checked {
                for i in 0..TILE_LANES {
                    dst[i] = al[i].wrapping_add(ar[i]);
                }
            } else {
                let mut ov_carry = 0u64;
                for i in 0..TILE_LANES {
                    let a = al[i];
                    let b = ar[i];
                    let s = a.wrapping_add(b);
                    dst[i] = s;
                    ov_carry |= (a & b) | ((a | b) & !s);
                }
                if (ov_carry as i64) < 0 {
                    for i in 0..ctx.tile_len {
                        if al[i].overflowing_add(ar[i]).1 {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
            }
        }
        LaneType::F64 => {
            for i in 0..TILE_LANES {
                let res = canonicalize_f64_nan(f64::from_bits(al[i]) + f64::from_bits(ar[i]));
                dst[i] = res.to_bits();
            }
        }
        _ => {}
    }
}

#[inline(always)]
pub(crate) fn eval_sub64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    ty: LaneType,
    checked: bool,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let (al, ar, dst) = reg_bin_refs(&mut ctx.regs.lo, d, l, r);
    match ty {
        LaneType::I64 => {
            if !checked {
                for i in 0..TILE_LANES {
                    dst[i] = (al[i] as i64).wrapping_sub(ar[i] as i64) as u64;
                }
            } else {
                let mut ov_sign = 0u64;
                for i in 0..TILE_LANES {
                    let a = al[i];
                    let b = ar[i];
                    let s = a.wrapping_sub(b);
                    dst[i] = s;
                    ov_sign |= (a ^ b) & (a ^ s);
                }
                if (ov_sign as i64) < 0 {
                    for i in 0..ctx.tile_len {
                        if (al[i] as i64).overflowing_sub(ar[i] as i64).1 {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
            }
        }
        LaneType::U64 => {
            if !checked {
                for i in 0..TILE_LANES {
                    dst[i] = al[i].wrapping_sub(ar[i]);
                }
            } else {
                let mut ov_borrow = 0u64;
                for i in 0..TILE_LANES {
                    let a = al[i];
                    let b = ar[i];
                    let s = a.wrapping_sub(b);
                    dst[i] = s;
                    ov_borrow |= (!a & b) | ((!a | b) & s);
                }
                if (ov_borrow as i64) < 0 {
                    for i in 0..ctx.tile_len {
                        if al[i].overflowing_sub(ar[i]).1 {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
            }
        }
        LaneType::F64 => {
            for i in 0..TILE_LANES {
                let res = canonicalize_f64_nan(f64::from_bits(al[i]) - f64::from_bits(ar[i]));
                dst[i] = res.to_bits();
            }
        }
        _ => {}
    }
}

#[inline(always)]
pub(crate) fn eval_mul64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    ty: LaneType,
    checked: bool,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let (al, ar, dst) = reg_bin_refs(&mut ctx.regs.lo, d, l, r);
    match ty {
        LaneType::I64 => {
            if !checked {
                for i in 0..TILE_LANES {
                    dst[i] = (al[i] as i64).wrapping_mul(ar[i] as i64) as u64;
                }
            } else {
                let mut any_ov = 0u8;
                for i in 0..TILE_LANES {
                    let (res, ov) = (al[i] as i64).overflowing_mul(ar[i] as i64);
                    dst[i] = res as u64;
                    any_ov |= u8::from(ov);
                }
                if any_ov != 0 {
                    for i in 0..ctx.tile_len {
                        if (al[i] as i64).overflowing_mul(ar[i] as i64).1 {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
            }
        }
        LaneType::U64 => {
            if !checked {
                for i in 0..TILE_LANES {
                    dst[i] = al[i].wrapping_mul(ar[i]);
                }
            } else {
                let mut any_ov = 0u8;
                for i in 0..TILE_LANES {
                    let (res, ov) = al[i].overflowing_mul(ar[i]);
                    dst[i] = res;
                    any_ov |= u8::from(ov);
                }
                if any_ov != 0 {
                    for i in 0..ctx.tile_len {
                        if al[i].overflowing_mul(ar[i]).1 {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
            }
        }
        LaneType::F64 => {
            for i in 0..TILE_LANES {
                let res = canonicalize_f64_nan(f64::from_bits(al[i]) * f64::from_bits(ar[i]));
                dst[i] = res.to_bits();
            }
        }
        _ => {}
    }
}

#[inline(always)]
pub(crate) fn eval_div64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    ty: LaneType,
    check_div_zero: bool,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    match ty {
        LaneType::I64 => {
            for i in 0..ctx.tile_len {
                let a = ctx.regs.lo[l][i] as i64;
                let b = ctx.regs.lo[r][i] as i64;
                if b == 0 {
                    ctx.regs.lo[d][i] = 0;
                    if check_div_zero {
                        record_err(
                            ctx.err_mask,
                            ctx.err_kind,
                            i,
                            vmask,
                            KernelErrorKind::DivisionByZero,
                        );
                    }
                } else if a == i64::MIN && b == -1 {
                    ctx.regs.lo[d][i] = 0;
                    record_err(
                        ctx.err_mask,
                        ctx.err_kind,
                        i,
                        vmask,
                        KernelErrorKind::Overflow,
                    );
                } else {
                    ctx.regs.lo[d][i] = (a / b) as u64;
                }
            }
        }
        LaneType::U64 => {
            for i in 0..ctx.tile_len {
                match ctx.regs.lo[l][i].checked_div(ctx.regs.lo[r][i]) {
                    Some(q) => ctx.regs.lo[d][i] = q,
                    None => {
                        ctx.regs.lo[d][i] = 0;
                        if check_div_zero {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::DivisionByZero,
                            );
                        }
                    }
                }
            }
        }
        LaneType::F64 => {
            let (al, ar, dst) = reg_bin_refs(&mut ctx.regs.lo, d, l, r);
            if check_div_zero {
                let mut any_dz = 0u8;
                for i in 0..TILE_LANES {
                    let b = f64::from_bits(ar[i]);
                    let is_zero = b == 0.0;
                    any_dz |= u8::from(is_zero);
                    dst[i] = if is_zero {
                        0
                    } else {
                        canonicalize_f64_nan(f64::from_bits(al[i]) / b).to_bits()
                    };
                }
                if any_dz != 0 {
                    for (i, &bits) in ar.iter().enumerate().take(ctx.tile_len) {
                        if f64::from_bits(bits) == 0.0 {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::DivisionByZero,
                            );
                        }
                    }
                }
            } else {
                for i in 0..TILE_LANES {
                    let res = canonicalize_f64_nan(f64::from_bits(al[i]) / f64::from_bits(ar[i]));
                    dst[i] = res.to_bits();
                }
            }
        }
        _ => {}
    }
}

pub(crate) fn eval_integer_ratio(
    ctx: &mut TileStepCtx<'_>,
    types: &[LaneType],
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
) {
    fn integer(bits: u64, ty: LaneType) -> i128 {
        match ty {
            LaneType::I64 => i128::from(bits as i64),
            LaneType::U64 => i128::from(bits),
            _ => unreachable!("integer ratio requires integer inputs"),
        }
    }

    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let live = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = live;
    let (a, b, out) = reg_bin_refs(&mut ctx.regs.lo, d, l, r);
    // Dense projections copy the whole tile, including inactive positions.
    for i in 0..ctx.tile_len {
        if live & (1 << i) == 0 {
            out[i] = 0;
        } else if b[i] == 0 {
            out[i] = 0;
            record_err(
                ctx.err_mask,
                ctx.err_kind,
                i,
                live,
                KernelErrorKind::DivisionByZero,
            );
        } else {
            out[i] = goose_ir::decimal::integer_division(
                integer(a[i], types[l]),
                integer(b[i], types[r]),
            )
            .expect("nonzero 64-bit divisor")
            .to_bits();
        }
    }
}

#[inline(always)]
pub(crate) fn eval_rem64(ctx: &mut TileStepCtx<'_>, dst: Reg, lhs: Reg, rhs: Reg, ty: LaneType) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    match ty {
        LaneType::I64 => {
            for i in 0..ctx.tile_len {
                let a = ctx.regs.lo[l][i] as i64;
                let b = ctx.regs.lo[r][i] as i64;
                if b == 0 {
                    ctx.regs.lo[d][i] = 0;
                    record_err(
                        ctx.err_mask,
                        ctx.err_kind,
                        i,
                        vmask,
                        KernelErrorKind::DivisionByZero,
                    );
                } else {
                    ctx.regs.lo[d][i] = a.wrapping_rem(b) as u64;
                }
            }
        }
        LaneType::U64 => {
            for i in 0..ctx.tile_len {
                let b = ctx.regs.lo[r][i];
                if b == 0 {
                    ctx.regs.lo[d][i] = 0;
                    record_err(
                        ctx.err_mask,
                        ctx.err_kind,
                        i,
                        vmask,
                        KernelErrorKind::DivisionByZero,
                    );
                } else {
                    ctx.regs.lo[d][i] = ctx.regs.lo[l][i] % b;
                }
            }
        }
        _ => {}
    }
}

#[inline(always)]
pub(crate) fn eval_neg64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    src: Reg,
    ty: LaneType,
    checked: bool,
) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let vmask = ctx.regs.valid[s] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let (src_lo, dst) = reg_un_refs(&mut ctx.regs.lo, d, s);
    match ty {
        LaneType::I64 => {
            if !checked {
                for i in 0..TILE_LANES {
                    dst[i] = (src_lo[i] as i64).wrapping_neg() as u64;
                }
            } else {
                let mut any_ov = 0u8;
                for i in 0..TILE_LANES {
                    let a = src_lo[i];
                    dst[i] = (a as i64).wrapping_neg() as u64;
                    any_ov |= u8::from(a == (i64::MIN as u64));
                }
                if any_ov != 0 {
                    for (i, &bits) in src_lo.iter().enumerate().take(ctx.tile_len) {
                        if bits == (i64::MIN as u64) {
                            record_err(
                                ctx.err_mask,
                                ctx.err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
            }
        }
        LaneType::F64 => {
            for i in 0..TILE_LANES {
                dst[i] = canonicalize_f64_nan(-f64::from_bits(src_lo[i])).to_bits();
            }
        }
        _ => {}
    }
}
