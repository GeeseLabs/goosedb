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

//! Native 64-bit (`Dec64`) and 128-bit (`Wide128`) decimal tile arithmetic, rescaling,
//! and aligned addition and subtraction.
//!
//! Each `Wide128` register tracks an exact per-tile magnitude upper bound in
//! `TileRegisterFile::dec64_bound`: when operands are narrow (`dec64_bound < 2^63`) and
//! the result bound stays within 64-bit signed range and `10^max_precision`, arithmetic
//! executes in a single vectorizable 64-bit loop without reading or writing `regs.hi`.
//! Any tile exceeding 64-bit range or precision seamlessly falls back to full 128-bit
//! checked arithmetic and marks `dec64_bound = WIDE_DEC64_BOUND`.

use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::eval::TileStepCtx;
use crate::primitives::span::Wide128;

const POW10_U128: [u128; 39] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
    10_000_000_000,
    100_000_000_000,
    1_000_000_000_000,
    10_000_000_000_000,
    100_000_000_000_000,
    1_000_000_000_000_000,
    10_000_000_000_000_000,
    100_000_000_000_000_000,
    1_000_000_000_000_000_000,
    10_000_000_000_000_000_000,
    100_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000_000_000_000_000,
];

#[inline(always)]
pub(crate) fn pow10_u128(exp: u8) -> u128 {
    POW10_U128.get(exp as usize).copied().unwrap_or(0)
}

#[inline(always)]
fn reg_bin_lo(
    regs: &mut [[u64; TILE_LANES]],
    d: usize,
    l: usize,
    r: usize,
) -> (
    &[u64; TILE_LANES],
    &[u64; TILE_LANES],
    &mut [u64; TILE_LANES],
) {
    assert!(d != l && d != r, "SSA destination aliases input register");
    let ptr = regs.as_mut_ptr();
    // SAFETY: `d != l && d != r` and all three indices are valid SSA register slots.
    unsafe { (&*ptr.add(l), &*ptr.add(r), &mut *ptr.add(d)) }
}

#[inline(always)]
fn reg_unary_lo(
    regs: &mut [[u64; TILE_LANES]],
    d: usize,
    s: usize,
) -> (&[u64; TILE_LANES], &mut [u64; TILE_LANES]) {
    assert!(d != s, "SSA destination aliases input register");
    let ptr = regs.as_mut_ptr();
    // SAFETY: `d != s` and both indices are valid SSA register slots.
    unsafe { (&*ptr.add(s), &mut *ptr.add(d)) }
}

#[inline(always)]
pub(crate) fn rescale_i128(value: i128, shift: i16) -> Option<i128> {
    if shift == 0 {
        return Some(value);
    }
    if shift > 0 {
        if shift > 38 {
            return (value == 0).then_some(0);
        }
        let factor = pow10_u128(shift as u8) as i128;
        value.checked_mul(factor)
    } else {
        let down = (-shift) as u16;
        if down > 38 {
            return Some(0);
        }
        let divisor = pow10_u128(down as u8) as i128;
        let rem = value % divisor;
        let round_up = rem.unsigned_abs() >= (divisor as u128) / 2;
        Some(value / divisor + if round_up { value.signum() } else { 0 })
    }
}

#[cold]
fn eval_add128_wide(
    ctx: &mut TileStepCtx<'_>,
    d: usize,
    l: usize,
    r: usize,
    vmask: u64,
    max_precision: u8,
) {
    let limit = if max_precision > 0 {
        pow10_u128(max_precision)
    } else {
        0
    };
    for i in 0..ctx.tile_len {
        let a = ctx.regs.wide_lane(l, i);
        let b = ctx.regs.wide_lane(r, i);
        match a.checked_add(b) {
            Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                ctx.regs.lo[d][i] = res.lo;
                ctx.regs.hi[d][i] = res.hi;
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

#[inline(always)]
pub(crate) fn eval_add128(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    max_precision: u8,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let bl = ctx.regs.dec64_bound[l];
    let br = ctx.regs.dec64_bound[r];
    if (bl as i64) >= 0 && (br as i64) >= 0 {
        let limit64 = if max_precision > 0 && max_precision <= 18 {
            pow10_u128(max_precision) as u64
        } else {
            0
        };
        let bound_sum = bl.saturating_add(br);
        let tile_len = ctx.tile_len;
        if (bound_sum as i64) >= 0 && (limit64 == 0 || bound_sum < limit64) {
            let (al, ar, dl) = reg_bin_lo(&mut ctx.regs.lo, d, l, r);
            if tile_len == TILE_LANES {
                for i in 0..TILE_LANES {
                    dl[i] = al[i].wrapping_add(ar[i]);
                }
            } else {
                for i in 0..tile_len {
                    dl[i] = al[i].wrapping_add(ar[i]);
                }
            }
            ctx.regs.dec64_bound[d] = bound_sum;
            return;
        }
        let (al, ar, dl) = reg_bin_lo(&mut ctx.regs.lo, d, l, r);
        let mut mag_or = 0u64;
        let mut ov_sign = 0u64;
        for i in 0..tile_len {
            let a = al[i];
            let b = ar[i];
            let s = a.wrapping_add(b);
            dl[i] = s;
            mag_or |= (s as i64).unsigned_abs();
            ov_sign |= (s ^ a) & (s ^ b);
        }
        if (ov_sign as i64) >= 0 && (mag_or as i64) >= 0 && (limit64 == 0 || mag_or < limit64) {
            ctx.regs.dec64_bound[d] = mag_or;
            return;
        }
    }
    eval_add128_wide(ctx, d, l, r, vmask, max_precision);
}

#[cold]
fn eval_sub128_wide(
    ctx: &mut TileStepCtx<'_>,
    d: usize,
    l: usize,
    r: usize,
    vmask: u64,
    max_precision: u8,
) {
    let limit = if max_precision > 0 {
        pow10_u128(max_precision)
    } else {
        0
    };
    for i in 0..ctx.tile_len {
        let a = ctx.regs.wide_lane(l, i);
        let b = ctx.regs.wide_lane(r, i);
        match a.checked_sub(b) {
            Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                ctx.regs.lo[d][i] = res.lo;
                ctx.regs.hi[d][i] = res.hi;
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

#[inline(always)]
pub(crate) fn eval_sub128(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    max_precision: u8,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let bl = ctx.regs.dec64_bound[l];
    let br = ctx.regs.dec64_bound[r];
    if (bl as i64) >= 0 && (br as i64) >= 0 {
        let limit64 = if max_precision > 0 && max_precision <= 18 {
            pow10_u128(max_precision) as u64
        } else {
            0
        };
        let bound_sum = bl.saturating_add(br);
        let tile_len = ctx.tile_len;
        if (bound_sum as i64) >= 0 && (limit64 == 0 || bound_sum < limit64) {
            let (al, ar, dl) = reg_bin_lo(&mut ctx.regs.lo, d, l, r);
            if tile_len == TILE_LANES {
                for i in 0..TILE_LANES {
                    dl[i] = al[i].wrapping_sub(ar[i]);
                }
            } else {
                for i in 0..tile_len {
                    dl[i] = al[i].wrapping_sub(ar[i]);
                }
            }
            ctx.regs.dec64_bound[d] = bound_sum;
            return;
        }
        let (al, ar, dl) = reg_bin_lo(&mut ctx.regs.lo, d, l, r);
        let mut mag_or = 0u64;
        let mut ov_sign = 0u64;
        for i in 0..tile_len {
            let a = al[i];
            let b = ar[i];
            let s = a.wrapping_sub(b);
            dl[i] = s;
            mag_or |= (s as i64).unsigned_abs();
            ov_sign |= (a ^ b) & (a ^ s);
        }
        if (ov_sign as i64) >= 0 && (mag_or as i64) >= 0 && (limit64 == 0 || mag_or < limit64) {
            ctx.regs.dec64_bound[d] = mag_or;
            return;
        }
    }
    eval_sub128_wide(ctx, d, l, r, vmask, max_precision);
}

#[cold]
fn eval_mul128_wide(
    ctx: &mut TileStepCtx<'_>,
    d: usize,
    l: usize,
    r: usize,
    vmask: u64,
    scale_shift: i8,
    max_precision: u8,
) {
    let limit = if max_precision > 0 {
        pow10_u128(max_precision)
    } else {
        0
    };
    if scale_shift == 0 && ctx.regs.is_dec64(l) && ctx.regs.is_dec64(r) {
        if max_precision == 0 || max_precision == 38 {
            // Two narrow i64 operands satisfy |a * b| < 2^126 < 10^38.
            for i in 0..ctx.tile_len {
                let prod =
                    i128::from(ctx.regs.lo[l][i] as i64) * i128::from(ctx.regs.lo[r][i] as i64);
                let w = Wide128::from_i128(prod);
                ctx.regs.lo[d][i] = w.lo;
                ctx.regs.hi[d][i] = w.hi;
            }
        } else {
            for i in 0..ctx.tile_len {
                let prod =
                    i128::from(ctx.regs.lo[l][i] as i64) * i128::from(ctx.regs.lo[r][i] as i64);
                if prod.unsigned_abs() < limit {
                    let w = Wide128::from_i128(prod);
                    ctx.regs.lo[d][i] = w.lo;
                    ctx.regs.hi[d][i] = w.hi;
                } else {
                    ctx.regs.lo[d][i] = 0;
                    ctx.regs.hi[d][i] = 0;
                    ctx.errors
                        .record(i, vmask, KernelErrorKind::DecimalOverflow, None);
                }
            }
        }
        ctx.regs.mark_wide(d);
        return;
    }

    let p = if max_precision > 0 { max_precision } else { 38 };
    for i in 0..ctx.tile_len {
        if (vmask & (1u64 << i)) == 0 {
            ctx.regs.lo[d][i] = 0;
            ctx.regs.hi[d][i] = 0;
            continue;
        }
        let a = ctx.regs.wide_lane(l, i).to_i128();
        let b = ctx.regs.wide_lane(r, i).to_i128();
        let scaled = match a.checked_mul(b) {
            Some(prod) => rescale_i128(prod, i16::from(scale_shift))
                .filter(|v| limit == 0 || v.unsigned_abs() < limit),
            None if (-76..0).contains(&scale_shift) => goose_ir::decimal::fixed_arithmetic(
                (a, -scale_shift),
                goose_ir::BinaryOp::Mul,
                (b, 0),
                p,
                0,
            )
            .ok()
            .filter(|v| limit == 0 || v.unsigned_abs() < limit),
            None => None,
        };
        match scaled {
            Some(v) => {
                let w = Wide128::from_i128(v);
                ctx.regs.lo[d][i] = w.lo;
                ctx.regs.hi[d][i] = w.hi;
            }
            None => {
                ctx.regs.lo[d][i] = 0;
                ctx.regs.hi[d][i] = 0;
                ctx.errors
                    .record(i, vmask, KernelErrorKind::DecimalOverflow, None);
            }
        }
    }
    ctx.regs.mark_wide(d);
}

#[inline(always)]
pub(crate) fn eval_mul128(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    scale_shift: i8,
    max_precision: u8,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let bl = ctx.regs.dec64_bound[l];
    let br = ctx.regs.dec64_bound[r];
    if scale_shift == 0 && (bl as i64) >= 0 && (br as i64) >= 0 {
        let prod_bound = u128::from(bl) * u128::from(br);
        let limit = if max_precision > 0 {
            pow10_u128(max_precision)
        } else {
            0
        };
        if prod_bound < (1u128 << 63) && (limit == 0 || prod_bound < limit) {
            let tile_len = ctx.tile_len;
            let (al, ar, dl) = reg_bin_lo(&mut ctx.regs.lo, d, l, r);
            if tile_len == TILE_LANES {
                for i in 0..TILE_LANES {
                    dl[i] = (al[i] as i64).wrapping_mul(ar[i] as i64) as u64;
                }
            } else {
                for i in 0..tile_len {
                    dl[i] = (al[i] as i64).wrapping_mul(ar[i] as i64) as u64;
                }
            }
            ctx.regs.dec64_bound[d] = prod_bound as u64;
            return;
        }
    }
    eval_mul128_wide(ctx, d, l, r, vmask, scale_shift, max_precision);
}

#[cold]
fn eval_scale128_wide(
    ctx: &mut TileStepCtx<'_>,
    d: usize,
    s: usize,
    vmask: u64,
    shift: i16,
    max_precision: u8,
) {
    let limit = if max_precision > 0 {
        pow10_u128(max_precision)
    } else {
        0
    };
    for i in 0..ctx.tile_len {
        let v = ctx.regs.wide_lane(s, i).to_i128();
        match rescale_i128(v, shift) {
            Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                let w = Wide128::from_i128(res);
                ctx.regs.lo[d][i] = w.lo;
                ctx.regs.hi[d][i] = w.hi;
            }
            _ => {
                ctx.regs.lo[d][i] = 0;
                ctx.regs.hi[d][i] = 0;
                ctx.errors
                    .record(i, vmask, KernelErrorKind::DecimalOverflow, Some(d));
            }
        }
    }
    ctx.regs.mark_wide(d);
}

#[inline(always)]
pub(crate) fn eval_scale128(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    src: Reg,
    scales: (i8, i8),
    max_precision: u8,
) {
    let (from_scale, to_scale) = scales;
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let vmask = ctx.regs.valid[s] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let shift = i16::from(to_scale) - i16::from(from_scale);
    let bs = ctx.regs.dec64_bound[s];
    if (bs as i64) >= 0 {
        let limit = if max_precision > 0 {
            pow10_u128(max_precision)
        } else {
            0
        };
        let tile_len = ctx.tile_len;
        if shift == 0 && (limit == 0 || u128::from(bs) < limit) {
            let (sl, dl) = reg_unary_lo(&mut ctx.regs.lo, d, s);
            dl[..tile_len].copy_from_slice(&sl[..tile_len]);
            ctx.regs.dec64_bound[d] = bs;
            return;
        }
        if shift > 0 && shift <= 18 {
            let factor = pow10_u128(shift as u8);
            let prod_bound = u128::from(bs) * factor;
            if prod_bound < (1u128 << 63) && (limit == 0 || prod_bound < limit) {
                let factor_i64 = factor as i64;
                let (sl, dl) = reg_unary_lo(&mut ctx.regs.lo, d, s);
                for i in 0..tile_len {
                    dl[i] = (sl[i] as i64).wrapping_mul(factor_i64) as u64;
                }
                ctx.regs.dec64_bound[d] = prod_bound as u64;
                return;
            }
        }
        if shift < 0 && -shift <= 18 {
            let divisor = pow10_u128((-shift) as u8) as i64;
            let out_bound = (bs / divisor as u64).saturating_add(1);
            if (out_bound as i64) >= 0 && (limit == 0 || u128::from(out_bound) < limit) {
                let half = (divisor as u64) / 2;
                let (sl, dl) = reg_unary_lo(&mut ctx.regs.lo, d, s);
                for i in 0..tile_len {
                    let v = sl[i] as i64;
                    let rem = v % divisor;
                    let adj = if rem.unsigned_abs() >= half {
                        v.signum()
                    } else {
                        0
                    };
                    dl[i] = (v / divisor + adj) as u64;
                }
                ctx.regs.dec64_bound[d] = out_bound;
                return;
            }
        }
    }
    eval_scale128_wide(ctx, d, s, vmask, shift, max_precision);
}

#[inline(always)]
pub(crate) fn eval_neg128(ctx: &mut TileStepCtx<'_>, dst: Reg, src: Reg) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let vmask = ctx.regs.valid[s] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let bs = ctx.regs.dec64_bound[s];
    if (bs as i64) >= 0 {
        // |v| <= bs < 2^63 guarantees v != i64::MIN, so negation cannot overflow.
        let tile_len = ctx.tile_len;
        let (sl, dl) = reg_unary_lo(&mut ctx.regs.lo, d, s);
        for i in 0..tile_len {
            dl[i] = (sl[i] as i64).wrapping_neg() as u64;
        }
        ctx.regs.dec64_bound[d] = bs;
        return;
    }
    for i in 0..ctx.tile_len {
        let a = ctx.regs.wide_lane(s, i);
        match a.checked_neg() {
            Some(w) => {
                ctx.regs.lo[d][i] = w.lo;
                ctx.regs.hi[d][i] = w.hi;
            }
            None => {
                ctx.regs.lo[d][i] = 0;
                ctx.regs.hi[d][i] = 0;
                ctx.errors
                    .record(i, vmask, KernelErrorKind::DecimalOverflow, None);
            }
        }
    }
    ctx.regs.mark_wide(d);
}

#[inline(always)]
pub(crate) fn eval_scaled_add_sub(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    (lhs, sx): (Reg, i8),
    (rhs, sy): (Reg, i8),
    subtract: bool,
    max_precision: u8,
    s: i8,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let limit = if max_precision > 0 {
        pow10_u128(max_precision)
    } else {
        0
    };
    let l_shift = i16::from(s) - i16::from(sx);
    let r_shift = i16::from(s) - i16::from(sy);
    let bl = ctx.regs.dec64_bound[l];
    let br = ctx.regs.dec64_bound[r];
    if (bl as i64) >= 0
        && (br as i64) >= 0
        && (0..=18).contains(&l_shift)
        && (0..=18).contains(&r_shift)
    {
        let lf = pow10_u128(l_shift as u8);
        let rf = pow10_u128(r_shift as u8);
        let sum_bound = (u128::from(bl) * lf).saturating_add(u128::from(br) * rf);
        if sum_bound < (1u128 << 63) && (limit == 0 || sum_bound < limit) {
            let tile_len = ctx.tile_len;
            let (al, ar, dl) = reg_bin_lo(&mut ctx.regs.lo, d, l, r);
            if l_shift == 0 && r_shift == 0 {
                if subtract {
                    if tile_len == TILE_LANES {
                        for i in 0..TILE_LANES {
                            dl[i] = al[i].wrapping_sub(ar[i]);
                        }
                    } else {
                        for i in 0..tile_len {
                            dl[i] = al[i].wrapping_sub(ar[i]);
                        }
                    }
                } else if tile_len == TILE_LANES {
                    for i in 0..TILE_LANES {
                        dl[i] = al[i].wrapping_add(ar[i]);
                    }
                } else {
                    for i in 0..tile_len {
                        dl[i] = al[i].wrapping_add(ar[i]);
                    }
                }
            } else {
                let lf_i64 = lf as i64;
                let rf_i64 = rf as i64;
                if subtract {
                    for i in 0..tile_len {
                        let x = (al[i] as i64).wrapping_mul(lf_i64);
                        let y = (ar[i] as i64).wrapping_mul(rf_i64);
                        dl[i] = x.wrapping_sub(y) as u64;
                    }
                } else {
                    for i in 0..tile_len {
                        let x = (al[i] as i64).wrapping_mul(lf_i64);
                        let y = (ar[i] as i64).wrapping_mul(rf_i64);
                        dl[i] = x.wrapping_add(y) as u64;
                    }
                }
            }
            ctx.regs.dec64_bound[d] = sum_bound as u64;
            return;
        }
    }

    let op = if subtract {
        goose_ir::BinaryOp::Sub
    } else {
        goose_ir::BinaryOp::Add
    };
    let p = if max_precision > 0 { max_precision } else { 38 };
    for i in 0..ctx.tile_len {
        if (vmask & (1u64 << i)) == 0 {
            ctx.regs.lo[d][i] = 0;
            ctx.regs.hi[d][i] = 0;
            continue;
        }
        let x = ctx.regs.wide_lane(l, i).to_i128();
        let y = ctx.regs.wide_lane(r, i).to_i128();
        let fast = rescale_i128(x, l_shift)
            .zip(rescale_i128(y, r_shift))
            .and_then(|(xs, ys)| {
                if op == goose_ir::BinaryOp::Add {
                    xs.checked_add(ys)
                } else {
                    xs.checked_sub(ys)
                }
            });
        let res = match fast {
            Some(v) => (limit == 0 || v.unsigned_abs() < limit).then_some(v),
            None => goose_ir::decimal::fixed_arithmetic((x, sx), op, (y, sy), p, s)
                .ok()
                .filter(|v| limit == 0 || v.unsigned_abs() < limit),
        };
        match res {
            Some(v) => {
                let w = Wide128::from_i128(v);
                ctx.regs.lo[d][i] = w.lo;
                ctx.regs.hi[d][i] = w.hi;
            }
            None => {
                ctx.regs.lo[d][i] = 0;
                ctx.regs.hi[d][i] = 0;
                ctx.errors
                    .record(i, vmask, KernelErrorKind::DecimalOverflow, None);
            }
        }
    }
    ctx.regs.mark_wide(d);
}
