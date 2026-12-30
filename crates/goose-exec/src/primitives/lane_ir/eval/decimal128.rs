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

//! 128-bit decimal tile arithmetic, rescaling, and aligned addition and subtraction.

use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::eval::TileStepCtx;
use crate::primitives::lane_ir::eval::record_err;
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

#[inline(always)]
fn is_tile_narrow64(lo: &[u64; TILE_LANES], hi: &[i64; TILE_LANES], tile_len: usize) -> bool {
    let mut diff = 0i64;
    for i in 0..tile_len {
        diff |= hi[i] ^ ((lo[i] as i64) >> 63);
    }
    diff == 0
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
    let narrow = is_tile_narrow64(&ctx.regs.lo[l], &ctx.regs.hi[l], ctx.tile_len)
        && is_tile_narrow64(&ctx.regs.lo[r], &ctx.regs.hi[r], ctx.tile_len);
    if narrow {
        let limit = if max_precision > 0 && max_precision <= 18 {
            pow10_u128(max_precision) as u64
        } else {
            0
        };
        let al = ctx.regs.lo[l];
        let ar = ctx.regs.lo[r];
        let dl = &mut ctx.regs.lo[d];
        let dh = &mut ctx.regs.hi[d];
        let mut mag_or = 0u64;
        let mut ov_sign = 0u64;
        for i in 0..ctx.tile_len {
            let a = al[i];
            let b = ar[i];
            let s = a.wrapping_add(b);
            let si = s as i64;
            dl[i] = s;
            dh[i] = si >> 63;
            mag_or |= si.unsigned_abs();
            ov_sign |= (s ^ a) & (s ^ b);
        }
        if (ov_sign as i64) < 0 || (limit != 0 && mag_or >= limit) {
            let wide_limit = if max_precision > 0 {
                pow10_u128(max_precision)
            } else {
                0
            };
            for i in 0..ctx.tile_len {
                let a = Wide128 {
                    lo: ctx.regs.lo[l][i],
                    hi: ctx.regs.hi[l][i],
                };
                let b = Wide128 {
                    lo: ctx.regs.lo[r][i],
                    hi: ctx.regs.hi[r][i],
                };
                match a.checked_add(b) {
                    Some(res) if wide_limit == 0 || res.unsigned_abs() < wide_limit => {
                        ctx.regs.lo[d][i] = res.lo;
                        ctx.regs.hi[d][i] = res.hi;
                    }
                    _ => {
                        ctx.regs.lo[d][i] = 0;
                        ctx.regs.hi[d][i] = 0;
                        record_err(
                            ctx.err_mask,
                            ctx.err_kind,
                            i,
                            vmask,
                            KernelErrorKind::DecimalOverflow,
                        );
                    }
                }
            }
        }
    } else {
        let limit = if max_precision > 0 {
            pow10_u128(max_precision)
        } else {
            0
        };
        for i in 0..ctx.tile_len {
            let a = Wide128 {
                lo: ctx.regs.lo[l][i],
                hi: ctx.regs.hi[l][i],
            };
            let b = Wide128 {
                lo: ctx.regs.lo[r][i],
                hi: ctx.regs.hi[r][i],
            };
            match a.checked_add(b) {
                Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                    ctx.regs.lo[d][i] = res.lo;
                    ctx.regs.hi[d][i] = res.hi;
                }
                _ => {
                    ctx.regs.lo[d][i] = 0;
                    ctx.regs.hi[d][i] = 0;
                    record_err(
                        ctx.err_mask,
                        ctx.err_kind,
                        i,
                        vmask,
                        KernelErrorKind::DecimalOverflow,
                    );
                }
            }
        }
    }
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
    let narrow = is_tile_narrow64(&ctx.regs.lo[l], &ctx.regs.hi[l], ctx.tile_len)
        && is_tile_narrow64(&ctx.regs.lo[r], &ctx.regs.hi[r], ctx.tile_len);
    if narrow {
        let limit = if max_precision > 0 && max_precision <= 18 {
            pow10_u128(max_precision) as u64
        } else {
            0
        };
        let al = ctx.regs.lo[l];
        let ar = ctx.regs.lo[r];
        let dl = &mut ctx.regs.lo[d];
        let dh = &mut ctx.regs.hi[d];
        let mut mag_or = 0u64;
        let mut ov_sign = 0u64;
        for i in 0..ctx.tile_len {
            let a = al[i];
            let b = ar[i];
            let s = a.wrapping_sub(b);
            let si = s as i64;
            dl[i] = s;
            dh[i] = si >> 63;
            mag_or |= si.unsigned_abs();
            ov_sign |= (a ^ b) & (a ^ s);
        }
        if (ov_sign as i64) < 0 || (limit != 0 && mag_or >= limit) {
            let wide_limit = if max_precision > 0 {
                pow10_u128(max_precision)
            } else {
                0
            };
            for i in 0..ctx.tile_len {
                let a = Wide128 {
                    lo: ctx.regs.lo[l][i],
                    hi: ctx.regs.hi[l][i],
                };
                let b = Wide128 {
                    lo: ctx.regs.lo[r][i],
                    hi: ctx.regs.hi[r][i],
                };
                match a.checked_sub(b) {
                    Some(res) if wide_limit == 0 || res.unsigned_abs() < wide_limit => {
                        ctx.regs.lo[d][i] = res.lo;
                        ctx.regs.hi[d][i] = res.hi;
                    }
                    _ => {
                        ctx.regs.lo[d][i] = 0;
                        ctx.regs.hi[d][i] = 0;
                        record_err(
                            ctx.err_mask,
                            ctx.err_kind,
                            i,
                            vmask,
                            KernelErrorKind::DecimalOverflow,
                        );
                    }
                }
            }
        }
    } else {
        let limit = if max_precision > 0 {
            pow10_u128(max_precision)
        } else {
            0
        };
        for i in 0..ctx.tile_len {
            let a = Wide128 {
                lo: ctx.regs.lo[l][i],
                hi: ctx.regs.hi[l][i],
            };
            let b = Wide128 {
                lo: ctx.regs.lo[r][i],
                hi: ctx.regs.hi[r][i],
            };
            match a.checked_sub(b) {
                Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                    ctx.regs.lo[d][i] = res.lo;
                    ctx.regs.hi[d][i] = res.hi;
                }
                _ => {
                    ctx.regs.lo[d][i] = 0;
                    ctx.regs.hi[d][i] = 0;
                    record_err(
                        ctx.err_mask,
                        ctx.err_kind,
                        i,
                        vmask,
                        KernelErrorKind::DecimalOverflow,
                    );
                }
            }
        }
    }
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
    let limit = if max_precision > 0 {
        pow10_u128(max_precision)
    } else {
        0
    };
    if scale_shift == 0
        && is_tile_narrow64(&ctx.regs.lo[l], &ctx.regs.hi[l], ctx.tile_len)
        && is_tile_narrow64(&ctx.regs.lo[r], &ctx.regs.hi[r], ctx.tile_len)
    {
        // If the combined bit-width of |lhs| and |rhs| is <= 62 bits, their signed
        // i64 product cannot overflow (|p| < 2^62 < 10^19) and needs zero 128-bit ops.
        let mut l_or = 0u64;
        let mut r_or = 0u64;
        for i in 0..ctx.tile_len {
            l_or |= (ctx.regs.lo[l][i] as i64).unsigned_abs();
            r_or |= (ctx.regs.lo[r][i] as i64).unsigned_abs();
        }
        let fits_i64 = (l_or.leading_zeros() + r_or.leading_zeros()) >= 66;
        if fits_i64 && (max_precision == 0 || max_precision >= 19) {
            for i in 0..ctx.tile_len {
                let p = (ctx.regs.lo[l][i] as i64).wrapping_mul(ctx.regs.lo[r][i] as i64);
                ctx.regs.lo[d][i] = p as u64;
                ctx.regs.hi[d][i] = p >> 63;
            }
        } else if max_precision == 0 || max_precision == 38 {
            // Two sign-extended i64 operands satisfy |a * b| <= 2^126 < 10^38.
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
                    record_err(
                        ctx.err_mask,
                        ctx.err_kind,
                        i,
                        vmask,
                        KernelErrorKind::DecimalOverflow,
                    );
                }
            }
        }
    } else {
        let p = if max_precision > 0 { max_precision } else { 38 };
        for i in 0..ctx.tile_len {
            if (vmask & (1u64 << i)) == 0 {
                ctx.regs.lo[d][i] = 0;
                ctx.regs.hi[d][i] = 0;
                continue;
            }
            let a = Wide128 {
                lo: ctx.regs.lo[l][i],
                hi: ctx.regs.hi[l][i],
            }
            .to_i128();
            let b = Wide128 {
                lo: ctx.regs.lo[r][i],
                hi: ctx.regs.hi[r][i],
            }
            .to_i128();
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
                    record_err(
                        ctx.err_mask,
                        ctx.err_kind,
                        i,
                        vmask,
                        KernelErrorKind::DecimalOverflow,
                    );
                }
            }
        }
    }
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
    let limit = if max_precision > 0 {
        pow10_u128(max_precision)
    } else {
        0
    };
    for i in 0..ctx.tile_len {
        let v = Wide128 {
            lo: ctx.regs.lo[s][i],
            hi: ctx.regs.hi[s][i],
        }
        .to_i128();
        match rescale_i128(v, shift) {
            Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                let w = Wide128::from_i128(res);
                ctx.regs.lo[d][i] = w.lo;
                ctx.regs.hi[d][i] = w.hi;
            }
            _ => {
                ctx.regs.lo[d][i] = 0;
                ctx.regs.hi[d][i] = 0;
                record_err(
                    ctx.err_mask,
                    ctx.err_kind,
                    i,
                    vmask,
                    KernelErrorKind::DecimalOverflow,
                );
            }
        }
    }
}

#[inline(always)]
pub(crate) fn eval_neg128(ctx: &mut TileStepCtx<'_>, dst: Reg, src: Reg) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let vmask = ctx.regs.valid[s] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    for i in 0..ctx.tile_len {
        let a = Wide128 {
            lo: ctx.regs.lo[s][i],
            hi: ctx.regs.hi[s][i],
        };
        match a.checked_neg() {
            Some(w) => {
                ctx.regs.lo[d][i] = w.lo;
                ctx.regs.hi[d][i] = w.hi;
            }
            None => {
                ctx.regs.lo[d][i] = 0;
                ctx.regs.hi[d][i] = 0;
                record_err(
                    ctx.err_mask,
                    ctx.err_kind,
                    i,
                    vmask,
                    KernelErrorKind::DecimalOverflow,
                );
            }
        }
    }
}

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
    let op = if subtract {
        goose_ir::BinaryOp::Sub
    } else {
        goose_ir::BinaryOp::Add
    };
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let p = if max_precision > 0 { max_precision } else { 38 };
    let limit = if max_precision > 0 {
        pow10_u128(max_precision)
    } else {
        0
    };
    let l_shift = i16::from(s) - i16::from(sx);
    let r_shift = i16::from(s) - i16::from(sy);
    for i in 0..ctx.tile_len {
        if (vmask & (1u64 << i)) == 0 {
            ctx.regs.lo[d][i] = 0;
            ctx.regs.hi[d][i] = 0;
            continue;
        }
        let x = Wide128 {
            lo: ctx.regs.lo[l][i],
            hi: ctx.regs.hi[l][i],
        }
        .to_i128();
        let y = Wide128 {
            lo: ctx.regs.lo[r][i],
            hi: ctx.regs.hi[r][i],
        }
        .to_i128();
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
                record_err(
                    ctx.err_mask,
                    ctx.err_kind,
                    i,
                    vmask,
                    KernelErrorKind::DecimalOverflow,
                );
            }
        }
    }
}
