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

//! Comparisons, bitwise operators, SQL three-valued logic, and branchless `Select`/`IsNull`
//! kernels.

use crate::primitives::lane_ir::CmpOp;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::eval::TileStepCtx;
use crate::primitives::lane_ir::eval::reg_bin_refs;
use crate::primitives::lane_ir::tile_mask_for_len;

/// Packs 64 `{0, 1}` bytes into a 64-bit word (lane `i` -> bit `i`) without branches or
/// variable shifts, allowing LLVM to auto-vectorize fixed-64 comparison loops cleanly.
#[inline(always)]
fn pack_bool64(flags: &[u8; TILE_LANES]) -> u64 {
    const PACK_MUL: u64 = 0x0102_0408_1020_4080;
    let chunks = flags.as_chunks::<8>().0;
    let b0 = u64::from_le_bytes(chunks[0]).wrapping_mul(PACK_MUL) >> 56;
    let b1 = u64::from_le_bytes(chunks[1]).wrapping_mul(PACK_MUL) >> 56;
    let b2 = u64::from_le_bytes(chunks[2]).wrapping_mul(PACK_MUL) >> 56;
    let b3 = u64::from_le_bytes(chunks[3]).wrapping_mul(PACK_MUL) >> 56;
    let b4 = u64::from_le_bytes(chunks[4]).wrapping_mul(PACK_MUL) >> 56;
    let b5 = u64::from_le_bytes(chunks[5]).wrapping_mul(PACK_MUL) >> 56;
    let b6 = u64::from_le_bytes(chunks[6]).wrapping_mul(PACK_MUL) >> 56;
    let b7 = u64::from_le_bytes(chunks[7]).wrapping_mul(PACK_MUL) >> 56;
    b0 | (b1 << 8) | (b2 << 16) | (b3 << 24) | (b4 << 32) | (b5 << 40) | (b6 << 48) | (b7 << 56)
}

#[inline(always)]
pub(crate) fn eval_cmp64(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    op: CmpOp,
    lhs: Reg,
    rhs: Reg,
    ty: LaneType,
) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    let mut bits = 0u64;
    match ty {
        LaneType::Bool => {
            let a = ctx.regs.lo[l][0];
            let b = ctx.regs.lo[r][0];
            bits = match op {
                CmpOp::Eq => !(a ^ b),
                CmpOp::NotEq => a ^ b,
                CmpOp::Lt => (!a) & b,
                CmpOp::LtEq => (!a) | b,
                CmpOp::Gt => a & (!b),
                CmpOp::GtEq => a | (!b),
            } & tile_mask_for_len(ctx.tile_len);
        }
        LaneType::I64 => {
            let al = &ctx.regs.lo[l];
            let ar = &ctx.regs.lo[r];
            let mut flags = [0u8; TILE_LANES];
            match op {
                CmpOp::Eq => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from((al[i] as i64) == (ar[i] as i64));
                    }
                }
                CmpOp::NotEq => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from((al[i] as i64) != (ar[i] as i64));
                    }
                }
                CmpOp::Lt => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from((al[i] as i64) < (ar[i] as i64));
                    }
                }
                CmpOp::LtEq => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from((al[i] as i64) <= (ar[i] as i64));
                    }
                }
                CmpOp::Gt => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from((al[i] as i64) > (ar[i] as i64));
                    }
                }
                CmpOp::GtEq => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from((al[i] as i64) >= (ar[i] as i64));
                    }
                }
            }
            bits = pack_bool64(&flags);
        }
        LaneType::U64 => {
            let al = &ctx.regs.lo[l];
            let ar = &ctx.regs.lo[r];
            let mut flags = [0u8; TILE_LANES];
            match op {
                CmpOp::Eq => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from(al[i] == ar[i]);
                    }
                }
                CmpOp::NotEq => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from(al[i] != ar[i]);
                    }
                }
                CmpOp::Lt => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from(al[i] < ar[i]);
                    }
                }
                CmpOp::LtEq => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from(al[i] <= ar[i]);
                    }
                }
                CmpOp::Gt => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from(al[i] > ar[i]);
                    }
                }
                CmpOp::GtEq => {
                    for i in 0..TILE_LANES {
                        flags[i] = u8::from(al[i] >= ar[i]);
                    }
                }
            }
            bits = pack_bool64(&flags);
        }
        LaneType::F64 => {
            let al = &ctx.regs.lo[l];
            let ar = &ctx.regs.lo[r];
            let mut flags = [0u8; TILE_LANES];
            match op {
                CmpOp::Eq => {
                    for i in 0..TILE_LANES {
                        let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                        let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                        flags[i] = u8::from(a == b);
                    }
                }
                CmpOp::NotEq => {
                    for i in 0..TILE_LANES {
                        let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                        let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                        flags[i] = u8::from(a != b);
                    }
                }
                CmpOp::Lt => {
                    for i in 0..TILE_LANES {
                        let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                        let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                        flags[i] = u8::from(a < b);
                    }
                }
                CmpOp::LtEq => {
                    for i in 0..TILE_LANES {
                        let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                        let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                        flags[i] = u8::from(a <= b);
                    }
                }
                CmpOp::Gt => {
                    for i in 0..TILE_LANES {
                        let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                        let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                        flags[i] = u8::from(a > b);
                    }
                }
                CmpOp::GtEq => {
                    for i in 0..TILE_LANES {
                        let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                        let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                        flags[i] = u8::from(a >= b);
                    }
                }
            }
            bits = pack_bool64(&flags);
        }
        LaneType::Wide128 | LaneType::Vector => {}
    }
    ctx.regs.lo[d][0] = bits & vmask;
}

#[inline(always)]
pub(crate) fn eval_cmp128(ctx: &mut TileStepCtx<'_>, dst: Reg, op: CmpOp, lhs: Reg, rhs: Reg) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let vmask = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    ctx.regs.valid[d] = vmask;
    if ctx.regs.is_dec64(l) && ctx.regs.is_dec64(r) {
        let mut flags = [0u8; TILE_LANES];
        let al = &ctx.regs.lo[l];
        let ar = &ctx.regs.lo[r];
        match op {
            CmpOp::Eq => {
                for i in 0..ctx.tile_len {
                    flags[i] = u8::from(al[i] == ar[i]);
                }
            }
            CmpOp::NotEq => {
                for i in 0..ctx.tile_len {
                    flags[i] = u8::from(al[i] != ar[i]);
                }
            }
            CmpOp::Lt => {
                for i in 0..ctx.tile_len {
                    flags[i] = u8::from((al[i] as i64) < (ar[i] as i64));
                }
            }
            CmpOp::LtEq => {
                for i in 0..ctx.tile_len {
                    flags[i] = u8::from((al[i] as i64) <= (ar[i] as i64));
                }
            }
            CmpOp::Gt => {
                for i in 0..ctx.tile_len {
                    flags[i] = u8::from((al[i] as i64) > (ar[i] as i64));
                }
            }
            CmpOp::GtEq => {
                for i in 0..ctx.tile_len {
                    flags[i] = u8::from((al[i] as i64) >= (ar[i] as i64));
                }
            }
        }
        ctx.regs.lo[d][0] = pack_bool64(&flags) & vmask;
        return;
    }
    let mut bits = 0u64;
    for i in 0..ctx.tile_len {
        let a = ctx.regs.wide_lane(l, i);
        let b = ctx.regs.wide_lane(r, i);
        let ord = a.cmp_signed(b);
        let pass = match op {
            CmpOp::Eq => ord.is_eq(),
            CmpOp::NotEq => ord.is_ne(),
            CmpOp::Lt => ord.is_lt(),
            CmpOp::LtEq => ord.is_le(),
            CmpOp::Gt => ord.is_gt(),
            CmpOp::GtEq => ord.is_ge(),
        };
        bits |= u64::from(pass) << i;
    }
    ctx.regs.lo[d][0] = bits & vmask;
}

#[inline(always)]
pub(crate) fn eval_bit_and(ctx: &mut TileStepCtx<'_>, dst: Reg, lhs: Reg, rhs: Reg) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    ctx.regs.valid[d] = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    let (al, ar, dst) = reg_bin_refs(&mut ctx.regs.lo, d, l, r);
    for i in 0..TILE_LANES {
        dst[i] = al[i] & ar[i];
    }
}

#[inline(always)]
pub(crate) fn eval_bit_or(ctx: &mut TileStepCtx<'_>, dst: Reg, lhs: Reg, rhs: Reg) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    ctx.regs.valid[d] = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    let (al, ar, dst) = reg_bin_refs(&mut ctx.regs.lo, d, l, r);
    for i in 0..TILE_LANES {
        dst[i] = al[i] | ar[i];
    }
}

#[inline(always)]
pub(crate) fn eval_bit_xor(ctx: &mut TileStepCtx<'_>, dst: Reg, lhs: Reg, rhs: Reg) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    ctx.regs.valid[d] = ctx.regs.valid[l] & ctx.regs.valid[r] & ctx.active_mask;
    let (al, ar, dst) = reg_bin_refs(&mut ctx.regs.lo, d, l, r);
    for i in 0..TILE_LANES {
        dst[i] = al[i] ^ ar[i];
    }
}

#[inline(always)]
pub(crate) fn eval_bool_and(ctx: &mut TileStepCtx<'_>, dst: Reg, lhs: Reg, rhs: Reg) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let lv = ctx.regs.valid[l];
    let rv = ctx.regs.valid[r];
    let lb = ctx.regs.lo[l][0];
    let rb = ctx.regs.lo[r][0];
    let l_false = lv & !lb;
    let r_false = rv & !rb;
    let both_true = (lv & lb) & (rv & rb);
    ctx.regs.valid[d] = (l_false | r_false | both_true) & ctx.active_mask;
    ctx.regs.lo[d][0] = both_true & ctx.active_mask;
}

#[inline(always)]
pub(crate) fn eval_bool_or(ctx: &mut TileStepCtx<'_>, dst: Reg, lhs: Reg, rhs: Reg) {
    let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
    let lv = ctx.regs.valid[l];
    let rv = ctx.regs.valid[r];
    let lb = ctx.regs.lo[l][0];
    let rb = ctx.regs.lo[r][0];
    let l_true = lv & lb;
    let r_true = rv & rb;
    let both_false = (lv & !lb) & (rv & !rb);
    ctx.regs.valid[d] = (l_true | r_true | both_false) & ctx.active_mask;
    ctx.regs.lo[d][0] = (l_true | r_true) & ctx.active_mask;
}

#[inline(always)]
pub(crate) fn eval_bool_not(ctx: &mut TileStepCtx<'_>, dst: Reg, src: Reg) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let sv = ctx.regs.valid[s] & ctx.active_mask;
    ctx.regs.valid[d] = sv;
    ctx.regs.lo[d][0] = (!ctx.regs.lo[s][0]) & sv;
}

#[inline(always)]
pub(crate) fn eval_select(
    ctx: &mut TileStepCtx<'_>,
    dst: Reg,
    cond: Reg,
    then_val: Reg,
    else_val: Option<Reg>,
    ty: LaneType,
) {
    let (d, c, t) = (dst.0 as usize, cond.0 as usize, then_val.0 as usize);
    let take_then = ctx.regs.valid[c] & ctx.regs.lo[c][0] & ctx.active_mask;
    let Some(other) = else_val else {
        // Inactive payloads are unobservable. Copy the input and narrow its
        // validity, avoiding a 64-lane blend with a synthetic NULL register.
        ctx.regs.valid[d] = take_then & ctx.regs.valid[t];
        if ty == LaneType::Bool {
            ctx.regs.lo[d][0] = take_then & ctx.regs.lo[t][0];
        } else {
            ctx.regs.lo[d] = ctx.regs.lo[t];
            if ty == LaneType::Wide128 {
                let bt = ctx.regs.dec64_bound[t];
                ctx.regs.dec64_bound[d] = bt;
                if (bt as i64) < 0 {
                    ctx.regs.hi[d] = ctx.regs.hi[t];
                }
            }
        }
        return;
    };
    let e = other.0 as usize;
    let take_else = (!take_then) & ctx.active_mask;
    ctx.regs.valid[d] = (take_then & ctx.regs.valid[t]) | (take_else & ctx.regs.valid[e]);
    if ty == LaneType::Bool {
        ctx.regs.lo[d][0] = (take_then & ctx.regs.lo[t][0]) | (take_else & ctx.regs.lo[e][0]);
    } else {
        let (tl, el, dl) = reg_bin_refs(&mut ctx.regs.lo, d, t, e);
        for i in 0..TILE_LANES {
            let mask = 0u64.wrapping_sub((take_then >> i) & 1);
            dl[i] = (tl[i] & mask) | (el[i] & !mask);
        }
        if ty == LaneType::Wide128 {
            let bt = ctx.regs.dec64_bound[t];
            let be = ctx.regs.dec64_bound[e];
            if (bt as i64) >= 0 && (be as i64) >= 0 {
                ctx.regs.dec64_bound[d] = bt.max(be);
            } else {
                let t_narrow = (bt as i64) >= 0;
                let e_narrow = (be as i64) >= 0;
                for i in 0..ctx.tile_len {
                    let th = if t_narrow {
                        (ctx.regs.lo[t][i] as i64) >> 63
                    } else {
                        ctx.regs.hi[t][i]
                    };
                    let eh = if e_narrow {
                        (ctx.regs.lo[e][i] as i64) >> 63
                    } else {
                        ctx.regs.hi[e][i]
                    };
                    let mask = 0i64.wrapping_sub(((take_then >> i) & 1) as i64);
                    ctx.regs.hi[d][i] = (th & mask) | (eh & !mask);
                }
                ctx.regs.mark_wide(d);
            }
        }
    }
}

#[inline(always)]
pub(crate) fn eval_is_null(ctx: &mut TileStepCtx<'_>, dst: Reg, src: Reg, negated: bool) {
    let (d, s) = (dst.0 as usize, src.0 as usize);
    let mask = tile_mask_for_len(ctx.tile_len) & ctx.active_mask;
    ctx.regs.valid[d] = mask;
    ctx.regs.lo[d][0] = if negated {
        ctx.regs.valid[s] & mask
    } else {
        (!ctx.regs.valid[s]) & mask
    };
}
