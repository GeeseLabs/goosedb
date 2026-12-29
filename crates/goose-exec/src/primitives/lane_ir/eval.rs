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

use goose_function::kernels::canonicalize_f64_nan;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;

use super::CmpOp;
use super::KernelErrorKind;
use super::LaneInst;
use super::LaneProgram;
use super::LaneType;
use super::MAX_MASK_STACK;
use super::MaskPushMode;
use super::TILE_LANES;
use super::TileOutcome;
use super::TileRegisterFile;
use super::TileSlice;
use super::load::load_col_tile;
use super::load::load_str_pack64_tile;
#[cfg(feature = "test-utils")]
use super::load::store_col_tile;
use super::tile_mask_for_len;
use crate::primitives::hash::hash_mix64;
use crate::primitives::hash::hash_mix128;
use crate::primitives::span::ColumnSpan;
use crate::primitives::span::MutColumnSpan;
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
fn pow10_u128(exp: u8) -> u128 {
    POW10_U128.get(exp as usize).copied().unwrap_or(0)
}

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
pub(super) fn record_err(
    err_mask: &mut u64,
    err_kind: &mut KernelErrorKind,
    lane: usize,
    active_mask: u64,
    kind: KernelErrorKind,
) {
    let bit = 1u64 << lane;
    if (active_mask & bit) != 0 {
        *err_mask |= bit;
        if *err_kind == KernelErrorKind::None {
            *err_kind = kind;
        }
    }
}

/// Returns disjoint references `(lhs, rhs, dst)` into a register-file lane array without
/// copying 512-byte `[T; 64]` tiles onto the stack.
///
/// Enforces SSA disjointness (`d != l && d != r`) and bounds checks at runtime so even
/// hand-constructed non-SSA programs cannot trigger mutable aliasing UB in release builds.
#[inline(always)]
fn reg_bin_refs<T>(
    slice: &mut [[T; TILE_LANES]],
    d: usize,
    l: usize,
    r: usize,
) -> (&[T; TILE_LANES], &[T; TILE_LANES], &mut [T; TILE_LANES]) {
    assert!(
        d != l && d != r && d < slice.len() && l < slice.len() && r < slice.len(),
        "LaneProgram SSA invariant violated: dst={d} lhs={l} rhs={r} len={}",
        slice.len()
    );
    let p = slice.as_mut_ptr();
    // SAFETY: The runtime assert above guarantees `d` is distinct from `l` and `r` and all
    // three indices are strictly within `slice`.
    unsafe { (&*p.add(l), &*p.add(r), &mut *p.add(d)) }
}

/// Returns disjoint references `(src, dst)` into a register-file lane array without copying.
///
/// Enforces SSA disjointness (`d != s`) and bounds checks at runtime.
#[inline(always)]
fn reg_un_refs<T>(
    slice: &mut [[T; TILE_LANES]],
    d: usize,
    s: usize,
) -> (&[T; TILE_LANES], &mut [T; TILE_LANES]) {
    assert!(
        d != s && d < slice.len() && s < slice.len(),
        "LaneProgram SSA invariant violated: dst={d} src={s} len={}",
        slice.len()
    );
    let p = slice.as_mut_ptr();
    // SAFETY: The runtime assert above guarantees `d != s` and both indices are within `slice`.
    unsafe { (&*p.add(s), &mut *p.add(d)) }
}

/// Evaluates `program` over one 64-lane tile (`base_idx..base_idx+tile_len` in `sel` or dense
/// rows).
///
/// # Safety
/// - All `ColumnSpan` pointers referenced by `program` and `MutColumnSpan` pointers in `outs` must
///   be valid for the row indices in `base_idx..base_idx+tile_len`.
/// - Every instruction in `program` must satisfy SSA register disjointness (`dst != lhs`, `dst !=
///   rhs`, `dst != src`), as enforced by `LaneLowerer`.
#[inline]
pub unsafe fn eval_tile(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    sel: Option<&[u32]>,
    base_idx: usize,
    tile_len: usize,
    regs: &mut TileRegisterFile,
) -> TileOutcome {
    let tile_len = tile_len.min(TILE_LANES);
    // SAFETY: Caller satisfies `eval_tile_masked` preconditions.
    unsafe {
        eval_tile_masked(
            program,
            cols,
            outs,
            TileSlice {
                sel,
                base_idx,
                tile_len,
                active_mask: tile_mask_for_len(tile_len),
            },
            regs,
        )
    }
}

/// Evaluates `program` over one 64-lane tile with an explicit initial `init_active_mask`
/// (allowing dense contiguous loads/stores while isolating dead lanes from error masks).
///
/// # Safety
/// All `ColumnSpan` pointers referenced by `program` and `MutColumnSpan` pointers in `outs`
/// must be valid for the row indices in `base_idx..base_idx+tile_len`.
#[inline]
pub(crate) unsafe fn eval_tile_masked(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    slice: TileSlice<'_>,
    regs: &mut TileRegisterFile,
) -> TileOutcome {
    debug_assert!(slice.tile_len <= TILE_LANES);
    let sel = slice.sel;
    let base_idx = slice.base_idx;
    let tile_len = slice.tile_len.min(TILE_LANES);
    let mut active_mask = slice.active_mask & tile_mask_for_len(tile_len);
    #[cfg(not(feature = "test-utils"))]
    let _ = outs;
    let mut mask_stack = [0u64; MAX_MASK_STACK];
    let mut mask_sp = 0usize;
    let mut err_mask = 0u64;
    let mut err_kind = KernelErrorKind::None;

    if tile_len == 0 || active_mask == 0 {
        return TileOutcome {
            active_mask: 0,
            error_mask: 0,
            error_kind: KernelErrorKind::None,
        };
    }

    let mut pc = 0usize;
    while pc < program.insts.len() {
        let cur_pc = pc;
        let inst = &program.insts[cur_pc];
        pc += 1;
        match *inst {
            LaneInst::LoadCol { dst, col_idx, ty } => {
                let d = dst.0 as usize;
                let span = &cols[col_idx as usize];
                // SAFETY: Caller guarantees `span` pointers are valid for the tile rows.
                unsafe {
                    load_col_tile(
                        span,
                        ty,
                        TileSlice {
                            sel,
                            base_idx,
                            tile_len,
                            active_mask,
                        },
                        &mut regs.lo[d],
                        &mut regs.hi[d],
                        &mut regs.valid[d],
                    );
                }
            }
            LaneInst::LoadStrPack64 {
                dst,
                col_idx,
                max_bytes,
            } => {
                let d = dst.0 as usize;
                let span = &cols[col_idx as usize];
                // SAFETY: Caller guarantees `span` pointers are valid for the tile rows.
                unsafe {
                    load_str_pack64_tile(
                        span,
                        max_bytes,
                        TileSlice {
                            sel,
                            base_idx,
                            tile_len,
                            active_mask,
                        },
                        &mut regs.lo[d],
                        &mut regs.valid[d],
                        &mut err_mask,
                        &mut err_kind,
                    );
                }
            }
            LaneInst::Const64 { dst, bits, ty } => {
                let d = dst.0 as usize;
                if ty == LaneType::Bool {
                    regs.lo[d][0] = if bits != 0 {
                        tile_mask_for_len(tile_len)
                    } else {
                        0
                    };
                } else {
                    regs.lo[d].fill(bits);
                }
                regs.valid[d] = tile_mask_for_len(tile_len);
            }
            LaneInst::Const128 { dst, value } => {
                let d = dst.0 as usize;
                regs.lo[d].fill(value.lo);
                regs.hi[d].fill(value.hi);
                regs.valid[d] = tile_mask_for_len(tile_len);
            }
            LaneInst::ConstNull { dst, .. } => {
                let d = dst.0 as usize;
                regs.lo[d][0] = 0;
                regs.valid[d] = 0;
            }
            LaneInst::Add64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let (al, ar, dst) = reg_bin_refs(&mut regs.lo, d, l, r);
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
                                for i in 0..tile_len {
                                    if (al[i] as i64).overflowing_add(ar[i] as i64).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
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
                                for i in 0..tile_len {
                                    if al[i].overflowing_add(ar[i]).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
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
                            let res =
                                canonicalize_f64_nan(f64::from_bits(al[i]) + f64::from_bits(ar[i]));
                            dst[i] = res.to_bits();
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Sub64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let (al, ar, dst) = reg_bin_refs(&mut regs.lo, d, l, r);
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
                                for i in 0..tile_len {
                                    if (al[i] as i64).overflowing_sub(ar[i] as i64).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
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
                                for i in 0..tile_len {
                                    if al[i].overflowing_sub(ar[i]).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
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
                            let res =
                                canonicalize_f64_nan(f64::from_bits(al[i]) - f64::from_bits(ar[i]));
                            dst[i] = res.to_bits();
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Mul64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let (al, ar, dst) = reg_bin_refs(&mut regs.lo, d, l, r);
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
                                for i in 0..tile_len {
                                    if (al[i] as i64).overflowing_mul(ar[i] as i64).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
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
                                for i in 0..tile_len {
                                    if al[i].overflowing_mul(ar[i]).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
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
                            let res =
                                canonicalize_f64_nan(f64::from_bits(al[i]) * f64::from_bits(ar[i]));
                            dst[i] = res.to_bits();
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Div64 {
                dst,
                lhs,
                rhs,
                ty,
                check_div_zero,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                match ty {
                    LaneType::I64 => {
                        for i in 0..tile_len {
                            let a = regs.lo[l][i] as i64;
                            let b = regs.lo[r][i] as i64;
                            if b == 0 {
                                regs.lo[d][i] = 0;
                                if check_div_zero {
                                    record_err(
                                        &mut err_mask,
                                        &mut err_kind,
                                        i,
                                        vmask,
                                        KernelErrorKind::DivisionByZero,
                                    );
                                }
                            } else if a == i64::MIN && b == -1 {
                                regs.lo[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::Overflow,
                                );
                            } else {
                                regs.lo[d][i] = (a / b) as u64;
                            }
                        }
                    }
                    LaneType::U64 => {
                        for i in 0..tile_len {
                            match regs.lo[l][i].checked_div(regs.lo[r][i]) {
                                Some(q) => regs.lo[d][i] = q,
                                None => {
                                    regs.lo[d][i] = 0;
                                    if check_div_zero {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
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
                        let (al, ar, dst) = reg_bin_refs(&mut regs.lo, d, l, r);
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
                                for (i, &bits) in ar.iter().enumerate().take(tile_len) {
                                    if f64::from_bits(bits) == 0.0 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::DivisionByZero,
                                        );
                                    }
                                }
                            }
                        } else {
                            for i in 0..TILE_LANES {
                                let res = canonicalize_f64_nan(
                                    f64::from_bits(al[i]) / f64::from_bits(ar[i]),
                                );
                                dst[i] = res.to_bits();
                            }
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Rem64 { dst, lhs, rhs, ty } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                match ty {
                    LaneType::I64 => {
                        for i in 0..tile_len {
                            let a = regs.lo[l][i] as i64;
                            let b = regs.lo[r][i] as i64;
                            if b == 0 {
                                regs.lo[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DivisionByZero,
                                );
                            } else {
                                regs.lo[d][i] = a.wrapping_rem(b) as u64;
                            }
                        }
                    }
                    LaneType::U64 => {
                        for i in 0..tile_len {
                            let b = regs.lo[r][i];
                            if b == 0 {
                                regs.lo[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DivisionByZero,
                                );
                            } else {
                                regs.lo[d][i] = regs.lo[l][i] % b;
                            }
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Neg64 {
                dst,
                src,
                ty,
                checked,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let vmask = regs.valid[s] & active_mask;
                regs.valid[d] = vmask;
                let (src_lo, dst) = reg_un_refs(&mut regs.lo, d, s);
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
                                for (i, &bits) in src_lo.iter().enumerate().take(tile_len) {
                                    if bits == (i64::MIN as u64) {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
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
            LaneInst::Add128 {
                dst,
                lhs,
                rhs,
                max_precision,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let narrow = is_tile_narrow64(&regs.lo[l], &regs.hi[l], tile_len)
                    && is_tile_narrow64(&regs.lo[r], &regs.hi[r], tile_len);
                if narrow {
                    let limit = if max_precision > 0 && max_precision <= 18 {
                        pow10_u128(max_precision) as u64
                    } else {
                        0
                    };
                    let al = regs.lo[l];
                    let ar = regs.lo[r];
                    let dl = &mut regs.lo[d];
                    let dh = &mut regs.hi[d];
                    let mut mag_or = 0u64;
                    let mut ov_sign = 0u64;
                    for i in 0..tile_len {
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
                        for i in 0..tile_len {
                            let a = Wide128 {
                                lo: regs.lo[l][i],
                                hi: regs.hi[l][i],
                            };
                            let b = Wide128 {
                                lo: regs.lo[r][i],
                                hi: regs.hi[r][i],
                            };
                            match a.checked_add(b) {
                                Some(res) if wide_limit == 0 || res.unsigned_abs() < wide_limit => {
                                    regs.lo[d][i] = res.lo;
                                    regs.hi[d][i] = res.hi;
                                }
                                _ => {
                                    regs.lo[d][i] = 0;
                                    regs.hi[d][i] = 0;
                                    record_err(
                                        &mut err_mask,
                                        &mut err_kind,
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
                    for i in 0..tile_len {
                        let a = Wide128 {
                            lo: regs.lo[l][i],
                            hi: regs.hi[l][i],
                        };
                        let b = Wide128 {
                            lo: regs.lo[r][i],
                            hi: regs.hi[r][i],
                        };
                        match a.checked_add(b) {
                            Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                                regs.lo[d][i] = res.lo;
                                regs.hi[d][i] = res.hi;
                            }
                            _ => {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                }
            }
            LaneInst::Sub128 {
                dst,
                lhs,
                rhs,
                max_precision,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let narrow = is_tile_narrow64(&regs.lo[l], &regs.hi[l], tile_len)
                    && is_tile_narrow64(&regs.lo[r], &regs.hi[r], tile_len);
                if narrow {
                    let limit = if max_precision > 0 && max_precision <= 18 {
                        pow10_u128(max_precision) as u64
                    } else {
                        0
                    };
                    let al = regs.lo[l];
                    let ar = regs.lo[r];
                    let dl = &mut regs.lo[d];
                    let dh = &mut regs.hi[d];
                    let mut mag_or = 0u64;
                    let mut ov_sign = 0u64;
                    for i in 0..tile_len {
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
                        for i in 0..tile_len {
                            let a = Wide128 {
                                lo: regs.lo[l][i],
                                hi: regs.hi[l][i],
                            };
                            let b = Wide128 {
                                lo: regs.lo[r][i],
                                hi: regs.hi[r][i],
                            };
                            match a.checked_sub(b) {
                                Some(res) if wide_limit == 0 || res.unsigned_abs() < wide_limit => {
                                    regs.lo[d][i] = res.lo;
                                    regs.hi[d][i] = res.hi;
                                }
                                _ => {
                                    regs.lo[d][i] = 0;
                                    regs.hi[d][i] = 0;
                                    record_err(
                                        &mut err_mask,
                                        &mut err_kind,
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
                    for i in 0..tile_len {
                        let a = Wide128 {
                            lo: regs.lo[l][i],
                            hi: regs.hi[l][i],
                        };
                        let b = Wide128 {
                            lo: regs.lo[r][i],
                            hi: regs.hi[r][i],
                        };
                        match a.checked_sub(b) {
                            Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                                regs.lo[d][i] = res.lo;
                                regs.hi[d][i] = res.hi;
                            }
                            _ => {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                }
            }
            LaneInst::Mul128 {
                dst,
                lhs,
                rhs,
                scale_shift,
                max_precision,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let limit = if max_precision > 0 {
                    pow10_u128(max_precision)
                } else {
                    0
                };
                if scale_shift == 0
                    && is_tile_narrow64(&regs.lo[l], &regs.hi[l], tile_len)
                    && is_tile_narrow64(&regs.lo[r], &regs.hi[r], tile_len)
                {
                    // If the combined bit-width of |lhs| and |rhs| is <= 62 bits, their signed
                    // i64 product cannot overflow (|p| < 2^62 < 10^19) and needs zero 128-bit ops.
                    let mut l_or = 0u64;
                    let mut r_or = 0u64;
                    for i in 0..tile_len {
                        l_or |= (regs.lo[l][i] as i64).unsigned_abs();
                        r_or |= (regs.lo[r][i] as i64).unsigned_abs();
                    }
                    let fits_i64 = (l_or.leading_zeros() + r_or.leading_zeros()) >= 66;
                    if fits_i64 && (max_precision == 0 || max_precision >= 19) {
                        for i in 0..tile_len {
                            let p = (regs.lo[l][i] as i64).wrapping_mul(regs.lo[r][i] as i64);
                            regs.lo[d][i] = p as u64;
                            regs.hi[d][i] = p >> 63;
                        }
                    } else if max_precision == 0 || max_precision == 38 {
                        // Two sign-extended i64 operands satisfy |a * b| <= 2^126 < 10^38.
                        for i in 0..tile_len {
                            let prod =
                                i128::from(regs.lo[l][i] as i64) * i128::from(regs.lo[r][i] as i64);
                            let w = Wide128::from_i128(prod);
                            regs.lo[d][i] = w.lo;
                            regs.hi[d][i] = w.hi;
                        }
                    } else {
                        for i in 0..tile_len {
                            let prod =
                                i128::from(regs.lo[l][i] as i64) * i128::from(regs.lo[r][i] as i64);
                            if prod.unsigned_abs() < limit {
                                let w = Wide128::from_i128(prod);
                                regs.lo[d][i] = w.lo;
                                regs.hi[d][i] = w.hi;
                            } else {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                } else {
                    let p = if max_precision > 0 { max_precision } else { 38 };
                    for i in 0..tile_len {
                        if (vmask & (1u64 << i)) == 0 {
                            regs.lo[d][i] = 0;
                            regs.hi[d][i] = 0;
                            continue;
                        }
                        let a = Wide128 {
                            lo: regs.lo[l][i],
                            hi: regs.hi[l][i],
                        }
                        .to_i128();
                        let b = Wide128 {
                            lo: regs.lo[r][i],
                            hi: regs.hi[r][i],
                        }
                        .to_i128();
                        let scaled = match a.checked_mul(b) {
                            Some(prod) => rescale_i128(prod, i16::from(scale_shift))
                                .filter(|v| limit == 0 || v.unsigned_abs() < limit),
                            None if (-76..0).contains(&scale_shift) => {
                                goose_ir::decimal::fixed_arithmetic(
                                    (a, -scale_shift),
                                    goose_ir::BinaryOp::Mul,
                                    (b, 0),
                                    p,
                                    0,
                                )
                                .ok()
                                .filter(|v| limit == 0 || v.unsigned_abs() < limit)
                            }
                            None => None,
                        };
                        match scaled {
                            Some(v) => {
                                let w = Wide128::from_i128(v);
                                regs.lo[d][i] = w.lo;
                                regs.hi[d][i] = w.hi;
                            }
                            None => {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                }
            }
            LaneInst::Scale128 {
                dst,
                src,
                from_scale,
                to_scale,
                max_precision,
            } => {
                if let Some(fused) = try_match_scaled_add_sub(&program.insts, cur_pc) {
                    pc = fused.next_pc;
                    eval_scaled_add_sub(
                        fused,
                        regs,
                        tile_len,
                        active_mask,
                        &mut err_mask,
                        &mut err_kind,
                    );
                    continue;
                }
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let vmask = regs.valid[s] & active_mask;
                regs.valid[d] = vmask;
                let shift = i16::from(to_scale) - i16::from(from_scale);
                let limit = if max_precision > 0 {
                    pow10_u128(max_precision)
                } else {
                    0
                };
                for i in 0..tile_len {
                    let v = Wide128 {
                        lo: regs.lo[s][i],
                        hi: regs.hi[s][i],
                    }
                    .to_i128();
                    match rescale_i128(v, shift) {
                        Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                            let w = Wide128::from_i128(res);
                            regs.lo[d][i] = w.lo;
                            regs.hi[d][i] = w.hi;
                        }
                        _ => {
                            regs.lo[d][i] = 0;
                            regs.hi[d][i] = 0;
                            record_err(
                                &mut err_mask,
                                &mut err_kind,
                                i,
                                vmask,
                                KernelErrorKind::DecimalOverflow,
                            );
                        }
                    }
                }
            }
            LaneInst::Neg128 { dst, src } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let vmask = regs.valid[s] & active_mask;
                regs.valid[d] = vmask;
                for i in 0..tile_len {
                    let a = Wide128 {
                        lo: regs.lo[s][i],
                        hi: regs.hi[s][i],
                    };
                    match a.checked_neg() {
                        Some(w) => {
                            regs.lo[d][i] = w.lo;
                            regs.hi[d][i] = w.hi;
                        }
                        None => {
                            regs.lo[d][i] = 0;
                            regs.hi[d][i] = 0;
                            record_err(
                                &mut err_mask,
                                &mut err_kind,
                                i,
                                vmask,
                                KernelErrorKind::DecimalOverflow,
                            );
                        }
                    }
                }
            }
            LaneInst::Cmp64 {
                dst,
                op,
                lhs,
                rhs,
                ty,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let mut bits = 0u64;
                match ty {
                    LaneType::Bool => {
                        let a = regs.lo[l][0];
                        let b = regs.lo[r][0];
                        bits = match op {
                            CmpOp::Eq => !(a ^ b),
                            CmpOp::NotEq => a ^ b,
                            CmpOp::Lt => (!a) & b,
                            CmpOp::LtEq => (!a) | b,
                            CmpOp::Gt => a & (!b),
                            CmpOp::GtEq => a | (!b),
                        } & tile_mask_for_len(tile_len);
                    }
                    LaneType::I64 => {
                        let al = &regs.lo[l];
                        let ar = &regs.lo[r];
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
                        let al = &regs.lo[l];
                        let ar = &regs.lo[r];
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
                        let al = &regs.lo[l];
                        let ar = &regs.lo[r];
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
                    LaneType::Wide128 => {}
                }
                regs.lo[d][0] = bits & vmask;
            }
            LaneInst::Cmp128 { dst, op, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let mut bits = 0u64;
                for i in 0..tile_len {
                    let a = Wide128 {
                        lo: regs.lo[l][i],
                        hi: regs.hi[l][i],
                    };
                    let b = Wide128 {
                        lo: regs.lo[r][i],
                        hi: regs.hi[r][i],
                    };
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
                regs.lo[d][0] = bits & vmask;
            }
            LaneInst::BitAnd { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                regs.valid[d] = regs.valid[l] & regs.valid[r] & active_mask;
                let (al, ar, dst) = reg_bin_refs(&mut regs.lo, d, l, r);
                for i in 0..TILE_LANES {
                    dst[i] = al[i] & ar[i];
                }
            }
            LaneInst::BitOr { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                regs.valid[d] = regs.valid[l] & regs.valid[r] & active_mask;
                let (al, ar, dst) = reg_bin_refs(&mut regs.lo, d, l, r);
                for i in 0..TILE_LANES {
                    dst[i] = al[i] | ar[i];
                }
            }
            LaneInst::BitXor { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                regs.valid[d] = regs.valid[l] & regs.valid[r] & active_mask;
                let (al, ar, dst) = reg_bin_refs(&mut regs.lo, d, l, r);
                for i in 0..TILE_LANES {
                    dst[i] = al[i] ^ ar[i];
                }
            }
            LaneInst::BoolAnd { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let lv = regs.valid[l];
                let rv = regs.valid[r];
                let lb = regs.lo[l][0];
                let rb = regs.lo[r][0];
                let l_false = lv & !lb;
                let r_false = rv & !rb;
                let both_true = (lv & lb) & (rv & rb);
                regs.valid[d] = (l_false | r_false | both_true) & active_mask;
                regs.lo[d][0] = both_true & active_mask;
            }
            LaneInst::BoolOr { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let lv = regs.valid[l];
                let rv = regs.valid[r];
                let lb = regs.lo[l][0];
                let rb = regs.lo[r][0];
                let l_true = lv & lb;
                let r_true = rv & rb;
                let both_false = (lv & !lb) & (rv & !rb);
                regs.valid[d] = (l_true | r_true | both_false) & active_mask;
                regs.lo[d][0] = (l_true | r_true) & active_mask;
            }
            LaneInst::BoolNot { dst, src } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let sv = regs.valid[s] & active_mask;
                regs.valid[d] = sv;
                regs.lo[d][0] = (!regs.lo[s][0]) & sv;
            }
            LaneInst::Select {
                dst,
                cond,
                then_val,
                else_val,
                ty,
            } => {
                let (d, c, t, e) = (
                    dst.0 as usize,
                    cond.0 as usize,
                    then_val.0 as usize,
                    else_val.0 as usize,
                );
                let take_then = regs.valid[c] & regs.lo[c][0] & active_mask;
                let take_else = (!take_then) & active_mask;
                regs.valid[d] = (take_then & regs.valid[t]) | (take_else & regs.valid[e]);
                if ty == LaneType::Bool {
                    regs.lo[d][0] = (take_then & regs.lo[t][0]) | (take_else & regs.lo[e][0]);
                } else {
                    let (tl, el, dl) = reg_bin_refs(&mut regs.lo, d, t, e);
                    for i in 0..TILE_LANES {
                        let mask = 0u64.wrapping_sub((take_then >> i) & 1);
                        dl[i] = (tl[i] & mask) | (el[i] & !mask);
                    }
                    if ty == LaneType::Wide128 {
                        let (th, eh, dh) = reg_bin_refs(&mut regs.hi, d, t, e);
                        for i in 0..TILE_LANES {
                            let mask = 0i64.wrapping_sub(((take_then >> i) & 1) as i64);
                            dh[i] = (th[i] & mask) | (eh[i] & !mask);
                        }
                    }
                }
            }
            LaneInst::IsNull { dst, src, negated } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let mask = tile_mask_for_len(tile_len) & active_mask;
                regs.valid[d] = mask;
                regs.lo[d][0] = if negated {
                    regs.valid[s] & mask
                } else {
                    (!regs.valid[s]) & mask
                };
            }
            LaneInst::Cast64 {
                dst,
                src,
                from,
                to,
                try_cast,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let mut vmask = regs.valid[s] & active_mask;
                for i in 0..tile_len {
                    let ok = match (from, to) {
                        (LaneType::I64, LaneType::F64) => {
                            regs.lo[d][i] = (regs.lo[s][i] as i64 as f64).to_bits();
                            true
                        }
                        (LaneType::U64, LaneType::F64) => {
                            regs.lo[d][i] = (regs.lo[s][i] as f64).to_bits();
                            true
                        }
                        (LaneType::I64, LaneType::U64) => {
                            let v = regs.lo[s][i] as i64;
                            if v < 0 {
                                regs.lo[d][i] = 0;
                                false
                            } else {
                                regs.lo[d][i] = v as u64;
                                true
                            }
                        }
                        (LaneType::U64, LaneType::I64) => {
                            let v = regs.lo[s][i];
                            if v > i64::MAX as u64 {
                                regs.lo[d][i] = 0;
                                false
                            } else {
                                regs.lo[d][i] = v;
                                true
                            }
                        }
                        (LaneType::F64, LaneType::I64) => {
                            let f = f64::from_bits(regs.lo[s][i]);
                            match goose_ir::types::rounded_integer(f, &goose_ir::DataType::Int64)
                                .ok()
                                .and_then(|v| i64::try_from(v).ok())
                            {
                                Some(n) => {
                                    regs.lo[d][i] = n as u64;
                                    true
                                }
                                None => {
                                    regs.lo[d][i] = 0;
                                    false
                                }
                            }
                        }
                        (LaneType::F64, LaneType::U64) => {
                            let f = f64::from_bits(regs.lo[s][i]);
                            match goose_ir::types::rounded_integer(f, &goose_ir::DataType::UInt64)
                                .ok()
                                .and_then(|v| u64::try_from(v).ok())
                            {
                                Some(n) => {
                                    regs.lo[d][i] = n;
                                    true
                                }
                                None => {
                                    regs.lo[d][i] = 0;
                                    false
                                }
                            }
                        }
                        _ => {
                            regs.lo[d][i] = regs.lo[s][i];
                            true
                        }
                    };
                    if !ok {
                        if try_cast {
                            vmask &= !(1u64 << i);
                        } else {
                            record_err(
                                &mut err_mask,
                                &mut err_kind,
                                i,
                                vmask,
                                KernelErrorKind::InvalidCast,
                            );
                        }
                    }
                }
                regs.valid[d] = vmask;
            }
            LaneInst::Widen64To128 {
                dst,
                src,
                signed,
                scale_pow10,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let vmask = regs.valid[s] & active_mask;
                regs.valid[d] = vmask;
                if scale_pow10 == 0 {
                    if signed {
                        for i in 0..tile_len {
                            let v = regs.lo[s][i] as i64;
                            regs.lo[d][i] = v as u64;
                            regs.hi[d][i] = v >> 63;
                        }
                    } else {
                        for i in 0..tile_len {
                            regs.lo[d][i] = regs.lo[s][i];
                            regs.hi[d][i] = 0;
                        }
                    }
                } else {
                    for i in 0..tile_len {
                        let base = if signed {
                            i128::from(regs.lo[s][i] as i64)
                        } else {
                            i128::from(regs.lo[s][i])
                        };
                        match rescale_i128(base, i16::from(scale_pow10)) {
                            Some(v) if v.unsigned_abs() < pow10_u128(38) => {
                                let w = Wide128::from_i128(v);
                                regs.lo[d][i] = w.lo;
                                regs.hi[d][i] = w.hi;
                            }
                            _ => {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                }
            }
            LaneInst::Narrow128To64 {
                dst,
                src,
                to,
                decimal_scale,
                try_cast,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let mut vmask = regs.valid[s] & active_mask;
                for i in 0..tile_len {
                    let v = Wide128 {
                        lo: regs.lo[s][i],
                        hi: regs.hi[s][i],
                    }
                    .to_i128();
                    let ok = match to {
                        LaneType::I64 => match i64::try_from(v) {
                            Ok(n) => {
                                regs.lo[d][i] = n as u64;
                                true
                            }
                            Err(_) => {
                                regs.lo[d][i] = 0;
                                false
                            }
                        },
                        LaneType::U64 => match u64::try_from(v) {
                            Ok(n) => {
                                regs.lo[d][i] = n;
                                true
                            }
                            Err(_) => {
                                regs.lo[d][i] = 0;
                                false
                            }
                        },
                        LaneType::F64 => {
                            regs.lo[d][i] = goose_ir::decimal::to_f64(v, decimal_scale).to_bits();
                            true
                        }
                        _ => {
                            regs.lo[d][i] = v as u64;
                            true
                        }
                    };
                    if !ok {
                        if try_cast {
                            vmask &= !(1u64 << i);
                        } else {
                            record_err(
                                &mut err_mask,
                                &mut err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
                regs.valid[d] = vmask;
            }
            LaneInst::PackKey64 {
                dst,
                parts,
                shifts,
                payload_masks,
                null_bits,
                is_float,
                count,
            } => {
                let d = dst.0 as usize;
                regs.valid[d] = if count == 1 && null_bits[0] == 0 {
                    regs.valid[parts[0].0 as usize] & active_mask
                } else {
                    active_mask
                };
                regs.lo[d][..tile_len].fill(0);
                for p in 0..(count as usize) {
                    let src_r = parts[p].0 as usize;
                    let sv = regs.valid[src_r];
                    let shift = shifts[p];
                    let pmask = payload_masks[p];
                    let nbit = null_bits[p];
                    let fmode = is_float[p];
                    let is_bool_reg = program.reg_types[src_r] == LaneType::Bool;
                    if is_bool_reg {
                        let bbits = regs.lo[src_r][0];
                        for (i, dst_slot) in regs.lo[d][..tile_len].iter_mut().enumerate() {
                            if ((sv >> i) & 1) != 0 {
                                let v = ((bbits >> i) & 1) | nbit;
                                *dst_slot |= v << shift;
                            }
                        }
                    } else if (sv & active_mask) == active_mask && fmode == 0 {
                        let src_lanes = regs.lo[src_r];
                        for (dst_slot, &src_val) in regs.lo[d][..tile_len]
                            .iter_mut()
                            .zip(&src_lanes[..tile_len])
                        {
                            let v = (src_val & pmask) | nbit;
                            *dst_slot |= v << shift;
                        }
                    } else {
                        let src_lanes = regs.lo[src_r];
                        for (i, (dst_slot, &src_val)) in regs.lo[d][..tile_len]
                            .iter_mut()
                            .zip(&src_lanes[..tile_len])
                            .enumerate()
                        {
                            if ((sv >> i) & 1) != 0 {
                                let raw = match fmode {
                                    1 => u64::from(canonical_f32_bits(
                                        f64::from_bits(src_val) as f32
                                    )),
                                    2 => canonical_f64_bits(f64::from_bits(src_val)),
                                    _ => src_val,
                                };
                                let v = (raw & pmask) | nbit;
                                *dst_slot |= v << shift;
                            }
                        }
                    }
                }
            }
            LaneInst::PackKey128 {
                dst,
                lo_reg,
                hi_reg,
            } => {
                let (d, l, h) = (dst.0 as usize, lo_reg.0 as usize, hi_reg.0 as usize);
                regs.valid[d] = active_mask;
                for i in 0..tile_len {
                    regs.lo[d][i] = regs.lo[l][i];
                    regs.hi[d][i] = regs.lo[h][i] as i64;
                }
            }
            LaneInst::HashMix64 {
                dst,
                src,
                src_is_128,
                seed,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                regs.valid[d] = active_mask;
                if src_is_128 {
                    for i in 0..tile_len {
                        let w = Wide128 {
                            lo: regs.lo[s][i],
                            hi: regs.hi[s][i],
                        };
                        regs.lo[d][i] = hash_mix128(w, seed);
                    }
                } else {
                    for i in 0..tile_len {
                        regs.lo[d][i] = hash_mix64(regs.lo[s][i], seed);
                    }
                }
            }
            #[cfg(feature = "test-utils")]
            LaneInst::StoreCol { out_idx, src, ty } => {
                let s = src.0 as usize;
                let out = &mut outs[out_idx as usize];
                let vmask = regs.valid[s] & active_mask;
                // SAFETY: Caller guarantees `out` buffers cover `base_idx..base_idx+tile_len`.
                unsafe {
                    store_col_tile(out, ty, base_idx, tile_len, &regs.lo[s], &regs.hi[s], vmask);
                }
            }
            LaneInst::EmitMask { src } => {
                let s = src.0 as usize;
                active_mask &= regs.valid[s] & regs.lo[s][0];
                if active_mask == 0 && mask_sp == 0 {
                    break;
                }
            }
            LaneInst::PushMask { src, mode } => {
                assert!(mask_sp < MAX_MASK_STACK, "LaneProgram mask stack overflow");
                mask_stack[mask_sp] = active_mask;
                mask_sp += 1;
                let s = src.0 as usize;
                let sv = regs.valid[s];
                let sb = regs.lo[s][0];
                active_mask &= match mode {
                    MaskPushMode::TrueOnly => sv & sb,
                    MaskPushMode::NotTrue => !(sv & sb),
                    MaskPushMode::NotFalse => !(sv & !sb),
                };
            }
            LaneInst::PopMask => {
                assert!(mask_sp > 0, "LaneProgram mask stack underflow");
                mask_sp -= 1;
                active_mask = mask_stack[mask_sp];
            }
        }
    }

    TileOutcome {
        active_mask,
        error_mask: err_mask,
        error_kind: err_kind,
    }
}

#[derive(Clone, Copy)]
struct FusedScaledAddSub {
    next_pc: usize,
    dst: super::Reg,
    lhs: (super::Reg, i8),
    op: goose_ir::BinaryOp,
    rhs: (super::Reg, i8),
    max_precision: u8,
    target_scale: i8,
}

fn inst_reads_reg(inst: &LaneInst, reg: super::Reg) -> bool {
    match inst {
        LaneInst::LoadCol { .. }
        | LaneInst::LoadStrPack64 { .. }
        | LaneInst::Const64 { .. }
        | LaneInst::Const128 { .. }
        | LaneInst::ConstNull { .. }
        | LaneInst::PopMask => false,
        LaneInst::Neg64 { src, .. }
        | LaneInst::Scale128 { src, .. }
        | LaneInst::Neg128 { src, .. }
        | LaneInst::BoolNot { src, .. }
        | LaneInst::IsNull { src, .. }
        | LaneInst::Cast64 { src, .. }
        | LaneInst::Widen64To128 { src, .. }
        | LaneInst::Narrow128To64 { src, .. }
        | LaneInst::HashMix64 { src, .. }
        | LaneInst::EmitMask { src }
        | LaneInst::PushMask { src, .. } => *src == reg,
        #[cfg(feature = "test-utils")]
        LaneInst::StoreCol { src, .. } => *src == reg,
        LaneInst::Add64 { lhs, rhs, .. }
        | LaneInst::Sub64 { lhs, rhs, .. }
        | LaneInst::Mul64 { lhs, rhs, .. }
        | LaneInst::Div64 { lhs, rhs, .. }
        | LaneInst::Rem64 { lhs, rhs, .. }
        | LaneInst::Add128 { lhs, rhs, .. }
        | LaneInst::Sub128 { lhs, rhs, .. }
        | LaneInst::Mul128 { lhs, rhs, .. }
        | LaneInst::Cmp64 { lhs, rhs, .. }
        | LaneInst::Cmp128 { lhs, rhs, .. }
        | LaneInst::BitAnd { lhs, rhs, .. }
        | LaneInst::BitOr { lhs, rhs, .. }
        | LaneInst::BitXor { lhs, rhs, .. }
        | LaneInst::BoolAnd { lhs, rhs, .. }
        | LaneInst::BoolOr { lhs, rhs, .. } => *lhs == reg || *rhs == reg,
        LaneInst::Select {
            cond,
            then_val,
            else_val,
            ..
        } => *cond == reg || *then_val == reg || *else_val == reg,
        LaneInst::PackKey64 { parts, count, .. } => {
            parts[..(*count as usize).min(4)].contains(&reg)
        }
        LaneInst::PackKey128 { lo_reg, hi_reg, .. } => *lo_reg == reg || *hi_reg == reg,
    }
}

fn match_add_sub_128(
    inst: &LaneInst,
) -> Option<(super::Reg, super::Reg, goose_ir::BinaryOp, super::Reg, u8)> {
    match *inst {
        LaneInst::Add128 {
            dst,
            lhs,
            rhs,
            max_precision,
        } => Some((dst, lhs, goose_ir::BinaryOp::Add, rhs, max_precision)),
        LaneInst::Sub128 {
            dst,
            lhs,
            rhs,
            max_precision,
        } => Some((dst, lhs, goose_ir::BinaryOp::Sub, rhs, max_precision)),
        _ => None,
    }
}

fn try_match_scaled_add_sub(insts: &[LaneInst], pc: usize) -> Option<FusedScaledAddSub> {
    let LaneInst::Scale128 {
        dst: d1,
        src: s1,
        from_scale: fs1,
        to_scale,
        max_precision: 38,
    } = insts[pc]
    else {
        return None;
    };
    if to_scale <= fs1 {
        return None;
    }
    if let Some((dst, lhs, op, rhs, max_precision)) = insts.get(pc + 1).and_then(match_add_sub_128)
        && !insts[pc + 2..].iter().any(|i| inst_reads_reg(i, d1))
    {
        if lhs == d1 && rhs != d1 {
            return Some(FusedScaledAddSub {
                next_pc: pc + 2,
                dst,
                lhs: (s1, fs1),
                op,
                rhs: (rhs, to_scale),
                max_precision,
                target_scale: to_scale,
            });
        }
        if rhs == d1 && lhs != d1 {
            return Some(FusedScaledAddSub {
                next_pc: pc + 2,
                dst,
                lhs: (lhs, to_scale),
                op,
                rhs: (s1, fs1),
                max_precision,
                target_scale: to_scale,
            });
        }
    }
    if let Some(&LaneInst::Scale128 {
        dst: d2,
        src: s2,
        from_scale: fs2,
        to_scale: ts2,
        max_precision: 38,
    }) = insts.get(pc + 1)
        && ts2 == to_scale
        && d1 != d2
        && let Some((dst, lhs, op, rhs, max_precision)) =
            insts.get(pc + 2).and_then(match_add_sub_128)
        && !insts[pc + 3..]
            .iter()
            .any(|i| inst_reads_reg(i, d1) || inst_reads_reg(i, d2))
    {
        if lhs == d1 && rhs == d2 {
            return Some(FusedScaledAddSub {
                next_pc: pc + 3,
                dst,
                lhs: (s1, fs1),
                op,
                rhs: (s2, fs2),
                max_precision,
                target_scale: to_scale,
            });
        }
        if lhs == d2 && rhs == d1 {
            return Some(FusedScaledAddSub {
                next_pc: pc + 3,
                dst,
                lhs: (s2, fs2),
                op,
                rhs: (s1, fs1),
                max_precision,
                target_scale: to_scale,
            });
        }
    }
    None
}

fn eval_scaled_add_sub(
    fused: FusedScaledAddSub,
    regs: &mut TileRegisterFile,
    tile_len: usize,
    active_mask: u64,
    err_mask: &mut u64,
    err_kind: &mut KernelErrorKind,
) {
    let (d, l, r) = (
        fused.dst.0 as usize,
        fused.lhs.0.0 as usize,
        fused.rhs.0.0 as usize,
    );
    let (sx, sy, s) = (fused.lhs.1, fused.rhs.1, fused.target_scale);
    let vmask = regs.valid[l] & regs.valid[r] & active_mask;
    regs.valid[d] = vmask;
    let p = if fused.max_precision > 0 {
        fused.max_precision
    } else {
        38
    };
    let limit = if fused.max_precision > 0 {
        pow10_u128(fused.max_precision)
    } else {
        0
    };
    let l_shift = i16::from(s) - i16::from(sx);
    let r_shift = i16::from(s) - i16::from(sy);
    for i in 0..tile_len {
        if (vmask & (1u64 << i)) == 0 {
            regs.lo[d][i] = 0;
            regs.hi[d][i] = 0;
            continue;
        }
        let x = Wide128 {
            lo: regs.lo[l][i],
            hi: regs.hi[l][i],
        }
        .to_i128();
        let y = Wide128 {
            lo: regs.lo[r][i],
            hi: regs.hi[r][i],
        }
        .to_i128();
        let fast = rescale_i128(x, l_shift)
            .zip(rescale_i128(y, r_shift))
            .and_then(|(xs, ys)| {
                if fused.op == goose_ir::BinaryOp::Add {
                    xs.checked_add(ys)
                } else {
                    xs.checked_sub(ys)
                }
            });
        let res = match fast {
            Some(v) => (limit == 0 || v.unsigned_abs() < limit).then_some(v),
            None => goose_ir::decimal::fixed_arithmetic((x, sx), fused.op, (y, sy), p, s)
                .ok()
                .filter(|v| limit == 0 || v.unsigned_abs() < limit),
        };
        match res {
            Some(v) => {
                let w = Wide128::from_i128(v);
                regs.lo[d][i] = w.lo;
                regs.hi[d][i] = w.hi;
            }
            None => {
                regs.lo[d][i] = 0;
                regs.hi[d][i] = 0;
                record_err(
                    err_mask,
                    err_kind,
                    i,
                    vmask,
                    KernelErrorKind::DecimalOverflow,
                );
            }
        }
    }
}

#[inline(always)]
fn rescale_i128(value: i128, shift: i16) -> Option<i128> {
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

/// Runs a `LaneProgram` across an entire batch, writing `StoreCol` outputs and
/// returning the total count of surviving rows (via `EmitMask`), recording any
/// lane errors into `err_bits`.
///
/// # Safety
/// All column pointers in `cols`, `outs`, `sel`, and `err_bits` must be valid for `n` rows.
#[cfg(feature = "test-utils")]
pub unsafe fn run_program_batch(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    sel: Option<&[u32]>,
    n: u32,
    err_bits: *mut u64,
    regs: &mut TileRegisterFile,
) -> (u32, KernelErrorKind) {
    regs.ensure_regs(program.num_regs());
    let total = n as usize;
    let mut surviving = 0u32;
    let mut first_err = KernelErrorKind::None;
    let mut base = 0usize;
    let mut word_idx = 0usize;
    while base < total {
        let tile_len = (total - base).min(TILE_LANES);
        // SAFETY: Caller guarantees `cols`, `outs`, `sel` cover `base..base+tile_len`.
        let out = unsafe { eval_tile(program, cols, outs, sel, base, tile_len, regs) };
        surviving += out.active_mask.count_ones();
        if out.error_mask != 0 {
            if !err_bits.is_null() {
                // SAFETY: Caller guarantees `err_bits` has `ceil(n / 64)` words.
                unsafe {
                    *err_bits.add(word_idx) |= out.error_mask;
                }
            }
            if first_err == KernelErrorKind::None {
                first_err = out.error_kind;
            }
        }
        base += tile_len;
        word_idx += 1;
    }
    (surviving, first_err)
}
