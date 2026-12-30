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

//! 64-lane SIMD-vectorizable integer `Add`, `Sub`, and `Mul` kernels with deferred overflow traps.

use goose_vector::bitmap::Bitmap;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;

pub(crate) trait ArithInt: Copy + Default + Send + Sync + 'static {
    const ZERO: Self;
    const SIGN_BIT: Self;
    fn bit_or(self, other: Self) -> Self;
    fn has_sign_bit(self) -> bool;
    fn wrapping_add_sub<const IS_ADD: bool>(self, rhs: Self) -> Self;
    fn overflow_mask<const IS_ADD: bool>(self, rhs: Self, sum: Self) -> Self;
    fn overflowing_add_sub<const IS_ADD: bool>(self, rhs: Self) -> (Self, bool);
    fn overflowing_mul_val(self, rhs: Self) -> (Self, bool);
}

macro_rules! impl_arith_int {
    ($($ty:ty => $signed:expr),+ $(,)?) => {
        $(
            impl ArithInt for $ty {
                const ZERO: Self = 0;
                const SIGN_BIT: Self = if $signed {
                    Self::MIN
                } else {
                    (1 as Self) << (Self::BITS - 1)
                };

                #[inline(always)]
                fn bit_or(self, other: Self) -> Self {
                    self | other
                }

                #[inline(always)]
                fn has_sign_bit(self) -> bool {
                    (self & Self::SIGN_BIT) != 0
                }

                #[inline(always)]
                fn wrapping_add_sub<const IS_ADD: bool>(self, rhs: Self) -> Self {
                    if IS_ADD {
                        self.wrapping_add(rhs)
                    } else {
                        self.wrapping_sub(rhs)
                    }
                }

                #[inline(always)]
                fn overflow_mask<const IS_ADD: bool>(self, rhs: Self, sum: Self) -> Self {
                    if $signed {
                        if IS_ADD {
                            (sum ^ self) & (sum ^ rhs)
                        } else {
                            (self ^ rhs) & (self ^ sum)
                        }
                    } else if IS_ADD {
                        (self & rhs) | ((self | rhs) & !sum)
                    } else {
                        (!self & rhs) | ((!self | rhs) & sum)
                    }
                }

                #[inline(always)]
                fn overflowing_add_sub<const IS_ADD: bool>(self, rhs: Self) -> (Self, bool) {
                    if IS_ADD {
                        self.overflowing_add(rhs)
                    } else {
                        self.overflowing_sub(rhs)
                    }
                }

                #[inline(always)]
                fn overflowing_mul_val(self, rhs: Self) -> (Self, bool) {
                    self.overflowing_mul(rhs)
                }
            }
        )+
    };
}

impl_arith_int!(
    i8 => true,
    i16 => true,
    i32 => true,
    i64 => true,
    u8 => false,
    u16 => false,
    u32 => false,
    u64 => false,
);

trait PairChunk<T: Copy>: Copy {
    fn pair(self, i: usize) -> (T, T);
}

impl<T: Copy> PairChunk<T> for (&[T; 64], &[T; 64]) {
    #[inline(always)]
    fn pair(self, i: usize) -> (T, T) {
        (self.0[i], self.1[i])
    }
}

impl<T: Copy> PairChunk<T> for (&[T; 64], T) {
    #[inline(always)]
    fn pair(self, i: usize) -> (T, T) {
        (self.0[i], self.1)
    }
}

impl<T: Copy> PairChunk<T> for (T, &[T; 64]) {
    #[inline(always)]
    fn pair(self, i: usize) -> (T, T) {
        (self.0, self.1[i])
    }
}

// 64-lane SIMD-vectorizable two's-complement bitmask overflow accumulation for integer
// Add/Sub (avoids scalar `overflowing_add`/`overflowing_sub` `seto` lowering so LLVM
// emits full-width vector `vpadd*`/`vpsub*`). Nullable tiles run the identical branchless
// hot loop and only inspect `valid` in the cold path when any lane overflowed.
#[inline(always)]
fn simd_add_sub_chunk<T: ArithInt, const IS_ADD: bool>(
    src: impl PairChunk<T>,
    dd: &mut [T; 64],
    nulls: Option<&Bitmap>,
    chunk: usize,
) -> exn::Result<(), VectorError> {
    let mut ov_acc = T::ZERO;
    for (i, dst) in dd.iter_mut().enumerate() {
        let (lhs_v, rhs_v) = src.pair(i);
        let s = lhs_v.wrapping_add_sub::<IS_ADD>(rhs_v);
        *dst = s;
        ov_acc = ov_acc.bit_or(lhs_v.overflow_mask::<IS_ADD>(rhs_v, s));
    }
    if ov_acc.has_sign_bit() {
        if let Some(valid) = nulls {
            let word = valid.get_word(chunk);
            for lane in 0..64 {
                if ((word >> lane) & 1) != 0 {
                    let (lhs_v, rhs_v) = src.pair(lane);
                    if lhs_v.overflowing_add_sub::<IS_ADD>(rhs_v).1 {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                }
            }
        } else {
            exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
        }
    }
    Ok(())
}

#[inline(always)]
fn checked_add_sub_rem<T: ArithInt, const IS_ADD: bool>(
    pairs: impl Iterator<Item = (T, T)>,
    d_rem: &mut [T],
    base: usize,
    nulls: Option<&Bitmap>,
) -> exn::Result<(), VectorError> {
    if let Some(valid) = nulls {
        for (offset, ((a, b), d)) in pairs.zip(d_rem.iter_mut()).enumerate() {
            if valid.is_set(base + offset) {
                let (v, ov) = a.overflowing_add_sub::<IS_ADD>(b);
                if ov {
                    exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                }
                *d = v;
            }
        }
    } else {
        for ((a, b), d) in pairs.zip(d_rem.iter_mut()) {
            let (v, ov) = a.overflowing_add_sub::<IS_ADD>(b);
            if ov {
                exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
            }
            *d = v;
        }
    }
    Ok(())
}

pub(crate) fn simd_int_add_sub_ss<T: ArithInt, const IS_ADD: bool>(
    a_s: &[T],
    b_s: &[T],
    nulls: Option<&Bitmap>,
    out: &mut MutableBuffer<T>,
) -> exn::Result<(), VectorError> {
    out.resize(a_s.len(), T::ZERO);
    let dst = out.as_mut_slice();
    let (a_chunks, a_rem) = a_s.as_chunks::<64>();
    let (b_chunks, b_rem) = b_s.as_chunks::<64>();
    let (d_chunks, d_rem) = dst.as_chunks_mut::<64>();
    let full = a_chunks.len();
    for (chunk, ((aa, bb), dd)) in a_chunks.iter().zip(b_chunks).zip(d_chunks).enumerate() {
        simd_add_sub_chunk::<T, IS_ADD>((aa, bb), dd, nulls, chunk)?;
    }
    checked_add_sub_rem::<T, IS_ADD>(
        a_rem.iter().copied().zip(b_rem.iter().copied()),
        d_rem,
        full * 64,
        nulls,
    )
}

pub(crate) fn simd_int_add_sub_sc<T: ArithInt, const IS_ADD: bool, const CONST_LEFT: bool>(
    a_s: &[T],
    c_val: T,
    nulls: Option<&Bitmap>,
    out: &mut MutableBuffer<T>,
) -> exn::Result<(), VectorError> {
    out.resize(a_s.len(), T::ZERO);
    let dst = out.as_mut_slice();
    let (a_chunks, a_rem) = a_s.as_chunks::<64>();
    let (d_chunks, d_rem) = dst.as_chunks_mut::<64>();
    let full = a_chunks.len();
    for (chunk, (aa, dd)) in a_chunks.iter().zip(d_chunks).enumerate() {
        if CONST_LEFT {
            simd_add_sub_chunk::<T, IS_ADD>((c_val, aa), dd, nulls, chunk)?;
        } else {
            simd_add_sub_chunk::<T, IS_ADD>((aa, c_val), dd, nulls, chunk)?;
        }
    }
    checked_add_sub_rem::<T, IS_ADD>(
        a_rem
            .iter()
            .copied()
            .map(|a| if CONST_LEFT { (c_val, a) } else { (a, c_val) }),
        d_rem,
        full * 64,
        nulls,
    )
}

// 64-lane branchless overflow-flag accumulation for integer Mul.
#[inline(always)]
fn branchless_mul_chunk<T: ArithInt>(
    src: impl PairChunk<T>,
    dd: &mut [T; 64],
    nulls: Option<&Bitmap>,
    chunk: usize,
) -> exn::Result<(), VectorError> {
    if let Some(valid) = nulls {
        let word = valid.get_word(chunk);
        let mut ov_bits = 0u64;
        for (i, dst) in dd.iter_mut().enumerate() {
            let (a, b) = src.pair(i);
            let (v, ov) = a.overflowing_mul_val(b);
            *dst = v;
            ov_bits |= u64::from(ov) << i;
        }
        if (ov_bits & word) != 0 {
            exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
        }
    } else {
        let mut any_ov = 0u8;
        for (i, dst) in dd.iter_mut().enumerate() {
            let (a, b) = src.pair(i);
            let (v, ov) = a.overflowing_mul_val(b);
            *dst = v;
            any_ov |= u8::from(ov);
        }
        if any_ov != 0 {
            exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
        }
    }
    Ok(())
}

#[inline(always)]
fn checked_mul_rem<T: ArithInt>(
    pairs: impl Iterator<Item = (T, T)>,
    d_rem: &mut [T],
    base: usize,
    nulls: Option<&Bitmap>,
) -> exn::Result<(), VectorError> {
    if let Some(valid) = nulls {
        for (offset, ((a, b), d)) in pairs.zip(d_rem.iter_mut()).enumerate() {
            if valid.is_set(base + offset) {
                let (v, ov) = a.overflowing_mul_val(b);
                if ov {
                    exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                }
                *d = v;
            }
        }
    } else {
        for ((a, b), d) in pairs.zip(d_rem.iter_mut()) {
            let (v, ov) = a.overflowing_mul_val(b);
            if ov {
                exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
            }
            *d = v;
        }
    }
    Ok(())
}

pub(crate) fn branchless_int_mul_ss<T: ArithInt>(
    a_s: &[T],
    b_s: &[T],
    nulls: Option<&Bitmap>,
    out: &mut MutableBuffer<T>,
) -> exn::Result<(), VectorError> {
    out.resize(a_s.len(), T::ZERO);
    let dst = out.as_mut_slice();
    let (a_chunks, a_rem) = a_s.as_chunks::<64>();
    let (b_chunks, b_rem) = b_s.as_chunks::<64>();
    let (d_chunks, d_rem) = dst.as_chunks_mut::<64>();
    let full = a_chunks.len();
    for (chunk, ((aa, bb), dd)) in a_chunks.iter().zip(b_chunks).zip(d_chunks).enumerate() {
        branchless_mul_chunk((aa, bb), dd, nulls, chunk)?;
    }
    checked_mul_rem(
        a_rem.iter().copied().zip(b_rem.iter().copied()),
        d_rem,
        full * 64,
        nulls,
    )
}

pub(crate) fn branchless_int_mul_sc<T: ArithInt, const CONST_LEFT: bool>(
    a_s: &[T],
    c_val: T,
    nulls: Option<&Bitmap>,
    out: &mut MutableBuffer<T>,
) -> exn::Result<(), VectorError> {
    out.resize(a_s.len(), T::ZERO);
    let dst = out.as_mut_slice();
    let (a_chunks, a_rem) = a_s.as_chunks::<64>();
    let (d_chunks, d_rem) = dst.as_chunks_mut::<64>();
    let full = a_chunks.len();
    for (chunk, (aa, dd)) in a_chunks.iter().zip(d_chunks).enumerate() {
        if CONST_LEFT {
            branchless_mul_chunk((c_val, aa), dd, nulls, chunk)?;
        } else {
            branchless_mul_chunk((aa, c_val), dd, nulls, chunk)?;
        }
    }
    checked_mul_rem(
        a_rem
            .iter()
            .copied()
            .map(|a| if CONST_LEFT { (c_val, a) } else { (a, c_val) }),
        d_rem,
        full * 64,
        nulls,
    )
}
