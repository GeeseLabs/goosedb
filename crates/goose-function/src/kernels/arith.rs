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

//! Vectorized binary and unary arithmetic kernels with active-lane masking.

use std::borrow::Cow;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::SelectivityVector;
use goose_vector::bitmap::Bitmap;
use goose_vector::bitmap::combine_nulls;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::vector::DictionaryVector;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;

use crate::error::FunctionError;
use crate::kernels::cast::cast_vector;
use crate::kernels::cast::eval_cast;
use crate::kernels::cmp::eval_comparison;
use crate::kernels::cmp::eval_logical;
use crate::kernels::decimal_arith::Coefficients;
use crate::kernels::decimal_arith::eval_decimal_binary;
use crate::kernels::decimal_arith::eval_fixed_decimal;

/// Canonicalizes any IEEE-754 `f32` `NaN` sign bit or payload (e.g. `-NaN`) to the single
/// canonical quiet `NaN` (`f32::NAN`), while preserving `-0.0` vs `+0.0` and all finite or
/// infinite values bit-for-bit.
///
/// IEEE-754 leaves the sign bit and payload of `NaN` results unspecified across scalar vs SIMD
/// codegen and commutative operand orderings (e.g. `(-NaN) * NaN` under `-O3`, or `inf / inf`
/// producing `-NaN` on x86_64). Shared by `goose-function` kernels and `goose-exec` `lane_ir` so
/// `ConstEval`, `ConstantFolding`, and vectorized execution agree bit-for-bit.
#[inline(always)]
pub fn canonicalize_f32_nan(value: f32) -> f32 {
    if value.is_nan() { f32::NAN } else { value }
}

/// Canonicalizes any IEEE-754 `f64` `NaN` sign bit or payload (e.g. `-NaN`) to the single
/// canonical quiet `NaN` (`f64::NAN`), while preserving `-0.0` vs `+0.0` and all finite or
/// infinite values bit-for-bit.
#[inline(always)]
pub fn canonicalize_f64_nan(value: f64) -> f64 {
    if value.is_nan() { f64::NAN } else { value }
}

pub(crate) trait FloatCanonical: Copy {
    fn canonicalize_nan(self) -> Self;
}

impl FloatCanonical for f32 {
    #[inline(always)]
    fn canonicalize_nan(self) -> Self {
        canonicalize_f32_nan(self)
    }
}

impl FloatCanonical for f64 {
    #[inline(always)]
    fn canonicalize_nan(self) -> Self {
        canonicalize_f64_nan(self)
    }
}

pub(super) fn flatten_dictionary(input: &Vector) -> exn::Result<Cow<'_, Vector>, VectorError> {
    if matches!(input, Vector::Dictionary(_)) {
        Ok(Cow::Owned(Vector::Flat(input.try_to_flat()?)))
    } else {
        Ok(Cow::Borrowed(input))
    }
}

/// Evaluate a dictionary-encoded binary arithmetic operation directly on the smaller
/// dictionary values array and reuse the existing codes:
/// - `Dictionary op Constant` / `Constant op Dictionary`
/// - `Dictionary op Dictionary` sharing the identical code array (`indices.as_ptr()` and identical
///   dictionary entry count, e.g. `(d + 1) * (d - 2)`).
///
/// An entry may be unreferenced. If any entry fails (for example a zero divisor or an
/// overflow), returns `None` so the caller evaluates only the referenced rows and reports
/// exactly the errors that those rows produce.
pub fn eval_dictionary_broadcast(lhs: &Vector, op: BinaryOp, rhs: &Vector) -> Option<Vector> {
    if !op.is_arithmetic() && !op.is_bitwise() {
        return None;
    }
    if let (Vector::Dictionary(ld), Vector::Dictionary(rd)) = (lhs, rhs) {
        let entries = ld.values.len();
        if entries == 0
            || entries != rd.values.len()
            || entries >= ld.indices.len()
            || ld.indices.as_slice().as_ptr() != rd.indices.as_slice().as_ptr()
        {
            return None;
        }
        let values = eval_binary(&ld.values.to_vector(), op, &rd.values.to_vector()).ok()?;
        let Vector::Flat(flat) = values else {
            return None;
        };
        if flat.len() != entries {
            return None;
        }
        return Some(Vector::Dictionary(DictionaryVector {
            indices: ld.indices.clone(),
            values: Arc::new(flat),
            nulls: combine_nulls(ld.nulls.as_ref(), rd.nulls.as_ref()),
        }));
    }
    let (dict, constant, constant_left) = match (lhs, rhs) {
        (Vector::Dictionary(d), Vector::Constant(c)) => (d, c, false),
        (Vector::Constant(c), Vector::Dictionary(d)) => (d, c, true),
        _ => return None,
    };
    let entries = dict.values.as_ref();
    if constant.value().is_null() || entries.is_empty() || entries.len() >= dict.indices.len() {
        return None;
    }
    let entries_vec = entries.to_vector();
    let broadcast = Vector::Constant(constant.with_len(entries.len()));
    let values = if constant_left {
        eval_binary(&broadcast, op, &entries_vec)
    } else {
        eval_binary(&entries_vec, op, &broadcast)
    }
    .ok()?;
    // Each entry is computed independently, so its result equals the result of any
    // row that references it. A NULL result entry remains NULL through the codes.
    let Vector::Flat(flat) = values else {
        return None;
    };
    if flat.len() != entries.len() {
        return None;
    }
    Some(Vector::Dictionary(DictionaryVector {
        indices: dict.indices.clone(),
        values: Arc::new(flat),
        nulls: dict.nulls.clone(),
    }))
}

/// Checked integer arithmetic/bitwise operator shared by dense, scalar, and sparse kernels.
macro_rules! checked_integer_op {
    ($op:expr, $a:expr, $b:expr) => {{
        let a = $a;
        let b = $b;
        let value = match $op {
            BinaryOp::Add => a.checked_add(b),
            BinaryOp::Sub => a.checked_sub(b),
            BinaryOp::Mul => a.checked_mul(b),
            BinaryOp::IntDiv | BinaryOp::Mod if b == 0 => {
                exn::bail!(VectorError::division_by_zero(if $op == BinaryOp::IntDiv {
                    "Division by zero"
                } else {
                    "Modulo by zero"
                }));
            }
            BinaryOp::IntDiv => a.checked_div(b),
            // The divisor has been checked. MIN % -1 has the representable remainder zero.
            BinaryOp::Mod => Some(a.wrapping_rem(b)),
            BinaryOp::BitAnd => Some(a & b),
            BinaryOp::BitOr => Some(a | b),
            BinaryOp::BitXor => Some(a ^ b),
            BinaryOp::ShiftLeft => u32::try_from(b)
                .ok()
                .and_then(|n| a.checked_shl(n).filter(|&res| (res >> n) == a)),
            BinaryOp::ShiftRight => u32::try_from(b).ok().and_then(|n| a.checked_shr(n)),
            _ => unreachable!(),
        };
        value.ok_or_else(|| {
            VectorError::overflow(match $op {
                BinaryOp::IntDiv => "Integer division overflow",
                _ => "Integer arithmetic overflow",
            })
        })?
    }};
}

trait ArithInt: Copy + Default + Send + Sync + 'static {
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

fn simd_int_add_sub_ss<T: ArithInt, const IS_ADD: bool>(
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

fn simd_int_add_sub_sc<T: ArithInt, const IS_ADD: bool, const CONST_LEFT: bool>(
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

fn branchless_int_mul_ss<T: ArithInt>(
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

fn branchless_int_mul_sc<T: ArithInt, const CONST_LEFT: bool>(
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

/// Integer inputs use true division with a checked divisor. Preserve the input
/// types until this point so an explicit float divisor retains IEEE semantics.
fn integer_true_division(lhs: &Vector, rhs: &Vector) -> exn::Result<Vector, VectorError> {
    let quotient = |a: i128, b: i128| {
        if b == 0 {
            Err(VectorError::division_by_zero("Division by zero"))
        } else {
            Ok(a as f64 / b as f64)
        }
    };
    let len = lhs.len();
    if len == 0 {
        return Ok(Vector::new_null(DataType::Float64, 0));
    }
    if let (Vector::Constant(a), Vector::Constant(b)) = (lhs, rhs) {
        let value = match (a.value().as_integer(), b.value().as_integer()) {
            (Some(x), Some(y)) => ScalarValue::Float64(quotient(x, y)?),
            _ => ScalarValue::Null(DataType::Float64),
        };
        return Ok(Vector::new_constant(value, len));
    }
    let lhs = flatten_dictionary(lhs)?;
    let rhs = flatten_dictionary(rhs)?;
    let nulls = combine_nulls(lhs.null_bitmap().as_ref(), rhs.null_bitmap().as_ref());
    if nulls.as_ref().is_some_and(|valid| !valid.any_set()) {
        return Ok(Vector::new_null(DataType::Float64, len));
    }
    let (a, _) = Coefficients::from_vector(&lhs).expect("integer dividend");
    let (b, _) = Coefficients::from_vector(&rhs).expect("integer divisor");
    let mut values = MutableBuffer::zeroed(len);
    for (i, value) in values.iter_mut().enumerate() {
        if nulls.as_ref().is_none_or(|valid| valid.is_set(i)) {
            *value = quotient(a.get(i), b.get(i))?;
        }
    }
    Ok(Vector::Flat(FlatVector::Float64 {
        values: values.freeze(),
        nulls,
    }))
}

pub fn eval_binary(lhs: &Vector, op: BinaryOp, rhs: &Vector) -> exn::Result<Vector, VectorError> {
    assert_eq!(lhs.len(), rhs.len());
    let len = lhs.len();

    if op.is_logical() {
        return eval_logical(lhs, op, rhs);
    }
    if op.is_comparison() {
        return eval_comparison(lhs, op, rhs);
    }
    if let Some(out) = eval_dictionary_broadcast(lhs, op, rhs) {
        return Ok(out);
    }

    let lt = lhs.data_type();
    let rt = rhs.data_type();
    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv) {
        let result = goose_ir::decimal::arithmetic_type(&lt, op, &rt).ok_or_else(|| {
            VectorError::type_mismatch(format!("Cannot apply {op} to {lt} and {rt}"))
        })?;
        if lt == DataType::Null || rt == DataType::Null {
            return Ok(Vector::new_null(result, len));
        }
        if op == BinaryOp::Div && lt.is_integer() && rt.is_integer() {
            return integer_true_division(lhs, rhs);
        }
    }
    let common = DataType::super_type(&lt, &rt);
    if op.is_bitwise()
        && !common
            .as_ref()
            .is_some_and(|dt| dt.is_integer() || *dt == DataType::Null)
    {
        exn::bail!(VectorError::type_mismatch(
            "Bitwise operations require integer operands"
        ));
    }
    if matches!(lt, DataType::Decimal(..))
        || matches!(rt, DataType::Decimal(..))
        || matches!(common, Some(DataType::Decimal(..)))
    {
        return eval_decimal_binary(lhs, op, rhs);
    }
    let target_dt = common.ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot apply {op} to {:?} and {:?}",
            lhs.data_type(),
            rhs.data_type()
        ))
    })?;
    if len == 0 {
        return Ok(Vector::new_null(target_dt, 0));
    }
    if let (Vector::Constant(lc), Vector::Constant(rc)) = (lhs, rhs) {
        let val = eval_scalar_arith(lc.value(), op, rc.value())?;
        return Ok(Vector::new_constant(val, len));
    }
    let lhs_cast = if lhs.data_type() == target_dt {
        lhs
    } else {
        &cast_vector(lhs, &target_dt)?
    };
    let rhs_cast = if rhs.data_type() == target_dt {
        rhs
    } else {
        &cast_vector(rhs, &target_dt)?
    };

    macro_rules! flat_prim_pair {
        ($variant:ident, $vector:expr) => {{
            let FlatVector::$variant { values, nulls } = $vector.to_flat() else {
                unreachable!()
            };
            (values, nulls)
        }};
    }

    macro_rules! integer_arith_lanes {
        ($kind:ident, $ty:ty) => {{
            let mut out = MutableBuffer::<$ty>::with_capacity(len);
            let nulls = match (lhs_cast, rhs_cast) {
                (Vector::Constant(c), _) => {
                    let ScalarValue::$kind(left) = *c.value() else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    let (right, nulls) = flat_prim_pair!($kind, rhs_cast);
                    let r_slice = right.as_slice();
                    match op {
                        BinaryOp::Add => {
                            simd_int_add_sub_sc::<$ty, true, true>(
                                r_slice,
                                left,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::Sub => {
                            simd_int_add_sub_sc::<$ty, false, true>(
                                r_slice,
                                left,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::Mul => {
                            branchless_int_mul_sc::<$ty, true>(
                                r_slice,
                                left,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::BitAnd => out.extend_exact(r_slice.iter().map(|&r| left & r)),
                        BinaryOp::BitOr => out.extend_exact(r_slice.iter().map(|&r| left | r)),
                        BinaryOp::BitXor => out.extend_exact(r_slice.iter().map(|&r| left ^ r)),
                        _ => {
                            for (i, &r) in r_slice.iter().enumerate() {
                                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                    checked_integer_op!(op, left, r)
                                } else {
                                    0
                                });
                            }
                        }
                    }
                    nulls
                }
                (_, Vector::Constant(c)) => {
                    let ScalarValue::$kind(right) = *c.value() else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    let (left, nulls) = flat_prim_pair!($kind, lhs_cast);
                    let l_slice = left.as_slice();
                    match op {
                        BinaryOp::Add => {
                            simd_int_add_sub_sc::<$ty, true, false>(
                                l_slice,
                                right,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::Sub => {
                            simd_int_add_sub_sc::<$ty, false, false>(
                                l_slice,
                                right,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::Mul => {
                            branchless_int_mul_sc::<$ty, false>(
                                l_slice,
                                right,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::BitAnd => out.extend_exact(l_slice.iter().map(|&l| l & right)),
                        BinaryOp::BitOr => out.extend_exact(l_slice.iter().map(|&l| l | right)),
                        BinaryOp::BitXor => out.extend_exact(l_slice.iter().map(|&l| l ^ right)),
                        _ => {
                            for (i, &l) in l_slice.iter().enumerate() {
                                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                    checked_integer_op!(op, l, right)
                                } else {
                                    0
                                });
                            }
                        }
                    }
                    nulls
                }
                _ => {
                    let (left, left_nulls) = flat_prim_pair!($kind, lhs_cast);
                    let (right, right_nulls) = flat_prim_pair!($kind, rhs_cast);
                    let nulls = combine_nulls(left_nulls.as_ref(), right_nulls.as_ref());
                    let l_slice = left.as_slice();
                    let r_slice = right.as_slice();
                    match op {
                        BinaryOp::Add => {
                            simd_int_add_sub_ss::<$ty, true>(
                                l_slice,
                                r_slice,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::Sub => {
                            simd_int_add_sub_ss::<$ty, false>(
                                l_slice,
                                r_slice,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::Mul => {
                            branchless_int_mul_ss::<$ty>(
                                l_slice,
                                r_slice,
                                nulls.as_ref(),
                                &mut out,
                            )?;
                        }
                        BinaryOp::BitAnd => {
                            out.extend_exact(l_slice.iter().zip(r_slice).map(|(&l, &r)| l & r))
                        }
                        BinaryOp::BitOr => {
                            out.extend_exact(l_slice.iter().zip(r_slice).map(|(&l, &r)| l | r))
                        }
                        BinaryOp::BitXor => {
                            out.extend_exact(l_slice.iter().zip(r_slice).map(|(&l, &r)| l ^ r))
                        }
                        _ => {
                            for (i, (&l, &r)) in l_slice.iter().zip(r_slice).enumerate() {
                                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                    checked_integer_op!(op, l, r)
                                } else {
                                    0
                                });
                            }
                        }
                    }
                    nulls
                }
            };
            Vector::Flat(FlatVector::$kind {
                values: out.freeze(),
                nulls,
            })
        }};
    }

    // Dispatch broadcasts once for floating-point kernels.
    macro_rules! arithmetic_lanes {
        ($kind:ident, $ty:ty, $kernel:ident) => {{
            let mut out = MutableBuffer::<$ty>::with_capacity(len);
            let nulls = match (lhs_cast, rhs_cast) {
                (Vector::Constant(c), _) => {
                    let ScalarValue::$kind(left) = *c.value() else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    let (right, nulls) = flat_prim_pair!($kind, rhs_cast);
                    $kernel!(
                        std::iter::repeat_n(left, len).zip(right.as_slice().iter().copied()),
                        nulls.as_ref(),
                        out
                    );
                    nulls
                }
                (_, Vector::Constant(c)) => {
                    let ScalarValue::$kind(right) = *c.value() else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    let (left, nulls) = flat_prim_pair!($kind, lhs_cast);
                    $kernel!(
                        left.as_slice()
                            .iter()
                            .copied()
                            .zip(std::iter::repeat_n(right, len)),
                        nulls.as_ref(),
                        out
                    );
                    nulls
                }
                _ => {
                    let (left, left_nulls) = flat_prim_pair!($kind, lhs_cast);
                    let (right, right_nulls) = flat_prim_pair!($kind, rhs_cast);
                    let nulls = combine_nulls(left_nulls.as_ref(), right_nulls.as_ref());
                    $kernel!(
                        left.as_slice()
                            .iter()
                            .copied()
                            .zip(right.as_slice().iter().copied()),
                        nulls.as_ref(),
                        out
                    );
                    nulls
                }
            };
            Vector::Flat(FlatVector::$kind {
                values: out.freeze(),
                nulls,
            })
        }};
    }

    macro_rules! float_lanes {
        ($pairs:expr, $nulls:expr, $out:expr) => {{
            match op {
                BinaryOp::Add => $out.extend_exact($pairs.map(|(a, b)| (a + b).canonicalize_nan())),
                BinaryOp::Sub => $out.extend_exact($pairs.map(|(a, b)| (a - b).canonicalize_nan())),
                BinaryOp::Mul => $out.extend_exact($pairs.map(|(a, b)| (a * b).canonicalize_nan())),
                BinaryOp::Div => $out.extend_exact($pairs.map(|(a, b)| (a / b).canonicalize_nan())),
                BinaryOp::Mod => {
                    for (i, (a, b)) in $pairs.enumerate() {
                        $out.push(if $nulls.is_some_and(|valid| !valid.is_set(i)) {
                            0.0
                        } else {
                            (a % b).canonicalize_nan()
                        });
                    }
                }
                _ => unreachable!(),
            }
        }};
    }

    let out = match target_dt {
        DataType::Int8 => integer_arith_lanes!(Int8, i8),
        DataType::Int16 => integer_arith_lanes!(Int16, i16),
        DataType::Int32 => integer_arith_lanes!(Int32, i32),
        DataType::Int64 => integer_arith_lanes!(Int64, i64),
        DataType::UInt8 => integer_arith_lanes!(UInt8, u8),
        DataType::UInt16 => integer_arith_lanes!(UInt16, u16),
        DataType::UInt32 => integer_arith_lanes!(UInt32, u32),
        DataType::UInt64 => integer_arith_lanes!(UInt64, u64),
        DataType::Float32 => arithmetic_lanes!(Float32, f32, float_lanes),
        DataType::Float64 => arithmetic_lanes!(Float64, f64, float_lanes),
        DataType::Null => Vector::new_null(DataType::Null, len),
        other => exn::bail!(VectorError::type_mismatch(format!(
            "Arithmetic not supported on {other:?}"
        ))),
    };
    Ok(out)
}

fn eval_scalar_arith(
    l: &ScalarValue,
    op: BinaryOp,
    r: &ScalarValue,
) -> exn::Result<ScalarValue, VectorError> {
    if l.is_null() || r.is_null() {
        let dt = DataType::super_type(&l.data_type(), &r.data_type()).unwrap_or(DataType::Null);
        return Ok(ScalarValue::Null(dt));
    }
    let dt = DataType::super_type(&l.data_type(), &r.data_type())
        .ok_or_else(|| VectorError::type_mismatch(format!("Cannot apply {op} to {l} and {r}")))?;
    let lc = l.cast_to(&dt).map_err(VectorError::from)?;
    let rc = r.cast_to(&dt).map_err(VectorError::from)?;
    macroweave::splice!(
        Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {
            match (&lc, &rc) {
                #( (ScalarValue::Var(a), ScalarValue::Var(b)) =>
                    return Ok(ScalarValue::Var(checked_integer_op!(op, *a, *b))), )*
                _ => {}
            }
        }
    );
    macroweave::splice!(
        FltVar in [Float32, Float64] {
            match (lc, rc) {
                #(
                    (ScalarValue::FltVar(a), ScalarValue::FltVar(b)) => Ok(ScalarValue::FltVar(match op {
                        BinaryOp::Add => (a + b).canonicalize_nan(),
                        BinaryOp::Sub => (a - b).canonicalize_nan(),
                        BinaryOp::Mul => (a * b).canonicalize_nan(),
                        BinaryOp::Div => (a / b).canonicalize_nan(),
                        BinaryOp::Mod => (a % b).canonicalize_nan(),
                        _ => unreachable!(),
                    })),
                )*
                _ => exn::bail!(VectorError::type_mismatch(format!(
                    "Unsupported arithmetic operands {l} {op} {r}"
                ))),
            }
        }
    )
}

#[inline]
fn eval_checked_int_slice<T: Copy + Default + Send + Sync + 'static>(
    values: &[T],
    nulls: Option<&Bitmap>,
    overflow_msg: &str,
    mut f: impl FnMut(T) -> Option<T>,
) -> exn::Result<goose_vector::buffer::AlignedBuffer<T>, VectorError> {
    let mut out = MutableBuffer::with_capacity(values.len());
    for (i, &v) in values.iter().enumerate() {
        if nulls.is_none_or(|n| n.is_set(i)) {
            let res = f(v).ok_or_else(|| VectorError::overflow(overflow_msg))?;
            out.push(res);
        } else {
            out.push(T::default());
        }
    }
    Ok(out.freeze())
}

fn eval_dict_unary(
    vec: &Vector,
    eval: fn(&Vector) -> exn::Result<Vector, VectorError>,
) -> Option<Vector> {
    let Vector::Dictionary(d) = vec else {
        return None;
    };
    if d.values.len() >= d.indices.len() {
        return None;
    }
    let Ok(Vector::Flat(flat)) = eval(&d.values.to_vector()) else {
        return None;
    };
    if flat.len() != d.values.len() {
        return None;
    }
    Some(Vector::Dictionary(DictionaryVector {
        indices: d.indices.clone(),
        values: Arc::new(flat),
        nulls: d.nulls.clone(),
    }))
}

macro_rules! eval_signed_unary {
    (
        $vec:expr,
        op_name: $op_name:literal,
        int_overflow: $int_overflow:literal,
        dec_overflow: $dec_overflow:literal,
        int_fn: $int_fn:ident,
        f32_fn: $f32_fn:expr,
        f64_fn: $f64_fn:expr
    ) => {{
        let vec = $vec;
        let f32_fn = $f32_fn;
        let f64_fn = $f64_fn;
        if let Vector::Constant(c) = vec {
            if c.value().is_null() || c.len == 0 {
                return Ok(vec.clone());
            }
            let v = match c.value() {
                ScalarValue::Int8(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int8)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int16(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int16)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int32(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int32)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int64(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int64)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Decimal128(x, p, s) => x
                    .$int_fn()
                    .map(|v| ScalarValue::Decimal128(v, *p, *s))
                    .ok_or_else(|| VectorError::overflow($dec_overflow))?,
                ScalarValue::Float32(x) => ScalarValue::Float32(f32_fn(*x)),
                ScalarValue::Float64(x) => ScalarValue::Float64(f64_fn(*x)),
                other => exn::bail!(VectorError::type_mismatch(format!(
                    "{} not supported on {other}",
                    $op_name
                ))),
            };
            return Ok(Vector::new_constant(v, c.len));
        }
        if matches!(vec.data_type(), DataType::Decimal(..)) {
            let FlatVector::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } = vec.to_flat()
            else {
                unreachable!()
            };
            let frozen = eval_checked_int_slice(
                values.as_slice(),
                nulls.as_ref(),
                $dec_overflow,
                i128::$int_fn,
            )?;
            return Ok(Vector::Flat(FlatVector::Decimal128 {
                values: frozen,
                precision,
                scale,
                nulls,
            }));
        }
        let out = match vec.to_flat() {
            FlatVector::Int8 { values, nulls } => FlatVector::Int8 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i8::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int16 { values, nulls } => FlatVector::Int16 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i16::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int32 { values, nulls } => FlatVector::Int32 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i32::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int64 { values, nulls } => FlatVector::Int64 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i64::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Float32 { values, nulls } => {
                let mut mb = MutableBuffer::with_capacity(values.len());
                for &v in values.as_slice() {
                    mb.push(f32_fn(v));
                }
                FlatVector::Float32 {
                    values: mb.freeze(),
                    nulls,
                }
            }
            FlatVector::Float64 { values, nulls } => {
                let mut mb = MutableBuffer::with_capacity(values.len());
                for &v in values.as_slice() {
                    mb.push(f64_fn(v));
                }
                FlatVector::Float64 {
                    values: mb.freeze(),
                    nulls,
                }
            }
            other => exn::bail!(VectorError::type_mismatch(format!(
                "{} not supported on {:?}",
                $op_name,
                other.data_type()
            ))),
        };
        Ok(Vector::Flat(out))
    }};
}

pub fn eval_unary_neg(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if let Some(dict) = eval_dict_unary(vec, eval_unary_neg) {
        return Ok(dict);
    }
    eval_signed_unary!(
        vec,
        op_name: "Negation",
        int_overflow: "Integer negation overflow",
        dec_overflow: "Decimal negation overflow",
        int_fn: checked_neg,
        f32_fn: |v: f32| (-v).canonicalize_nan(),
        f64_fn: |v: f64| (-v).canonicalize_nan()
    )
}

pub fn eval_abs(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if vec.data_type().is_unsigned_integer() {
        return Ok(vec.clone());
    }
    if let Some(dict) = eval_dict_unary(vec, eval_abs) {
        return Ok(dict);
    }
    eval_signed_unary!(
        vec,
        op_name: "ABS",
        int_overflow: "Integer abs overflow",
        dec_overflow: "Decimal abs overflow",
        int_fn: checked_abs,
        f32_fn: |v: f32| v.abs().canonicalize_nan(),
        f64_fn: |v: f64| v.abs().canonicalize_nan()
    )
}

pub fn eval_bit_not(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if vec.data_type() == DataType::Null {
        return Ok(vec.clone());
    }
    if let Some(dict) = eval_dict_unary(vec, eval_bit_not) {
        return Ok(dict);
    }
    macroweave::splice!(
        Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {{
            if let Vector::Constant(c) = vec {
                return match c.value() {
                    #(ScalarValue::Var(v) => Ok(Vector::new_constant(ScalarValue::Var(!v), c.len)),)*
                    ScalarValue::Null(dt) if dt.is_integer() => Ok(vec.clone()),
                    _ => exn::bail!(VectorError::type_mismatch("Bitwise NOT requires an integer")),
                };
            }
            match vec.try_to_flat()? {
                #(FlatVector::Var { values, nulls } => {
                    let mut out = MutableBuffer::with_capacity(values.len());
                    for value in values.iter() { out.push(!value); }
                    Ok(Vector::Flat(FlatVector::Var { values: out.freeze(), nulls }))
                },)*
                _ => exn::bail!(VectorError::type_mismatch("Bitwise NOT requires an integer")),
            }
        }}
    )
}

/// Evaluates binary arithmetic (`+`, `-`, `*`, `/`, `%`) respecting `active` lanes.
///
/// When `active` is `None` (all lanes active) and both operands already match `out_type` for
/// non-decimal primitives, delegates directly to contiguous slice fast paths.
/// When `active` is `Some(sel)`, unselected lanes NEVER execute division/modulo/decimal overflow
/// checks.
pub(crate) fn eval_binary_arith(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
    out_type: &DataType,
) -> exn::Result<Vector, FunctionError> {
    let len = lhs.len();
    let selected = active.map_or(len, SelectivityVector::active_count);
    if selected == 0 {
        let dt = if *out_type != DataType::Null {
            out_type.clone()
        } else {
            goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type())
                .unwrap_or(DataType::Null)
        };
        return Ok(Vector::new_null(dt, len));
    }

    let target_dt = if *out_type != DataType::Null {
        out_type.clone()
    } else {
        goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type()).ok_or_else(
            || {
                FunctionError::type_mismatch(format!(
                    "Cannot apply {op} to {:?} and {:?}",
                    lhs.data_type(),
                    rhs.data_type()
                ))
            },
        )?
    };

    if lhs.data_type() == DataType::Null || rhs.data_type() == DataType::Null {
        return Ok(Vector::new_null(target_dt, len));
    }

    // The dense kernels derive their output type from the operands. Preserve a
    // caller's explicit decimal scale, a wider numeric output, and the masked
    // evaluator's coercions.
    let native = goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type());
    let native_type = || native.as_ref() == Some(&target_dt);
    let widened = native
        .as_ref()
        .is_some_and(|n| *n != target_dt && n.is_numeric() && target_dt.is_numeric());
    if selected == len
        && (active.is_none() && !widened && !matches!(target_dt, DataType::Decimal(..))
            || native_type())
    {
        return eval_binary(lhs, op, rhs).map_err(FunctionError::from_vector);
    }
    if matches!(lhs, Vector::Constant(_)) && matches!(rhs, Vector::Constant(_)) && native_type() {
        let scalar = eval_binary(lhs, op, rhs).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }

    // Preserve dictionary encoding on masked `Dict op Const`, `Const op Dict`, and
    // same-codes `Dict op Dict` when native types match: evaluate once on the smaller
    // dictionary entries and apply `active` only to the outer validity bitmap.
    if native_type()
        && let Some(dict_out) = eval_dictionary_broadcast(lhs, op, rhs)
    {
        return mask_vector(&dict_out, active);
    }

    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv)
        && goose_ir::decimal::parts(&lhs.data_type()).is_some()
        && goose_ir::decimal::parts(&rhs.data_type()).is_some()
    {
        let masked = if matches!(lhs, Vector::Constant(_)) && !matches!(rhs, Vector::Constant(_)) {
            eval_binary(lhs, op, &mask_vector(rhs, active)?)
        } else {
            eval_binary(&mask_vector(lhs, active)?, op, rhs)
        };
        return masked.map_err(FunctionError::from_vector);
    }
    if let DataType::Decimal(p, s) = target_dt {
        // In a mostly selected batch the contiguous coefficient loop is cheaper
        // than a scalar builder. Mark inactive rows NULL on one operand so the
        // binary kernel skips their arithmetic, including any overflow checks.
        if selected >= len.div_ceil(2) && native_type() {
            let masked = match (lhs, rhs) {
                (Vector::Flat(_), Vector::Flat(_) | Vector::Constant(_)) => {
                    eval_binary(&mask_vector(lhs, active)?, op, rhs)
                }
                (Vector::Constant(_), Vector::Flat(_)) => {
                    eval_binary(lhs, op, &mask_vector(rhs, active)?)
                }
                _ => return eval_fixed_decimal(lhs, op, rhs, active, p, s),
            };
            return masked.map_err(FunctionError::from_vector);
        }
        return eval_fixed_decimal(lhs, op, rhs, active, p, s);
    }
    // Cast operands lazily on active lanes only if types differ.
    let l_ref = if lhs.data_type() == target_dt {
        lhs
    } else {
        &eval_cast(lhs, active, &target_dt)?
    };
    let r_ref = if rhs.data_type() == target_dt {
        rhs
    } else {
        &eval_cast(rhs, active, &target_dt)?
    };

    // Evaluate constant-pair arithmetic once as a scalar and mask only the result.
    if matches!(l_ref, Vector::Constant(_)) && matches!(r_ref, Vector::Constant(_)) {
        let scalar = eval_binary(l_ref, op, r_ref).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }
    // Dictionary fast path after type coercion (e.g. `Dict(Int32) + Int64` -> `Dict(Int64) +
    // Int64`).
    if let Some(dict_out) = eval_dictionary_broadcast(l_ref, op, r_ref) {
        return mask_vector(&dict_out, active);
    }
    // Sparse active-lane fast path: when <= 25% of rows are active, evaluate ONLY
    // selected non-null rows instead of scanning the full `0..len` physical batch.
    if let Some(sel) = active
        && selected.saturating_mul(4) <= len
        && let Some(sparse_out) = eval_sparse_primitive_arith(op, l_ref, r_ref, sel, &target_dt)
    {
        return sparse_out.map_err(FunctionError::from_vector);
    }
    // One masked operand supplies the result validity for all primitive operations.
    // Preserve a constant right operand for the scalar-broadcast kernels.
    let masked = if matches!(l_ref, Vector::Constant(_)) && !matches!(r_ref, Vector::Constant(_)) {
        eval_binary(l_ref, op, &mask_vector(r_ref, active)?)
    } else {
        eval_binary(&mask_vector(l_ref, active)?, op, r_ref)
    };
    masked.map_err(FunctionError::from_vector)
}

enum SparseSrc<'a, T: Copy> {
    Flat(&'a [T]),
    Const(T),
    Dict(&'a [u32], &'a [T]),
}

impl<T: Copy> SparseSrc<'_, T> {
    #[inline(always)]
    fn get(&self, i: usize) -> T {
        match self {
            Self::Flat(sl) => sl[i],
            Self::Const(c) => *c,
            Self::Dict(idx, vals) => vals[idx[i] as usize],
        }
    }
}

/// Evaluates primitive binary arithmetic/bitwise operations strictly on active non-null
/// indices when `active` is sparse (`<= 25%` of `len`), avoiding full-batch scans and
/// unnecessary dictionary flattening.
fn eval_sparse_primitive_arith(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: &SelectivityVector,
    target_dt: &DataType,
) -> Option<exn::Result<Vector, VectorError>> {
    let supported = match target_dt {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => matches!(
            op,
            BinaryOp::Add
                | BinaryOp::Sub
                | BinaryOp::Mul
                | BinaryOp::IntDiv
                | BinaryOp::Mod
                | BinaryOp::BitAnd
                | BinaryOp::BitOr
                | BinaryOp::BitXor
                | BinaryOp::ShiftLeft
                | BinaryOp::ShiftRight
        ),
        DataType::Float32 | DataType::Float64 => matches!(
            op,
            BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod
        ),
        _ => false,
    };
    if !supported {
        return None;
    }
    let len = lhs.len();
    let act_bm = active.bitmap()?;
    let l_nulls = lhs.null_bitmap();
    let r_nulls = rhs.null_bitmap();
    let op_nulls = combine_nulls(l_nulls.as_ref(), r_nulls.as_ref());
    let valid = combine_nulls(Some(act_bm), op_nulls.as_ref())?;
    if !valid.any_set() {
        return Some(Ok(Vector::new_null(target_dt.clone(), len)));
    }

    macro_rules! sparse_src {
        ($kind:ident, $vec:expr) => {
            match $vec {
                Vector::Flat(FlatVector::$kind { values, .. }) => {
                    Some(SparseSrc::Flat(values.as_slice()))
                }
                Vector::Constant(c) => match *c.value() {
                    ScalarValue::$kind(x) => Some(SparseSrc::Const(x)),
                    _ => None,
                },
                Vector::Dictionary(d) => match d.values.as_ref() {
                    FlatVector::$kind { values, .. } => {
                        Some(SparseSrc::Dict(d.indices.as_slice(), values.as_slice()))
                    }
                    _ => None,
                },
                _ => None,
            }
        };
    }

    macro_rules! sparse_int_kind {
        ($kind:ident, $ty:ty) => {{
            let ls = sparse_src!($kind, lhs)?;
            let rs = sparse_src!($kind, rhs)?;
            if !matches!(
                op,
                BinaryOp::Add
                    | BinaryOp::Sub
                    | BinaryOp::Mul
                    | BinaryOp::IntDiv
                    | BinaryOp::Mod
                    | BinaryOp::BitAnd
                    | BinaryOp::BitOr
                    | BinaryOp::BitXor
                    | BinaryOp::ShiftLeft
                    | BinaryOp::ShiftRight
            ) {
                return None;
            }
            let eval = || -> exn::Result<Vector, VectorError> {
                let mut out = MutableBuffer::<$ty>::zeroed(len);
                let dst = out.as_mut_slice();
                for i in valid.iter_set_bits() {
                    dst[i] = checked_integer_op!(op, ls.get(i), rs.get(i));
                }
                Ok(Vector::Flat(FlatVector::$kind {
                    values: out.freeze(),
                    nulls: Some(valid),
                }))
            };
            Some(eval())
        }};
    }

    macro_rules! sparse_float_kind {
        ($kind:ident, $ty:ty) => {{
            let ls = sparse_src!($kind, lhs)?;
            let rs = sparse_src!($kind, rhs)?;
            let mut out = MutableBuffer::<$ty>::zeroed(len);
            let dst = out.as_mut_slice();
            for i in valid.iter_set_bits() {
                let a = ls.get(i);
                let b = rs.get(i);
                dst[i] = match op {
                    BinaryOp::Add => (a + b).canonicalize_nan(),
                    BinaryOp::Sub => (a - b).canonicalize_nan(),
                    BinaryOp::Mul => (a * b).canonicalize_nan(),
                    BinaryOp::Div => (a / b).canonicalize_nan(),
                    BinaryOp::Mod => (a % b).canonicalize_nan(),
                    _ => return None,
                };
            }
            Some(Ok(Vector::Flat(FlatVector::$kind {
                values: out.freeze(),
                nulls: Some(valid),
            })))
        }};
    }

    match target_dt {
        DataType::Int8 => sparse_int_kind!(Int8, i8),
        DataType::Int16 => sparse_int_kind!(Int16, i16),
        DataType::Int32 => sparse_int_kind!(Int32, i32),
        DataType::Int64 => sparse_int_kind!(Int64, i64),
        DataType::UInt8 => sparse_int_kind!(UInt8, u8),
        DataType::UInt16 => sparse_int_kind!(UInt16, u16),
        DataType::UInt32 => sparse_int_kind!(UInt32, u32),
        DataType::UInt64 => sparse_int_kind!(UInt64, u64),
        DataType::Float32 => sparse_float_kind!(Float32, f32),
        DataType::Float64 => sparse_float_kind!(Float64, f64),
        _ => None,
    }
}

pub(crate) fn mask_vector(
    vector: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    vector
        .clone()
        .with_active_rows(active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}

pub(crate) fn eval_bit_not_active(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(arg.data_type(), arg.len()));
    }
    if matches!(arg, Vector::Constant(_)) {
        let scalar = eval_bit_not(arg).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }
    eval_bit_not(&mask_vector(arg, active)?).map_err(FunctionError::from_vector)
}

fn masked_signed_unary(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    eval: fn(&Vector) -> exn::Result<Vector, VectorError>,
) -> exn::Result<Vector, FunctionError> {
    if arg.data_type() == DataType::Null
        || arg.is_empty()
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(arg.data_type(), arg.len()));
    }
    if active.is_none() {
        return eval(arg).map_err(FunctionError::from_vector);
    }
    if matches!(arg, Vector::Constant(_)) {
        let scalar = eval(arg).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }
    eval(&mask_vector(arg, active)?).map_err(FunctionError::from_vector)
}

/// Evaluates unary negation on selected lanes.
pub(crate) fn eval_unary_neg_active(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    masked_signed_unary(arg, active, eval_unary_neg)
}

/// Evaluates absolute value on selected lanes.
pub(crate) fn eval_abs_active(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    masked_signed_unary(arg, active, eval_abs)
}
