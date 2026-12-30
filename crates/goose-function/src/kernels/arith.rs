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

mod masked;
mod simd;
mod unary;

use std::borrow::Cow;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::bitmap::combine_nulls;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::vector::DictionaryVector;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;
pub(crate) use masked::eval_binary_arith;
pub(crate) use masked::mask_vector;
use simd::branchless_int_mul_sc;
use simd::branchless_int_mul_ss;
use simd::simd_int_add_sub_sc;
use simd::simd_int_add_sub_ss;
#[cfg(feature = "test-utils")]
pub use unary::eval_abs;
pub(crate) use unary::eval_abs_active;
#[cfg(feature = "test-utils")]
pub use unary::eval_bit_not;
pub(crate) use unary::eval_bit_not_active;
#[cfg(feature = "test-utils")]
pub use unary::eval_unary_neg;
pub(crate) use unary::eval_unary_neg_active;

use crate::kernels::cast::cast_vector;
use crate::kernels::cmp::eval_comparison;
use crate::kernels::cmp::eval_logical;
use crate::kernels::decimal_arith::Coefficients;
use crate::kernels::decimal_arith::eval_decimal_binary;

pub(crate) trait FloatCanonical: Copy {
    fn canonicalize_nan(self) -> Self;
}

impl FloatCanonical for f32 {
    #[inline(always)]
    fn canonicalize_nan(self) -> Self {
        goose_ir::types::canonicalize_f32_nan(self)
    }
}

impl FloatCanonical for f64 {
    #[inline(always)]
    fn canonicalize_nan(self) -> Self {
        goose_ir::types::canonicalize_f64_nan(self)
    }
}

pub(crate) fn flatten_dictionary(input: &Vector) -> exn::Result<Cow<'_, Vector>, VectorError> {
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

pub(crate) use checked_integer_op;

/// Integer inputs use true division with a checked divisor. Preserve the input
/// types until this point so an explicit float divisor retains IEEE semantics.
fn integer_true_division(lhs: &Vector, rhs: &Vector) -> exn::Result<Vector, VectorError> {
    let quotient = |a, b| goose_ir::decimal::integer_division(a, b).map_err(VectorError::from);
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
