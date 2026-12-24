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

//! Vectorized arithmetic kernels built on [`goose_vector::VectorView`] and the `vectorize_*`
//! helpers.

use std::borrow::Cow;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::BooleanType;
use goose_vector::ConcreteFlatVectorBuilder;
use goose_vector::ConcreteType;
use goose_vector::Decimal128;
use goose_vector::Decimal128Type;
use goose_vector::DecimalMeta;
use goose_vector::Float32Type;
use goose_vector::Float64;
use goose_vector::Float64Type;
use goose_vector::InfallibleFlatVectorBuilder;
use goose_vector::Int32;
use goose_vector::Int32Type;
use goose_vector::Int64;
use goose_vector::Int64Type;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::cast::eval_cast;
use crate::error::FunctionError;
use crate::eval_abs as vec_eval_abs;
use crate::eval_binary as vec_eval_binary;
use crate::eval_unary_neg as vec_eval_unary_neg;
use crate::vectorize::vectorize_1;
use crate::vectorize::vectorize_1_fallible;
use crate::vectorize::vectorize_1_nullable;
use crate::vectorize::vectorize_2;
use crate::vectorize::vectorize_2_fallible;

/// Evaluates binary arithmetic (`+`, `-`, `*`, `/`, `%`) respecting `active` lanes.
///
/// When `active` is `None` (all lanes active) and both operands already match `out_type` for
/// non-decimal primitives, delegates directly to `goose-vector`'s contiguous slice fast paths.
/// When `active` is `Some(sel)`, unselected lanes NEVER execute division/modulo/decimal overflow
/// checks.
pub fn eval_binary_arith(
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
        return vec_eval_binary(lhs, op, rhs).map_err(FunctionError::from_vector);
    }
    if matches!(lhs, Vector::Constant(_)) && matches!(rhs, Vector::Constant(_)) && native_type() {
        let scalar = vec_eval_binary(lhs, op, rhs).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }

    // Preserve dictionary encoding on masked `Dict op Const`, `Const op Dict`, and
    // same-codes `Dict op Dict` when native types match: evaluate once on the smaller
    // dictionary entries and apply `active` only to the outer validity bitmap.
    if native_type()
        && let Some(dict_out) = crate::kernels::eval_dictionary_broadcast(lhs, op, rhs)
    {
        return mask_vector(&dict_out, active);
    }

    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv)
        && goose_ir::decimal::parts(&lhs.data_type()).is_some()
        && goose_ir::decimal::parts(&rhs.data_type()).is_some()
    {
        let masked = if matches!(lhs, Vector::Constant(_)) && !matches!(rhs, Vector::Constant(_)) {
            vec_eval_binary(lhs, op, &mask_vector(rhs, active)?)
        } else {
            vec_eval_binary(&mask_vector(lhs, active)?, op, rhs)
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
                    vec_eval_binary(&mask_vector(lhs, active)?, op, rhs)
                }
                (Vector::Constant(_), Vector::Flat(_)) => {
                    vec_eval_binary(lhs, op, &mask_vector(rhs, active)?)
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
        let scalar = vec_eval_binary(l_ref, op, r_ref).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }
    // Dictionary fast path after type coercion (e.g. `Dict(Int32) + Int64` -> `Dict(Int64) +
    // Int64`).
    if let Some(dict_out) = crate::kernels::eval_dictionary_broadcast(l_ref, op, r_ref) {
        return mask_vector(&dict_out, active);
    }
    // Sparse active-lane fast path: when <= 25% of rows are active, evaluate ONLY
    // selected non-null rows instead of scanning the full `0..len` physical batch.
    if let Some(sel) = active
        && selected.saturating_mul(4) <= len
        && let Some(sparse_out) = eval_sparse_primitive_arith(op, l_ref, r_ref, sel, &target_dt)
    {
        return sparse_out;
    }
    // One masked operand supplies the result validity for all primitive operations.
    // Preserve a constant right operand for the scalar-broadcast kernels.
    let masked = if matches!(l_ref, Vector::Constant(_)) && !matches!(r_ref, Vector::Constant(_)) {
        vec_eval_binary(l_ref, op, &mask_vector(r_ref, active)?)
    } else {
        vec_eval_binary(&mask_vector(l_ref, active)?, op, r_ref)
    };
    masked.map_err(FunctionError::from_vector)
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
) -> Option<exn::Result<Vector, FunctionError>> {
    use goose_vector::FlatVector;
    use goose_vector::MutableBuffer;
    use goose_vector::bitmap::combine_nulls;

    let len = lhs.len();
    let act_bm = active.bitmap()?;
    let l_nulls = lhs.null_bitmap();
    let r_nulls = rhs.null_bitmap();
    let op_nulls = combine_nulls(l_nulls.as_ref(), r_nulls.as_ref());
    let valid = combine_nulls(Some(act_bm), op_nulls.as_ref())?;
    if !valid.any_set() {
        return Some(Ok(Vector::new_null(target_dt.clone(), len)));
    }

    macro_rules! sparse_int_kind {
        ($kind:ident, $ty:ty) => {{
            enum Src<'a> {
                Flat(&'a [$ty]),
                Const($ty),
                Dict(&'a [u32], &'a [$ty]),
            }
            fn to_src<'a>(v: &'a Vector) -> Option<Src<'a>> {
                match v {
                    Vector::Flat(FlatVector::$kind { values, .. }) => {
                        Some(Src::Flat(values.as_slice()))
                    }
                    Vector::Constant(c) => match *c.value() {
                        ScalarValue::$kind(x) => Some(Src::Const(x)),
                        _ => None,
                    },
                    Vector::Dictionary(d) => match d.values.as_ref() {
                        FlatVector::$kind { values, .. } => {
                            Some(Src::Dict(d.indices.as_slice(), values.as_slice()))
                        }
                        _ => None,
                    },
                    _ => None,
                }
            }
            let ls = to_src(lhs)?;
            let rs = to_src(rhs)?;
            let get = |s: &Src<'_>, i: usize| -> $ty {
                match s {
                    Src::Flat(sl) => sl[i],
                    Src::Const(c) => *c,
                    Src::Dict(idx, vals) => vals[idx[i] as usize],
                }
            };
            let mut out = MutableBuffer::<$ty>::zeroed(len);
            let dst = out.as_mut_slice();
            for i in valid.iter_set_bits() {
                let a = get(&ls, i);
                let b = get(&rs, i);
                let res: Option<$ty> = match op {
                    BinaryOp::Add => a.checked_add(b),
                    BinaryOp::Sub => a.checked_sub(b),
                    BinaryOp::Mul => a.checked_mul(b),
                    BinaryOp::IntDiv if b == 0 => {
                        return Some(Err(exn::Exn::new(FunctionError::new(
                            goose_ir::ErrorCode::DivisionByZero,
                            "Division by zero",
                        ))));
                    }
                    BinaryOp::Mod if b == 0 => {
                        return Some(Err(exn::Exn::new(FunctionError::new(
                            goose_ir::ErrorCode::DivisionByZero,
                            "Modulo by zero",
                        ))));
                    }
                    BinaryOp::IntDiv => a.checked_div(b),
                    BinaryOp::Mod => Some(a.wrapping_rem(b)),
                    BinaryOp::BitAnd => Some(a & b),
                    BinaryOp::BitOr => Some(a | b),
                    BinaryOp::BitXor => Some(a ^ b),
                    BinaryOp::ShiftLeft => u32::try_from(b)
                        .ok()
                        .and_then(|n| a.checked_shl(n).filter(|&r| (r >> n) == a)),
                    BinaryOp::ShiftRight => u32::try_from(b).ok().and_then(|n| a.checked_shr(n)),
                    _ => return None,
                };
                let Some(v) = res else {
                    let msg = if op == BinaryOp::IntDiv {
                        "Integer division overflow"
                    } else {
                        "Integer arithmetic overflow"
                    };
                    return Some(Err(exn::Exn::new(FunctionError::overflow(msg))));
                };
                dst[i] = v;
            }
            Some(Ok(Vector::Flat(FlatVector::$kind {
                values: out.freeze(),
                nulls: Some(valid),
            })))
        }};
    }

    macro_rules! sparse_float_kind {
        ($kind:ident, $ty:ty) => {{
            enum Src<'a> {
                Flat(&'a [$ty]),
                Const($ty),
                Dict(&'a [u32], &'a [$ty]),
            }
            fn to_src<'a>(v: &'a Vector) -> Option<Src<'a>> {
                match v {
                    Vector::Flat(FlatVector::$kind { values, .. }) => {
                        Some(Src::Flat(values.as_slice()))
                    }
                    Vector::Constant(c) => match *c.value() {
                        ScalarValue::$kind(x) => Some(Src::Const(x)),
                        _ => None,
                    },
                    Vector::Dictionary(d) => match d.values.as_ref() {
                        FlatVector::$kind { values, .. } => {
                            Some(Src::Dict(d.indices.as_slice(), values.as_slice()))
                        }
                        _ => None,
                    },
                    _ => None,
                }
            }
            let ls = to_src(lhs)?;
            let rs = to_src(rhs)?;
            let get = |s: &Src<'_>, i: usize| -> $ty {
                match s {
                    Src::Flat(sl) => sl[i],
                    Src::Const(c) => *c,
                    Src::Dict(idx, vals) => vals[idx[i] as usize],
                }
            };
            let mut out = MutableBuffer::<$ty>::zeroed(len);
            let dst = out.as_mut_slice();
            for i in valid.iter_set_bits() {
                let a = get(&ls, i);
                let b = get(&rs, i);
                dst[i] = match op {
                    BinaryOp::Add => a + b,
                    BinaryOp::Sub => a - b,
                    BinaryOp::Mul => a * b,
                    BinaryOp::Div => a / b,
                    BinaryOp::IntDiv if b == 0.0 => {
                        return Some(Err(exn::Exn::new(FunctionError::new(
                            goose_ir::ErrorCode::DivisionByZero,
                            "Division by zero",
                        ))));
                    }
                    BinaryOp::IntDiv => {
                        let q = (a / b).trunc();
                        if q == 0.0 { 0.0 } else { q }
                    }
                    BinaryOp::Mod => a % b,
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

fn eval_fixed_decimal(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
    p: u8,
    s: i8,
) -> exn::Result<Vector, FunctionError> {
    let l_vec = coerce_to_decimal_input(lhs, active)?;
    let r_vec = coerce_to_decimal_input(rhs, active)?;
    let l_dec = l_vec
        .view::<Decimal128Type>()
        .ok_or_else(|| FunctionError::type_mismatch("Expected Decimal128"))?;
    let r_dec = r_vec
        .view::<Decimal128Type>()
        .ok_or_else(|| FunctionError::type_mismatch("Expected Decimal128"))?;
    let l_meta = l_dec.meta();
    let r_meta = r_dec.meta();
    vectorize_2_fallible::<Decimal128Type, Decimal128Type, Decimal128Type, _>(
        l_dec,
        r_dec,
        active,
        DecimalMeta::new(p, s),
        |a, b| {
            let coeff = goose_ir::decimal::fixed_arithmetic(
                (a.0, l_meta.scale),
                op,
                (b.0, r_meta.scale),
                p,
                s,
            )
            .map_err(FunctionError::from_ir)?;
            Ok(Decimal128(coeff))
        },
    )
}

fn mask_vector(
    vector: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    vector
        .clone()
        .with_active_rows(active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}

pub fn eval_bit_not(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(arg.data_type(), arg.len()));
    }
    if matches!(arg, Vector::Constant(_)) {
        let scalar = crate::kernels::eval_bit_not(arg).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }
    crate::kernels::eval_bit_not(&mask_vector(arg, active)?).map_err(FunctionError::from_vector)
}

fn coerce_to_decimal_input<'a>(
    vec: &'a Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Cow<'a, Vector>, FunctionError> {
    match vec.data_type() {
        DataType::Decimal(..) => Ok(Cow::Borrowed(vec)),
        DataType::Int32 => {
            let c = vec
                .view::<Int32Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Int32"))?;
            Ok(Cow::Owned(vectorize_1::<Int32Type, Decimal128Type, _>(
                c,
                active,
                DecimalMeta::new(10, 0),
                |v| Decimal128(i128::from(v.0)),
            )))
        }
        DataType::Int64 => {
            let c = vec
                .view::<Int64Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Int64"))?;
            Ok(Cow::Owned(vectorize_1::<Int64Type, Decimal128Type, _>(
                c,
                active,
                DecimalMeta::new(19, 0),
                |v| Decimal128(i128::from(v.0)),
            )))
        }
        ref dt if dt.is_integer() => {
            let (p, s) = goose_ir::decimal::parts(dt).expect("integer precision");
            Ok(Cow::Owned(eval_cast(
                vec,
                active,
                &DataType::Decimal(p, s),
            )?))
        }
        other => Err(exn::Exn::new(FunctionError::type_mismatch(format!(
            "Expected fixed-point numeric operand, got {other}"
        )))),
    }
}

fn masked_signed_unary(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    eval: fn(&Vector) -> exn::Result<Vector, goose_vector::VectorError>,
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
pub fn eval_unary_neg(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    masked_signed_unary(arg, active, vec_eval_unary_neg)
}

/// Evaluates absolute value on selected lanes.
pub fn eval_abs(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    masked_signed_unary(arg, active, vec_eval_abs)
}

fn round_quotient(value: i128, divisor: i128) -> i128 {
    let adjustment = if (value % divisor).unsigned_abs() >= divisor as u128 / 2 {
        value.signum()
    } else {
        0
    };
    value / divisor + adjustment
}

fn round_integer(value: i128, digits: i64) -> exn::Result<i128, FunctionError> {
    if digits >= 0 {
        return Ok(value);
    }
    if digits < -38 {
        return Ok(0);
    }
    let divisor = 10i128.pow(digits.unsigned_abs() as u32);
    round_quotient(value, divisor)
        .checked_mul(divisor)
        .ok_or_else(|| FunctionError::overflow("ROUND overflow").into())
}

fn round_decimal(
    value: i128,
    scale: i8,
    digits: i64,
    precision: u8,
    out_scale: i8,
) -> exn::Result<i128, FunctionError> {
    let diff = i64::from(scale).saturating_sub(digits);
    let coefficient = if diff <= 0 {
        goose_ir::decimal::rescale(value, scale, out_scale).map_err(FunctionError::from_ir)?
    } else if diff > 38 {
        0
    } else {
        let rounded = round_quotient(value, 10i128.pow(diff as u32));
        if digits >= 0 {
            goose_ir::decimal::rescale(rounded, digits as i8, out_scale)
                .map_err(FunctionError::from_ir)?
        } else if rounded == 0 {
            0
        } else {
            10i128
                .checked_pow((i64::from(out_scale) - digits) as u32)
                .and_then(|factor| rounded.checked_mul(factor))
                .ok_or_else(|| FunctionError::overflow("ROUND overflow"))?
        }
    };
    goose_ir::decimal::checked_coefficient(coefficient, precision, out_scale)
        .map_err(|e| FunctionError::from_ir(e).into())
}

fn round_float(x: f64, digits: i64) -> f64 {
    if digits > 308 || !x.is_finite() {
        return x;
    }
    if digits < -308 {
        return 0.0f64.copysign(x);
    }
    if digits == 0 {
        return x.round();
    }
    if digits > 0 && x.fract() == 0.0 {
        // Finite integers (including every `|x| >= 2^52`) are already exact at any
        // non-negative decimal precision; scaling by `10^digits` would lose significand bits.
        return x;
    }
    let factor = 10f64.powi(digits.unsigned_abs() as i32);
    let magnitude = x.abs();
    let scaled = if digits > 0 {
        magnitude * factor
    } else {
        magnitude / factor
    };
    if !scaled.is_finite() {
        return x;
    }
    if digits > 0 && scaled >= 9_007_199_254_740_992.0 {
        // When `|x| * 10^digits >= 2^53`, `ulp(x) > 10^-digits`, so rounding to `digits`
        // decimal places changes `x` by strictly less than `0.5 * ulp(x)` and rounds back to `x`.
        return x;
    }
    if digits > 0 && scaled >= 4_503_599_627_370_496.0 {
        // `2^52 <= |x| * 10^digits < 2^53`: `magnitude * factor` loses sub-integer bits, so
        // round only the fractional part (`< 1.0`, exact when scaled) and add back `trunc`.
        let int_part = magnitude.trunc();
        let frac = magnitude.fract();
        let frac_scaled = frac * factor;
        let frac_rounded = if frac_scaled.fract() == 0.5 {
            if frac.mul_add(factor, -frac_scaled) < 0.0 {
                frac_scaled.floor()
            } else {
                frac_scaled.ceil()
            }
        } else {
            frac_scaled.round()
        };
        return (int_part.mul_add(factor, frac_rounded) / factor).copysign(x);
    }
    let rounded = if scaled.fract() == 0.5 {
        let below = if digits > 0 {
            magnitude.mul_add(factor, -scaled) < 0.
        } else {
            (-scaled).mul_add(factor, magnitude) < 0.
        };
        if below { scaled.floor() } else { scaled.ceil() }
    } else {
        scaled.round()
    };
    let result = if digits > 0 {
        rounded / factor
    } else {
        rounded * factor
    };
    result.copysign(x)
}

enum RoundDigits {
    Fixed(i64),
    Column {
        values: goose_vector::AlignedBuffer<i64>,
        valid: Option<goose_vector::Bitmap>,
    },
}

fn round_values<T: Copy + Default + Send + Sync + 'static>(
    source: &[T],
    valid: Option<&goose_vector::Bitmap>,
    digits: &RoundDigits,
    mut round: impl FnMut(T, i64) -> exn::Result<T, FunctionError>,
) -> exn::Result<(goose_vector::AlignedBuffer<T>, Option<goose_vector::Bitmap>), FunctionError> {
    let mut out = goose_vector::MutableBuffer::with_capacity(source.len());
    macro_rules! apply {
        ($valid:expr, |$i:ident| $digits:expr) => {{
            let valid: Option<&goose_vector::Bitmap> = $valid;
            if let Some(valid) = valid {
                for ($i, &value) in source.iter().enumerate() {
                    out.push(if valid.is_set($i) {
                        round(value, $digits)?
                    } else {
                        T::default()
                    });
                }
            } else {
                for ($i, &value) in source.iter().enumerate() {
                    out.push(round(value, $digits)?);
                }
            }
        }};
    }
    let validity = match digits {
        RoundDigits::Fixed(digits) => {
            apply!(valid, |_row| *digits);
            valid.cloned()
        }
        RoundDigits::Column {
            values,
            valid: digit_valid,
        } => {
            let validity = merge_validity(valid, digit_valid.as_ref());
            apply!(validity.as_ref(), |row| values[row]);
            validity
        }
    };
    Ok((out.freeze(), validity))
}

fn merge_validity(
    left: Option<&goose_vector::Bitmap>,
    right: Option<&goose_vector::Bitmap>,
) -> Option<goose_vector::Bitmap> {
    match (left, right) {
        (Some(a), Some(b)) => Some(a.bitwise_and(b)),
        (a, b) => a.or(b).cloned(),
    }
}

/// Evaluates ROUND on typed values and either fixed or per-row precision.
pub fn eval_round(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    use goose_vector::FlatVector;
    if args.is_empty() || args.len() > 2 {
        exn::bail!(FunctionError::invalid_sql("ROUND expects 1 or 2 arguments"));
    }
    let dt = if *out_type == DataType::Null {
        args[0].data_type()
    } else {
        out_type.clone()
    };
    let active = active.and_then(SelectivityVector::bitmap);
    if len == 0
        || dt == DataType::Null
        || args[0].data_type() == DataType::Null
        || active.is_some_and(|mask| !mask.any_set())
    {
        return Ok(Vector::new_null(dt, len));
    }
    let constant = args.iter().all(|arg| matches!(arg, Vector::Constant(_)));
    let first = if constant {
        &args[0].slice(0, 1)
    } else {
        args[0]
    };
    let source = first.try_to_flat().map_err(FunctionError::from_vector)?;
    let valid = merge_validity(source.nulls(), if constant { None } else { active });
    if valid.as_ref().is_some_and(|valid| !valid.any_set()) {
        return Ok(Vector::new_null(dt, len));
    }
    let digits = if let Some(&digits) = args.get(1) {
        let digits = if constant {
            &digits.slice(0, 1)
        } else {
            digits
        };
        let digits = if digits.data_type() == DataType::Int64 {
            digits
        } else {
            &crate::cast_vector_with_active(digits, valid.as_ref(), &DataType::Int64, false)
                .map_err(FunctionError::from_vector)?
        };
        match digits {
            Vector::Constant(c) => match *c.value() {
                ScalarValue::Int64(value) => RoundDigits::Fixed(value),
                ScalarValue::Null(_) => return Ok(Vector::new_null(dt, len)),
                _ => unreachable!("Int64 digits"),
            },
            v => {
                let FlatVector::Int64 { values, nulls } =
                    v.try_to_flat().map_err(FunctionError::from_vector)?
                else {
                    unreachable!("Int64 digits");
                };
                RoundDigits::Column {
                    values,
                    valid: nulls,
                }
            }
        }
    } else {
        RoundDigits::Fixed(0)
    };

    macro_rules! integer {
        ($($variant:ident),+) => {
            match source {
                $(FlatVector::$variant { values, .. } => {
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        round_integer(i128::from(value), digits)?.try_into()
                            .map_err(|_| FunctionError::overflow("ROUND overflow").into())
                    })?;
                    FlatVector::$variant { values, nulls }
                })+
                FlatVector::Float32 { values, .. } => {
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        Ok(round_float(f64::from(value), digits) as f32)
                    })?;
                    FlatVector::Float32 { values, nulls }
                }
                FlatVector::Float64 { values, .. } => {
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        Ok(round_float(value, digits))
                    })?;
                    FlatVector::Float64 { values, nulls }
                }
                FlatVector::Decimal128 { values, precision, scale, .. } => {
                    let (precision, out_scale) = match dt {
                        DataType::Decimal(precision, out_scale) => (precision, out_scale),
                        _ => (precision, scale),
                    };
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        round_decimal(value, scale, digits, precision, out_scale)
                    })?;
                    FlatVector::Decimal128 { values, precision, scale: out_scale, nulls }
                }
                _ => exn::bail!(FunctionError::type_mismatch("ROUND expects a numeric argument")),
            }
        };
    }
    let result = Vector::Flat(integer!(
        Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64
    ));
    let result = crate::cast_vector(&result, &dt).map_err(FunctionError::from_vector)?;
    Ok(if constant {
        Vector::new_constant(result.get_scalar(0), len)
    } else {
        result
    })
}

// The binder coerces comparable arguments to a common type. Keep borrowed
// strings and binary slices until the winning value is appended.
fn extrema<T: ConcreteType>(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    greatest: bool,
    cmp: impl for<'a> Fn(T::DatumRef<'a>, T::DatumRef<'a>) -> std::cmp::Ordering,
) -> exn::Result<Vector, FunctionError> {
    let inputs: Vec<_> = args
        .iter()
        .map(|v| v.view::<T>().expect("common type"))
        .collect();
    let len = inputs[0].len();
    let mut out = T::Builder::with_capacity_and_meta(len, inputs[0].meta());
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) {
            out.append_null();
            continue;
        }
        let values = inputs.iter().filter_map(|v| v.get(row));
        // Match Iterator::max (last equal) and min (first equal), including signed zero.
        let winner = if greatest {
            values.max_by(|a, b| cmp(*a, *b))
        } else {
            values.min_by(|a, b| cmp(*a, *b))
        };
        if let Some(v) = winner {
            out.try_append(v).map_err(FunctionError::from_vector)?;
        } else {
            out.append_null();
        }
    }
    Ok(Vector::Flat(out.finish()))
}

fn eval_extrema(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
    greatest: bool,
) -> exn::Result<Vector, FunctionError> {
    if args.iter().all(|v| v.data_type() == *out_type)
        && args.iter().any(|v| !matches!(v, Vector::Constant(_)))
    {
        if args.len() == 1 {
            return mask_vector(args[0], active);
        }
        goose_vector::with_number_types!(|T| {
            if <T as ConcreteType>::default_data_type() == *out_type {
                return extrema::<T>(args, active, greatest, |a, b| {
                    a.to_range_elem().cmp(&b.to_range_elem())
                });
            }
        });
        macro_rules! ordered {
            ($ty:ty) => {
                return extrema::<$ty>(args, active, greatest, |a, b| a.cmp(&b))
            };
        }
        match out_type {
            DataType::Decimal(..) => ordered!(Decimal128Type),
            DataType::Date32 => ordered!(goose_vector::Date32Type),
            DataType::TimestampMicros => ordered!(goose_vector::TimestampMicrosType),
            DataType::Boolean => ordered!(goose_vector::BooleanType),
            DataType::Utf8 => ordered!(goose_vector::Utf8Type),
            DataType::Binary => ordered!(goose_vector::concrete::BinaryType),
            _ => {}
        }
    }
    crate::vectorize::eval_masked_scalar(args, active, out_type, len, |row| {
        let values = row.iter().filter(|v| !v.is_null());
        let result = if greatest { values.max() } else { values.min() };
        Ok(result
            .cloned()
            .unwrap_or_else(|| ScalarValue::Null(out_type.clone())))
    })
}

fn zero_scalar_for(dt: &DataType) -> exn::Result<ScalarValue, FunctionError> {
    Ok(match dt {
        DataType::Null | DataType::Int64 => ScalarValue::Int64(0),
        DataType::Int8 => ScalarValue::Int8(0),
        DataType::Int16 => ScalarValue::Int16(0),
        DataType::Int32 => ScalarValue::Int32(0),
        DataType::UInt8 => ScalarValue::UInt8(0),
        DataType::UInt16 => ScalarValue::UInt16(0),
        DataType::UInt32 => ScalarValue::UInt32(0),
        DataType::UInt64 => ScalarValue::UInt64(0),
        DataType::Float32 => ScalarValue::Float32(0.0),
        DataType::Float64 => ScalarValue::Float64(0.0),
        DataType::Decimal(p, s) => ScalarValue::Decimal128(0, *p, *s),
        other => exn::bail!(FunctionError::type_mismatch(format!(
            "ZEROIFNULL expects a numeric argument, got {other}"
        ))),
    })
}

fn eval_zero_if_null(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let dt = arg.data_type();
    if dt == DataType::Null {
        return mask_vector(&Vector::new_constant(ScalarValue::Int64(0), len), active);
    }
    if let Vector::Constant(c) = arg {
        return if c.value().is_null() {
            mask_vector(&Vector::new_constant(zero_scalar_for(&dt)?, len), active)
        } else {
            mask_vector(arg, active)
        };
    }
    if !arg.may_have_nulls() {
        return mask_vector(arg, active);
    }
    goose_vector::with_number_types!(|T| {
        if dt == <T as ConcreteType>::default_data_type() {
            let input = arg.view::<T>().expect("numeric type");
            let mut builder = <T as ConcreteType>::Builder::with_capacity(len);
            for row in 0..len {
                if active.is_some_and(|sel| !sel.is_selected(row)) {
                    builder.append_null();
                } else {
                    builder.append(input.get(row).unwrap_or_default());
                }
            }
            return Ok(Vector::Flat(builder.finish()));
        }
    });
    if let DataType::Decimal(p, s) = dt {
        let input = arg.view::<Decimal128Type>().expect("decimal type");
        let mut builder = <Decimal128Type as ConcreteType>::Builder::with_capacity_and_meta(
            len,
            DecimalMeta::new(p, s),
        );
        for row in 0..len {
            if active.is_some_and(|sel| !sel.is_selected(row)) {
                builder.append_null();
            } else {
                builder.append(input.get(row).unwrap_or(Decimal128(0)));
            }
        }
        return Ok(Vector::Flat(builder.finish()));
    }
    exn::bail!(FunctionError::type_mismatch(format!(
        "ZEROIFNULL expects a numeric argument, got {dt}"
    )))
}

fn eval_null_if_zero(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let dt = arg.data_type();
    if dt == DataType::Null || matches!(arg, Vector::Constant(c) if c.value().is_null()) {
        return Ok(Vector::new_null(dt, len));
    }
    goose_vector::with_number_types!(|T| {
        if dt == <T as ConcreteType>::default_data_type() {
            let input = arg.view::<T>().expect("numeric type");
            return Ok(vectorize_1_nullable::<T, T, _>(input, active, (), |v| {
                let v = v?;
                let zero = <T as ConcreteType>::Datum::default();
                (v.0 != zero.0).then_some(v)
            }));
        }
    });
    if let DataType::Decimal(p, s) = dt {
        let input = arg.view::<Decimal128Type>().expect("decimal type");
        return Ok(vectorize_1_nullable::<Decimal128Type, Decimal128Type, _>(
            input,
            active,
            DecimalMeta::new(p, s),
            |v| {
                let v = v?;
                (v.0 != 0).then_some(v)
            },
        ));
    }
    exn::bail!(FunctionError::type_mismatch(format!(
        "NULLIFZERO expects a numeric argument, got {dt}"
    )))
}

fn eval_float_predicate(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
    is_nan: bool,
) -> exn::Result<Vector, FunctionError> {
    let dt = arg.data_type();
    if dt == DataType::Null || matches!(arg, Vector::Constant(c) if c.value().is_null()) {
        return Ok(Vector::new_null(DataType::Boolean, len));
    }
    match dt {
        DataType::Float32 => {
            let input = arg.view::<Float32Type>().expect("Float32");
            Ok(vectorize_1::<Float32Type, BooleanType, _>(
                input,
                active,
                (),
                |x| {
                    if is_nan {
                        x.0.is_nan()
                    } else {
                        x.0.is_infinite()
                    }
                },
            ))
        }
        DataType::Float64 => {
            let input = arg.view::<Float64Type>().expect("Float64");
            Ok(vectorize_1::<Float64Type, BooleanType, _>(
                input,
                active,
                (),
                |x| {
                    if is_nan {
                        x.0.is_nan()
                    } else {
                        x.0.is_infinite()
                    }
                },
            ))
        }
        dt if dt.is_numeric() => {
            if !arg.may_have_nulls() {
                return mask_vector(
                    &Vector::new_constant(ScalarValue::Boolean(false), len),
                    active,
                );
            }
            let nulls = arg.null_bitmap();
            let mut builder = <BooleanType as ConcreteType>::Builder::with_capacity(len);
            for row in 0..len {
                if active.is_none_or(|sel| sel.is_selected(row))
                    && nulls.as_ref().is_none_or(|m| m.is_set(row))
                {
                    builder.append(false);
                } else {
                    builder.append_null();
                }
            }
            Ok(Vector::Flat(builder.finish()))
        }
        other => exn::bail!(FunctionError::type_mismatch(format!(
            "{} expects a numeric argument, got {other}",
            if is_nan { "IS_NAN" } else { "IS_INF" }
        ))),
    }
}

#[inline]
fn two_sum(a: f64, b: f64) -> (f64, f64) {
    let s = a + b;
    let bb = s - a;
    let err = (a - (s - bb)) + (b - bb);
    (s, err)
}

#[inline]
fn two_diff(a: f64, b: f64) -> (f64, f64) {
    let s = a - b;
    let bb = s - a;
    let err = (a - (s - bb)) - (b + bb);
    (s, err)
}

#[inline]
fn two_prod(a: f64, b: f64) -> (f64, f64) {
    let p = a * b;
    let err = a.mul_add(b, -p);
    (p, err)
}

#[inline]
fn dd_mul_nonneg_i64(a: (f64, f64), n: i64) -> (f64, f64) {
    debug_assert!(n >= 0);
    let n_hi = ((n >> 32) as f64) * 4_294_967_296.0;
    let n_lo = (n as u32) as f64;
    let (p1, e1) = two_prod(a.0, n_hi);
    let (p2, e2) = two_prod(a.0, n_lo);
    let (s1, s2) = two_sum(p1, p2);
    let lo = e1 + e2 + s2 + a.1 * (n_hi + n_lo);
    two_sum(s1, lo)
}

#[inline]
fn dd_lt(a: (f64, f64), b: (f64, f64)) -> bool {
    a.0 < b.0 || (a.0 == b.0 && a.1 < b.1)
}

/// Computes bucket `k` in `1..=count` satisfying exact `(k - 1) * span <= d * count < k * span`
/// where `d = num_a - num_b >= 0` and `span = span_a - span_b > d`.
fn width_bucket_exact(
    mut num_a: f64,
    mut num_b: f64,
    mut span_a: f64,
    mut span_b: f64,
    count: i64,
) -> i64 {
    if !(span_a - span_b).is_finite() {
        num_a *= 0.5;
        num_b *= 0.5;
        span_a *= 0.5;
        span_b *= 0.5;
    }
    let mut d = two_diff(num_a, num_b);
    let mut span = two_diff(span_a, span_b);
    // Normalize both `d` and `span` by exact powers of two so products with `count`
    // (up to `i64::MAX`) never overflow `f64::MAX` or underflow into subnormals.
    const POW2_NEG512: f64 = f64::from_bits(((1023i64 - 512) as u64) << 52);
    const POW2_POS512: f64 = f64::from_bits(((1023i64 + 512) as u64) << 52);
    while span.0 > 1e100 {
        d.0 *= POW2_NEG512;
        d.1 *= POW2_NEG512;
        span.0 *= POW2_NEG512;
        span.1 *= POW2_NEG512;
    }
    while span.0 > 0.0 && span.0 < 1e-100 {
        d.0 *= POW2_POS512;
        d.1 *= POW2_POS512;
        span.0 *= POW2_POS512;
        span.1 *= POW2_POS512;
    }

    let est = ((d.0 * (count as f64)) / span.0).floor();
    let mut bucket = if !est.is_finite() || est >= (count as f64) {
        count
    } else if est <= 0.0 {
        1
    } else {
        (est as i64).saturating_add(1).clamp(1, count)
    };

    let lhs = dd_mul_nonneg_i64(d, count);
    while bucket > 1 && dd_lt(lhs, dd_mul_nonneg_i64(span, bucket - 1)) {
        bucket -= 1;
    }
    while bucket < count && !dd_lt(lhs, dd_mul_nonneg_i64(span, bucket)) {
        bucket += 1;
    }
    bucket
}

fn width_bucket_one(x: f64, b1: f64, b2: f64, count: i64) -> exn::Result<Int64, FunctionError> {
    if count <= 0 {
        exn::bail!(FunctionError::invalid_sql(
            "WIDTH_BUCKET count must be positive"
        ));
    }
    if !b1.is_finite() || !b2.is_finite() || b1 == b2 {
        exn::bail!(FunctionError::invalid_sql(
            "WIDTH_BUCKET bounds must be finite and distinct"
        ));
    }
    if b1 < b2 {
        if x.is_nan() || x >= b2 {
            let hi = count
                .checked_add(1)
                .ok_or_else(|| FunctionError::overflow("WIDTH_BUCKET overflow"))?;
            return Ok(Int64(hi));
        }
        if x < b1 {
            return Ok(Int64(0));
        }
        Ok(Int64(width_bucket_exact(x, b1, b2, b1, count)))
    } else {
        if x.is_nan() || x > b1 {
            return Ok(Int64(0));
        }
        if x <= b2 {
            let hi = count
                .checked_add(1)
                .ok_or_else(|| FunctionError::overflow("WIDTH_BUCKET overflow"))?;
            return Ok(Int64(hi));
        }
        Ok(Int64(width_bucket_exact(b1, x, b1, b2, count)))
    }
}

fn eval_width_bucket(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let invalid = || FunctionError::type_mismatch("Invalid arguments for WIDTH_BUCKET");
    let xs = args[0].view::<Float64Type>().ok_or_else(invalid)?;
    let b1s = args[1].view::<Float64Type>().ok_or_else(invalid)?;
    let b2s = args[2].view::<Float64Type>().ok_or_else(invalid)?;
    let counts = args[3].view::<Int64Type>().ok_or_else(invalid)?;
    if args.iter().all(|v| matches!(v, Vector::Constant(_))) {
        let Some(((x, b1), (b2, c))) = xs.get(0).zip(b1s.get(0)).zip(b2s.get(0).zip(counts.get(0)))
        else {
            return Ok(Vector::new_null(DataType::Int64, len));
        };
        let res = width_bucket_one(x.0, b1.0, b2.0, c.0)?;
        return mask_vector(
            &Vector::new_constant(ScalarValue::Int64(res.0), len),
            active,
        );
    }
    let mut builder = <Int64Type as ConcreteType>::Builder::with_capacity(len);
    for row in 0..len {
        if active.is_some_and(|sel| !sel.is_selected(row)) {
            builder.append_null();
            continue;
        }
        let Some(((x, b1), (b2, c))) = xs
            .get(row)
            .zip(b1s.get(row))
            .zip(b2s.get(row).zip(counts.get(row)))
        else {
            builder.append_null();
            continue;
        };
        builder.append(width_bucket_one(x.0, b1.0, b2.0, c.0)?);
    }
    Ok(Vector::Flat(builder.finish()))
}

fn eval_random(active: Option<&SelectivityVector>, len: usize) -> Vector {
    let mut rng =
        crate::crypto::BatchRng::new(goose_ir::runtime::EntropyDomain::Named("sql_random"));
    let mut builder = <Float64Type as ConcreteType>::Builder::with_capacity(len);
    const SCALE: f64 = 1.0 / ((1u64 << 53) as f64);
    for row in 0..len {
        if active.is_some_and(|sel| !sel.is_selected(row)) {
            builder.append_null();
        } else {
            let value = ((rng.next_u64() >> 11) as f64) * SCALE;
            builder.append(Float64(value));
        }
    }
    Vector::Flat(builder.finish())
}

pub(crate) fn eval_numeric_func(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    use ScalarFunc::*;
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    if func == Pi {
        return mask_vector(
            &Vector::new_constant(ScalarValue::Float64(std::f64::consts::PI), len),
            active,
        );
    }
    if func == Random {
        return Ok(eval_random(active, len));
    }
    if func == ZeroIfNull {
        return eval_zero_if_null(args[0], active, len);
    }
    if func == NullIfZero {
        return eval_null_if_zero(args[0], active, len);
    }
    if matches!(func, IsNan | IsInf) {
        return eval_float_predicate(args[0], active, len, func == IsNan);
    }
    if matches!(func, Greatest | Least) {
        return eval_extrema(args, active, out_type, len, func == Greatest);
    }
    if args.iter().any(|v| {
        v.data_type() == DataType::Null || matches!(v, Vector::Constant(c) if c.value().is_null())
    }) {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    if func == WidthBucket {
        return eval_width_bucket(args, active, len);
    }
    let arg = args[0];
    let dt = arg.data_type();
    let invalid = || FunctionError::type_mismatch(format!("Invalid arguments for {func}"));
    if func == Sign {
        goose_vector::with_number_types!(|T| {
            if dt == <T as ConcreteType>::default_data_type() {
                let input = arg.view::<T>().ok_or_else(invalid)?;
                return Ok(vectorize_1::<T, Int32Type, _>(input, active, (), |x| {
                    // Both comparisons are false for NaN and for either signed zero.
                    Int32(i32::from(x.0 > Default::default()) - i32::from(x.0 < Default::default()))
                }));
            }
        });
        let input = arg.view::<Decimal128Type>().ok_or_else(invalid)?;
        return Ok(vectorize_1::<Decimal128Type, Int32Type, _>(
            input,
            active,
            (),
            |x| Int32(x.0.signum() as i32),
        ));
    }
    if matches!(func, Floor | Ceil | Trunc) {
        macro_rules! round_float {
            ($ty:ident, $kind:ident) => {{
                let input = arg.view::<goose_vector::$ty>().ok_or_else(invalid)?;
                vectorize_1::<goose_vector::$ty, goose_vector::$ty, _>(input, active, (), |x| {
                    goose_vector::$kind(match func {
                        Floor => x.0.floor(),
                        Ceil => x.0.ceil(),
                        _ => x.0.trunc(),
                    })
                })
            }};
        }
        return Ok(match dt {
            dt if dt.is_integer() => return mask_vector(arg, active),
            DataType::Float32 => round_float!(Float32Type, Float32),
            DataType::Float64 => round_float!(Float64Type, Float64),
            DataType::Decimal(p, s) => {
                let input = arg.view::<Decimal128Type>().ok_or_else(invalid)?;
                let factor = 10_i128.pow(s as u32);
                vectorize_1_fallible::<Decimal128Type, Decimal128Type, _>(
                    input,
                    active,
                    DecimalMeta::new(p, 0),
                    |x| {
                        let rounded = match func {
                            Floor => x.0.div_euclid(factor),
                            Ceil => {
                                x.0.div_euclid(factor) + i128::from(x.0.rem_euclid(factor) != 0)
                            }
                            _ => x.0 / factor,
                        };
                        goose_ir::decimal::checked_coefficient(rounded, p, 0)
                            .map(Decimal128)
                            .map_err(|e| FunctionError::from_ir(e).into())
                    },
                )?
            }
            _ => exn::bail!(invalid()),
        });
    }
    let input = arg.view::<Float64Type>().ok_or_else(invalid)?;
    if func == Power {
        let exponent = args[1].view::<Float64Type>().ok_or_else(invalid)?;
        return vectorize_2_fallible::<Float64Type, Float64Type, Float64Type, _>(
            input,
            exponent,
            active,
            (),
            |Float64(base), Float64(exp)| {
                if base < 0.0 && exp.is_finite() && exp.fract() != 0.0 {
                    exn::bail!(FunctionError::invalid_sql(
                        "POWER expects an integral exponent for a negative base"
                    ));
                }
                Ok(Float64(base.powf(exp)))
            },
        );
    }
    if func == Log {
        let value = args[1].view::<Float64Type>().ok_or_else(invalid)?;
        return vectorize_2_fallible::<Float64Type, Float64Type, Float64Type, _>(
            input,
            value,
            active,
            (),
            |Float64(base), Float64(x)| {
                if base <= 0.0 || base == 1.0 {
                    exn::bail!(FunctionError::invalid_sql(
                        "LOG base must be positive and not equal to 1"
                    ));
                }
                if x <= 0.0 {
                    exn::bail!(FunctionError::invalid_sql(
                        "LOG expects a positive argument"
                    ));
                }
                Ok(Float64(x.log(base)))
            },
        );
    }
    if func == Div0 {
        let divisor = args[1].view::<Float64Type>().ok_or_else(invalid)?;
        return Ok(vectorize_2::<Float64Type, Float64Type, Float64Type, _>(
            input,
            divisor,
            active,
            (),
            |Float64(a), Float64(b)| Float64(if b == 0.0 { 0.0 } else { a / b }),
        ));
    }
    if func == Atan2 {
        let x = args[1].view::<Float64Type>().ok_or_else(invalid)?;
        return Ok(vectorize_2::<Float64Type, Float64Type, Float64Type, _>(
            input,
            x,
            active,
            (),
            |Float64(y), Float64(x)| Float64(y.atan2(x)),
        ));
    }
    vectorize_1_fallible::<Float64Type, Float64Type, _>(input, active, (), |Float64(x)| {
        Ok(Float64(match func {
            Sqrt if x < 0.0 => exn::bail!(FunctionError::invalid_sql(
                "SQRT expects a non-negative argument"
            )),
            Ln | Log10 | Log2 if x <= 0.0 => exn::bail!(FunctionError::invalid_sql(format!(
                "{func} expects a positive argument"
            ))),
            Asin | Acos if !x.is_nan() && !(-1.0..=1.0).contains(&x) => {
                exn::bail!(FunctionError::invalid_sql(format!(
                    "{func} expects an argument in [-1, 1]"
                )))
            }
            Sqrt => x.sqrt(),
            Cbrt => x.cbrt(),
            Exp => x.exp(),
            Ln => x.ln(),
            Log10 => x.log10(),
            Log2 => x.log2(),
            Sin => x.sin(),
            Cos => x.cos(),
            Tan => x.tan(),
            Asin => x.asin(),
            Acos => x.acos(),
            Atan => x.atan(),
            Degrees => x.to_degrees(),
            Radians => x.to_radians(),
            _ => exn::bail!(invalid()),
        }))
    })
}
