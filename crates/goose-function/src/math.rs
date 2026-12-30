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

//! Scalar math and numeric functions (`ROUND`, `FLOOR`, `CEIL`, `TRUNC`, trig, `WIDTH_BUCKET`,
//! `GREATEST`, `LEAST`, `ZEROIFNULL`, `NULLIFZERO`, `RANDOM`).

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::decimal::compare_float_sum;
use goose_ir::decimal::round_f64;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::BooleanType;
use goose_vector::ConcreteFlatVectorBuilder;
use goose_vector::ConcreteType;
use goose_vector::Decimal128;
use goose_vector::Decimal128Type;
use goose_vector::DecimalMeta;
use goose_vector::FlatVector;
use goose_vector::Float32Type;
use goose_vector::Float64;
use goose_vector::Float64Type;
use goose_vector::InfallibleFlatVectorBuilder;
use goose_vector::Int32;
use goose_vector::Int32Type;
use goose_vector::Int64;
use goose_vector::Int64Type;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::bitmap::combine_nulls;

use crate::error::FunctionError;
use crate::kernels::FloatCanonical;
use crate::kernels::cast_vector;
use crate::kernels::cast_vector_with_active;
use crate::kernels::mask_vector;
use crate::vectorize::eval_masked_scalar;
use crate::vectorize::vectorize_1;
use crate::vectorize::vectorize_1_fallible;
use crate::vectorize::vectorize_1_nullable;
use crate::vectorize::vectorize_2;
use crate::vectorize::vectorize_2_fallible;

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

enum RoundDigits {
    Fixed(i64),
    Column {
        values: AlignedBuffer<i64>,
        valid: Option<Bitmap>,
    },
}

fn round_values<T: Copy + Default + Send + Sync + 'static>(
    source: &[T],
    valid: Option<&Bitmap>,
    digits: &RoundDigits,
    mut round: impl FnMut(T, i64) -> exn::Result<T, FunctionError>,
) -> exn::Result<(AlignedBuffer<T>, Option<Bitmap>), FunctionError> {
    let mut out = MutableBuffer::with_capacity(source.len());
    macro_rules! apply {
        ($valid:expr, |$i:ident| $digits:expr) => {{
            let valid: Option<&Bitmap> = $valid;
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
            let validity = combine_nulls(valid, digit_valid.as_ref());
            apply!(validity.as_ref(), |row| values[row]);
            validity
        }
    };
    Ok((out.freeze(), validity))
}

/// Evaluates ROUND on typed values and either fixed or per-row precision.
pub(crate) fn eval_round(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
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
    let valid = combine_nulls(source.nulls(), if constant { None } else { active });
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
            &cast_vector_with_active(digits, valid.as_ref(), &DataType::Int64, false)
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
                        Ok((round_f64(f64::from(value), digits) as f32).canonicalize_nan())
                    })?;
                    FlatVector::Float32 { values, nulls }
                }
                FlatVector::Float64 { values, .. } => {
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        Ok(round_f64(value, digits).canonicalize_nan())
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
    let result = cast_vector(&result, &dt).map_err(FunctionError::from_vector)?;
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
            DataType::Boolean => ordered!(BooleanType),
            DataType::Utf8 => ordered!(goose_vector::Utf8Type),
            DataType::Binary => ordered!(goose_vector::concrete::BinaryType),
            _ => {}
        }
    }
    eval_masked_scalar(args, active, out_type, len, |row| {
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

// Use a floating estimate only to locate the boundary. Compare the original
// operands in units of 2^-1074 so even a subnormal residual keeps its sign.
fn width_bucket_exact(x: f64, start: f64, end: f64, count: i64) -> i64 {
    let span = end - start;
    let fraction = if span.is_finite() {
        (x - start) / span
    } else {
        (x * 0.5 - start * 0.5) / (end * 0.5 - start * 0.5)
    };
    // Two differences, division, count conversion and multiplication each
    // contribute at most one epsilon of the full range. Include rounding
    // of both endpoints. Usually both fall in the same bucket.
    let estimate = fraction * count as f64;
    let error = 8.0 * f64::EPSILON * count as f64;
    let mut low = (estimate - error).max(0.0) as i64;
    let mut high = ((estimate + error) as i64).min(count - 1);
    let before = |k: i64| {
        let order = compare_float_sum(
            [
                (x, count as u128),
                (-start, (count - k) as u128),
                (-end, k as u128),
            ],
            0,
        );
        if start < end {
            order.is_lt()
        } else {
            order.is_gt()
        }
    };
    while low < high {
        let mid = high - (high - low) / 2;
        if before(mid) {
            high = mid - 1;
        } else {
            low = mid;
        }
    }
    low + 1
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
        Ok(Int64(width_bucket_exact(x, b1, b2, count)))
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
        Ok(Int64(width_bucket_exact(x, b1, b2, count)))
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

pub(crate) fn eval_random_for_host(
    host: &goose_ir::GlobalContext,
    active: Option<&SelectivityVector>,
    len: usize,
) -> Vector {
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Vector::new_null(DataType::Float64, len);
    }
    let mut rng = crate::crypto::BatchRng::for_host(
        host,
        goose_ir::runtime::EntropyDomain::Named("sql_random"),
    );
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

fn eval_random(active: Option<&SelectivityVector>, len: usize) -> Vector {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    eval_random_for_host(&host, active, len)
}

pub(crate) fn eval_numeric_func(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    if func == ScalarFunc::Pi {
        return mask_vector(
            &Vector::new_constant(ScalarValue::Float64(std::f64::consts::PI), len),
            active,
        );
    }
    if func == ScalarFunc::Random {
        return Ok(eval_random(active, len));
    }
    if func == ScalarFunc::ZeroIfNull {
        return eval_zero_if_null(args[0], active, len);
    }
    if func == ScalarFunc::NullIfZero {
        return eval_null_if_zero(args[0], active, len);
    }
    if matches!(func, ScalarFunc::IsNan | ScalarFunc::IsInf) {
        return eval_float_predicate(args[0], active, len, func == ScalarFunc::IsNan);
    }
    if matches!(func, ScalarFunc::Greatest | ScalarFunc::Least) {
        return eval_extrema(args, active, out_type, len, func == ScalarFunc::Greatest);
    }
    if args.iter().any(|v| {
        v.data_type() == DataType::Null || matches!(v, Vector::Constant(c) if c.value().is_null())
    }) {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    if func == ScalarFunc::WidthBucket {
        return eval_width_bucket(args, active, len);
    }
    let arg = args[0];
    let dt = arg.data_type();
    let invalid = || FunctionError::type_mismatch(format!("Invalid arguments for {func}"));
    if func == ScalarFunc::Sign {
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
    if matches!(
        func,
        ScalarFunc::Floor | ScalarFunc::Ceil | ScalarFunc::Trunc
    ) {
        macro_rules! round_float {
            ($ty:ident, $kind:ident) => {{
                let input = arg.view::<goose_vector::$ty>().ok_or_else(invalid)?;
                vectorize_1::<goose_vector::$ty, goose_vector::$ty, _>(input, active, (), |x| {
                    goose_vector::$kind(
                        match func {
                            ScalarFunc::Floor => x.0.floor(),
                            ScalarFunc::Ceil => x.0.ceil(),
                            _ => x.0.trunc(),
                        }
                        .canonicalize_nan(),
                    )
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
                            ScalarFunc::Floor => x.0.div_euclid(factor),
                            ScalarFunc::Ceil => {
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
    if func == ScalarFunc::Power {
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
                Ok(Float64(base.powf(exp).canonicalize_nan()))
            },
        );
    }
    if func == ScalarFunc::Log {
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
                Ok(Float64(x.log(base).canonicalize_nan()))
            },
        );
    }
    if func == ScalarFunc::Div0 {
        let divisor = args[1].view::<Float64Type>().ok_or_else(invalid)?;
        return Ok(vectorize_2::<Float64Type, Float64Type, Float64Type, _>(
            input,
            divisor,
            active,
            (),
            |Float64(a), Float64(b)| {
                Float64(if b == 0.0 {
                    0.0
                } else {
                    (a / b).canonicalize_nan()
                })
            },
        ));
    }
    if func == ScalarFunc::Atan2 {
        let x = args[1].view::<Float64Type>().ok_or_else(invalid)?;
        return Ok(vectorize_2::<Float64Type, Float64Type, Float64Type, _>(
            input,
            x,
            active,
            (),
            |Float64(y), Float64(x)| Float64(y.atan2(x).canonicalize_nan()),
        ));
    }
    vectorize_1_fallible::<Float64Type, Float64Type, _>(input, active, (), |Float64(x)| {
        Ok(Float64(
            match func {
                ScalarFunc::Sqrt if x < 0.0 => exn::bail!(FunctionError::invalid_sql(
                    "SQRT expects a non-negative argument"
                )),
                ScalarFunc::Ln | ScalarFunc::Log10 | ScalarFunc::Log2 if x <= 0.0 => {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{func} expects a positive argument"
                    )))
                }
                ScalarFunc::Asin | ScalarFunc::Acos
                    if !x.is_nan() && !(-1.0..=1.0).contains(&x) =>
                {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{func} expects an argument in [-1, 1]"
                    )))
                }
                ScalarFunc::Sqrt => x.sqrt(),
                ScalarFunc::Cbrt => x.cbrt(),
                ScalarFunc::Exp => x.exp(),
                ScalarFunc::Ln => x.ln(),
                ScalarFunc::Log10 => x.log10(),
                ScalarFunc::Log2 => x.log2(),
                ScalarFunc::Sin => x.sin(),
                ScalarFunc::Cos => x.cos(),
                ScalarFunc::Tan => x.tan(),
                ScalarFunc::Asin => x.asin(),
                ScalarFunc::Acos => x.acos(),
                ScalarFunc::Atan => x.atan(),
                ScalarFunc::Degrees => x.to_degrees(),
                ScalarFunc::Radians => x.to_radians(),
                _ => exn::bail!(invalid()),
            }
            .canonicalize_nan(),
        ))
    })
}
