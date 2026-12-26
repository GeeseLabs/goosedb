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

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;

use super::Reference;
use super::integer;
use super::integer_range;
use super::integer_value;
use super::null;
use crate::TestUtilError;

pub(super) fn numeric_unary(
    func: ScalarFunc,
    values: &[ScalarValue],
    target: &DataType,
) -> Reference {
    use ScalarFunc::*;
    let [value] = values else {
        return Ok(None);
    };
    if value.is_null() {
        // ABS keeps the input's typed NULL; the rounding functions report the bound type.
        return if func == Abs {
            Ok(Some(value.clone()))
        } else {
            null(target)
        };
    }
    let float = |x: f64| match func {
        Abs => x.abs(),
        Ceil => x.ceil(),
        Floor => x.floor(),
        _ => x.trunc(),
    };
    let result = match value {
        _ if func == Sign => ScalarValue::Int32(match value {
            ScalarValue::Float32(x) => float_sign(f64::from(*x)),
            ScalarValue::Float64(x) => float_sign(*x),
            ScalarValue::Decimal128(c, ..) => c.signum() as i32,
            other => match integer(other) {
                Some(n) => n.signum() as i32,
                None => return Ok(None),
            },
        }),
        // Every f32 widens to f64 exactly, and these operations are exact on both.
        ScalarValue::Float32(x) => ScalarValue::Float32(float(f64::from(*x)) as f32),
        ScalarValue::Float64(x) => ScalarValue::Float64(float(*x)),
        ScalarValue::Decimal128(c, p, s) if func == Abs => ScalarValue::Decimal128(
            c.checked_abs()
                .ok_or_else(|| TestUtilError::overflow("Decimal abs overflow"))?,
            *p,
            *s,
        ),
        ScalarValue::Decimal128(c, _, s) if (0..=38).contains(s) => {
            // The result has scale 0 and the precision the binder assigned.
            let DataType::Decimal(precision, 0) = *target else {
                return Ok(None);
            };
            let unit = 10i128.pow(*s as u32);
            let (whole, fraction) = (c / unit, c % unit);
            let rounded = match func {
                Floor if fraction < 0 => whole - 1,
                Ceil if fraction > 0 => whole + 1,
                _ => whole,
            };
            if rounded.unsigned_abs() >= 10u128.pow(u32::from(precision.min(38))) {
                exn::bail!(TestUtilError::overflow(format!(
                    "{rounded} overflows {target}"
                )));
            }
            ScalarValue::Decimal128(rounded, precision, 0)
        }
        other => match (integer(other), integer_range(&other.data_type())) {
            // The magnitude of a signed minimum exceeds the type's maximum.
            (Some(n), Some((min, max))) if func == Abs && min < 0 => {
                if n.abs() > max {
                    exn::bail!(TestUtilError::overflow("Integer abs overflow"));
                }
                integer_value(n.abs(), &other.data_type())
            }
            (Some(_), _) => other.clone(),
            _ => return Ok(None),
        },
    };
    Ok(Some(result))
}

/// SIGN(NaN) is 0: NaN is neither positive nor negative, and the result type has no NaN.
fn float_sign(x: f64) -> i32 {
    if x > 0.0 {
        1
    } else if x < 0.0 {
        -1
    } else {
        0
    }
}

pub(super) fn float_math(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    use ScalarFunc::*;
    if values.iter().any(ScalarValue::is_null) {
        return null(target);
    }
    let domain = |message: &str| -> Reference {
        Err(TestUtilError::invalid_sql(format!("{func}: {message}")).into())
    };
    let result = match (func, values) {
        (Power, [ScalarValue::Float64(base), ScalarValue::Float64(exponent)]) => {
            if *base < 0.0 && exponent.is_finite() && exponent.trunc() != *exponent {
                return domain("a negative base needs an integral exponent");
            }
            base.powf(*exponent)
        }
        (Sqrt, [ScalarValue::Float64(x)]) if *x < 0.0 => return domain("negative argument"),
        (Ln | Log10 | Log2, [ScalarValue::Float64(x)]) if *x <= 0.0 => {
            return domain("non-positive argument");
        }
        (Sqrt, [ScalarValue::Float64(x)]) => x.sqrt(),
        (Exp, [ScalarValue::Float64(x)]) => x.exp(),
        (Ln, [ScalarValue::Float64(x)]) => x.ln(),
        (Log10, [ScalarValue::Float64(x)]) => x.log10(),
        (Log2, [ScalarValue::Float64(x)]) => x.log2(),
        _ => return Ok(None),
    };
    Ok(Some(ScalarValue::Float64(result)))
}

pub(super) fn scalar_round(
    values: &[ScalarValue],
    target: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    if values.iter().any(ScalarValue::is_null) {
        return Ok(ScalarValue::Null(target.clone()));
    }
    let digits = match values.get(1) {
        Some(ScalarValue::Int64(value)) => *value,
        None => 0,
        _ => exn::bail!(TestUtilError::type_mismatch("ROUND digits must be BIGINT")),
    };
    let source = &values[0];
    if let Some((value, scale)) = goose_ir::decimal::coefficient(source) {
        let places = i64::from(scale).saturating_sub(digits);
        if places <= 0 {
            return source.cast_to(target).map_err(TestUtilError::from_ir);
        }
        let (rounded, units) = if places > 38 {
            (0, 0)
        } else {
            let step = 10i128.pow(places as u32);
            let q = value / step;
            let increment = (value % step).unsigned_abs() * 2 >= step as u128;
            (q + i128::from(increment) * value.signum(), digits)
        };
        let out_scale = match target {
            DataType::Decimal(_, scale) => *scale,
            _ => 0,
        };
        let coefficient = if rounded == 0 {
            0
        } else if units < 0 {
            let multiplier = 10i128
                .checked_pow((i64::from(out_scale) - units) as u32)
                .ok_or_else(|| TestUtilError::overflow("ROUND overflow"))?;
            rounded
                .checked_mul(multiplier)
                .ok_or_else(|| TestUtilError::overflow("ROUND overflow"))?
        } else {
            goose_ir::decimal::rescale(rounded, units as i8, out_scale)
                .map_err(TestUtilError::from_ir)?
        };
        return if let DataType::Decimal(p, s) = target {
            goose_ir::decimal::checked(coefficient, *p, *s).map_err(TestUtilError::from_ir)
        } else {
            ScalarValue::from_integer(coefficient, target).map_err(TestUtilError::from_ir)
        };
    }
    let ScalarValue::Float64(value) = source
        .cast_to(&DataType::Float64)
        .map_err(TestUtilError::from_ir)?
    else {
        unreachable!("numeric ROUND input");
    };
    let magnitude = value.abs();
    // NaN and infinities round to themselves at every precision.
    let result = if digits > 308 || !value.is_finite() {
        magnitude
    } else if digits < -308 {
        0.0
    } else {
        let factor = 10f64.powi(digits.unsigned_abs() as i32);
        let scaled = if digits >= 0 {
            magnitude * factor
        } else {
            magnitude / factor
        };
        if !scaled.is_finite() {
            magnitude
        } else {
            let floor = scaled.floor();
            let half = floor + 0.5;
            let up = if scaled != half {
                scaled > half
            } else if digits >= 0 {
                magnitude.mul_add(factor, -half) >= 0.0
            } else {
                (-half).mul_add(factor, magnitude) >= 0.0
            };
            let rounded = floor + f64::from(u8::from(up));
            if digits >= 0 {
                rounded / factor
            } else {
                rounded * factor
            }
        }
    };
    ScalarValue::Float64(result.copysign(value))
        .cast_to(target)
        .map_err(TestUtilError::from_ir)
}
