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

//! Self-contained reference semantics for scalar functions and numeric casts.
//!
//! The oracle evaluates these instead of the engine's function kernels, so a kernel defect
//! cannot hide behind shared code. The references encode the intended SQL semantics; the unit
//! tests check that the engine agrees and that every argument type the binder produces for a
//! modeled function is covered. The few unmodeled inputs listed in the tests' expected
//! fallbacks (Variant values, text compared with a date, and the text form of dates outside
//! years 0000-9999) return `None`, and the caller then uses the function registry.
//!
//! [`cast`] models integer-to-integer, float-to-integer and text-to-number conversions. Every
//! other cast, including those the binder inserts to coerce function arguments, still uses
//! [`ScalarValue::cast_to`], which the engine shares.

mod compare;
mod numeric;
mod string;
mod temporal;

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;

#[cfg(feature = "test-utils")]
pub use self::compare::compare;
#[cfg(feature = "test-utils")]
pub use self::temporal::civil;
#[cfg(feature = "test-utils")]
pub use self::temporal::days_from_civil;
use crate::TestUtilError;

pub(crate) type Reference = exn::Result<Option<ScalarValue>, TestUtilError>;

/// Evaluates `func` without the function registry, or returns `None` for unmodeled inputs.
pub(crate) fn reference_scalar(
    func: ScalarFunc,
    values: &[ScalarValue],
    target: &DataType,
) -> Reference {
    use ScalarFunc::*;
    match func {
        Round => numeric::scalar_round(values, target).map(Some),
        Abs | Ceil | Floor | Trunc | Sign => numeric::numeric_unary(func, values, target),
        Sqrt | Exp | Ln | Log10 | Log2 | Power => numeric::float_math(func, values, target),
        NullIf => compare::null_if(values, target),
        Greatest | Least => compare::extreme(func == Greatest, values, target),
        Concat | ConcatStrict | ConcatWs => string::concat(func, values, target),
        Upper | Lower | Length | OctetLength | StartsWith | EndsWith | Contains => {
            string::basic_text(func, values, target)
        }
        Trim | Ltrim | Rtrim | Substring | Replace | Translate | Left | Right | Reverse
        | Repeat | SplitPart | Strpos | Lpad | Rpad => string::text(func, values, target),
        ExtractYear | ExtractMonth | ExtractDay | DatePart | DateTrunc | DateDiff | DateAdd => {
            temporal::temporal(func, values, target)
        }
        _ => Ok(None),
    }
}

/// Casts with the reference rules for integer, float-to-integer and text-to-number
/// conversions, and with [`ScalarValue::cast_to`] for every other pair.
pub(crate) fn cast(
    value: &ScalarValue,
    target: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    reference_cast(value, target)
        .unwrap_or_else(|| value.cast_to(target).map_err(TestUtilError::from_ir))
}

pub fn reference_cast(
    value: &ScalarValue,
    target: &DataType,
) -> Option<exn::Result<ScalarValue, TestUtilError>> {
    let invalid = || {
        let message = format!("Cannot cast {value} to {target}");
        Err(TestUtilError::type_mismatch(message).into())
    };
    let parsed = match (value, target) {
        (ScalarValue::Utf8(text), DataType::Float64) => {
            text.trim().parse().map(ScalarValue::Float64).ok()
        }
        (ScalarValue::Utf8(text), DataType::Float32) => {
            text.trim().parse().map(ScalarValue::Float32).ok()
        }
        _ => return integer_cast(value, target, invalid),
    };
    Some(parsed.map_or_else(invalid, Ok))
}

fn integer_cast(
    value: &ScalarValue,
    target: &DataType,
    invalid: impl Fn() -> exn::Result<ScalarValue, TestUtilError>,
) -> Option<exn::Result<ScalarValue, TestUtilError>> {
    let (min, max) = integer_range(target)?;
    // `None` marks a value outside the target's range.
    let number = match value {
        ScalarValue::Float32(x) => round_to_integer(f64::from(*x)),
        ScalarValue::Float64(x) => round_to_integer(*x),
        ScalarValue::Utf8(text) => match parse_integer(text, min, max) {
            Err(false) => return Some(invalid()),
            parsed => parsed.ok(),
        },
        other => Some(integer(other)?),
    };
    Some(match number {
        Some(n) if (min..=max).contains(&n) => Ok(integer_value(n, target)),
        _ => Err(TestUtilError::overflow(format!("{value} overflows {target}")).into()),
    })
}

/// Rounds half away from zero; `None` for non-finite input. The `2^100` cutoff lies far
/// outside every 64-bit integer range, so it only keeps the conversion to `i128` exact.
fn round_to_integer(x: f64) -> Option<i128> {
    if !x.is_finite() {
        return None;
    }
    let rounded = x.round();
    Some(if rounded.abs() >= 2f64.powi(100) {
        i128::MAX
    } else {
        rounded as i128
    })
}

/// Parses SQL integer text: surrounding whitespace, an optional sign and ASCII digits.
/// Malformed text is invalid input (`Err(false)`) even when its leading digits already exceed
/// the target, as is a minus sign for an unsigned target, including `-0`: unsigned text has no
/// sign to negate. A well-formed number outside `min..=max` overflows (`Err(true)`).
fn parse_integer(text: &str, min: i128, max: i128) -> Result<i128, bool> {
    let text = text.trim();
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    if digits.is_empty()
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
        || negative && min == 0
    {
        return Err(false);
    }
    let bound = max.max(-min);
    let mut magnitude = 0i128;
    for byte in digits.bytes() {
        magnitude = magnitude * 10 + i128::from(byte - b'0');
        if magnitude > bound {
            return Err(true);
        }
    }
    let value = if negative { -magnitude } else { magnitude };
    if (min..=max).contains(&value) {
        Ok(value)
    } else {
        Err(true)
    }
}

fn integer(value: &ScalarValue) -> Option<i128> {
    Some(match *value {
        ScalarValue::Int8(x) => x.into(),
        ScalarValue::Int16(x) => x.into(),
        ScalarValue::Int32(x) => x.into(),
        ScalarValue::Int64(x) => x.into(),
        ScalarValue::UInt8(x) => x.into(),
        ScalarValue::UInt16(x) => x.into(),
        ScalarValue::UInt32(x) => x.into(),
        ScalarValue::UInt64(x) => x.into(),
        _ => return None,
    })
}

fn integer_range(data_type: &DataType) -> Option<(i128, i128)> {
    Some(match data_type {
        DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::Int64 => (i64::MIN.into(), i64::MAX.into()),
        DataType::UInt8 => (0, u8::MAX.into()),
        DataType::UInt16 => (0, u16::MAX.into()),
        DataType::UInt32 => (0, u32::MAX.into()),
        DataType::UInt64 => (0, u64::MAX.into()),
        _ => return None,
    })
}

/// Builds an integer of `data_type` from a value already checked against [`integer_range`].
fn integer_value(n: i128, data_type: &DataType) -> ScalarValue {
    match data_type {
        DataType::Int8 => ScalarValue::Int8(n as i8),
        DataType::Int16 => ScalarValue::Int16(n as i16),
        DataType::Int32 => ScalarValue::Int32(n as i32),
        DataType::Int64 => ScalarValue::Int64(n as i64),
        DataType::UInt8 => ScalarValue::UInt8(n as u8),
        DataType::UInt16 => ScalarValue::UInt16(n as u16),
        DataType::UInt32 => ScalarValue::UInt32(n as u32),
        DataType::UInt64 => ScalarValue::UInt64(n as u64),
        _ => unreachable!("integer target"),
    }
}

fn null(target: &DataType) -> Reference {
    Ok(Some(ScalarValue::Null(target.clone())))
}
