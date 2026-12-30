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

//! Fixed-point SQL arithmetic. A coefficient is signed and its scale is nonnegative.
use goose_common::IrError;
use goose_types::DataType;
use goose_types::decimal::compare;
use goose_types::decimal::parts;
use goose_types::decimal::rescale;
use goose_types::types::canonicalize_f64_nan;
use goose_value::ScalarValue;
use goose_value::decimal::coefficient;

use crate::expr::BinaryOp;

pub fn arithmetic_type(a: &DataType, op: BinaryOp, b: &DataType) -> Option<DataType> {
    if op == BinaryOp::IntDiv {
        if [a, b]
            .iter()
            .any(|t| parts(t).is_none() && **t != DataType::Null)
        {
            return None;
        }
        return if matches!(a, DataType::Decimal(..)) || matches!(b, DataType::Decimal(..)) {
            Some(DataType::Decimal(38, 0))
        } else {
            DataType::super_type(a, b)
        };
    }
    if op == BinaryOp::Div
        && [a, b]
            .iter()
            .all(|t| t.is_numeric() || **t == DataType::Null)
        && (a.is_integer()
            || b.is_integer()
            || matches!(a, DataType::Decimal(..))
            || matches!(b, DataType::Decimal(..)))
    {
        return Some(DataType::Float64);
    }
    if op.is_bitwise() {
        return DataType::super_type(a, b).filter(|dt| dt.is_integer() || *dt == DataType::Null);
    }
    if [a, b]
        .iter()
        .any(|dt| !dt.is_numeric() && **dt != DataType::Null)
    {
        return None;
    }
    if !matches!(a, DataType::Decimal(..)) && !matches!(b, DataType::Decimal(..)) {
        return DataType::super_type(a, b);
    }
    if a.is_float() || b.is_float() {
        return Some(DataType::Float64);
    }
    let (p, s) = parts(if *a == DataType::Null { b } else { a })?;
    let (q, t) = parts(if *b == DataType::Null { a } else { b })?;
    let scale = s.max(t);
    Some(match op {
        BinaryOp::Mul => DataType::Decimal((p + q + 1).min(38), (s + t).min(38)),
        BinaryOp::Mod => DataType::Decimal(
            ((p - s as u8).min(q - t as u8) + scale as u8).clamp(1, 38),
            scale,
        ),
        _ => DataType::Decimal(
            ((p - s as u8).max(q - t as u8) + scale as u8 + 1).min(38),
            scale,
        ),
    })
}

/// True division of two SQL integers, including mixed signed and unsigned widths.
#[inline]
pub fn integer_division(a: i128, b: i128) -> Result<f64, IrError> {
    if b == 0 {
        return Err(IrError::division_by_zero("Division by zero"));
    }
    let divisor = u64::try_from(b.unsigned_abs())
        .map_err(|_| IrError::overflow("Integer divisor exceeds UInt64"))?;
    let quotient = goose_types::decimal::integer_ratio(a, divisor);
    Ok(if b < 0 { -quotient } else { quotient })
}

pub fn arithmetic(a: &ScalarValue, op: BinaryOp, b: &ScalarValue) -> Result<ScalarValue, IrError> {
    let dt = arithmetic_type(&a.data_type(), op, &b.data_type())
        .ok_or_else(|| IrError::type_mismatch("Incompatible decimal operands"))?;
    if a.is_null() || b.is_null() {
        return Ok(ScalarValue::Null(dt));
    }
    if op == BinaryOp::Div
        && let (Some(x), Some(y)) = (a.as_integer(), b.as_integer())
    {
        return integer_division(x, y).map(ScalarValue::Float64);
    }
    if dt == DataType::Float64 {
        let (ScalarValue::Float64(x), ScalarValue::Float64(y)) = (a.cast_to(&dt)?, b.cast_to(&dt)?)
        else {
            unreachable!()
        };
        if op == BinaryOp::Div
            && coefficient(a).is_some()
            && coefficient(b).is_some_and(|(c, _)| c == 0)
        {
            return Err(IrError::division_by_zero("Division by zero"));
        }
        return Ok(ScalarValue::Float64(canonicalize_f64_nan(match op {
            BinaryOp::Add => x + y,
            BinaryOp::Sub => x - y,
            BinaryOp::Mul => x * y,
            BinaryOp::Div => x / y,
            BinaryOp::Mod => x % y,
            _ => return Err(IrError::type_mismatch("Expected arithmetic")),
        })));
    }
    let DataType::Decimal(p, s) = dt else {
        return Err(IrError::type_mismatch("Expected decimal result"));
    };
    let x = coefficient(a).ok_or_else(|| IrError::type_mismatch("Expected fixed-point operand"))?;
    let y = coefficient(b).ok_or_else(|| IrError::type_mismatch("Expected fixed-point operand"))?;
    Ok(ScalarValue::Decimal128(
        fixed_arithmetic(x, op, y, p, s)?,
        p,
        s,
    ))
}

/// Apply a bound arithmetic operation to scaled coefficients, checking the declared result
/// precision.
pub fn fixed_arithmetic(
    (x, sx): (i128, i8),
    op: BinaryOp,
    (y, sy): (i128, i8),
    p: u8,
    s: i8,
) -> Result<i128, IrError> {
    let value = match op {
        BinaryOp::IntDiv if s == 0 => Some(integer_quotient(x, y, i16::from(sy) - i16::from(sx))?),
        BinaryOp::Mul => x
            .checked_mul(y)
            .map(|v| rescale(v, sx + sy, s))
            .transpose()?,
        BinaryOp::Add | BinaryOp::Sub => rescale(x, sx, s)
            .ok()
            .zip(rescale(y, sy, s).ok())
            .and_then(|(x, y)| {
                if op == BinaryOp::Add {
                    x.checked_add(y)
                } else {
                    x.checked_sub(y)
                }
            }),
        BinaryOp::Mod => {
            if y == 0 {
                return Err(IrError::division_by_zero("Modulo by zero"));
            }
            if sx >= sy {
                Some(rescale(y, sy, s).map_or(x, |d| x % d))
            } else {
                let mut rem = x % y;
                for _ in sx..sy {
                    let (_, next) = next_quotient_digit(rem.unsigned_abs(), y.unsigned_abs());
                    rem = (next as i128) * rem.signum();
                }
                Some(rem)
            }
        }
        _ => return Err(IrError::type_mismatch("Expected decimal arithmetic")),
    };
    let v = match value {
        Some(v) => v,
        None => wide_arithmetic(x, sx, op, y, sy, s)?,
    };
    if v.unsigned_abs() >= 10u128.pow(p.into()) {
        return Err(IrError::overflow(format!("DECIMAL({p},{s}) overflow")));
    }
    Ok(v)
}

// Long multiplication/addition is needed only when the intermediate coefficient exceeds i128.
fn wide_arithmetic(x: i128, sx: i8, op: BinaryOp, y: i128, sy: i8, s: i8) -> Result<i128, IrError> {
    let digits = |v: i128| {
        v.unsigned_abs()
            .to_string()
            .bytes()
            .rev()
            .map(|b| i32::from(b - b'0'))
            .collect::<Vec<_>>()
    };
    let (a, b) = (digits(x), digits(y));
    let mut out = [0i32; 80];
    let negative;
    let mut discard = 0;
    if op == BinaryOp::Mul {
        negative = (x < 0) != (y < 0);
        for (i, d) in a.iter().enumerate() {
            for (j, e) in b.iter().enumerate() {
                out[i + j] += d * e;
            }
        }
        discard = (sx + sy - s) as usize;
    } else {
        let y = if op == BinaryOp::Sub { -y } else { y };
        negative = if (x < 0) == (y < 0) || compare(x.abs(), sx, y.abs(), sy).is_ge() {
            x < 0
        } else {
            y < 0
        };
        for (v, d, offset) in [(x, &a, s - sx), (y, &b, s - sy)] {
            let sign = if (v < 0) == negative { 1 } else { -1 };
            for (i, digit) in d.iter().enumerate() {
                out[i + offset as usize] += sign * digit;
            }
        }
    }
    for i in 0..out.len() - 1 {
        out[i + 1] += out[i].div_euclid(10);
        out[i] = out[i].rem_euclid(10);
    }
    let mut v = 0i128;
    for &digit in out[discard..].iter().rev() {
        v = v
            .checked_mul(10)
            .and_then(|n| n.checked_add(digit as i128))
            .ok_or_else(|| IrError::overflow("DECIMAL overflow"))?;
    }
    if discard > 0 && out[discard - 1] >= 5 {
        v = v
            .checked_add(1)
            .ok_or_else(|| IrError::overflow("DECIMAL overflow"))?;
    }
    Ok(if negative { -v } else { v })
}

/// Truncate the exact scaled quotient toward zero. Removing decimal digits
/// after integer division preserves the quotient when the left scale is larger.
fn integer_quotient(x: i128, y: i128, shift: i16) -> Result<i128, IrError> {
    if y == 0 {
        return Err(IrError::division_by_zero("Division by zero"));
    }
    let overflow = || IrError::overflow("DECIMAL division overflow");
    let (x_abs, y_abs) = (x.unsigned_abs(), y.unsigned_abs());
    let mut quotient = x_abs / y_abs;
    if shift < 0 {
        quotient /= 10u128
            .checked_pow(u32::from(shift.unsigned_abs()))
            .ok_or_else(overflow)?;
    } else {
        let mut rem = x_abs % y_abs;
        for _ in 0..shift {
            let (digit, next) = next_quotient_digit(rem, y_abs);
            quotient = quotient
                .checked_mul(10)
                .and_then(|q| q.checked_add(digit))
                .ok_or_else(overflow)?;
            rem = next;
        }
    }
    let magnitude = i128::try_from(quotient).map_err(|_| overflow())?;
    Ok(if (x < 0) != (y < 0) {
        -magnitude
    } else {
        magnitude
    })
}

/// Divide ten times a remainder by its divisor without overflowing at 38 digits.
fn next_quotient_digit(remainder: u128, divisor: u128) -> (u128, u128) {
    if let Some(scaled) = remainder.checked_mul(10) {
        return (scaled / divisor, scaled % divisor);
    }
    let mut digit = 0;
    let mut next = 0;
    for _ in 0..10 {
        if next >= divisor - remainder {
            next -= divisor - remainder;
            digit += 1;
        } else {
            next += remainder;
        }
    }
    (digit, next)
}
