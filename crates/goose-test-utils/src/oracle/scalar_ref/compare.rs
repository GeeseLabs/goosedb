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

use std::cmp::Ordering;

use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::oracle::scalar_ref::Reference;
use crate::oracle::scalar_ref::integer;
use crate::oracle::scalar_ref::null;
use crate::oracle::scalar_ref::temporal::temporal_micros;

/// SQL ordering of two values: NaN equals NaN and sorts above every number, and `-0.0` equals
/// `0.0`. Integers and decimals compare exactly with each other and with floats, except that
/// a decimal compares with a float as the nearest double. A date is midnight of its day when
/// compared with a timestamp. `None` for pairs that are not modeled.
pub fn compare(a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
    use ScalarValue as V;
    Some(match (a, b) {
        (V::Boolean(x), V::Boolean(y)) => x.cmp(y),
        (V::Utf8(x), V::Utf8(y)) => x.as_bytes().cmp(y.as_bytes()),
        (V::Binary(x), V::Binary(y)) => x.cmp(y),
        _ if temporal_micros(a).is_some() => temporal_micros(a)?.cmp(&temporal_micros(b)?),
        _ => match (float(a), float(b)) {
            (Some(x), Some(y)) => float_order(x, y),
            (None, Some(y)) => exact_float_order(a, y)?,
            (Some(x), None) => exact_float_order(b, x)?.reverse(),
            (None, None) => exact_order(exact(a)?, exact(b)?),
        },
    })
}

/// Widens a float to `f64`, which is exact for `f32`.
fn float(value: &ScalarValue) -> Option<f64> {
    match value {
        ScalarValue::Float32(x) => Some(f64::from(*x)),
        ScalarValue::Float64(x) => Some(*x),
        _ => None,
    }
}

/// An integer or decimal as `(coefficient, scale)`.
fn exact(value: &ScalarValue) -> Option<(i128, i8)> {
    match value {
        ScalarValue::Decimal128(c, _, s) if (0..=38).contains(s) => Some((*c, *s)),
        other => Some((integer(other)?, 0)),
    }
}

/// Compares `c1 / 10^s1` with `c2 / 10^s2` by their floors and then by their fractions scaled
/// to 38 digits, which avoids overflowing a common scale.
fn exact_order((c1, s1): (i128, i8), (c2, s2): (i128, i8)) -> Ordering {
    let split = |c: i128, s: i8| {
        let unit = 10i128.pow(s as u32);
        (
            c.div_euclid(unit),
            c.rem_euclid(unit) * 10i128.pow(38 - s as u32),
        )
    };
    split(c1, s1).cmp(&split(c2, s2))
}

/// Orders an integer exactly against a float, and a decimal of any scale, including a scale-0
/// coefficient beyond the integer range, as its nearest double.
fn exact_float_order(value: &ScalarValue, y: f64) -> Option<Ordering> {
    if let ScalarValue::Decimal128(c, _, s) = value {
        // Rust's float parser rounds decimal text to the nearest double.
        let x: f64 = format!("{c}e-{s}").parse().expect("decimal text");
        return Some(float_order(x, y));
    }
    let c = integer(value)?;
    // Every integer operand lies strictly inside +-2^64, where `floor` is exact.
    let limit = 2f64.powi(64);
    if y.is_nan() || y >= limit {
        return Some(Ordering::Less);
    }
    if y <= -limit {
        return Some(Ordering::Greater);
    }
    let floor = y.floor();
    Some(match c.cmp(&(floor as i128)) {
        Ordering::Equal if y > floor => Ordering::Less,
        order => order,
    })
}

fn float_order(x: f64, y: f64) -> Ordering {
    match (x.is_nan(), y.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ if x < y => Ordering::Less,
        _ if x > y => Ordering::Greater,
        _ => Ordering::Equal,
    }
}

pub(crate) fn null_if(values: &[ScalarValue], target: &DataType) -> Reference {
    let [a, b] = values else {
        return Ok(None);
    };
    let target = if *target == DataType::Null {
        a.data_type()
    } else {
        target.clone()
    };
    if a.is_null() {
        return null(&target);
    }
    if a.data_type() != target {
        return Ok(None);
    }
    if b.is_null() {
        return Ok(Some(a.clone()));
    }
    Ok(compare(a, b).map(|order| {
        if order.is_eq() {
            ScalarValue::Null(target)
        } else {
            a.clone()
        }
    }))
}

/// GREATEST and LEAST skip NULLs. Among equal extremes, GREATEST keeps the last argument and
/// LEAST the first, which is observable for `-0.0` and `0.0`.
pub(crate) fn extreme(greatest: bool, values: &[ScalarValue], target: &DataType) -> Reference {
    let mut best: Option<&ScalarValue> = None;
    for value in values.iter().filter(|v| !v.is_null()) {
        best = Some(match best {
            None => value,
            Some(current) => {
                let Some(order) = compare(value, current) else {
                    return Ok(None);
                };
                if (greatest && order.is_ge()) || (!greatest && order.is_lt()) {
                    value
                } else {
                    current
                }
            }
        });
    }
    Ok(Some(
        best.cloned()
            .unwrap_or_else(|| ScalarValue::Null(target.clone())),
    ))
}
