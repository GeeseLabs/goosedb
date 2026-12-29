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

//! Minimum and maximum over typed lanes. Rows are compared in place; only the two results are
//! converted to owned scalars.

use std::cmp::Ordering;

use goose_ir::ScalarValue;
use goose_ir::types::OrderedF32;
use goose_ir::types::OrderedF64;

use crate::Bitmap;
use crate::FlatVector;
use crate::Vector;

/// Smallest and largest item, keeping the first of equal items.
pub(crate) fn extremes<T: Copy>(
    values: impl Iterator<Item = T>,
    compare: impl Fn(&T, &T) -> Ordering,
) -> Option<(T, T)> {
    values.fold(None, |bounds, value| {
        Some(match bounds {
            None => (value, value),
            Some((min, max)) => (
                if compare(&value, &min).is_lt() {
                    value
                } else {
                    min
                },
                if compare(&value, &max).is_gt() {
                    value
                } else {
                    max
                },
            ),
        })
    })
}

/// Rows of `flat` that are not null and, when `selected` is given, set in it.
pub(crate) fn valid_rows<'a>(
    flat: &'a FlatVector,
    selected: Option<&'a Bitmap>,
) -> impl Iterator<Item = usize> + 'a {
    let nulls = flat.nulls();
    (0..flat.len()).filter(move |&row| {
        nulls.is_none_or(|valid| valid.is_set(row)) && selected.is_none_or(|rows| rows.is_set(row))
    })
}

/// Integer lanes of `flat` widened to `i128`, or `None` for another type.
pub(crate) fn integer_extremes(
    flat: &FlatVector,
    within: impl Fn(&i128) -> bool,
) -> Option<(i128, i128)> {
    macro_rules! integers {
        ($($variant:ident),+) => {
            match flat {
                $(FlatVector::$variant { values, .. } => extremes(
                    valid_rows(flat, None).map(|row| i128::from(values[row])).filter(within),
                    i128::cmp,
                ),)+
                _ => None,
            }
        };
    }
    integers!(Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64)
}

/// Minimum and maximum of the non-null rows of `vector` in [`ScalarValue`] order, or `None` when
/// every row is null. `valid` excludes further rows.
///
/// Floats order NaN last, so a NaN anywhere surfaces as the maximum. Equal float zeros (`-0.0`
/// and `+0.0`) compare equal, so either sign may be returned when both appear.
pub fn min_max(vector: &Vector, valid: Option<&Bitmap>) -> Option<(ScalarValue, ScalarValue)> {
    match vector {
        Vector::Flat(flat) => flat_min_max(flat, valid),
        Vector::Constant(constant) => {
            let value = constant.value();
            let any = !vector.is_empty() && valid.is_none_or(Bitmap::any_set);
            (any && !value.is_null()).then(|| (value.clone(), value.clone()))
        }
        Vector::Dictionary(dict) => flat_min_max(&dict.values, Some(&dict.active_codes(valid).1)),
    }
}

fn flat_min_max(
    flat: &FlatVector,
    selected: Option<&Bitmap>,
) -> Option<(ScalarValue, ScalarValue)> {
    macro_rules! bounds {
        (|$row:ident| $lane:expr, $compare:expr, $scalar:expr) => {{
            let (min, max) = extremes(valid_rows(flat, selected).map(|$row| $lane), $compare)?;
            let scalar = $scalar;
            Some((scalar(min), scalar(max)))
        }};
    }
    macro_rules! lanes {
        ($($variant:ident),+) => {
            match flat {
                $(FlatVector::$variant { values, .. } => {
                    bounds!(|row| values[row], Ord::cmp, ScalarValue::$variant)
                })+
                FlatVector::Boolean { values, .. } => {
                    bounds!(|row| values.is_set(row), bool::cmp, ScalarValue::Boolean)
                }
                FlatVector::Float32 { values, .. } => {
                    bounds!(|row| OrderedF32(values[row]), Ord::cmp, |v: OrderedF32| {
                        ScalarValue::Float32(v.0)
                    })
                }
                FlatVector::Float64 { values, .. } => {
                    bounds!(|row| OrderedF64(values[row]), Ord::cmp, |v: OrderedF64| {
                        ScalarValue::Float64(v.0)
                    })
                }
                FlatVector::Decimal128 { values, precision, scale, .. } => {
                    bounds!(|row| values[row], i128::cmp, |v| {
                        ScalarValue::Decimal128(v, *precision, *scale)
                    })
                }
                FlatVector::Utf8 { views, buffers, .. } => {
                    bounds!(|row| views[row].as_str(buffers), |a: &&str, b: &&str| a.cmp(b), |v: &str| {
                        ScalarValue::Utf8(v.to_owned())
                    })
                }
                FlatVector::Binary { views, buffers, .. } => {
                    bounds!(
                        |row| views[row].0.as_bytes(buffers),
                        |a: &&[u8], b: &&[u8]| a.cmp(b),
                        |v: &[u8]| ScalarValue::Binary(v.to_vec())
                    )
                }
                FlatVector::Variant { slices, arena, .. } => {
                    bounds!(|row| slices[row].as_variant(arena.as_slice()), Ord::cmp, |v: goose_ir::VariantRef<'_>| {
                        ScalarValue::Variant(v.to_owned())
                    })
                }
            }
        };
    }
    lanes!(
        Int8,
        Int16,
        Int32,
        Int64,
        UInt8,
        UInt16,
        UInt32,
        UInt64,
        Date32,
        TimestampMicros
    )
}
