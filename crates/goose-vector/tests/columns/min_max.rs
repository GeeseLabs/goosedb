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

//! `min_max` agrees with comparing owned scalars for every type and encoding.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::Vector;
use goose_vector::min_max;

/// Extreme and near-equal values of every type, never in sorted order.
pub fn corpora() -> Vec<(DataType, Vec<ScalarValue>)> {
    let integers = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ];
    let mut corpora: Vec<_> = integers
        .into_iter()
        .map(|dt| {
            let bits = dt.integer_bits().unwrap();
            let (lo, hi) = if dt.is_signed_integer() {
                (-(1i128 << (bits - 1)), (1i128 << (bits - 1)) - 1)
            } else {
                (0, (1i128 << bits) - 1)
            };
            let values = [3, hi, 0, lo, hi - 1, lo + 1]
                .map(|v| ScalarValue::from_integer(v, &dt).unwrap())
                .to_vec();
            (dt, values)
        })
        .collect();
    let decimal = |v: i128| ScalarValue::Decimal128(v, 38, 4);
    let max_decimal = 10i128.pow(38) - 1;
    corpora.extend([
        (DataType::Boolean, vec![true.into(), false.into()]),
        (
            DataType::Float32,
            [
                0.0f32,
                -0.0,
                f32::NAN,
                f32::INFINITY,
                f32::MIN,
                -1.5,
                f32::NEG_INFINITY,
            ]
            .map(ScalarValue::from)
            .to_vec(),
        ),
        (
            DataType::Float64,
            [
                -0.0f64,
                0.0,
                -f64::NAN,
                f64::NEG_INFINITY,
                2.5,
                f64::MAX,
                f64::INFINITY,
            ]
            .map(ScalarValue::from)
            .to_vec(),
        ),
        (
            DataType::Decimal(38, 4),
            [1, -max_decimal, 0, max_decimal, -1].map(decimal).to_vec(),
        ),
        (
            DataType::Date32,
            [0, i32::MAX, -1, i32::MIN]
                .map(ScalarValue::Date32)
                .to_vec(),
        ),
        (
            DataType::TimestampMicros,
            [0, i64::MIN, 1, i64::MAX]
                .map(ScalarValue::TimestampMicros)
                .to_vec(),
        ),
        (
            DataType::Utf8,
            [
                "b",
                "",
                "abcdefghijklmnop",
                "abcdefghijklmnoq",
                "\u{e9}",
                "a",
            ]
            .map(ScalarValue::from)
            .to_vec(),
        ),
        (
            DataType::Binary,
            [
                &b"\xff"[..],
                b"",
                b"\x00",
                b"0123456789abcdef",
                b"0123456789abcdeg",
                b"\x7f",
            ]
            .map(|v| ScalarValue::Binary(v.to_vec()))
            .to_vec(),
        ),
        (
            DataType::Variant,
            [
                ScalarValue::from(2.5f64),
                "x".into(),
                7i64.into(),
                true.into(),
            ]
            .map(|v| v.cast_to(&DataType::Variant).unwrap())
            .to_vec(),
        ),
    ]);
    for (dt, values) in &mut corpora {
        values.insert(1, ScalarValue::Null(dt.clone()));
    }
    corpora
}

/// Flat, constant and dictionary forms. Each comes with the rows it holds.
pub fn encodings(dt: &DataType, values: &[ScalarValue]) -> Vec<(Vector, Vec<ScalarValue>)> {
    let null = || ScalarValue::Null(dt.clone());
    let flat = Vector::from_scalars(dt, values).unwrap();
    // The last entry is never referenced, so its value must not be seen. A null code may point
    // past the entries.
    let used = values.len() as u32 - 1;
    let mut codes: Vec<u32> = (0..used).rev().chain(0..used).collect();
    codes.push(u32::MAX);
    let mut valid = vec![true; codes.len()];
    valid[codes.len() - 1] = false;
    let rows = |codes: &[u32]| -> Vec<_> {
        codes
            .iter()
            .map(|&code| values.get(code as usize).cloned().unwrap_or_else(null))
            .collect()
    };
    let dictionary = Vector::from_dictionary(
        AlignedBuffer::from_slice(&codes),
        flat.clone(),
        Some(Bitmap::from_bools(&valid)),
    )
    .unwrap();
    let mut forms = vec![
        (flat, values.to_vec()),
        (dictionary, rows(&codes)),
        (Vector::from_scalars(dt, &[]).unwrap(), Vec::new()),
        (Vector::new_null(dt.clone(), 3), vec![null(); 3]),
    ];
    forms.extend(values.iter().map(|value| {
        (
            Vector::new_constant(value.clone(), 3),
            vec![value.clone(); 3],
        )
    }));
    forms
}

#[test]
fn min_max_matches_owned_scalars_for_every_type_and_encoding() {
    for (dt, values) in corpora() {
        for start in 0..values.len() {
            let mut rotated = values.clone();
            rotated.rotate_left(start);
            for (vector, rows) in encodings(&dt, &rotated) {
                for period in [1, 2, 3, usize::MAX] {
                    let selected: Vec<bool> = (0..rows.len())
                        .map(|row| period == 1 || (period < usize::MAX && row % period == 1))
                        .collect();
                    let kept = || {
                        rows.iter()
                            .zip(&selected)
                            .filter(|(value, keep)| **keep && !value.is_null())
                            .map(|(value, _)| value)
                    };
                    let expected = kept()
                        .fold(
                            None,
                            |bounds: Option<(&ScalarValue, &ScalarValue)>, value| {
                                Some(bounds.map_or((value, value), |(min, max)| {
                                    (
                                        if value < min { value } else { min },
                                        if value > max { value } else { max },
                                    )
                                }))
                            },
                        )
                        .map(|(min, max)| (min.clone(), max.clone()));
                    let mask = Bitmap::from_bools(&selected);
                    let actual = min_max(&vector, (period != 1).then_some(&mask));
                    assert_eq!(actual, expected, "{dt} {vector:?} {selected:?}");
                }
            }
        }
    }
}
