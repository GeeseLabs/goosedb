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
use goose_ir::ScalarValue;
use goose_vector::*;

#[test]
fn gather_all_valid_rows_after_null_extends_validity_across_words() {
    let mut builder = ColumnBuilder::with_capacity(&DataType::Int32, 0);
    let src = FlatVector::Int32 {
        values: goose_vector::AlignedBuffer::from_slice(&[3, 7]),
        nulls: None,
    };
    builder.append_null();
    builder.append_rows(&src, (0..129).map(|i| i % 2)).unwrap();
    builder.append_null();
    let column = builder.finish();
    assert_eq!(column.len(), 131);
    assert!(column.is_null(0) && column.is_null(130));
    for row in 1..130 {
        assert_eq!(
            column.get_scalar(row),
            ScalarValue::Int32(if row % 2 == 0 { 7 } else { 3 })
        );
    }
}

#[test]
fn fixed_capacity_visits_match_live_buffers_across_a_late_null() {
    for ty in [
        DataType::Boolean,
        DataType::UInt64,
        DataType::Decimal(38, 0),
    ] {
        let mut column = FixedColumnBuilder::with_capacity(&ty, 63).unwrap();
        for _ in 0..63 {
            column.push(Some(1));
        }
        for (start, end) in [(63, 65), (65, 129)] {
            let before = column.allocated_bytes();
            let mut expected = before;
            column.reserve_to(end, start == 63, |old, new| {
                expected += new - old;
                false
            });
            assert_eq!(column.allocated_bytes(), before);
            assert_eq!(column.has_null(), start > 63);
            column.reserve_to(end, start == 63, |_, _| true);
            assert_eq!(column.allocated_bytes(), expected);
            for row in start..end {
                column.push((row != 64).then_some(1));
            }
            assert_eq!(column.allocated_bytes(), expected);
        }
        for row in 0..129 {
            assert_eq!(column.word(row), (row != 64).then_some(1));
        }
    }
}

#[test]
fn partial_batch_rollback_preserves_views_and_null_bits() {
    for data_type in [
        DataType::Int32,
        DataType::Boolean,
        DataType::Binary,
        DataType::Utf8,
        DataType::Variant,
    ] {
        let value = match &data_type {
            DataType::Int32 => ScalarValue::Int32(17),
            DataType::Boolean => ScalarValue::Boolean(true),
            DataType::Utf8 => ScalarValue::Utf8("x".repeat(2500)),
            DataType::Binary => ScalarValue::Binary(vec![17; 2500]),
            DataType::Variant => {
                ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"k":"v"}"#).unwrap())
            }
            _ => unreachable!(),
        };
        let null = ScalarValue::Null(data_type.clone());
        let mut col = ColumnBuilder::with_capacity(&data_type, 4);
        for _ in 0..65 {
            col.append_scalar(&value).unwrap();
        }
        col.append_null();
        col.append_scalar(&value).unwrap();
        col.truncate(3);
        col.append_null();
        col.append_scalar(&value).unwrap();
        let out = col.finish();
        for (row, expected) in [&value, &value, &value, &null, &value]
            .into_iter()
            .enumerate()
        {
            assert_eq!(&out.get_scalar(row), expected);
        }
    }
}

#[test]
fn scatter_rows_matches_append_rows_across_types_and_null_patterns() {
    let cases: Vec<(DataType, Vec<ScalarValue>)> = vec![
        (
            DataType::Null,
            vec![
                ScalarValue::Null(DataType::Null),
                ScalarValue::Null(DataType::Null),
                ScalarValue::Null(DataType::Null),
                ScalarValue::Null(DataType::Null),
            ],
        ),
        (
            DataType::Boolean,
            vec![
                ScalarValue::Boolean(true),
                ScalarValue::Null(DataType::Boolean),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
            ],
        ),
        (
            DataType::Int32,
            vec![
                ScalarValue::Int32(10),
                ScalarValue::Int32(-20),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(40),
            ],
        ),
        (
            DataType::Int64,
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(3),
                ScalarValue::Int64(4),
            ],
        ),
        (
            DataType::Decimal(15, 2),
            vec![
                ScalarValue::Decimal128(100, 15, 2),
                ScalarValue::Null(DataType::Decimal(15, 2)),
                ScalarValue::Decimal128(-350, 15, 2),
                ScalarValue::Decimal128(420, 15, 2),
            ],
        ),
        (
            DataType::Utf8,
            vec![
                ScalarValue::Utf8("inline".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("an out of line utf8 string value".into()),
                ScalarValue::Utf8(String::new()),
            ],
        ),
        (
            DataType::Binary,
            vec![
                ScalarValue::Binary(vec![1, 2, 3]),
                ScalarValue::Null(DataType::Binary),
                ScalarValue::Binary(vec![9u8; 24]),
                ScalarValue::Binary(vec![]),
            ],
        ),
        (
            DataType::Variant,
            vec![
                ScalarValue::Variant(goose_ir::variant::parse_json("1").unwrap()),
                ScalarValue::Null(DataType::Variant),
                ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":[1,2]}"#).unwrap()),
                ScalarValue::Variant(goose_ir::variant::parse_json("true").unwrap()),
            ],
        ),
    ];

    let part_rows = vec![vec![0, 3], vec![], vec![1, 2, 0], vec![2, 1]];
    for (dt, values) in cases {
        let src = Vector::from_scalars(&dt, &values).unwrap().to_flat();
        let mut scattered: Vec<ColumnBuilder> = (0..part_rows.len())
            .map(|_| ColumnBuilder::with_capacity(&dt, 0))
            .collect();
        let mut expected: Vec<ColumnBuilder> = (0..part_rows.len())
            .map(|_| ColumnBuilder::with_capacity(&dt, 0))
            .collect();

        // Pre-seed partition 0 with a non-null row and partition 2 with a null row so both
        // lazy-validity creation and existing-validity extension are exercised.
        scattered[0].append_scalar(&values[0]).unwrap();
        expected[0].append_scalar(&values[0]).unwrap();
        scattered[2].append_null();
        expected[2].append_null();

        ColumnBuilder::scatter_rows(&src, &mut scattered, &part_rows, |b| b).unwrap();
        for (builder, rows) in expected.iter_mut().zip(&part_rows) {
            if !rows.is_empty() {
                builder.append_rows(&src, rows.iter().copied()).unwrap();
            }
        }

        for (p, (got, want)) in scattered.into_iter().zip(expected).enumerate() {
            let got = got.finish();
            let want = want.finish();
            assert_eq!(got.len(), want.len(), "{dt} part={p}");
            for row in 0..want.len() {
                assert_eq!(
                    got.get_scalar(row),
                    want.get_scalar(row),
                    "{dt} part={p} row={row}"
                );
            }
        }
    }

    // Type mismatch error is surfaced cleanly.
    let src = FlatVector::Int32 {
        values: goose_vector::AlignedBuffer::from_slice(&[1, 2]),
        nulls: None,
    };
    let mut wrong = vec![ColumnBuilder::with_capacity(&DataType::Int64, 0)];
    assert!(ColumnBuilder::scatter_rows(&src, &mut wrong, &[vec![0, 1]], |b| b).is_err());
}
