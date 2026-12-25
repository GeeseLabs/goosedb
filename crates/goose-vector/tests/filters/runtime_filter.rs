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
fn dictionary_filters_match_flat_for_dense_and_sparse_rows() {
    use ScalarValue::*;

    let mut range = RuntimeFilter::empty("k");
    range.kind = RuntimeFilterKind::Range {
        min: Int32(2),
        max: Int32(3),
    };
    let ints = [Int32(1), Int32(3), Null(DataType::Int32)];
    let decimal = DataType::Decimal(8, 2);
    let cases = [
        (RuntimeFilter::from_i32_keys("k", &[1]), ints.clone()),
        (
            RuntimeFilter::from_i64_keys("k", &[3]),
            [Int64(1), Int64(3), Null(DataType::Int64)],
        ),
        (
            RuntimeFilter::from_int_domain("k", &decimal, 1, 2, None, 0.5).unwrap(),
            [Decimal128(1, 8, 2), Decimal128(3, 8, 2), Null(decimal)],
        ),
        (
            RuntimeFilter::from_str_keys("k", ["a"].into_iter()),
            ["a".into(), "z".into(), Null(DataType::Utf8)],
        ),
        (range, ints.clone()),
        (RuntimeFilter::empty("k"), ints.clone()),
        (RuntimeFilter::from_i32_range("k", 5, 6, 0.0), ints),
        (
            RuntimeFilter::from_i32_range("k", 1, 3, 1.0),
            [Int32(1), Int32(2), Int32(3)],
        ),
    ];
    let dict = |values: Vector| {
        Vector::from_dictionary(
            goose_vector::AlignedBuffer::from_slice(&[1, 0, 2, u32::MAX, 0, 1]),
            values,
            Some(Bitmap::from_bools(&[true, true, true, false, true, true])),
        )
        .unwrap()
    };
    let sparse = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        true, true, false, false, false, false,
    ]));
    let masked =
        SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true, true, false]));
    for (filter, values) in cases {
        let input = dict(Vector::from_scalars(&values[0].data_type(), &values).unwrap());
        for encoded in [input.clone(), dict(input)] {
            let flat = Vector::Flat(encoded.to_flat());
            for active in [None, Some(&masked), Some(&sparse)] {
                assert_eq!(
                    filter.eval_on_vector(&encoded, active),
                    filter.eval_on_vector(&flat, active),
                    "{filter:?} {active:?}"
                );
            }
        }
    }
}

#[test]
fn int_domain_maps_widths_logical_types_and_rejects_overflow() {
    let i32_rf = RuntimeFilter::from_int_domain("a", &DataType::Int32, -5, 10, None, 0.25)
        .expect("i32 fits");
    assert!(matches!(
        i32_rf.kind,
        RuntimeFilterKind::Int {
            width: IntFilterWidth::Int32,
            min: -5,
            max: 10,
            membership: IntMembership::RangeOnly,
        }
    ));
    assert_eq!(i32_rf.logical_type(), None);

    let date_rf = RuntimeFilter::from_int_domain(
        "d",
        &DataType::Date32,
        100,
        102,
        Some(vec![0b101u64].into()),
        0.5,
    )
    .expect("date32 fits");
    assert!(date_rf.is_date32());
    assert!(date_rf.is_exact());

    let ts_rf = RuntimeFilter::from_int_domain("ts", &DataType::TimestampMicros, 1, 2, None, 0.1)
        .expect("ts fits");
    assert_eq!(ts_rf.logical_type(), Some(&DataType::TimestampMicros));

    let dec = DataType::Decimal(15, 2);
    let dec_rf =
        RuntimeFilter::from_int_domain("dec", &dec, -100, 100, None, 0.2).expect("dec fits");
    assert_eq!(dec_rf.logical_type(), Some(&dec));

    assert!(
        RuntimeFilter::from_int_domain(
            "overflow",
            &DataType::Int32,
            0,
            i64::from(i32::MAX) + 1,
            None,
            0.5
        )
        .is_none()
    );
    assert!(RuntimeFilter::from_int_domain("s", &DataType::Utf8, 0, 1, None, 0.5).is_none());
    assert_eq!(
        RuntimeFilter::empty_for_type("d", &DataType::Date32).logical_type(),
        Some(&DataType::Date32)
    );
    assert_eq!(
        RuntimeFilter::empty_for_type("ts", &DataType::TimestampMicros).logical_type(),
        Some(&DataType::TimestampMicros)
    );
    assert_eq!(
        RuntimeFilter::empty_for_type("dec", &dec).logical_type(),
        Some(&dec)
    );
    assert_eq!(
        RuntimeFilter::empty_for_type("i", &DataType::Int64).logical_type(),
        None
    );

    // Int32/Date32 runtime filters must conservatively pass through non-null TimestampMicros
    // values (both flat and constant/scalar) instead of comparing microseconds against i32 bounds,
    // while Int64/TimestampMicros filters apply normally.
    let ts_values = Vector::from_scalars(
        &DataType::TimestampMicros,
        &[
            ScalarValue::TimestampMicros(1),
            ScalarValue::TimestampMicros(1_000_000_000),
            ScalarValue::Null(DataType::TimestampMicros),
        ],
    )
    .unwrap();
    let ts_const = Vector::new_constant(ScalarValue::TimestampMicros(1_000_000_000), 2);
    assert_eq!(
        date_rf.eval_on_vector(&ts_values, None).to_indices(),
        vec![0, 1]
    );
    assert_eq!(
        date_rf.eval_on_vector(&ts_const, None).to_indices(),
        vec![0, 1]
    );
    assert_eq!(ts_rf.eval_on_vector(&ts_values, None).to_indices(), vec![0]);
    assert!(ts_rf.eval_on_vector(&ts_const, None).is_empty_selection());
}
