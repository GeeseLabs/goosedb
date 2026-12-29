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

//! Range filters agree with comparing owned scalars for every type and encoding.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::columns::min_max::corpora;
use crate::columns::min_max::encodings;

fn range(min: &ScalarValue, max: &ScalarValue) -> RuntimeFilter {
    let mut filter = RuntimeFilter::empty("k");
    filter.kind = RuntimeFilterKind::Range {
        min: min.clone(),
        max: max.clone(),
    };
    filter
}

fn selected(selection: &SelectivityVector, len: usize) -> Vec<bool> {
    (0..len).map(|row| selection.is_selected(row)).collect()
}

fn check(
    filter: &RuntimeFilter,
    min: &ScalarValue,
    max: &ScalarValue,
    dt: &DataType,
    values: &[ScalarValue],
) {
    for (vector, rows) in encodings(dt, values) {
        let sparse: Vec<bool> = (0..rows.len()).map(|row| row == 1).collect();
        let dense: Vec<bool> = (0..rows.len()).map(|row| row % 4 != 0).collect();
        for mask in [None, Some(sparse), Some(dense)] {
            let active = mask
                .as_ref()
                .map(|mask| SelectivityVector::from_bitmap(Bitmap::from_bools(mask)));
            let expected: Vec<bool> = rows
                .iter()
                .enumerate()
                .map(|(row, value)| {
                    mask.as_ref().is_none_or(|mask| mask[row])
                        && value
                            .sql_partial_cmp(min)
                            .is_some_and(|order| order.is_ge())
                        && value
                            .sql_partial_cmp(max)
                            .is_some_and(|order| order.is_le())
                })
                .collect();
            let actual = filter.eval_on_vector(&vector, active.as_ref());
            assert_eq!(
                selected(&actual, rows.len()),
                expected,
                "{dt} in [{min:?}, {max:?}] {mask:?} {vector:?}"
            );
        }
    }
}

#[test]
fn ranges_match_owned_scalar_comparison_for_every_type_and_encoding() {
    for (dt, values) in corpora() {
        if dt == DataType::Variant {
            continue;
        }
        let bounds = || values.iter().filter(|value| !value.is_null());
        for min in bounds() {
            for max in bounds() {
                check(&range(min, max), min, max, &dt, &values);
            }
        }
    }
}

#[test]
fn integer_ranges_wider_than_the_lane_type_are_clamped() {
    let limits: [(i128, i128, DataType); 5] = [
        (i64::MIN.into(), i64::MAX.into(), DataType::Int64),
        (-1, 1, DataType::Int64),
        (0, u64::MAX.into(), DataType::UInt64),
        (i128::from(u64::MAX) - 1, u64::MAX.into(), DataType::UInt64),
        (-(1 << 40), -(1 << 39), DataType::Int64),
    ];
    for (dt, values) in corpora().into_iter().filter(|(dt, _)| dt.is_integer()) {
        for (min, max, source) in &limits {
            let min = ScalarValue::from_integer(*min, source).unwrap();
            let max = ScalarValue::from_integer(*max, source).unwrap();
            check(&range(&min, &max), &min, &max, &dt, &values);
        }
    }
}

#[test]
fn key_ranges_cover_exactly_the_keys_the_target_can_hold() {
    let binary = |values: &[Option<&[u8]>]| {
        let values: Vec<_> = values
            .iter()
            .map(|v| {
                v.map_or(ScalarValue::Null(DataType::Binary), |v| {
                    ScalarValue::Binary(v.to_vec())
                })
            })
            .collect();
        Vector::from_scalars(&DataType::Binary, &values)
            .unwrap()
            .to_flat()
    };
    let filter = RuntimeFilter::from_key_vectors(
        "k",
        &DataType::Binary,
        &[
            binary(&[None, Some(b"m")]),
            binary(&[]),
            binary(&[
                Some(b"a long key past the inline width"),
                None,
                Some(b"\xff"),
            ]),
        ],
    )
    .unwrap();
    let RuntimeFilterKind::Range { min, max } = &filter.kind else {
        panic!("{filter:?}");
    };
    assert_eq!(
        *min,
        ScalarValue::Binary(b"a long key past the inline width".to_vec())
    );
    assert_eq!(*max, ScalarValue::Binary(vec![0xff]));

    let integers = |source: &DataType, values: &[i128]| {
        let mut scalars = vec![ScalarValue::Null(source.clone())];
        scalars.extend(
            values
                .iter()
                .map(|&v| ScalarValue::from_integer(v, source).unwrap()),
        );
        Vector::from_scalars(source, &scalars).unwrap().to_flat()
    };
    for (source, target, low, high, outside) in [
        (
            DataType::Int64,
            DataType::Int8,
            -128,
            127,
            vec![-129i128, 128, 1 << 40],
        ),
        (DataType::Int32, DataType::Int16, -7, 32_767, vec![32_768]),
        (
            DataType::UInt64,
            DataType::UInt8,
            0,
            255,
            vec![256, u64::MAX.into()],
        ),
        (
            DataType::UInt64,
            DataType::UInt64,
            1,
            u64::MAX.into(),
            vec![],
        ),
    ] {
        let mut keys = outside.clone();
        keys.extend([high, low]);
        let filter = RuntimeFilter::from_key_vectors(
            "k",
            &target,
            &[integers(&source, &keys), integers(&source, &[])],
        )
        .unwrap();
        let RuntimeFilterKind::Range { min, max } = &filter.kind else {
            panic!("{source} {target} {filter:?}");
        };
        assert_eq!(*min, ScalarValue::from_integer(low, &target).unwrap());
        assert_eq!(*max, ScalarValue::from_integer(high, &target).unwrap());

        // No key fits the probe type, so no probe row can match.
        let filter =
            RuntimeFilter::from_key_vectors("k", &target, &[integers(&source, &outside)]).unwrap();
        assert!(
            matches!(filter.kind, RuntimeFilterKind::Empty),
            "{source} {target} {filter:?}"
        );
    }
}
