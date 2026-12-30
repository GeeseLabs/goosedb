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

//! An `IN` list selects the rows that `=` selects for at least one of its literals.

use goose_function::eval_cmp_selection_with_active;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::MembershipSet;
use goose_function::predicate::compile_early_predicates;
use goose_function::predicate::eval_compiled_early_predicates;
use goose_function::predicate::eval_early_predicates;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

const DAY: i64 = 86_400_000_000;

fn decimal(value: i128, scale: i8) -> ScalarValue {
    ScalarValue::Decimal128(value, 38, scale)
}

fn binary(value: &[u8]) -> ScalarValue {
    ScalarValue::Binary(value.to_vec())
}

fn variant(value: impl Into<ScalarValue>) -> ScalarValue {
    value.into().cast_to(&DataType::Variant).unwrap()
}

fn integers(dt: &DataType, values: &[i128]) -> Vec<ScalarValue> {
    let fits = values
        .iter()
        .filter_map(|&v| ScalarValue::from_integer(v, dt).ok());
    fits.collect()
}

const INTEGERS: [i128; 13] = [
    0,
    1,
    2,
    -1,
    127,
    -128,
    255,
    65_535,
    i32::MIN as i128,
    (1 << 53) + 1,
    i64::MAX as i128,
    i64::MIN as i128,
    u64::MAX as i128,
];

/// A column of each type, holding nulls and values that differ only slightly from literals.
fn columns() -> Vec<(DataType, Vec<ScalarValue>)> {
    let mut columns: Vec<_> = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ]
    .into_iter()
    .map(|dt| {
        let values = integers(&dt, &INTEGERS);
        (dt, values)
    })
    .collect();
    columns.extend([
        (DataType::Boolean, vec![true.into(), false.into()]),
        (
            DataType::Float32,
            [
                0.0f32,
                -0.0,
                0.1,
                0.5,
                2.0,
                16_777_216.0,
                f32::NAN,
                f32::INFINITY,
            ]
            .map(ScalarValue::from)
            .to_vec(),
        ),
        (
            DataType::Float64,
            [
                -0.0f64,
                0.0,
                0.1,
                f64::from(0.1f32),
                0.5,
                2.0,
                (1u64 << 53) as f64,
                -f64::NAN,
            ]
            .map(ScalarValue::from)
            .to_vec(),
        ),
        (
            DataType::Decimal(38, 2),
            [0, 10, 50, 200, 201, -100].map(|v| decimal(v, 2)).to_vec(),
        ),
        (
            DataType::Utf8,
            [
                "",
                "a",
                "ab",
                "a value past the inline width",
                "a value past the inline widtH",
            ]
            .map(ScalarValue::from)
            .to_vec(),
        ),
        (
            DataType::Binary,
            [&b""[..], b"\x00", b"\xff", b"a value past the inline width"]
                .map(binary)
                .to_vec(),
        ),
        (
            DataType::Date32,
            [0, 1, -1, 19_000].map(ScalarValue::Date32).to_vec(),
        ),
        (
            DataType::TimestampMicros,
            [0, 1, DAY, -DAY, 19_000 * DAY, 19_000]
                .map(ScalarValue::TimestampMicros)
                .to_vec(),
        ),
        (
            DataType::Variant,
            vec![
                variant(2i64),
                variant(2.5f64),
                variant("a"),
                variant(0.1f32),
                variant(true),
            ],
        ),
    ]);
    for (dt, values) in &mut columns {
        values.insert(1, ScalarValue::Null(dt.clone()));
    }
    columns
}

fn encodings(dt: &DataType, values: &[ScalarValue]) -> Vec<Vector> {
    let rows: Vec<_> = values.iter().cycle().take(150).cloned().collect();
    let flat = Vector::from_scalars(dt, &rows).unwrap();
    let entries = Vector::from_scalars(dt, values).unwrap();
    let mut codes: Vec<u32> = (0..140u32).map(|i| i * 7 % values.len() as u32).collect();
    codes[3] = u32::MAX;
    let valid = Bitmap::from_bools(&(0..codes.len()).map(|i| i != 3).collect::<Vec<_>>());
    let codes = AlignedBuffer::from_slice(&codes);
    let mut vectors = vec![
        flat,
        Vector::from_dictionary(codes, entries, Some(valid)).unwrap(),
    ];
    vectors.extend(
        values
            .iter()
            .map(|value| Vector::new_constant(value.clone(), 70)),
    );
    vectors
}

/// All rows, most rows, and fewer rows than a dictionary has entries.
fn masks(len: usize) -> Vec<Option<SelectivityVector>> {
    let every = |keep: &dyn Fn(usize) -> bool| {
        let bits: Vec<_> = (0..len).map(keep).collect();
        Some(SelectivityVector::from_bitmap(Bitmap::from_bools(&bits)))
    };
    vec![
        None,
        every(&|i| i % 3 != 1),
        every(&|i| i == 0 || i == len - 1),
        every(&|_| false),
    ]
}

fn rows(selection: &SelectivityVector, len: usize) -> Vec<usize> {
    (0..len).filter(|&row| selection.is_selected(row)).collect()
}

fn check(dt: &DataType, values: &[ScalarValue], list: &[ScalarValue]) {
    let set = MembershipSet::new(list, dt);
    let predicate = [EarlyPredicate::InSet(list.to_vec())];
    let compiled = compile_early_predicates(&predicate, dt);
    for vector in encodings(dt, values) {
        let len = vector.len();
        for active in masks(len) {
            let active = active.as_ref();
            let mut expected = Ok(Vec::new());
            for literal in list.iter().filter(|literal| !literal.is_null()) {
                let literal = Vector::new_constant(literal.clone(), len);
                match eval_cmp_selection_with_active(&vector, BinaryOp::Eq, &literal, active) {
                    Ok(part) => {
                        if let Ok(expected) = &mut expected {
                            expected.extend(rows(&part, len));
                        }
                    }
                    Err(error) => {
                        expected = Err(error.code);
                        break;
                    }
                }
            }
            if let Ok(expected) = &mut expected {
                expected.sort_unstable();
                expected.dedup();
            }
            let context = || format!("{dt} IN {list:?} over {vector:?} active {active:?}");
            let direct = set.select(&vector, active);
            let direct = direct.map(|s| rows(&s, len)).map_err(|error| error.code);
            assert_eq!(direct, expected, "{}", context());
            let early = eval_early_predicates(&predicate, &vector, active);
            assert_eq!(
                early.map(|s| rows(&s, len)).map_err(|error| error.code),
                direct,
                "{}",
                context()
            );
            let early = eval_compiled_early_predicates(&compiled, &vector, active);
            assert_eq!(
                early.map(|s| rows(&s, len)).map_err(|error| error.code),
                direct,
                "{}",
                context()
            );
        }
    }
}

#[test]
fn literals_of_the_column_type_match_like_equality() {
    for (dt, values) in columns() {
        // Lists on both sides of the hashing threshold, with a null and duplicates.
        for list_len in [0, 1, 2, values.len(), 3 * values.len() + 9] {
            let list: Vec<_> = values
                .iter()
                .rev()
                .cycle()
                .take(list_len)
                .cloned()
                .collect();
            check(&dt, &values, &list);
        }
        let mut long = values.clone();
        long.extend(match &dt {
            DataType::Utf8 => (0..20).map(|i| format!("x{i}").into()).collect(),
            DataType::Binary => (0..20).map(|i| binary(&[7, i])).collect(),
            DataType::Variant => (0..20i64).map(|i| variant(i + 100)).collect(),
            DataType::Date32 => (50..70).map(ScalarValue::Date32).collect(),
            DataType::TimestampMicros => (50..70).map(ScalarValue::TimestampMicros).collect(),
            DataType::Float32 => (50..70i16).map(|i| f32::from(i).into()).collect(),
            DataType::Float64 => (50..70).map(|i| f64::from(i).into()).collect(),
            DataType::Decimal(..) => (50..70).map(|i| decimal(i * 1000, 2)).collect(),
            DataType::Boolean => Vec::new(),
            integer => integers(integer, &(50..70).collect::<Vec<_>>()),
        });
        check(&dt, &values, &long);
    }
}

#[test]
fn numeric_literals_of_other_types_match_only_equal_numbers() {
    let mut literals = integers(&DataType::Int64, &INTEGERS);
    literals.extend(integers(&DataType::UInt64, &INTEGERS));
    literals.extend(
        [
            -0.0,
            0.1,
            f64::from(0.1f32),
            0.5,
            2.0,
            2.5,
            1e300,
            (1u64 << 53) as f64,
            f64::NAN,
        ]
        .map(ScalarValue::from),
    );
    literals.extend([0.1f32, 0.5, f32::INFINITY, 1e30].map(ScalarValue::from));
    literals.extend([
        decimal(1, 1),
        decimal(5, 1),
        decimal(200, 2),
        decimal(2001, 3),
    ]);
    literals.extend([
        decimal(10i128.pow(38) - 1, 0),
        decimal(1, 38),
        decimal(0, 20),
    ]);
    for (dt, values) in columns().into_iter().filter(|(dt, _)| dt.is_numeric()) {
        for literal in &literals {
            check(&dt, &values, std::slice::from_ref(literal));
        }
        check(&dt, &values, &literals);
    }
}

#[test]
fn literals_that_convert_the_column_keep_the_meaning_of_equality() {
    let (_, dates) = columns()
        .into_iter()
        .find(|(dt, _)| *dt == DataType::Date32)
        .unwrap();
    let (_, times) = columns()
        .into_iter()
        .find(|(dt, _)| *dt == DataType::TimestampMicros)
        .unwrap();
    let mixed: Vec<ScalarValue> = vec![
        ScalarValue::Date32(19_000),
        ScalarValue::TimestampMicros(DAY),
        ScalarValue::TimestampMicros(DAY + 1),
    ];
    check(&DataType::Date32, &dates, &mixed);
    check(&DataType::TimestampMicros, &times, &mixed);

    let text = ["1970-01-02", "2022-01-08", "nope"]
        .map(ScalarValue::from)
        .to_vec();
    let stored = [ScalarValue::Date32(1), ScalarValue::TimestampMicros(DAY)];
    check(&DataType::Utf8, &text, &stored);
    check(&DataType::Utf8, &text[..2], &stored);
    for (dt, values) in columns() {
        for literal in &text {
            check(&dt, &values, std::slice::from_ref(literal));
        }
        check(&dt, &values, &[binary(b"a"), true.into()]);
    }
}

#[test]
fn integers_address_the_storage_lanes_of_dates_and_timestamps() {
    let select = |column: DataType, rows: &[ScalarValue], list: &[ScalarValue]| {
        let vector = Vector::from_scalars(&column, rows).unwrap();
        let selection = MembershipSet::new(list, &column)
            .select(&vector, None)
            .unwrap();
        self::rows(&selection, rows.len())
    };
    let days = [1, 2, 3].map(ScalarValue::Date32);
    assert_eq!(
        select(DataType::Date32, &days, &[2i64.into(), (1i64 << 40).into()]),
        [1]
    );
    let micros = [1, 2, 3].map(ScalarValue::TimestampMicros);
    assert_eq!(
        select(DataType::TimestampMicros, &micros, &[3i32.into()]),
        [2]
    );
    let plain = [1, 2, 3].map(ScalarValue::Int64);
    let list = [ScalarValue::Date32(1), ScalarValue::TimestampMicros(3)];
    assert_eq!(select(DataType::Int64, &plain, &list), [0, 2]);
}

#[test]
fn a_set_compiled_for_another_type_adapts_to_the_vector() {
    let list = [2i64.into(), 7i64.into()];
    let set = MembershipSet::new(&list, &DataType::Int64);
    let narrow = [1, 2, 7].map(ScalarValue::Int32);
    let narrow = Vector::from_scalars(&DataType::Int32, &narrow).unwrap();
    assert_eq!(rows(&set.select(&narrow, None).unwrap(), 3), [1, 2]);
}

#[test]
fn bloom_probes_require_a_complete_exact_bounded_set() {
    use ScalarValue::*;

    let eq = |lit| EarlyPredicate::Cmp {
        op: BinaryOp::Eq,
        lit,
    };
    let ty = DataType::Int32;
    assert!(eq(Int32(1)).bloom_probes(&ty, 0).is_none());
    assert!(EarlyPredicate::InSet(vec![]).bloom_probes(&ty, 1).is_none());
    let list = EarlyPredicate::InSet(vec![Int64(1), Int32(2)]);
    assert!(list.bloom_probes(&ty, 1).is_none());
    assert_eq!(&*list.bloom_probes(&ty, 2).unwrap(), &[Int32(1), Int32(2)]);
    for invalid in [
        Null(ty.clone()),
        Float64(1.5),
        Utf8("1".into()),
        Int64(i64::MAX),
    ] {
        assert!(eq(invalid.clone()).bloom_probes(&ty, 1).is_none());
        let mixed = EarlyPredicate::InSet(vec![Int32(1), invalid]);
        assert!(mixed.bloom_probes(&ty, 2).is_none());
    }
    assert!(
        eq(Int64((1 << 53) + 1))
            .bloom_probes(&DataType::Float64, 1)
            .is_none()
    );
    for ty in [DataType::Float32, DataType::Float64] {
        for zero in [Float32(-0.0), Float64(-0.0), Float64(0.0)] {
            let pred = eq(zero);
            let probes = pred.bloom_probes(&ty, 1).unwrap();
            assert_eq!(probes[0].data_type(), ty);
            match probes[0] {
                Float32(f) => assert_eq!(f.to_bits(), 0),
                Float64(f) => assert_eq!(f.to_bits(), 0),
                _ => unreachable!(),
            }
        }
        for nan in [
            Float32(f32::NAN),
            Float64(f64::from_bits(0xfff8_0000_0000_0001)),
        ] {
            let mixed = EarlyPredicate::InSet(vec![Float64(1.0), nan]);
            assert!(mixed.bloom_probes(&ty, 2).is_none());
        }
    }
}
