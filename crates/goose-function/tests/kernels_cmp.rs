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

use std::sync::Arc;

use goose_function::kernels::eval_between_selection;
use goose_function::kernels::eval_binary;
use goose_function::kernels::eval_cmp_selection;
use goose_function::kernels::eval_cmp_selection_with_active;
use goose_function::kernels::eval_comparison;
use goose_function::kernels::eval_comparison_with_active;
use goose_function::kernels::eval_is_null;
use goose_function::kernels::select_boolean;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use goose_vector::VectorError;
use goose_vector::buffer::AlignedBuffer;
use goose_vector::vector::DictionaryVector;
use goose_vector::vector::dictionary_flatten_count;
use goose_vector::vector::reset_dictionary_flatten_count;

const OPS: [BinaryOp; 6] = [
    BinaryOp::Eq,
    BinaryOp::NotEq,
    BinaryOp::Lt,
    BinaryOp::LtEq,
    BinaryOp::Gt,
    BinaryOp::GtEq,
];

fn column(data_type: DataType, values: &[ScalarValue]) -> Vector {
    Vector::from_scalars(&data_type, values).unwrap()
}

fn selected(lhs: &Vector, op: BinaryOp, rhs: &Vector) -> Vec<u32> {
    eval_cmp_selection(lhs, op, rhs).unwrap().to_indices()
}

fn between(
    values: &Vector,
    low: ScalarValue,
    high: ScalarValue,
    active: Option<&SelectivityVector>,
) -> Vec<u32> {
    eval_between_selection(values, &low, &high, active)
        .unwrap()
        .to_indices()
}

#[test]
fn float_comparisons_sort_nan_last_and_treat_signed_zeros_as_equal() {
    let values = column(
        DataType::Float64,
        &[
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(f64::NEG_INFINITY),
            ScalarValue::Float64(f64::INFINITY),
            ScalarValue::Float64(1.0),
            ScalarValue::Null(DataType::Float64),
        ],
    );
    let constant = |v: f64| Vector::new_constant(ScalarValue::Float64(v), 7);
    let cases: [(BinaryOp, f64, &[u32]); 10] = [
        (BinaryOp::Eq, 0.0, &[1, 2]),
        (BinaryOp::Eq, -0.0, &[1, 2]),
        (BinaryOp::Eq, f64::NAN, &[0]),
        (BinaryOp::NotEq, f64::NAN, &[1, 2, 3, 4, 5]),
        (BinaryOp::Lt, f64::NAN, &[1, 2, 3, 4, 5]),
        (BinaryOp::GtEq, f64::NAN, &[0]),
        (BinaryOp::Gt, f64::INFINITY, &[0]),
        (BinaryOp::Lt, -0.0, &[3]),
        (BinaryOp::LtEq, f64::NEG_INFINITY, &[3]),
        (BinaryOp::Gt, 0.0, &[0, 4, 5]),
    ];
    for (op, rhs, expected) in cases {
        assert_eq!(
            selected(&values, op, &constant(rhs)),
            expected,
            "{op} {rhs}"
        );
    }

    let left = column(
        DataType::Float32,
        &[
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float32(-0.0),
            ScalarValue::Float32(1.0),
            ScalarValue::Null(DataType::Float32),
            ScalarValue::Float32(2.0),
        ],
    );
    let right = column(
        DataType::Float32,
        &[
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float32(0.0),
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float32(1.0),
            ScalarValue::Null(DataType::Float32),
        ],
    );
    assert_eq!(selected(&left, BinaryOp::Eq, &right), [0, 1]);
    assert_eq!(selected(&left, BinaryOp::Lt, &right), [2]);
    assert!(selected(&left, BinaryOp::Gt, &right).is_empty());
    let eq = eval_comparison(&left, BinaryOp::Eq, &right).unwrap();
    let truth = [Some(true), Some(true), Some(false), None, None];
    for (row, expected) in truth.into_iter().enumerate() {
        match expected {
            Some(v) => assert_eq!(eq.get_scalar(row), ScalarValue::Boolean(v), "row {row}"),
            None => assert!(eq.is_null(row), "row {row}"),
        }
    }

    // A REAL column compared with a DOUBLE constant is widened exactly.
    let reals = column(
        DataType::Float32,
        &[
            ScalarValue::Float32(0.1),
            ScalarValue::Float32(0.5),
            ScalarValue::Float32(f32::NAN),
        ],
    );
    let double = |v: f64| Vector::new_constant(ScalarValue::Float64(v), 3);
    assert!(selected(&reals, BinaryOp::Eq, &double(0.1)).is_empty());
    assert_eq!(selected(&reals, BinaryOp::Eq, &double(0.5)), [1]);
    assert_eq!(selected(&reals, BinaryOp::Eq, &double(f64::NAN)), [2]);
}

#[test]
fn narrow_and_unsigned_integers_compare_by_value_across_signedness() {
    let tiny = column(
        DataType::Int8,
        &[
            ScalarValue::Int8(i8::MIN),
            ScalarValue::Int8(-1),
            ScalarValue::Int8(0),
            ScalarValue::Int8(i8::MAX),
            ScalarValue::Null(DataType::Int8),
        ],
    );
    let tiny_const = |v: i8| Vector::new_constant(ScalarValue::Int8(v), 5);
    assert_eq!(selected(&tiny, BinaryOp::Lt, &tiny_const(0)), [0, 1]);
    assert_eq!(
        selected(&tiny, BinaryOp::GtEq, &tiny_const(i8::MIN)),
        [0, 1, 2, 3]
    );
    assert_eq!(selected(&tiny, BinaryOp::Eq, &tiny_const(i8::MAX)), [3]);
    // -1 and 255 share the byte 0xff, but compare by value.
    let bytes = column(
        DataType::UInt8,
        &[
            ScalarValue::UInt8(0),
            ScalarValue::UInt8(u8::MAX),
            ScalarValue::UInt8(128),
            ScalarValue::UInt8(127),
            ScalarValue::UInt8(1),
        ],
    );
    assert_eq!(selected(&tiny, BinaryOp::Lt, &bytes), [0, 1, 2]);
    assert_eq!(selected(&tiny, BinaryOp::Eq, &bytes), [3]);
    assert_eq!(selected(&bytes, BinaryOp::Gt, &tiny), [0, 1, 2]);

    let small = column(
        DataType::Int16,
        &[ScalarValue::Int16(i16::MIN), ScalarValue::Int16(i16::MAX)],
    );
    let small_min = Vector::new_constant(ScalarValue::Int16(i16::MIN), 2);
    assert_eq!(selected(&small, BinaryOp::GtEq, &small_min), [0, 1]);
    assert_eq!(selected(&small, BinaryOp::Gt, &small_min), [1]);

    let unsigned = column(
        DataType::UInt64,
        &[
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::UInt64(1 << 63),
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(5),
        ],
    );
    let signed = column(
        DataType::Int64,
        &[
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(-1),
            ScalarValue::Int64(5),
        ],
    );
    assert_eq!(selected(&unsigned, BinaryOp::Gt, &signed), [0, 1, 2]);
    assert_eq!(selected(&signed, BinaryOp::Lt, &unsigned), [0, 1, 2]);
    assert_eq!(selected(&unsigned, BinaryOp::Eq, &signed), [3]);
    let minus_one = Vector::new_constant(ScalarValue::Int64(-1), 4);
    assert_eq!(selected(&unsigned, BinaryOp::Gt, &minus_one), [0, 1, 2, 3]);
    let i64_min = Vector::new_constant(ScalarValue::Int64(i64::MIN), 4);
    assert!(selected(&unsigned, BinaryOp::LtEq, &i64_min).is_empty());

    let words = column(
        DataType::UInt32,
        &[ScalarValue::UInt32(u32::MAX), ScalarValue::UInt32(0)],
    );
    let negative = Vector::new_constant(ScalarValue::Int32(-1), 2);
    assert_eq!(selected(&words, BinaryOp::Gt, &negative), [0, 1]);
    let halves = column(
        DataType::UInt16,
        &[ScalarValue::UInt16(256), ScalarValue::UInt16(255)],
    );
    let byte_max = Vector::new_constant(ScalarValue::UInt8(u8::MAX), 2);
    assert_eq!(selected(&halves, BinaryOp::Eq, &byte_max), [1]);
    assert_eq!(selected(&halves, BinaryOp::Gt, &byte_max), [0]);
}

#[test]
fn text_and_binary_comparisons_use_unsigned_byte_order() {
    let long_a = "prefix-shared-by-both-sides-a";
    let long_b = "prefix-shared-by-both-sides-b";
    let left = column(
        DataType::Utf8,
        &[
            "a".into(),
            "B".into(),
            "".into(),
            "abc".into(),
            "ab".into(),
            "\u{e9}".into(),
            long_a.into(),
            ScalarValue::Null(DataType::Utf8),
            "same".into(),
        ],
    );
    let right = column(
        DataType::Utf8,
        &[
            "b".into(),
            "a".into(),
            "a".into(),
            "abe".into(),
            "abc".into(),
            "z".into(),
            long_b.into(),
            "x".into(),
            "same".into(),
        ],
    );
    assert_eq!(selected(&left, BinaryOp::Lt, &right), [0, 1, 2, 3, 4, 6]);
    assert_eq!(selected(&left, BinaryOp::Gt, &right), [5]);
    assert_eq!(selected(&left, BinaryOp::Eq, &right), [8]);
    assert_eq!(
        selected(&left, BinaryOp::NotEq, &right),
        [0, 1, 2, 3, 4, 5, 6]
    );
    let text = |v: &str| Vector::new_constant(v.into(), 9);
    assert_eq!(
        selected(&left, BinaryOp::GtEq, &text("ab")),
        [3, 4, 5, 6, 8]
    );
    assert_eq!(
        selected(&left, BinaryOp::Lt, &text(long_b)),
        [0, 1, 2, 3, 4, 6]
    );
    assert_eq!(selected(&left, BinaryOp::Eq, &text("")), [2]);

    let mut long_low = vec![0xaa; 20];
    long_low.push(0x00);
    let mut long_high = vec![0xaa; 20];
    long_high.push(0x01);
    let blobs = |values: [Option<Vec<u8>>; 6]| {
        let scalars = values.map(|v| match v {
            Some(bytes) => ScalarValue::Binary(bytes),
            None => ScalarValue::Null(DataType::Binary),
        });
        column(DataType::Binary, &scalars)
    };
    let lb = blobs([
        Some(vec![0x00]),
        Some(vec![0x7f]),
        Some(vec![]),
        Some(vec![0x01, 0x00]),
        Some(long_low),
        None,
    ]);
    let rb = blobs([
        Some(vec![0xff]),
        Some(vec![0x80]),
        Some(vec![0x00]),
        Some(vec![0x01]),
        Some(long_high),
        Some(vec![0x00]),
    ]);
    assert_eq!(selected(&lb, BinaryOp::Lt, &rb), [0, 1, 2, 4]);
    assert_eq!(selected(&lb, BinaryOp::Gt, &rb), [3]);
    assert!(selected(&lb, BinaryOp::Eq, &rb).is_empty());
    let empty = Vector::new_constant(ScalarValue::Binary(vec![]), 6);
    assert_eq!(selected(&lb, BinaryOp::Gt, &empty), [0, 1, 3, 4]);

    // Text never compares implicitly with bytes.
    let err = eval_cmp_selection(&left.slice(0, 6), BinaryOp::Eq, &lb).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
    let err = eval_comparison(
        &Vector::new_constant("a".into(), 1),
        BinaryOp::Eq,
        &Vector::new_constant(ScalarValue::Binary(vec![b'a']), 1),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
}

#[test]
fn nulls_and_active_rows_propagate_across_word_boundaries() {
    let len = 130;
    let values: Vec<ScalarValue> = (0..len)
        .map(|i| {
            if i % 5 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(i)
            }
        })
        .collect();
    let values = column(DataType::Int64, &values);
    let threshold = Vector::new_constant(ScalarValue::Int64(100), len as usize);
    let mask: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
    let active_bits = Bitmap::from_bools(&mask);
    let active = SelectivityVector::from_bitmap(active_bits.clone());

    let expected: Vec<u32> = (0..len as u32)
        .filter(|i| i % 2 == 0 && i % 5 != 0 && *i > 100)
        .collect();
    assert_eq!(
        eval_cmp_selection_with_active(&values, BinaryOp::Gt, &threshold, Some(&active))
            .unwrap()
            .to_indices(),
        expected
    );
    let out =
        eval_comparison_with_active(&values, BinaryOp::Gt, &threshold, Some(&active_bits)).unwrap();
    assert_eq!(out.len(), len as usize);
    for row in 0..len as usize {
        if row % 2 != 0 || row % 5 == 0 {
            assert!(out.is_null(row), "row {row}");
        } else {
            assert_eq!(
                out.get_scalar(row),
                ScalarValue::Boolean(row > 100),
                "row {row}"
            );
        }
    }

    let inactive = Bitmap::new_all_unset(len as usize);
    let out =
        eval_comparison_with_active(&values, BinaryOp::Eq, &threshold, Some(&inactive)).unwrap();
    assert!((0..len as usize).all(|row| out.is_null(row)));

    let null = Vector::new_null(DataType::Int64, len as usize);
    let out = eval_comparison(&values, BinaryOp::Eq, &null).unwrap();
    assert!((0..len as usize).all(|row| out.is_null(row)));
    assert_eq!(
        eval_cmp_selection(&null, BinaryOp::NotEq, &values)
            .unwrap()
            .active_count(),
        0
    );

    // Constant operands fold to a single truth value.
    let one = Vector::new_constant(ScalarValue::Int64(1), 3);
    let one_f = Vector::new_constant(ScalarValue::Float64(1.0), 3);
    let out = eval_comparison(&one, BinaryOp::LtEq, &one_f).unwrap();
    assert_eq!(out.len(), 3);
    assert_eq!(out.get_scalar(2), ScalarValue::Boolean(true));
    let nan = Vector::new_constant(ScalarValue::Float64(f64::NAN), 3);
    assert_eq!(selected(&nan, BinaryOp::Eq, &nan), [0, 1, 2]);
    assert!(selected(&nan, BinaryOp::Lt, &nan).is_empty());
    let err =
        eval_cmp_selection(&Vector::new_constant("1".into(), 3), BinaryOp::Eq, &one).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);

    let empty = column(DataType::Int64, &[]);
    let none = Vector::new_constant(ScalarValue::Int64(0), 0);
    assert_eq!(
        eval_cmp_selection(&empty, BinaryOp::Eq, &none)
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn dictionary_and_constant_inputs_match_flat_results() {
    let dictionary_values = column(
        DataType::Utf8,
        &[
            "apple".into(),
            "kiwi".into(),
            ScalarValue::Null(DataType::Utf8),
        ],
    );
    let dictionary = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0, 1, 2, 1, 0]),
        values: Arc::new(dictionary_values.to_flat()),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false, true])),
    });
    let flat = column(
        DataType::Utf8,
        &[
            "apple".into(),
            "kiwi".into(),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Null(DataType::Utf8),
            "apple".into(),
        ],
    );
    let banana = Vector::new_constant("banana".into(), 5);
    for op in OPS {
        assert_eq!(
            selected(&dictionary, op, &banana),
            selected(&flat, op, &banana),
            "{op}"
        );
    }
    assert_eq!(selected(&dictionary, BinaryOp::Lt, &banana), [0, 4]);
    assert_eq!(selected(&dictionary, BinaryOp::Gt, &banana), [1]);

    let five = Vector::new_constant(ScalarValue::Int32(5), 4);
    let ints = column(
        DataType::Int32,
        &[
            ScalarValue::Int32(4),
            ScalarValue::Int32(5),
            ScalarValue::Int32(6),
            ScalarValue::Null(DataType::Int32),
        ],
    );
    assert_eq!(selected(&five, BinaryOp::Gt, &ints), [0]);
    assert_eq!(selected(&ints, BinaryOp::Lt, &five), [0]);
    assert_eq!(selected(&five, BinaryOp::GtEq, &ints), [0, 1]);
}

#[test]
fn between_handles_nan_signed_zero_reversed_and_null_bounds() {
    let floats = column(
        DataType::Float64,
        &[
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(1.0),
            ScalarValue::Float64(f64::INFINITY),
            ScalarValue::Null(DataType::Float64),
        ],
    );
    let f = ScalarValue::Float64;
    assert_eq!(between(&floats, f(-0.0), f(0.0), None), [1, 2]);
    assert_eq!(
        between(&floats, f(0.0), f(f64::INFINITY), None),
        [1, 2, 3, 4]
    );
    assert_eq!(between(&floats, f(1.0), f(f64::NAN), None), [0, 3, 4]);
    assert!(between(&floats, f(1.0), f(0.0), None).is_empty());
    assert!(between(&floats, ScalarValue::Null(DataType::Float64), f(1.0), None).is_empty());

    let tiny = column(
        DataType::Int8,
        &[
            ScalarValue::Int8(i8::MIN),
            ScalarValue::Int8(-1),
            ScalarValue::Int8(0),
            ScalarValue::Int8(i8::MAX),
            ScalarValue::Null(DataType::Int8),
        ],
    );
    assert_eq!(
        between(
            &tiny,
            ScalarValue::Int8(-1),
            ScalarValue::Int8(i8::MAX),
            None
        ),
        [1, 2, 3]
    );

    let ints = column(
        DataType::Int32,
        &[
            ScalarValue::Int32(i32::MIN),
            ScalarValue::Int32(0),
            ScalarValue::Int32(i32::MAX),
        ],
    );
    assert_eq!(
        between(
            &ints,
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(0),
            None
        ),
        [0, 1]
    );
    assert!(
        between(
            &ints,
            ScalarValue::Int64(i64::from(i32::MAX) + 1),
            ScalarValue::Int64(i64::MAX),
            None
        )
        .is_empty()
    );

    let constant = Vector::new_constant(ScalarValue::Int64(5), 3);
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    assert_eq!(
        between(
            &constant,
            ScalarValue::Int64(5),
            ScalarValue::Int64(5),
            Some(&active)
        ),
        [0, 2]
    );
}

#[test]
fn boolean_selection_and_null_tests_never_match_null_rows() {
    let flags = column(
        DataType::Boolean,
        &[
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(false),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(true),
        ],
    );
    let select = |input: &Vector, expected: bool, active: Option<&SelectivityVector>| {
        select_boolean(input, expected, active)
            .unwrap()
            .to_indices()
    };
    assert_eq!(select(&flags, true, None), [0, 3]);
    assert_eq!(select(&flags, false, None), [1]);
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, true, true]));
    assert_eq!(select(&flags, true, Some(&active)), [3]);
    assert_eq!(select(&flags, false, Some(&active)), [1]);
    assert!(select(&Vector::new_null(DataType::Boolean, 4), true, None).is_empty());
    assert!(select(&Vector::new_null(DataType::Null, 4), false, None).is_empty());
    let always_false = Vector::new_constant(ScalarValue::Boolean(false), 4);
    assert_eq!(select(&always_false, false, None), [0, 1, 2, 3]);
    assert!(select(&always_false, true, None).is_empty());

    let ints = Vector::new_constant(ScalarValue::Int64(1), 4);
    let err = select_boolean(&ints, true, None).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
    let short = SelectivityVector::all(3);
    let err = select_boolean(&flags, true, Some(&short)).unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal);

    let is_null = eval_is_null(&flags, false);
    let is_not_null = eval_is_null(&flags, true);
    for row in 0..4 {
        assert_eq!(is_null.get_scalar(row), ScalarValue::Boolean(row == 2));
        assert_eq!(is_not_null.get_scalar(row), ScalarValue::Boolean(row != 2));
    }
    let dense = eval_is_null(&always_false, false);
    assert!(matches!(&dense, Vector::Constant(c) if *c.value() == ScalarValue::Boolean(false)));
}

#[test]
fn exact_float_integer_comparisons_keep_boundaries_and_masks() {
    let integer = Vector::from_scalars(
        &DataType::UInt64,
        &[
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::UInt64((1 << 53) + 1),
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(1),
            ScalarValue::Null(DataType::UInt64),
        ],
    )
    .unwrap();
    let floats = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(18_446_744_073_709_551_616.0),
            ScalarValue::Float64((1u64 << 53) as f64),
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(0.0),
        ],
    )
    .unwrap();
    let gt = eval_cmp_selection(&integer, BinaryOp::Gt, &floats).unwrap();
    assert_eq!(gt.to_indices(), [1]);
    assert_eq!(
        eval_cmp_selection(&floats, BinaryOp::Gt, &integer)
            .unwrap()
            .to_indices(),
        [0, 3]
    );
    let eq = eval_comparison(&integer, BinaryOp::Eq, &floats).unwrap();
    assert_eq!(eq.get_scalar(2), ScalarValue::Boolean(true));
    assert_eq!(eq.get_scalar(3), ScalarValue::Boolean(false));
    assert!(eq.is_null(4));
    let bound = Vector::new_constant(ScalarValue::Float32((1u64 << 53) as f32), 5);
    let active =
        SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, false, false, true]));
    assert_eq!(
        eval_cmp_selection_with_active(&bound, BinaryOp::Lt, &integer, Some(&active))
            .unwrap()
            .to_indices(),
        [1]
    );
    let signed = Vector::new_constant(ScalarValue::Int64(-((1i64 << 53) + 1)), 5);
    assert_eq!(
        eval_cmp_selection(&signed, BinaryOp::Lt, &bound)
            .unwrap()
            .active_count(),
        5
    );
}

#[test]
fn decimal_cross_scale_and_narrow_integer_comparison_and_arithmetic() {
    let decimal = Vector::from_scalars(
        &DataType::Decimal(8, 2),
        &[
            ScalarValue::Decimal128(123, 8, 2),
            ScalarValue::Decimal128(-100, 8, 2),
            ScalarValue::Null(DataType::Decimal(8, 2)),
        ],
    )
    .unwrap();
    let same = Vector::new_constant(ScalarValue::Decimal128(123, 8, 2), 3);
    let cross = Vector::new_constant(ScalarValue::Decimal128(1230, 8, 3), 3);
    for right in [&same, &cross] {
        assert_eq!(
            eval_cmp_selection(&decimal, BinaryOp::Eq, right)
                .unwrap()
                .to_indices(),
            [0]
        );
    }
    let unsigned = Vector::new_constant(ScalarValue::UInt16(1), 3);
    let signed = Vector::new_constant(ScalarValue::Int8(-1), 3);
    assert_eq!(
        eval_cmp_selection(&decimal, BinaryOp::Gt, &unsigned)
            .unwrap()
            .to_indices(),
        [0]
    );
    let product = eval_binary(&decimal, BinaryOp::Mul, &signed).unwrap();
    assert_eq!(product.get_scalar(0).to_string(), "-1.23");
    assert!(product.is_null(2));
    let division = eval_binary(&decimal, BinaryOp::Div, &same).unwrap();
    assert_eq!(division.data_type(), DataType::Float64);
    assert_eq!(division.get_scalar(0), ScalarValue::Float64(1.0));
}

fn dictionary(values: Vector) -> Vector {
    Vector::from_dictionary(
        AlignedBuffer::from_slice(&[0, 1, 2, 3, u32::MAX, 1, 0, 2]),
        values,
        Some(Bitmap::from_bools(&[
            true, true, true, true, false, true, true, true,
        ])),
    )
    .unwrap()
}

fn masks() -> [SelectivityVector; 2] {
    [
        [true, false, true, true, true, true, false, false],
        [false, true, false, false, true, false, false, false],
    ]
    .map(|bits| SelectivityVector::from_bitmap(Bitmap::from_bools(&bits)))
}

#[test]
fn sparse_primitive_comparisons_never_flatten_dictionaries() {
    let input = dictionary(
        Vector::from_scalars(
            &DataType::Int64,
            &[
                10_i64.into(),
                20_i64.into(),
                30_i64.into(),
                ScalarValue::Null(DataType::Int64),
            ],
        )
        .unwrap(),
    );
    let constant = Vector::new_constant(ScalarValue::Int64(20), input.len());
    let flat = Vector::Flat(constant.to_flat());
    let [_, sparse] = masks();
    let before = dictionary_flatten_count();
    for other in [&constant, &flat, &input] {
        for (lhs, rhs) in [(&input, other), (other, &input)] {
            let selected =
                eval_cmp_selection_with_active(lhs, BinaryOp::Eq, rhs, Some(&sparse)).unwrap();
            assert_eq!(selected.to_indices(), [1]);
        }
    }
    let between =
        eval_between_selection(&input, &10_i64.into(), &20_i64.into(), Some(&sparse)).unwrap();
    assert_eq!(between.to_indices(), [1]);
    assert_eq!(dictionary_flatten_count(), before);
}

#[test]
fn sparse_between_borrows_large_dictionary_values() {
    let len = 1_000_000;
    let input = Vector::Dictionary(DictionaryVector {
        values: FlatVector::Int64 {
            values: AlignedBuffer::from_fn(100_000, |i| i as i64 + 1),
            nulls: None,
        }
        .into(),
        indices: AlignedBuffer::from_fn(len, |i| (i % 100_000) as u32),
        nulls: None,
    });
    let mut active = MutableBitmap::new_all_unset(len);
    for row in (0..len).step_by(100) {
        active.set(row);
    }
    let active = SelectivityVector::from_bitmap(active.freeze());
    reset_dictionary_flatten_count();
    let selected =
        eval_between_selection(&input, &1_i64.into(), &10_i64.into(), Some(&active)).unwrap();
    assert_eq!(selected.active_count(), 10);
    assert_eq!(dictionary_flatten_count(), 0);
}

#[test]
fn boolean_dictionary_matches_flat() {
    let mixed = dictionary(
        Vector::from_scalars(
            &DataType::Boolean,
            &[
                true.into(),
                false.into(),
                ScalarValue::Null(DataType::Boolean),
                true.into(),
            ],
        )
        .unwrap(),
    );
    let [masked, sparse] = masks();
    for input in [
        dictionary(Vector::new_constant(true.into(), 4)),
        dictionary(Vector::new_constant(false.into(), 4)),
        mixed.clone(),
        dictionary(mixed),
    ] {
        let flat = Vector::Flat(input.to_flat());
        for active in [None, Some(&masked), Some(&sparse)] {
            for expected in [false, true] {
                assert_eq!(
                    select_boolean(&input, expected, active).unwrap(),
                    select_boolean(&flat, expected, active).unwrap()
                );
            }
        }
    }
}

#[test]
fn comparisons_and_between_match_flat() {
    use ScalarValue::*;

    let variant = |s| Variant(goose_ir::variant::parse_json(s).unwrap());
    let dec = |n| Decimal128(n, 8, 2);
    let [masked, sparse] = masks();
    for [a, b, c] in [
        ["a".into(), "b".into(), "long string value".into()],
        [Int32(1), Int32(2), Int32(3)],
        [Int64(-1), Int64(0), Int64(i64::MAX)],
        [dec(10), dec(20), dec(30)],
        [Float64(-0.0), Float64(0.0), Float64(f64::NAN)],
        [Date32(0), Date32(1), Date32(2)],
        [Boolean(false), Boolean(true), Boolean(false)],
        [variant("1"), variant("2"), variant("3")],
    ] {
        let dt = a.data_type();
        let values = [a, b.clone(), c.clone(), Null(dt.clone())];
        let input = dictionary(Vector::from_scalars(&dt, &values).unwrap());
        let flat = Vector::Flat(input.to_flat());
        for active in [None, Some(&masked), Some(&sparse)] {
            assert_eq!(
                eval_between_selection(&input, &b, &c, active).unwrap(),
                eval_between_selection(&flat, &b, &c, active).unwrap(),
                "{dt:?} {active:?}"
            );
            for bound in &values[1..] {
                let k = Vector::new_constant(bound.clone(), input.len());
                for (l, r, fl, fr) in [(&input, &k, &flat, &k), (&k, &input, &k, &flat)] {
                    for op in OPS {
                        assert_eq!(
                            eval_cmp_selection_with_active(l, op, r, active).unwrap(),
                            eval_cmp_selection_with_active(fl, op, fr, active).unwrap(),
                            "{dt:?} {op:?} {active:?}"
                        );
                        let mask = active.and_then(SelectivityVector::bitmap);
                        assert_eq!(
                            eval_comparison_with_active(l, op, r, mask).unwrap(),
                            eval_comparison_with_active(fl, op, fr, mask).unwrap(),
                            "{dt:?} {op:?} {active:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn casts_only_visit_referenced_active_codes() {
    use ScalarValue::*;

    for (entries, bound) in [
        (["2025-01-01".into(), "not-a-date".into()], Date32(20089)),
        ([Date32(0), Date32(i32::MAX)], TimestampMicros(0)),
    ] {
        let input = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0, 0, 1, 1]),
            values: Vector::from_scalars(&entries[0].data_type(), &entries)
                .unwrap()
                .to_flat()
                .into(),
            nulls: Some(Bitmap::from_bools(&[true, true, false, true])),
        });
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, true, false]));
        for (v, active) in [(&input.slice(0, 2), None), (&input, Some(&mask))] {
            let k = Vector::new_constant(bound.clone(), v.len());
            for (l, r) in [(v, &k), (&k, v)] {
                let rows = active.and_then(SelectivityVector::bitmap);
                let result = eval_comparison_with_active(l, BinaryOp::Eq, r, rows).unwrap();
                assert_eq!(
                    select_boolean(&result, true, None).unwrap().to_indices(),
                    [0, 1]
                );
                assert_eq!(
                    eval_cmp_selection_with_active(l, BinaryOp::Eq, r, active)
                        .unwrap()
                        .to_indices(),
                    [0, 1]
                );
            }
            assert_eq!(
                eval_between_selection(v, &bound, &bound, active)
                    .unwrap()
                    .to_indices(),
                [0, 1]
            );
        }
        let k = Vector::new_constant(bound.clone(), input.len());
        assert!(eval_cmp_selection(&input, BinaryOp::Eq, &k).is_err());
        assert!(eval_between_selection(&input, &bound, &bound, None).is_err());
    }
}

#[test]
fn empty_dictionary_checks_types_before_null_shortcuts() {
    let input = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[u32::MAX]),
        values: Vector::new_null(DataType::Int32, 0).to_flat().into(),
        nulls: Some(Bitmap::new_all_unset(1)),
    });
    let k = Vector::new_null(DataType::Boolean, 1);
    assert!(eval_cmp_selection(&input, BinaryOp::Eq, &k).is_err());
    assert!(eval_cmp_selection(&k, BinaryOp::Eq, &input).is_err());
    assert!(eval_between_selection(&input, &false.into(), &true.into(), None).is_err());
}

#[test]
fn dictionary_null_comparison_preserves_fallible_conversion_errors() {
    let bad = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0, 0]),
        values: Vector::from_scalars(&DataType::Utf8, &["bad-date".into()])
            .unwrap()
            .to_flat()
            .into(),
        nulls: None,
    });
    let null_date = Vector::new_null(DataType::Date32, 2);
    for (l, r) in [(&bad, &null_date), (&null_date, &bad)] {
        assert!(eval_cmp_selection_with_active(l, BinaryOp::Eq, r, None).is_err());
        assert!(eval_comparison_with_active(l, BinaryOp::Eq, r, None).is_err());
    }
}

#[test]
fn dictionary_between_validates_checked_bound_conversions() {
    use ScalarValue::*;

    let const_ts = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0, 0]),
        values: Vector::new_constant(TimestampMicros(0), 1).to_flat().into(),
        nulls: None,
    });
    assert!(eval_between_selection(&const_ts, &Date32(0), &Date32(i32::MAX), None).is_err());

    let all_null_ts = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0, 0]),
        values: Vector::from_scalars(&DataType::TimestampMicros, &[TimestampMicros(0)])
            .unwrap()
            .to_flat()
            .into(),
        nulls: Some(Bitmap::new_all_unset(2)),
    });
    assert!(eval_between_selection(&all_null_ts, &Date32(0), &Date32(i32::MAX), None).is_err());
}

#[test]
fn large_dictionary_constant_fallback_avoids_flattening_under_tight_scratch_budget() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_vector::eval_memory::EvalMemoryScope;
    use goose_vector::eval_memory::EvalMemoryTracker;

    struct TightTracker {
        limit: usize,
        used: AtomicUsize,
        peak: AtomicUsize,
    }
    impl EvalMemoryTracker for TightTracker {
        fn try_reserve(&self, bytes: usize) -> exn::Result<(), VectorError> {
            let mut cur = self.used.load(Ordering::Acquire);
            loop {
                let next = cur.saturating_add(bytes);
                if next > self.limit {
                    exn::bail!(VectorError::new(
                        ErrorCode::MemoryLimitExceeded,
                        "test limit"
                    ));
                }
                match self.used.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        self.peak.fetch_max(next, Ordering::AcqRel);
                        return Ok(());
                    }
                    Err(actual) => cur = actual,
                }
            }
        }
        fn release(&self, bytes: usize) {
            self.used.fetch_sub(bytes, Ordering::AcqRel);
        }
    }

    let dict_len = 4_096;
    let len = 8_192;
    let mut dict_nulls = MutableBitmap::new_all_set(dict_len);
    dict_nulls.unset(0);
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(dict_len, |i| i as i64),
            nulls: Some(dict_nulls.freeze()),
        }),
        indices: AlignedBuffer::from_fn(len, |i| (i % dict_len) as u32),
        nulls: None,
    });
    let constant = Vector::new_constant(ScalarValue::Int64(10), len);
    let mut mask = MutableBitmap::new_all_unset(len);
    for row in (0..len).step_by(2) {
        mask.set(row);
    }
    let active = mask.freeze();

    let tracker = Arc::new(TightTracker {
        limit: 256,
        used: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    let _scope = EvalMemoryScope::enter(Arc::clone(&tracker) as Arc<dyn EvalMemoryTracker>);
    reset_dictionary_flatten_count();
    let out = eval_comparison_with_active(&dict, BinaryOp::Eq, &constant, Some(&active)).unwrap();
    assert_eq!(dictionary_flatten_count(), 0);
    assert_eq!(tracker.used.load(Ordering::Acquire), 0);
    assert!(tracker.peak.load(Ordering::Acquire) <= 256);
    for row in [0, 1, 10, 11, dict_len, dict_len + 10, len - 2, len - 1] {
        if !active.is_set(row) || row % dict_len == 0 {
            assert!(out.is_null(row), "row {row} should be NULL");
        } else {
            assert_eq!(
                out.get_scalar(row),
                ScalarValue::Boolean(row % dict_len == 10),
                "row {row} mismatch"
            );
        }
    }

    let float_const = Vector::new_constant(ScalarValue::Float64(10.0), len);
    reset_dictionary_flatten_count();
    let out_f =
        eval_comparison_with_active(&dict, BinaryOp::Eq, &float_const, Some(&active)).unwrap();
    assert_eq!(dictionary_flatten_count(), 0);
    assert_eq!(tracker.used.load(Ordering::Acquire), 0);
    for row in [0, 1, 10, 11, dict_len, dict_len + 10, len - 2, len - 1] {
        if !active.is_set(row) || row % dict_len == 0 {
            assert!(out_f.is_null(row), "row {row} should be NULL");
        } else {
            assert_eq!(
                out_f.get_scalar(row),
                ScalarValue::Boolean(row % dict_len == 10),
                "row {row} float mismatch"
            );
        }
    }

    let mut dec_nulls = MutableBitmap::new_all_set(dict_len);
    dec_nulls.unset(0);
    let dec_dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Decimal128 {
            values: AlignedBuffer::from_fn(dict_len, |i| (i as i128) * 100),
            precision: 12,
            scale: 2,
            nulls: Some(dec_nulls.freeze()),
        }),
        indices: AlignedBuffer::from_fn(len, |i| (i % dict_len) as u32),
        nulls: None,
    });
    let dec_const = Vector::new_constant(ScalarValue::Decimal128(10_000, 12, 3), len);
    reset_dictionary_flatten_count();
    let out_d =
        eval_comparison_with_active(&dec_dict, BinaryOp::Eq, &dec_const, Some(&active)).unwrap();
    assert_eq!(dictionary_flatten_count(), 0);
    assert_eq!(tracker.used.load(Ordering::Acquire), 0);
    for row in [0, 1, 10, 11, dict_len, dict_len + 10, len - 2, len - 1] {
        if !active.is_set(row) || row % dict_len == 0 {
            assert!(out_d.is_null(row), "row {row} should be NULL");
        } else {
            assert_eq!(
                out_d.get_scalar(row),
                ScalarValue::Boolean(row % dict_len == 10),
                "row {row} decimal mismatch"
            );
        }
    }
}

#[test]
fn test_vector_dictionary_and_kernels() {
    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("AIR".into()),
                ScalarValue::Utf8("RAIL".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let indices = AlignedBuffer::from_slice(&[0u32, 1, 0, 1]);
    let dict = Vector::Dictionary(DictionaryVector {
        indices,
        values: dict_vals,
        nulls: None,
    });
    assert_eq!(dict.get_scalar(1), ScalarValue::Utf8("RAIL".into()));

    let a = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(40),
        ],
    )
    .unwrap();
    let b = Vector::new_constant(ScalarValue::Int64(5), 4);
    let sum = eval_binary(&a, BinaryOp::Add, &b).unwrap();
    assert_eq!(sum.get_scalar(0), ScalarValue::Int64(15));
    assert_eq!(sum.get_scalar(1), ScalarValue::Int64(25));
    assert!(sum.is_null(2));
    assert_eq!(sum.get_scalar(3), ScalarValue::Int64(45));

    let sel = eval_cmp_selection(
        &sum,
        BinaryOp::Gt,
        &Vector::new_constant(ScalarValue::Int64(20), 4),
    )
    .unwrap();
    assert_eq!(sel.to_indices(), vec![1, 3]);
}

#[test]
fn test_word_level_cmp_and_between_kernels() {
    for len in [0usize, 1, 63, 64, 65, 130, 4096] {
        let mut scalars = Vec::with_capacity(len);
        let mut active_bools = Vec::with_capacity(len);
        for i in 0..len {
            if i % 7 == 0 {
                scalars.push(ScalarValue::Null(DataType::Int32));
            } else {
                scalars.push(ScalarValue::Int32((i % 50) as i32));
            }
            active_bools.push(!(64..128).contains(&i));
        }
        let vec = Vector::from_scalars(&DataType::Int32, &scalars).unwrap();
        let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&active_bools));

        let cmp = eval_cmp_selection_with_active(
            &vec,
            BinaryOp::GtEq,
            &Vector::new_constant(ScalarValue::Int64(20), len),
            Some(&active),
        )
        .unwrap();

        let btw = eval_between_selection(
            &vec,
            &ScalarValue::Int64(10),
            &ScalarValue::Int64(30),
            Some(&active),
        )
        .unwrap();

        let expected_cmp: Vec<u32> = (0..len)
            .filter(|&i| active_bools[i] && matches!(scalars[i], ScalarValue::Int32(v) if v >= 20))
            .map(|i| i as u32)
            .collect();
        let expected_btw: Vec<u32> = (0..len)
            .filter(|&i| {
                active_bools[i]
                    && matches!(scalars[i], ScalarValue::Int32(v) if (10..=30).contains(&v))
            })
            .map(|i| i as u32)
            .collect();

        assert_eq!(cmp.to_indices(), expected_cmp, "cmp mismatch for len={len}");
        assert_eq!(
            btw.to_indices(),
            expected_btw,
            "between mismatch for len={len}"
        );
    }
}

#[test]
fn predicate_selection_keeps_truth_separate_from_validity() {
    let source = Vector::from_scalars(
        &DataType::Boolean,
        &[
            ScalarValue::Boolean(true),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(false),
        ],
    )
    .unwrap();
    let inner = Vector::Dictionary(DictionaryVector {
        values: Arc::new(source.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 2, 0]),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false])),
    });
    let dict = Vector::from_dictionary(
        AlignedBuffer::from_slice(&[0, 2, 1, 3, 0, 2]),
        inner,
        Some(Bitmap::from_bools(&[true, true, true, true, false, true])),
    )
    .unwrap();
    let rows =
        SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, true, true, true, false]));
    for col in [dict.clone(), Vector::Flat(dict.to_flat())] {
        assert_eq!(
            select_boolean(&col, true, Some(&rows))
                .unwrap()
                .to_indices(),
            vec![0]
        );
        assert_eq!(
            select_boolean(&col, false, Some(&rows))
                .unwrap()
                .to_indices(),
            vec![1]
        );
        assert_eq!(
            select_boolean(&col, false, None).unwrap().to_indices(),
            vec![1, 5]
        );
    }
    let constant = Vector::new_constant(ScalarValue::Boolean(false), 6);
    assert_eq!(select_boolean(&constant, false, Some(&rows)).unwrap(), rows);
    assert!(
        select_boolean(&constant, true, Some(&rows))
            .unwrap()
            .is_empty_selection()
    );
    assert!(select_boolean(&constant, false, Some(&SelectivityVector::all(5))).is_err());

    let mut b = StringViewBuilder::with_capacity(64);
    for i in 0..64 {
        b.append_str(&format!("out_of_line_payload_{i:05}_{}", "z".repeat(40)));
    }
    let all_null = Vector::Flat(b.finish().with_validity(Some(Bitmap::new_all_unset(64))));
    let cmp = eval_comparison(
        &all_null,
        BinaryOp::Eq,
        &Vector::new_constant(ScalarValue::Utf8("needle".into()), 64),
    )
    .unwrap();
    assert_eq!(cmp.len(), 64);
    assert!(cmp.is_null(0));
}

#[test]
fn sliced_boolean_kernels_preserve_validity_without_decoding_whole_inputs() {
    use goose_function::FuncRegistry;
    use goose_function::kernels::eval_is_null_with_active;
    use goose_ir::UnaryOp;

    let len = 131;
    let dt = DataType::Boolean;
    let null = ScalarValue::Null(dt.clone());
    let dict = Vector::from_dictionary(
        AlignedBuffer::from_fn(len + 5, |i| (i % 3) as u32),
        column(dt.clone(), &[true.into(), false.into(), null.clone()]),
        Some(Bitmap::from_bools(
            &(0..len + 5).map(|i| i % 7 != 0).collect::<Vec<_>>(),
        )),
    )
    .unwrap();
    let lhs = dict.slice(5, len);
    let inputs = [
        lhs.clone(),
        dict.slice(1, len),
        Vector::Flat(lhs.to_flat()),
        Vector::new_constant(true.into(), len),
        Vector::new_constant(false.into(), len),
        Vector::new_null(dt.clone(), len),
    ];
    let flats = inputs.each_ref().map(|v| Vector::Flat(v.to_flat()));
    let reg = FuncRegistry::get();
    reset_dictionary_flatten_count();
    for rows in [
        SelectivityVector::all(len),
        SelectivityVector::empty(len),
        SelectivityVector::from_sorted_u32_indices(len, &[0, 1, 2, 63, 64, 65, 129, 130]),
    ] {
        let check = |result: Vector, reference: Vector| {
            assert_eq!(result.len(), len);
            for i in 0..len {
                let expected = if rows.is_selected(i) {
                    reference.get_scalar(i)
                } else {
                    null.clone()
                };
                assert_eq!(result.is_null(i), expected.is_null());
                assert_eq!(result.get_scalar(i), expected);
            }
        };
        for (l, lf) in inputs.iter().zip(&flats) {
            for negated in [true, false] {
                check(
                    eval_is_null_with_active(l, negated, Some(&rows)),
                    eval_is_null(lf, negated),
                );
            }
            check(
                reg.eval_unary(UnaryOp::Not, l, Some(&rows), &dt).unwrap(),
                reg.eval_unary(UnaryOp::Not, lf, None, &dt).unwrap(),
            );
            for (r, rf) in inputs.iter().zip(&flats) {
                for op in OPS.into_iter().chain([
                    BinaryOp::And,
                    BinaryOp::Or,
                    BinaryOp::IsDistinctFrom,
                    BinaryOp::IsNotDistinctFrom,
                ]) {
                    check(
                        reg.eval_binary(op, l, r, Some(&rows), &dt).unwrap(),
                        reg.eval_binary(op, lf, rf, None, &dt).unwrap(),
                    );
                }
            }
        }
    }
    assert_eq!(dictionary_flatten_count(), 0);
    assert!(matches!(
        eval_is_null(&inputs[5], false),
        Vector::Constant(_)
    ));
    assert!(matches!(
        reg.eval_unary(UnaryOp::Not, &lhs, None, &dt).unwrap(),
        Vector::Dictionary(_)
    ));
}

#[test]
fn sparse_callbacks_only_visit_selected_rows_in_input_order() {
    use goose_function::FunctionError;
    use goose_function::test_utils::vectorize_1_nullable_fallible;
    use goose_function::test_utils::vectorize_2_fallible;
    use goose_function::test_utils::vectorize_3_fallible;
    use goose_vector::Int64;
    use goose_vector::Int64Type;

    let len = 137;
    let indices = [1, 63, 64, 67, 136];
    let rows = SelectivityVector::from_sorted_u32_indices(len, &indices);
    let dict = Vector::from_dictionary(
        AlignedBuffer::from_fn(len + 3, |i| match i {
            4 | 139 => 1,
            66 => 2,
            67 => 3,
            _ => 0,
        }),
        column(
            DataType::Int64,
            &[
                0_i64.into(),
                7_i64.into(),
                3_i64.into(),
                ScalarValue::Null(DataType::Int64),
            ],
        ),
        Some(Bitmap::from_bools(
            &(0..len + 3).map(|i| i != 70).collect::<Vec<_>>(),
        )),
    )
    .unwrap()
    .slice(3, len);
    let flat = Vector::Flat(dict.to_flat());
    let k = Vector::new_constant(10_i64.into(), len);
    let c = k.view::<Int64Type>().unwrap();
    for input in [&flat, &dict] {
        let v = input.view::<Int64Type>().unwrap();
        for active in [
            &rows,
            &SelectivityVector::from_bitmap(rows.clone().into_bitmap()),
        ] {
            let mut seen = Vec::new();
            let unary = vectorize_1_nullable_fallible::<Int64Type, Int64Type, _>(
                v,
                Some(active),
                (),
                |x| {
                    seen.push(x.map(|n| n.0));
                    Ok(x)
                },
            )
            .unwrap();
            assert_eq!(seen, [Some(7), Some(3), None, None, Some(7)]);
            let checked = |x: Int64| {
                if x.0 == 0 {
                    exn::bail!(FunctionError::invalid_sql("inactive zero"));
                }
                Ok(x)
            };
            let binary = vectorize_2_fallible::<Int64Type, Int64Type, Int64Type, _>(
                v,
                c,
                Some(active),
                (),
                |x, _| checked(x),
            )
            .unwrap();
            let ternary = vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Int64Type, _>(
                v,
                c,
                v,
                Some(active),
                (),
                |x, _, _| checked(x),
            )
            .unwrap();
            let expected = flat.clone().with_active_rows(active.bitmap()).unwrap();
            for out in [unary, binary, ternary] {
                assert_eq!(out, expected);
            }
        }
    }
}

#[test]
fn sparse_byte_kernels_keep_shared_buffers_and_nulls() {
    use goose_function::test_utils::eval_octet_length;
    use goose_function::test_utils::eval_string_length_with_active;
    use goose_function::test_utils::eval_string_upper_lower_with_active;

    let input = dictionary(column(
        DataType::Utf8,
        &[
            "".into(),
            "long out-of-line Straße".into(),
            "Σ".into(),
            ScalarValue::Null(DataType::Utf8),
        ],
    ));
    let flat = Vector::Flat(input.to_flat());
    for pair in [[0, 1], [2, 3], [4, 5]] {
        let rows = SelectivityVector::from_sorted_u32_indices(input.len(), &pair);
        let mask = rows.bitmap();
        let upper: fn(&Vector, Option<&Bitmap>) -> _ =
            |v, active| eval_string_upper_lower_with_active(v, true, active);
        for eval in [eval_string_length_with_active, eval_octet_length, upper] {
            let expected = eval(&flat, None).unwrap().with_active_rows(mask).unwrap();
            for v in [&flat, &input] {
                assert_eq!(eval(v, mask).unwrap(), expected);
            }
        }
    }
}
