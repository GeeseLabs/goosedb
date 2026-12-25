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

use goose_function::FuncRegistry;
use goose_function::eval_distinct_selection;
use goose_function::test_utils::vectorize_3_fallible;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::Int64Type;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn floor_ceil_and_sign_accept_every_integer_width() {
    let reg = FuncRegistry::get();
    let one = |func, value: ScalarValue, out: &DataType| {
        let arg = Vector::new_constant(value, 1);
        reg.eval_scalar(func, &[&arg], None, out, 1)
            .unwrap()
            .get_scalar(0)
    };
    for value in [
        ScalarValue::Int8(-7),
        ScalarValue::Int16(-300),
        ScalarValue::UInt8(200),
        ScalarValue::UInt16(60_000),
        ScalarValue::UInt32(4_000_000_000),
        ScalarValue::UInt64(u64::MAX),
    ] {
        let dt = value.data_type();
        for func in [ScalarFunc::Floor, ScalarFunc::Ceil] {
            assert_eq!(one(func, value.clone(), &dt), value);
        }
        let sign = value.as_integer().unwrap().signum() as i32;
        assert_eq!(
            one(ScalarFunc::Sign, value, &DataType::Int32),
            ScalarValue::Int32(sign)
        );
    }
    assert_eq!(
        one(ScalarFunc::Sign, ScalarValue::UInt8(0), &DataType::Int32),
        ScalarValue::Int32(0)
    );
}

#[test]
fn round_keeps_non_finite_values_at_any_precision() {
    let reg = FuncRegistry::get();
    let round = |value: f64, digits: i64| -> f64 {
        let lhs = Vector::new_constant(ScalarValue::Float64(value), 1);
        let rhs = Vector::new_constant(ScalarValue::Int64(digits), 1);
        match reg
            .eval_scalar(
                ScalarFunc::Round,
                &[&lhs, &rhs],
                None,
                &DataType::Float64,
                1,
            )
            .unwrap()
            .get_scalar(0)
        {
            ScalarValue::Float64(v) => v,
            other => panic!("expected Float64, got {other:?}"),
        }
    };
    for digits in [-400, -309, -1, 0, 2, 400] {
        assert_eq!(round(f64::INFINITY, digits), f64::INFINITY);
        assert_eq!(round(f64::NEG_INFINITY, digits), f64::NEG_INFINITY);
        assert!(round(f64::NAN, digits).is_nan());
    }
    assert_eq!(round(-5.0, -309).to_bits(), (-0.0f64).to_bits());
}

#[test]
fn dense_arithmetic_honors_a_wider_output_type() {
    let lhs = Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(i32::MAX)]).unwrap();
    let rhs = Vector::new_constant(ScalarValue::Int32(1), 1);
    let sum = FuncRegistry::get()
        .eval_binary(BinaryOp::Add, &lhs, &rhs, None, &DataType::Int64)
        .unwrap();
    assert_eq!(sum.data_type(), DataType::Int64);
    assert_eq!(
        sum.get_scalar(0),
        ScalarValue::Int64(i64::from(i32::MAX) + 1)
    );
}

#[test]
fn dense_decimal_agrees_with_masked_arithmetic_and_respects_bound_precision() {
    let dt = DataType::Decimal(38, 2);
    let dec = |v| ScalarValue::Decimal128(v, 38, 2);
    let rhs = Vector::new_constant(dec(1), 3);
    let add = |values, active: Option<&SelectivityVector>, output: &DataType| {
        let lhs = Vector::from_scalars(&dt, values).unwrap();
        FuncRegistry::get().eval_binary(BinaryOp::Add, &lhs, &rhs, active, output)
    };
    let rows = [dec(1), ScalarValue::Null(dt.clone()), dec(-1)];
    for mask in [None, Some(&SelectivityVector::all(3))] {
        let result = add(&rows, mask, &dt).unwrap();
        assert_eq!(result.get_scalar(0), dec(2));
        assert_eq!(result.get_scalar(1), ScalarValue::Null(dt.clone()));
        assert_eq!(result.get_scalar(2), dec(0));
        let custom = add(&rows, mask, &DataType::Decimal(5, 2)).unwrap();
        assert_eq!(custom.get_scalar(0), ScalarValue::Decimal128(2, 5, 2));
    }
    let dictionary = Vector::Dictionary(DictionaryVector {
        values: Arc::new(Vector::from_scalars(&dt, &rows).unwrap().to_flat()),
        indices: AlignedBuffer::from_slice(&[2, 1, 0]),
        nulls: Some(Bitmap::from_bools(&[true, true, false])),
    });
    let result = FuncRegistry::get()
        .eval_binary(BinaryOp::Add, &dictionary, &rhs, None, &dt)
        .unwrap();
    assert_eq!(result.get_scalar(0), dec(0));
    assert!(result.is_null(1) && result.is_null(2));
    let overflow = [dec(1), dec(10_i128.pow(38) - 1), dec(-1)];
    assert!(add(&overflow, None, &dt).is_err());
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    let result = add(&overflow, Some(&active), &dt).unwrap();
    assert_eq!(result.get_scalar(0), dec(2));
    assert_eq!(result.get_scalar(2), dec(0));
    let rhs = Vector::from_scalars(&dt, &[dec(3), dec(1 - 10_i128.pow(38)), dec(0)]).unwrap();
    let left = Vector::new_constant(dec(1), 3);
    let diff = FuncRegistry::get()
        .eval_binary(BinaryOp::Sub, &left, &rhs, Some(&active), &dt)
        .unwrap();
    assert_eq!(diff.get_scalar(0), dec(-2));
    assert!(diff.is_null(1));
    assert_eq!(diff.get_scalar(2), dec(1));
}

#[test]
fn distinct_comparisons_preserve_null_nan_and_exact_numeric_keys() {
    let make =
        |values: &[ScalarValue], data_type| Vector::from_scalars(&data_type, values).unwrap();
    let values = make(
        &[
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Null(DataType::Float64),
            ScalarValue::Float64(9_007_199_254_740_992.0),
            ScalarValue::Float64(18_446_744_073_709_551_616.0),
        ],
        DataType::Float64,
    );
    let mixed = make(
        &[
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(1),
            ScalarValue::Null(DataType::UInt64),
            ScalarValue::UInt64(9_007_199_254_740_993),
            ScalarValue::UInt64(u64::MAX),
        ],
        DataType::UInt64,
    );
    for (lhs, rhs) in [(&values, &mixed), (&mixed, &values)] {
        let result = eval_distinct_selection(BinaryOp::IsNotDistinctFrom, lhs, rhs, None).unwrap();
        assert_eq!(result.to_indices(), vec![0, 2]);
    }
    let other = make(
        &[
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(f64::from_bits(0xfff8_0000_0000_0001)),
            ScalarValue::Null(DataType::Float64),
            ScalarValue::Float64(1.0),
            ScalarValue::Float64(1.0),
        ],
        DataType::Float64,
    );
    let mut active = MutableBitmap::new_all_unset(5);
    active.set(1);
    active.set(3);
    let selected = SelectivityVector::from_bitmap(active.freeze());
    assert_eq!(
        eval_distinct_selection(
            BinaryOp::IsNotDistinctFrom,
            &values,
            &other,
            Some(&selected)
        )
        .unwrap()
        .to_indices(),
        vec![1]
    );
    assert_eq!(
        eval_distinct_selection(BinaryOp::IsDistinctFrom, &values, &other, Some(&selected))
            .unwrap()
            .to_indices(),
        vec![3]
    );
    let null = Vector::new_null(DataType::Float64, values.len());
    let nulls = eval_distinct_selection(BinaryOp::IsNotDistinctFrom, &values, &null, None).unwrap();
    assert_eq!(nulls.to_indices(), vec![2]);
    assert_eq!(nulls.bitmap().map(Bitmap::count_ones), Some(1));
}

#[test]
fn coalesce_reuses_complete_first_input_and_casts_only_needed_rows() {
    let reg = FuncRegistry::get();
    let complete = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(7),
            ScalarValue::Int64(8),
            ScalarValue::Int64(9),
        ],
    )
    .unwrap();
    let bad = Vector::new_constant(ScalarValue::Utf8("bad".to_owned()), 3);
    let result = reg
        .eval_scalar(
            ScalarFunc::Coalesce,
            &[&complete, &bad],
            None,
            &DataType::Int64,
            3,
        )
        .unwrap();
    let (FlatVector::Int64 { values: input, .. }, FlatVector::Int64 { values: output, .. }) =
        (complete.to_flat(), result.to_flat())
    else {
        panic!("Int64 inputs")
    };
    assert_eq!(input.as_ptr(), output.as_ptr());

    let sparse = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(7),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(9),
        ],
    )
    .unwrap();
    let text = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("bad".to_owned()),
            ScalarValue::Utf8("8".to_owned()),
            ScalarValue::Utf8("bad".to_owned()),
        ],
    )
    .unwrap();
    let result = reg
        .eval_scalar(
            ScalarFunc::Coalesce,
            &[&sparse, &text],
            None,
            &DataType::Int64,
            3,
        )
        .unwrap();
    for (row, expected) in [7, 8, 9].into_iter().enumerate() {
        assert_eq!(result.get_scalar(row), ScalarValue::Int64(expected));
    }
}

#[test]
fn folded_results_keep_physical_rows_and_skip_unselected_errors() {
    let reg = FuncRegistry::get();
    let first = Vector::new_constant(ScalarValue::Int64(8), 4);
    let second = Vector::new_constant(ScalarValue::Int64(2), 4);
    let selected = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, false, true]));
    let args = [&first, &second];
    let check = |vector: Vector, value: ScalarValue| {
        assert_eq!(vector.len(), 4);
        for r in 0..4 {
            if selected.is_selected(r) {
                assert_eq!(vector.get_scalar(r), value);
            } else {
                assert!(vector.is_null(r));
            }
        }
    };
    check(
        reg.eval_scalar(
            ScalarFunc::NullIf,
            &args,
            Some(&selected),
            &DataType::Int64,
            4,
        )
        .unwrap(),
        ScalarValue::Int64(8),
    );
    check(
        reg.eval_binary(
            BinaryOp::IntDiv,
            &first,
            &second,
            Some(&selected),
            &DataType::Int64,
        )
        .unwrap(),
        ScalarValue::Int64(4),
    );
    for op in [
        BinaryOp::Gt,
        BinaryOp::IsDistinctFrom,
        BinaryOp::IsNotDistinctFrom,
    ] {
        check(
            reg.eval_binary(op, &first, &second, Some(&selected), &DataType::Boolean)
                .unwrap(),
            ScalarValue::Boolean(op != BinaryOp::IsNotDistinctFrom),
        );
    }
    let hex = Vector::new_constant(ScalarValue::Utf8("4142".to_owned()), 4);
    check(
        reg.eval_scalar(
            ScalarFunc::Unhex,
            &[&hex],
            Some(&selected),
            &DataType::Binary,
            4,
        )
        .unwrap(),
        ScalarValue::Binary(vec![65, 66]),
    );
    let typed = first.view::<Int64Type>().unwrap();
    for (active, expected_calls) in [(&selected, 1), (&SelectivityVector::empty(4), 0)] {
        let mut calls = 0;
        let out = vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Int64Type, _>(
            typed,
            typed,
            typed,
            Some(active),
            (),
            |a, b, c| {
                calls += 1;
                Ok(goose_vector::Int64(a.0 + b.0 + c.0))
            },
        )
        .unwrap();
        assert_eq!(calls, expected_calls);
        assert!((0..4).all(|r| out.is_null(r) != active.is_selected(r)));
    }
}

#[test]
fn vectorize_fallible_skips_unselected_lanes_for_div_zero_and_min_overflow() {
    let reg = FuncRegistry::get();
    let lhs = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),        // unselected: 1 / 0
            ScalarValue::Int64(i64::MIN), // unselected: i64::MIN / -1
            ScalarValue::Int64(20),
        ],
    )
    .unwrap();
    let rhs = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(2),
            ScalarValue::Int64(0),
            ScalarValue::Int64(-1),
            ScalarValue::Int64(5),
        ],
    )
    .unwrap();
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, false, true]));

    let out = reg
        .eval_binary(
            BinaryOp::IntDiv,
            &lhs,
            &rhs,
            Some(&active),
            &DataType::Int64,
        )
        .unwrap();
    assert_eq!(out.get_scalar(0), ScalarValue::Int64(5));
    assert!(out.get_scalar(1).is_null());
    assert!(out.get_scalar(2).is_null());
    assert_eq!(out.get_scalar(3), ScalarValue::Int64(4));

    // Checked cast on unselected invalid UTF-8 lane must not error either.
    let strs = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("42".into()),
            ScalarValue::Utf8("not_an_int".into()),
        ],
    )
    .unwrap();
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false]));
    let casted = reg.eval_cast(&strs, Some(&mask), &DataType::Int64).unwrap();
    assert_eq!(casted.get_scalar(0), ScalarValue::Int64(42));
    assert!(casted.get_scalar(1).is_null());

    // DATEADD overflow on unselected lane must not error.
    let units = Vector::new_constant(ScalarValue::Utf8("day".into()), 2);
    let counts = Vector::from_scalars(
        &DataType::Int64,
        &[ScalarValue::Int64(1), ScalarValue::Int64(i64::MAX)],
    )
    .unwrap();
    let dates = Vector::from_scalars(
        &DataType::Date32,
        &[ScalarValue::Date32(100), ScalarValue::Date32(i32::MAX)],
    )
    .unwrap();
    let added = reg
        .eval_scalar(
            ScalarFunc::DateAdd,
            &[&units, &counts, &dates],
            Some(&mask),
            &DataType::Date32,
            2,
        )
        .unwrap();
    assert_eq!(added.get_scalar(0), ScalarValue::Date32(101));
    assert!(added.get_scalar(1).is_null());
}

#[test]
fn vectorize_combinators_cover_all_encodings_masks_and_errors() {
    use goose_function::FunctionError;
    use goose_function::test_utils::vectorize_1;
    use goose_function::test_utils::vectorize_1_fallible;
    use goose_function::test_utils::vectorize_1_nullable;
    use goose_function::test_utils::vectorize_1_nullable_fallible;
    use goose_function::test_utils::vectorize_2;
    use goose_function::test_utils::vectorize_2_fallible;
    use goose_function::test_utils::vectorize_2_nullable;
    use goose_function::test_utils::vectorize_2_nullable_fallible;
    use goose_vector::Int64;

    let flat = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(10),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(0),
            ScalarValue::Int64(30),
        ],
    )
    .unwrap();
    let const_v = Vector::new_constant(ScalarValue::Int64(5), 4);
    let const_null = Vector::new_null(DataType::Int64, 4);
    let dict_vals = Vector::from_scalars(
        &DataType::Int64,
        &[ScalarValue::Int64(2), ScalarValue::Null(DataType::Int64)],
    )
    .unwrap();
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(dict_vals.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 0, 0]),
        nulls: Some(Bitmap::from_bools(&[true, true, false, true])),
    });
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, false, true]));
    let empty_mask = SelectivityVector::empty(4);
    let zero_len = Vector::from_scalars(&DataType::Int64, &[]).unwrap();

    // vectorize_1 & vectorize_1_nullable across Flat, Const, ConstNull, Dict, empty, masked
    for input in [&flat, &const_v, &const_null, &dict] {
        let view = input.view::<Int64Type>().unwrap();
        let v1 = vectorize_1::<Int64Type, Int64Type, _>(view, Some(&mask), (), |x| Int64(x.0 * 2));
        let v1n = vectorize_1_nullable::<Int64Type, Int64Type, _>(view, Some(&mask), (), |x| {
            Some(Int64(x.map_or(-1, |v| v.0)))
        });
        assert_eq!(v1.len(), 4);
        assert!(v1.is_null(2));
        assert!(v1n.is_null(2));
        assert_eq!(
            v1n.get_scalar(0),
            ScalarValue::Int64(input.get_scalar(0).as_integer().map_or(-1, |x| x as i64))
        );
        // Empty selection must never invoke callback
        let mut called = 0;
        let emp =
            vectorize_1_nullable::<Int64Type, Int64Type, _>(view, Some(&empty_mask), (), |_| {
                called += 1;
                Some(Int64(1))
            });
        assert_eq!(called, 0);
        assert!((0..4).all(|i| emp.is_null(i)));
    }
    assert_eq!(
        vectorize_1::<Int64Type, Int64Type, _>(
            zero_len.view::<Int64Type>().unwrap(),
            None,
            (),
            |x| x
        )
        .len(),
        0
    );

    // vectorize_1_fallible & vectorize_1_nullable_fallible skip error on unselected lane 2 (value
    // == 0)
    let fv = flat.view::<Int64Type>().unwrap();
    let ok = vectorize_1_fallible::<Int64Type, Int64Type, _>(fv, Some(&mask), (), |x| {
        if x.0 == 0 {
            exn::bail!(FunctionError::invalid_sql("zero"))
        }
        Ok(Int64(100 / x.0))
    })
    .unwrap();
    assert_eq!(ok.get_scalar(0), ScalarValue::Int64(10));
    assert!(ok.is_null(1) && ok.is_null(2));
    assert_eq!(ok.get_scalar(3), ScalarValue::Int64(3));
    assert!(
        vectorize_1_nullable_fallible::<Int64Type, Int64Type, _>(
            fv,
            Some(&empty_mask),
            (),
            |_| exn::bail!(FunctionError::invalid_sql("should not run"))
        )
        .unwrap()
        .is_null(0)
    );
    let dv = dict.view::<Int64Type>().unwrap();
    let dok = vectorize_1_nullable_fallible::<Int64Type, Int64Type, _>(dv, Some(&mask), (), |x| {
        Ok(x.map(|v| Int64(v.0 + 1)))
    })
    .unwrap();
    assert_eq!(dok.get_scalar(0), ScalarValue::Int64(3));
    assert!(dok.is_null(1) && dok.is_null(2));
    assert_eq!(dok.get_scalar(3), ScalarValue::Int64(3));

    // vectorize_2 / vectorize_2_nullable / vectorize_2_fallible / vectorize_2_nullable_fallible
    let cv = const_v.view::<Int64Type>().unwrap();
    let cnv = const_null.view::<Int64Type>().unwrap();
    let v2_const =
        vectorize_2::<Int64Type, Int64Type, Int64Type, _>(cv, cv, Some(&mask), (), |a, b| {
            Int64(a.0 + b.0)
        });
    assert_eq!(v2_const.get_scalar(0), ScalarValue::Int64(10));
    assert!(v2_const.is_null(2));
    let v2_dict_flat = vectorize_2_nullable::<Int64Type, Int64Type, Int64Type, _>(
        dv,
        fv,
        Some(&mask),
        (),
        |a, b| Some(Int64(a.map_or(0, |x| x.0) + b.map_or(0, |x| x.0))),
    );
    assert_eq!(v2_dict_flat.get_scalar(0), ScalarValue::Int64(12));
    assert_eq!(v2_dict_flat.get_scalar(1), ScalarValue::Int64(0));
    assert!(v2_dict_flat.is_null(2));
    let v2_emp = vectorize_2_nullable::<Int64Type, Int64Type, Int64Type, _>(
        fv,
        cv,
        Some(&empty_mask),
        (),
        |_, _| Some(Int64(99)),
    );
    assert!(v2_emp.is_null(0));

    let v2f = vectorize_2_fallible::<Int64Type, Int64Type, Int64Type, _>(
        cv,
        fv,
        Some(&mask),
        (),
        |a, b| {
            if b.0 == 0 {
                exn::bail!(FunctionError::invalid_sql("div0"))
            }
            Ok(Int64(a.0 * 10 / b.0))
        },
    )
    .unwrap();
    assert_eq!(v2f.get_scalar(0), ScalarValue::Int64(5));
    assert!(v2f.is_null(1) && v2f.is_null(2));
    assert!(
        vectorize_2_nullable_fallible::<Int64Type, Int64Type, Int64Type, _>(
            cv,
            cnv,
            None,
            (),
            |_, b| Ok(b)
        )
        .unwrap()
        .is_null(0)
    );
    assert!(
        vectorize_2_nullable_fallible::<Int64Type, Int64Type, Int64Type, _>(
            dv,
            fv,
            Some(&empty_mask),
            (),
            |_, _| exn::bail!(FunctionError::invalid_sql("unused"))
        )
        .unwrap()
        .is_null(0)
    );

    // vectorize_3_fallible (all-const, 2-const+1-flat fast path, all-flat, empty)
    let v3f_const = vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Int64Type, _>(
        cv,
        cv,
        cv,
        Some(&mask),
        (),
        |a, b, c| Ok(Int64(a.0 + b.0 + c.0)),
    )
    .unwrap();
    assert_eq!(v3f_const.get_scalar(0), ScalarValue::Int64(15));
    assert!(v3f_const.is_null(2));
    let v3f_const_null = vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Int64Type, _>(
        cv,
        cnv,
        cv,
        None,
        (),
        |a, b, c| Ok(Int64(a.0 + b.0 + c.0)),
    )
    .unwrap();
    assert!(v3f_const_null.is_null(0));
    assert!(
        vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Int64Type, _>(
            fv,
            dv,
            cv,
            Some(&empty_mask),
            (),
            |a, b, c| Ok(Int64(a.0 + b.0 + c.0))
        )
        .unwrap()
        .is_null(0)
    );
    // Two constant args + one flat arg hits the unary specialization in vectorize_3_fallible
    let v3f_unary = vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Int64Type, _>(
        cv,
        cv,
        fv,
        Some(&mask),
        (),
        |a, b, c| {
            if c.0 == 0 {
                exn::bail!(FunctionError::invalid_sql("zero"))
            }
            Ok(Int64(a.0 + b.0 + c.0))
        },
    )
    .unwrap();
    assert_eq!(v3f_unary.get_scalar(0), ScalarValue::Int64(20));
    assert!(v3f_unary.is_null(1) && v3f_unary.is_null(2));
    assert_eq!(v3f_unary.get_scalar(3), ScalarValue::Int64(40));
    let v3f_mixed = vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Int64Type, _>(
        fv,
        dv,
        cv,
        Some(&mask),
        (),
        |a, b, c| Ok(Int64(a.0 + b.0 + c.0)),
    )
    .unwrap();
    assert_eq!(v3f_mixed.get_scalar(0), ScalarValue::Int64(17));
}

#[test]
fn arith_and_cmp_boundary_matrix_snapshot() {
    use goose_function::eval_distinct;
    use goose_ir::UnaryOp;

    let reg = FuncRegistry::get();
    let mut report = String::new();

    // 1. Unary arith: BitNot, Neg, Abs across boundary values (MIN, MAX, -0.0, NaN, Inf, Decimal)
    for (label, val) in [
        ("i8_min", ScalarValue::Int8(i8::MIN)),
        ("i8_neg", ScalarValue::Int8(-5)),
        ("i16_min", ScalarValue::Int16(i16::MIN)),
        ("i32_min", ScalarValue::Int32(i32::MIN)),
        ("i64_min", ScalarValue::Int64(i64::MIN)),
        ("u8_max", ScalarValue::UInt8(u8::MAX)),
        ("u64_max", ScalarValue::UInt64(u64::MAX)),
        ("f32_neg0", ScalarValue::Float32(-0.0)),
        ("f32_nan", ScalarValue::Float32(f32::NAN)),
        ("f64_neginf", ScalarValue::Float64(f64::NEG_INFINITY)),
        ("dec_neg", ScalarValue::Decimal128(-1234, 10, 2)),
    ] {
        let dt = val.data_type();
        let v = Vector::new_constant(val, 1);
        let neg = reg
            .eval_unary(UnaryOp::Neg, &v, None, &dt)
            .map(|x| format!("Ok({})", x.get_scalar(0)))
            .unwrap_or_else(|e| format!("Err({:?})", e.code));
        let abs = reg
            .eval_scalar(ScalarFunc::Abs, &[&v], None, &dt, 1)
            .map(|x| format!("Ok({})", x.get_scalar(0)))
            .unwrap_or_else(|e| format!("Err({:?})", e.code));
        let bnot = reg
            .eval_unary(UnaryOp::BitNot, &v, None, &dt)
            .map(|x| format!("Ok({})", x.get_scalar(0)))
            .unwrap_or_else(|e| format!("Err({:?})", e.code));
        report.push_str(&format!(
            "unary({label}): neg={neg} abs={abs} bitnot={bnot}\n"
        ));
    }

    // 2. Numeric scalar functions: Round, Trunc, Floor, Ceil, Sqrt, Power, Ln, Log10, Exp, Sign
    let num_cases: &[(&str, ScalarFunc, Vec<ScalarValue>, DataType)] = &[
        (
            "round f64 2.5",
            ScalarFunc::Round,
            vec![ScalarValue::Float64(2.5), ScalarValue::Int64(0)],
            DataType::Float64,
        ),
        (
            "round f64 -2.5",
            ScalarFunc::Round,
            vec![ScalarValue::Float64(-2.5), ScalarValue::Int64(0)],
            DataType::Float64,
        ),
        (
            "round f64 123.456 @ -1",
            ScalarFunc::Round,
            vec![ScalarValue::Float64(123.456), ScalarValue::Int64(-1)],
            DataType::Float64,
        ),
        (
            "round dec 12.345 @ 2",
            ScalarFunc::Round,
            vec![ScalarValue::Decimal128(12345, 10, 3), ScalarValue::Int64(2)],
            DataType::Decimal(10, 3),
        ),
        (
            "trunc f64 -2.9",
            ScalarFunc::Trunc,
            vec![ScalarValue::Float64(-2.9)],
            DataType::Float64,
        ),
        (
            "floor f64 -2.1",
            ScalarFunc::Floor,
            vec![ScalarValue::Float64(-2.1)],
            DataType::Float64,
        ),
        (
            "ceil f64 2.1",
            ScalarFunc::Ceil,
            vec![ScalarValue::Float64(2.1)],
            DataType::Float64,
        ),
        (
            "sqrt 9",
            ScalarFunc::Sqrt,
            vec![ScalarValue::Float64(9.0)],
            DataType::Float64,
        ),
        (
            "sqrt -1",
            ScalarFunc::Sqrt,
            vec![ScalarValue::Float64(-1.0)],
            DataType::Float64,
        ),
        (
            "power 2^10",
            ScalarFunc::Power,
            vec![ScalarValue::Float64(2.0), ScalarValue::Float64(10.0)],
            DataType::Float64,
        ),
        (
            "ln 1",
            ScalarFunc::Ln,
            vec![ScalarValue::Float64(1.0)],
            DataType::Float64,
        ),
        (
            "log10 100",
            ScalarFunc::Log10,
            vec![ScalarValue::Float64(100.0)],
            DataType::Float64,
        ),
        (
            "exp 0",
            ScalarFunc::Exp,
            vec![ScalarValue::Float64(0.0)],
            DataType::Float64,
        ),
    ];
    for (label, func, args, out) in num_cases {
        let res = reg
            .eval_scalar_func(*func, args, out)
            .map(|v| format!("Ok({v})"))
            .unwrap_or_else(|e| format!("Err({:?})", e.code));
        report.push_str(&format!("{label} => {res}\n"));
    }
    let round_arg = Vector::new_constant(ScalarValue::Float64(12.3456), 1);
    let round_p = Vector::new_constant(ScalarValue::Int64(2), 1);
    assert_eq!(
        reg.eval_scalar(
            ScalarFunc::Round,
            &[&round_arg, &round_p],
            None,
            &DataType::Float64,
            1,
        )
        .unwrap()
        .get_scalar(0),
        ScalarValue::Float64(12.35)
    );

    // 3. eval_binary(And/Or), eval_unary(Not), eval_distinct
    let b_l = Vector::from_scalars(
        &DataType::Boolean,
        &[
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(false),
            ScalarValue::Null(DataType::Boolean),
        ],
    )
    .unwrap();
    let b_r = Vector::from_scalars(
        &DataType::Boolean,
        &[
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(true),
        ],
    )
    .unwrap();
    let and_out = reg
        .eval_binary(BinaryOp::And, &b_l, &b_r, None, &DataType::Boolean)
        .unwrap();
    let or_out = reg
        .eval_binary(BinaryOp::Or, &b_l, &b_r, None, &DataType::Boolean)
        .unwrap();
    let not_out = reg
        .eval_unary(UnaryOp::Not, &b_l, None, &DataType::Boolean)
        .unwrap();
    let dist_out = eval_distinct(BinaryOp::IsDistinctFrom, &b_l, &b_r, None).unwrap();
    let ndist_out = eval_distinct(BinaryOp::IsNotDistinctFrom, &b_l, &b_r, None).unwrap();
    for i in 0..3 {
        report.push_str(&format!(
            "bool[{i}]: and={:?} or={:?} not={:?} dist={:?} ndist={:?}\n",
            and_out.get_scalar(i),
            or_out.get_scalar(i),
            not_out.get_scalar(i),
            dist_out.get_scalar(i),
            ndist_out.get_scalar(i),
        ));
    }

    insta::assert_snapshot!("arith_and_cmp_boundary_matrix", report);
}
