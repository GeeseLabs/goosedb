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

use goose_function::FuncRegistry;
use goose_function::eval_expr_range;
use goose_function::type_check;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::cast;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_ir::try_cast;
use goose_ir::unary;
use goose_vector::DataRange;
use goose_vector::NullRange;
use goose_vector::OrderedF32;
use goose_vector::OrderedF64;

fn bool_range(can_be_false: bool, can_be_true: bool, contains_null: bool) -> DataRange {
    match (can_be_false, can_be_true) {
        (false, false) => DataRange::Boolean(NullRange::AllNull),
        (true, false) => DataRange::Boolean(NullRange::new((false, false), contains_null)),
        (false, true) => DataRange::Boolean(NullRange::new((true, true), contains_null)),
        (true, true) => DataRange::Boolean(NullRange::new((false, true), contains_null)),
    }
}

fn bool_bounds(nr: &NullRange<(bool, bool)>) -> (bool, bool) {
    match nr.range() {
        Some(&(lo, hi)) => (!lo, hi),
        None => (false, false),
    }
}

fn eval_range_neg(arg: &DataRange) -> Option<DataRange> {
    FuncRegistry::get().eval_range_unary(UnaryOp::Neg, arg, &arg.data_type())
}

fn eval_range_not(arg: &DataRange) -> Option<DataRange> {
    FuncRegistry::get().eval_range_unary(UnaryOp::Not, arg, &DataType::Boolean)
}

fn eval_range_abs(arg: &DataRange) -> Option<DataRange> {
    FuncRegistry::get().eval_range_scalar(ScalarFunc::Abs, &[arg], &arg.data_type())
}

fn eval_range_cast(arg: &DataRange, target: &DataType) -> Option<DataRange> {
    FuncRegistry::get().eval_range_cast(arg, target)
}

fn eval_range_cmp(op: BinaryOp, lhs: &DataRange, rhs: &DataRange) -> Option<DataRange> {
    FuncRegistry::get().eval_range_binary(op, lhs, rhs, &DataType::Boolean)
}

fn eval_range_arith(
    op: BinaryOp,
    lhs: &DataRange,
    rhs: &DataRange,
    output_type: &DataType,
) -> Option<DataRange> {
    FuncRegistry::get().eval_range_binary(op, lhs, rhs, output_type)
}

fn eval_range_and(lhs: Option<&DataRange>, rhs: Option<&DataRange>) -> Option<DataRange> {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Boolean, true),
        Field::new("b", DataType::Boolean, true),
    ]);
    eval_expr_range(
        &goose_ir::binary(col("a"), BinaryOp::And, col("b")),
        &schema,
        &[lhs.cloned(), rhs.cloned()],
    )
}

fn eval_range_or(lhs: Option<&DataRange>, rhs: Option<&DataRange>) -> Option<DataRange> {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Boolean, true),
        Field::new("b", DataType::Boolean, true),
    ]);
    eval_expr_range(
        &goose_ir::binary(col("a"), BinaryOp::Or, col("b")),
        &schema,
        &[lhs.cloned(), rhs.cloned()],
    )
}

#[test]
fn prefix_ranges_preserve_overlaps_and_nulls() {
    let pattern = DataRange::from_scalar(&ScalarValue::Utf8("é%".into()));
    for (lo, hi, can_false, can_true) in [
        ("a", "z", true, false),
        ("è", "ê", true, true),
        ("é", "é水", false, true),
        ("ê", "水", true, false),
    ] {
        let input = DataRange::Utf8(NullRange::new((lo.into(), hi.into()), true));
        let result = FuncRegistry::get().eval_range_scalar(
            ScalarFunc::Like,
            &[&input, &pattern],
            &DataType::Boolean,
        );
        assert_eq!(result, Some(bool_range(can_false, can_true, true)));
    }
}

#[test]
fn pattern_ranges_distinguish_required_and_sufficient_prefixes() {
    let input = DataRange::Utf8(NullRange::new(("abc".into(), "abz".into()), true));
    let range = |func, p: &str| {
        let pattern = DataRange::from_scalar(&ScalarValue::Utf8(p.into()));
        FuncRegistry::get().eval_range_scalar(func, &[&input, &pattern], &DataType::Boolean)
    };
    let all = Some(bool_range(false, true, true));
    let none = Some(bool_range(true, false, true));
    let either = Some(bool_range(true, true, true));
    assert_eq!(range(ScalarFunc::Like, "ab%%"), all);
    assert_eq!(range(ScalarFunc::Like, "ab%z"), either);
    assert_eq!(range(ScalarFunc::Like, "ac_"), none);
    assert_eq!(range(ScalarFunc::Like, "ab"), none);
    assert_eq!(range(ScalarFunc::StartsWith, "ab"), all);
    assert_eq!(range(ScalarFunc::RegexpMatches, "^ab"), all);
    assert_eq!(range(ScalarFunc::RegexpMatches, "^ab$"), none);
    assert_eq!(range(ScalarFunc::RegexpMatches, "^abc$"), either);
    assert_eq!(range(ScalarFunc::RegexpMatches, "^ab|z"), None);
    assert_eq!(range(ScalarFunc::RegexpMatches, "^ab["), None);
}

#[test]
fn pattern_ranges_cover_matches_and_misses_inside_each_interval() {
    let values = [
        "", "\0", "%", "_", "a", "a\0", "a%", "ab", "ab雪", "b", "雪", "雪🦀",
    ];
    let registry = FuncRegistry::get();
    for (func, patterns) in [
        (
            ScalarFunc::Like,
            ["", "%", "a_", "a%b", "ab%%", "雪_", "雪"],
        ),
        (
            ScalarFunc::RegexpMatches,
            ["^", "^$", "^a", "^a%$", "^ab$", "^雪", "^雪🦀$"],
        ),
        (
            ScalarFunc::StartsWith,
            ["", "\0", "%", "_", "a", "ab", "雪"],
        ),
    ] {
        for pattern in patterns {
            let p = ScalarValue::Utf8(pattern.into());
            let pattern_range = DataRange::from_scalar(&p);
            let results = values.map(|s| {
                registry
                    .eval_scalar_func(
                        func,
                        &[ScalarValue::Utf8(s.into()), p.clone()],
                        &DataType::Boolean,
                    )
                    .unwrap()
            });
            for (i, &lo) in values.iter().enumerate() {
                for (j, &hi) in values.iter().enumerate().skip(i) {
                    let input = DataRange::Utf8(NullRange::new((lo.into(), hi.into()), false));
                    let Some(DataRange::Boolean(bounds)) = registry.eval_range_scalar(
                        func,
                        &[&input, &pattern_range],
                        &DataType::Boolean,
                    ) else {
                        panic!("missing range for {func:?} {pattern:?}");
                    };
                    let (can_false, can_true) = bool_bounds(&bounds);
                    for result in &results[i..=j] {
                        let possible = match result {
                            ScalarValue::Boolean(true) => can_true,
                            ScalarValue::Boolean(false) => can_false,
                            _ => false,
                        };
                        assert!(
                            possible,
                            "{func:?} {pattern:?} on {lo:?}..={hi:?} lost {result:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn nan_and_infinite_bounds_stay_sound_through_neg_abs_cast_and_not_equal() {
    let f64_range = |lo: f64, hi: f64| {
        DataRange::Float64(NullRange::new((OrderedF64(lo), OrderedF64(hi)), false))
    };
    // A bound that may be NaN cannot be negated or folded through ABS.
    assert_eq!(eval_range_neg(&f64_range(1.0, f64::NAN)), None);
    assert_eq!(eval_range_abs(&f64_range(1.0, f64::NAN)), None);
    // Infinite bounds negate and fold exactly, and a signed-zero interval folds to zero.
    assert_eq!(
        eval_range_neg(&f64_range(f64::NEG_INFINITY, 2.0)),
        Some(f64_range(-2.0, f64::INFINITY))
    );
    assert_eq!(
        eval_range_abs(&f64_range(f64::NEG_INFINITY, -1.0)),
        Some(f64_range(1.0, f64::INFINITY))
    );
    assert_eq!(
        eval_range_abs(&f64_range(-0.0, 0.0)),
        Some(f64_range(0.0, 0.0))
    );
    // Widening keeps a NaN upper bound, so `x > 10` is still possible after the cast.
    let maybe_nan = DataRange::Float32(NullRange::new(
        (OrderedF32(1.0), OrderedF32(f32::NAN)),
        false,
    ));
    let widened = eval_range_cast(&maybe_nan, &DataType::Float64).unwrap();
    let ten = DataRange::from_scalar(&ScalarValue::Float64(10.0));
    let gt = eval_range_cmp(BinaryOp::Gt, &widened, &ten).unwrap();
    assert!(!gt.is_always_false_or_null());
    // Float `<>` never prunes, and float `=` on equal singletons is never proven true,
    // because statistics may omit NaN values.
    assert_eq!(
        eval_range_cmp(BinaryOp::NotEq, &f64_range(1.0, 2.0), &f64_range(5.0, 6.0)),
        Some(bool_range(true, true, false))
    );
    assert_eq!(
        eval_range_cmp(BinaryOp::Eq, &f64_range(3.0, 3.0), &f64_range(3.0, 3.0)),
        Some(bool_range(true, true, false))
    );
}

#[test]
fn float_ranges_that_may_hold_nan_keep_greater_and_equal_matches() {
    let ten = DataRange::from_scalar(&ScalarValue::Float64(10.0));
    let nan = DataRange::from_scalar(&ScalarValue::Float64(f64::NAN));
    let ten_f32 = DataRange::from_scalar(&ScalarValue::Float32(10.0));
    let f64_range =
        |hi| DataRange::Float64(NullRange::new((OrderedF64(1.0), OrderedF64(hi)), false));
    let f32_range =
        |hi| DataRange::Float32(NullRange::new((OrderedF32(1.0), OrderedF32(hi)), false));
    let cases = [
        (BinaryOp::Gt, &ten),
        (BinaryOp::GtEq, &ten),
        (BinaryOp::Eq, &nan),
        (BinaryOp::GtEq, &nan),
    ];
    for (op, rhs) in cases {
        let maybe_nan = eval_range_cmp(op, &f64_range(f64::NAN), rhs).unwrap();
        assert!(!maybe_nan.is_always_false_or_null(), "{op:?}");
        let finite = eval_range_cmp(op, &f64_range(5.0), rhs).unwrap();
        assert!(finite.is_always_false_or_null(), "{op:?}");
    }
    let maybe_nan = eval_range_cmp(BinaryOp::Gt, &f32_range(f32::NAN), &ten_f32).unwrap();
    assert!(!maybe_nan.is_always_false_or_null());
    // NaN sorts last, so `x < 0` still prunes and `NaN > NaN` is FALSE.
    let zero = DataRange::from_scalar(&ScalarValue::Float64(0.0));
    let lt = eval_range_cmp(BinaryOp::Lt, &f64_range(f64::NAN), &zero).unwrap();
    assert!(lt.is_always_false_or_null());
    let all_nan = DataRange::from_scalar(&ScalarValue::Float64(f64::NAN));
    let gt = eval_range_cmp(BinaryOp::Gt, &all_nan, &nan).unwrap();
    assert!(gt.is_always_false_or_null());
    // Interval arithmetic cannot bound a NaN operand.
    let sum = eval_range_arith(
        BinaryOp::Add,
        &f64_range(f64::NAN),
        &ten,
        &DataType::Float64,
    );
    assert!(sum.is_none());
    let sum = eval_range_arith(BinaryOp::Add, &f64_range(5.0), &ten, &DataType::Float64);
    let expected = DataRange::Float64(NullRange::new((OrderedF64(11.0), OrderedF64(15.0)), false));
    assert_eq!(sum, Some(expected));
}

#[test]
fn float_nan_disables_abs_and_neg_range_pruning() {
    let f64_nan = DataRange::Float64(NullRange::new(
        (OrderedF64(0.0), OrderedF64(f64::NAN)),
        false,
    ));
    assert!(eval_range_abs(&f64_nan).is_none());
    assert!(eval_range_neg(&f64_nan).is_none());

    let f32_nan = DataRange::Float32(NullRange::new(
        (OrderedF32(-5.0), OrderedF32(f32::NAN)),
        true,
    ));
    assert!(eval_range_abs(&f32_nan).is_none());
    assert!(eval_range_neg(&f32_nan).is_none());
}

#[test]
fn range_cast_rejects_date_to_timestamp_overflow_and_handles_max_timestamp() {
    let huge_date = DataRange::Date32(NullRange::new((0, i32::MAX), false));
    assert!(eval_range_cast(&huge_date, &DataType::TimestampMicros).is_none());

    let wide_ts = DataRange::TimestampMicros(NullRange::new((i64::MIN, i64::MAX), false));
    let cast = eval_range_cast(&wide_ts, &DataType::Date32)
        .expect("i64::MIN..=i64::MAX microseconds fit in Date32 without wrapping");
    match cast {
        DataRange::Date32(NullRange::Range {
            range: (lo, hi), ..
        }) => {
            assert!(lo <= hi, "Date32 range must not invert: ({lo}, {hi})");
            assert_eq!(lo, i64::MIN.div_euclid(86_400_000_000) as i32);
            assert_eq!(hi, i64::MAX.div_euclid(86_400_000_000) as i32);
        }
        other => panic!("unexpected range: {other:?}"),
    }
}

fn bigint(lo: i64, hi: i64) -> DataRange {
    DataRange::Int64(NullRange::new((lo, hi), false))
}

fn double(lo: f64, hi: f64) -> DataRange {
    DataRange::Float64(NullRange::new((OrderedF64(lo), OrderedF64(hi)), false))
}

/// Boolean range whose bounds are `[lo, hi]` (`false < true`).
fn truth(lo: bool, hi: bool, contains_null: bool) -> DataRange {
    DataRange::Boolean(NullRange::new((lo, hi), contains_null))
}

#[test]
fn integer_interval_arithmetic_declines_to_bound_overflowing_corners() {
    let int64 = DataType::Int64;
    let sound = [
        (BinaryOp::Add, bigint(-5, 10), bigint(1, 2), bigint(-4, 12)),
        (BinaryOp::Sub, bigint(-5, 10), bigint(1, 2), bigint(-7, 9)),
        (BinaryOp::Mul, bigint(-3, 2), bigint(-5, 4), bigint(-12, 15)),
        (
            BinaryOp::Add,
            bigint(i64::MAX - 1, i64::MAX),
            bigint(0, 0),
            bigint(i64::MAX - 1, i64::MAX),
        ),
        (
            BinaryOp::Sub,
            bigint(i64::MIN, 0),
            bigint(0, 0),
            bigint(i64::MIN, 0),
        ),
    ];
    for (op, lhs, rhs, expected) in sound {
        assert_eq!(
            eval_range_arith(op, &lhs, &rhs, &int64),
            Some(expected),
            "{op:?}"
        );
    }
    let overflowing = [
        (BinaryOp::Add, bigint(i64::MAX - 1, i64::MAX), bigint(0, 1)),
        (BinaryOp::Sub, bigint(i64::MIN, 0), bigint(0, 1)),
        (BinaryOp::Sub, bigint(0, 0), bigint(i64::MIN, 0)),
        (BinaryOp::Mul, bigint(i64::MIN, i64::MIN), bigint(-1, -1)),
        (BinaryOp::Mul, bigint(-1, 1), bigint(i64::MIN, 0)),
        (BinaryOp::Div, bigint(1, 2), bigint(1, 2)),
        (BinaryOp::Mod, bigint(1, 2), bigint(1, 2)),
    ];
    for (op, lhs, rhs) in overflowing {
        assert_eq!(eval_range_arith(op, &lhs, &rhs, &int64), None, "{op:?}");
    }
    let narrow = |lo: i8, hi: i8| DataRange::Int8(NullRange::new((lo, hi), true));
    assert_eq!(
        eval_range_arith(
            BinaryOp::Mul,
            &narrow(i8::MIN, 0),
            &narrow(-1, 1),
            &DataType::Int8
        ),
        None
    );
    assert_eq!(
        eval_range_arith(
            BinaryOp::Add,
            &narrow(-100, 0),
            &narrow(-28, 0),
            &DataType::Int8
        ),
        Some(narrow(i8::MIN, 0))
    );
    let unsigned = |lo: u64, hi: u64| DataRange::UInt64(NullRange::new((lo, hi), false));
    assert_eq!(
        eval_range_arith(
            BinaryOp::Sub,
            &unsigned(0, 5),
            &unsigned(1, 1),
            &DataType::UInt64
        ),
        None
    );
    assert_eq!(
        eval_range_arith(
            BinaryOp::Add,
            &unsigned(u64::MAX, u64::MAX),
            &unsigned(0, 0),
            &DataType::UInt64
        ),
        Some(unsigned(u64::MAX, u64::MAX))
    );
    // The declared output type must match the operand ranges.
    assert_eq!(
        eval_range_arith(
            BinaryOp::Add,
            &bigint(1, 2),
            &bigint(1, 2),
            &DataType::Int32
        ),
        None
    );
    // NULL inputs: an all-NULL side yields an all-NULL result; a nullable side stays nullable.
    assert_eq!(
        eval_range_arith(
            BinaryOp::Add,
            &DataRange::Int64(NullRange::AllNull),
            &bigint(1, 2),
            &int64
        ),
        Some(DataRange::Int64(NullRange::AllNull))
    );
    assert_eq!(
        eval_range_arith(
            BinaryOp::Add,
            &DataRange::Int64(NullRange::new((1, 2), true)),
            &bigint(1, 2),
            &int64
        ),
        Some(DataRange::Int64(NullRange::new((2, 4), true)))
    );
    // Floating-point bounds must stay finite.
    let float64 = DataType::Float64;
    assert_eq!(
        eval_range_arith(
            BinaryOp::Add,
            &double(1e308, 1e308),
            &double(1e308, 1e308),
            &float64
        ),
        None
    );
    assert_eq!(
        eval_range_arith(
            BinaryOp::Sub,
            &double(f64::NEG_INFINITY, 0.0),
            &double(1.0, 1.0),
            &float64
        ),
        None
    );
    assert_eq!(
        eval_range_arith(
            BinaryOp::Mul,
            &double(-2.0, 3.0),
            &double(-1.0, 0.5),
            &float64
        ),
        Some(double(-3.0, 2.0))
    );
}

#[test]
fn negation_and_abs_ranges_reject_the_minimum_signed_value() {
    assert_eq!(eval_range_neg(&bigint(i64::MIN, 0)), None);
    assert_eq!(
        eval_range_neg(&bigint(i64::MIN + 1, 5)),
        Some(bigint(-5, i64::MAX))
    );
    let tiny = |lo: i8, hi: i8| DataRange::Int8(NullRange::new((lo, hi), true));
    assert_eq!(eval_range_neg(&tiny(-5, i8::MAX)), Some(tiny(-i8::MAX, 5)));
    assert_eq!(eval_range_neg(&tiny(i8::MIN, 0)), None);
    assert_eq!(
        eval_range_neg(&DataRange::UInt8(NullRange::non_null((0, 1)))),
        None
    );
    assert_eq!(
        eval_range_neg(&DataRange::Int32(NullRange::AllNull)),
        Some(DataRange::Int32(NullRange::AllNull))
    );
    let neg_zero = eval_range_neg(&double(-0.0, 2.0)).unwrap();
    let DataRange::Float64(NullRange::Range {
        range: (lo, hi), ..
    }) = neg_zero
    else {
        panic!("unexpected {neg_zero:?}");
    };
    assert_eq!((lo.0, hi.0), (-2.0, 0.0));
    assert!(hi.0.is_sign_positive());

    for (input, expected) in [
        (bigint(-7, 3), Some(bigint(0, 7))),
        (bigint(-7, -3), Some(bigint(3, 7))),
        (bigint(2, 9), Some(bigint(2, 9))),
        (bigint(i64::MIN, 0), None),
        (bigint(i64::MIN + 1, i64::MAX), Some(bigint(0, i64::MAX))),
        (double(-0.0, -0.0), Some(double(0.0, 0.0))),
        (
            double(f64::NEG_INFINITY, -1.0),
            Some(double(1.0, f64::INFINITY)),
        ),
    ] {
        assert_eq!(eval_range_abs(&input), expected, "{input:?}");
    }
    let unsigned = DataRange::UInt64(NullRange::new((0, u64::MAX), true));
    assert_eq!(eval_range_abs(&unsigned), Some(unsigned.clone()));
    assert_eq!(
        eval_range_abs(&DataRange::Date32(NullRange::non_null((-1, 1)))),
        None
    );
}

#[test]
fn comparison_ranges_prove_truth_only_when_exact() {
    let cases = [
        (
            BinaryOp::Lt,
            bigint(1, 5),
            bigint(6, 9),
            Some(truth(true, true, false)),
        ),
        (
            BinaryOp::Gt,
            bigint(1, 5),
            bigint(6, 9),
            Some(truth(false, false, false)),
        ),
        (
            BinaryOp::Eq,
            bigint(3, 3),
            bigint(3, 3),
            Some(truth(true, true, false)),
        ),
        (
            BinaryOp::NotEq,
            bigint(3, 3),
            bigint(3, 3),
            Some(truth(false, false, false)),
        ),
        (
            BinaryOp::NotEq,
            bigint(1, 2),
            bigint(3, 4),
            Some(truth(true, true, false)),
        ),
        (
            BinaryOp::LtEq,
            bigint(1, 5),
            bigint(5, 9),
            Some(truth(true, true, false)),
        ),
        (
            BinaryOp::Lt,
            bigint(1, 5),
            bigint(5, 9),
            Some(truth(false, true, false)),
        ),
        (
            BinaryOp::GtEq,
            bigint(5, 9),
            bigint(1, 5),
            Some(truth(true, true, false)),
        ),
        // BIGINT against 2^63 compares exactly, so equality is impossible.
        (
            BinaryOp::Eq,
            bigint(i64::MAX - 1, i64::MAX),
            double(9_223_372_036_854_775_808.0, 9_223_372_036_854_775_808.0),
            Some(truth(false, false, false)),
        ),
        // Float statistics never prove truth, but signed zeros still compare equal.
        (
            BinaryOp::Eq,
            double(1.0, 1.0),
            double(1.0, 1.0),
            Some(truth(false, true, false)),
        ),
        (
            BinaryOp::NotEq,
            double(1.0, 2.0),
            double(5.0, 6.0),
            Some(truth(false, true, false)),
        ),
        (
            BinaryOp::Lt,
            double(-0.0, -0.0),
            double(0.0, 0.0),
            Some(truth(false, false, false)),
        ),
        (
            BinaryOp::Eq,
            DataRange::Int64(NullRange::AllNull),
            bigint(1, 2),
            Some(DataRange::Boolean(NullRange::AllNull)),
        ),
        (
            BinaryOp::Lt,
            DataRange::Int64(NullRange::new((1, 5), true)),
            bigint(6, 9),
            Some(truth(true, true, true)),
        ),
        (
            BinaryOp::LtEq,
            DataRange::Decimal128 {
                precision: 10,
                scale: 2,
                range: NullRange::non_null((100, 150)),
            },
            DataRange::Decimal128 {
                precision: 10,
                scale: 3,
                range: NullRange::non_null((1_500, 1_500)),
            },
            Some(truth(true, true, false)),
        ),
        (
            BinaryOp::Eq,
            DataRange::Utf8(NullRange::non_null(("a".into(), "b".into()))),
            bigint(1, 2),
            None,
        ),
        (BinaryOp::Add, bigint(1, 2), bigint(1, 2), None),
    ];
    for (op, lhs, rhs, expected) in cases {
        assert_eq!(
            eval_range_cmp(op, &lhs, &rhs),
            expected,
            "{lhs:?} {op:?} {rhs:?}"
        );
    }
}

#[test]
fn casts_and_boolean_connectives_keep_sound_bounds() {
    let cases = [
        (bigint(-1, 300), DataType::Int8, None),
        (
            bigint(-1, 100),
            DataType::Int8,
            Some(DataRange::Int8(NullRange::non_null((-1, 100)))),
        ),
        (
            DataRange::UInt64(NullRange::non_null((0, u64::MAX))),
            DataType::Int64,
            None,
        ),
        (
            DataRange::Int32(NullRange::non_null((i32::MIN, i32::MAX))),
            DataType::Int64,
            Some(bigint(i32::MIN.into(), i32::MAX.into())),
        ),
        (double(0.5, 1.5), DataType::Int64, None),
        (
            DataRange::Utf8(NullRange::non_null(("1".into(), "2".into()))),
            DataType::Int64,
            None,
        ),
        (
            DataRange::Decimal128 {
                precision: 10,
                scale: 2,
                range: NullRange::non_null((-150, 250)),
            },
            DataType::Decimal(10, 0),
            Some(DataRange::Decimal128 {
                precision: 10,
                scale: 0,
                range: NullRange::non_null((-2, 3)),
            }),
        ),
        (
            DataRange::Date32(NullRange::new((-1, 1), true)),
            DataType::TimestampMicros,
            Some(DataRange::TimestampMicros(NullRange::new(
                (-86_400_000_000, 86_400_000_000),
                true,
            ))),
        ),
        (
            DataRange::Int64(NullRange::AllNull),
            DataType::Utf8,
            Some(DataRange::Utf8(NullRange::AllNull)),
        ),
    ];
    for (input, target, expected) in cases {
        assert_eq!(
            eval_range_cast(&input, &target),
            expected,
            "{input:?} -> {target:?}"
        );
    }

    let always_false = truth(false, false, false);
    let always_true = truth(true, true, false);
    let unknown = truth(false, true, true);
    let all_null = DataRange::Boolean(NullRange::AllNull);
    // FALSE AND x is FALSE even when x has no known bounds.
    assert_eq!(
        eval_range_and(Some(&always_false), None),
        Some(truth(false, false, true))
    );
    assert_eq!(
        eval_range_and(Some(&always_true), Some(&always_true)),
        Some(always_true.clone())
    );
    assert_eq!(eval_range_and(Some(&always_true), None), None);
    assert_eq!(
        eval_range_and(Some(&always_true), Some(&all_null)),
        Some(truth(false, false, true))
    );
    // TRUE OR NULL is TRUE without a NULL result.
    assert_eq!(
        eval_range_or(Some(&always_true), Some(&all_null)),
        Some(always_true.clone())
    );
    assert_eq!(
        eval_range_or(Some(&always_false), Some(&all_null)),
        Some(all_null.clone())
    );
    assert_eq!(eval_range_or(None, Some(&always_true)), None);
    assert_eq!(eval_range_not(&unknown), Some(unknown.clone()));
    assert_eq!(eval_range_not(&always_true), Some(always_false.clone()));
    assert_eq!(eval_range_not(&all_null), Some(all_null.clone()));
    assert_eq!(eval_range_not(&bigint(0, 1)), None);
}

fn rejects(expr: &Expr, range: DataRange) -> bool {
    let schema = Schema::new(vec![Field::new("k", range.data_type(), true)]);
    eval_expr_range(expr, &schema, &[Some(range)]).is_some_and(|r| r.is_always_false_or_null())
}

#[test]
fn try_cast_propagates_only_bounded_conversions() {
    let range = DataRange::Int32(NullRange::new((1, 300), true));
    assert!(rejects(
        &try_cast(col("k"), DataType::Int64).gt(lit(300i64)),
        range.clone()
    ));
    assert!(!rejects(
        &Expr::IsNull(Box::new(try_cast(col("k"), DataType::Int8))),
        range
    ));
    let dates = DataRange::TimestampMicros(NullRange::non_null((-86_400_000_000, -1)));
    assert!(rejects(
        &try_cast(col("k"), DataType::Date32).gte(lit(ScalarValue::Date32(0))),
        dates
    ));
}

#[test]
fn membership_pruning_preserves_cast_errors() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("s", DataType::Utf8, false),
    ]);
    let ranges = [Some(DataRange::Int32(NullRange::non_null((1, 2)))), None];
    let bad_cast = cast(col("s"), DataType::Int32);
    for negated in [true, false] {
        let membership = |probe, list| Expr::InList {
            expr: Box::new(probe),
            list,
            negated,
        };
        let null = lit(ScalarValue::Null(DataType::Int32));
        let probe = membership(bad_cast.clone(), vec![lit(1), null]);
        let item = membership(col("k"), vec![lit(1), lit(2), bad_cast.clone()]);
        assert!(eval_expr_range(&probe, &schema, &ranges).is_none());
        assert!(eval_expr_range(&item, &schema, &ranges).is_none());
    }
}

#[test]
fn empty_membership_is_never_null() {
    for negated in [false, true] {
        let membership = Expr::InList {
            expr: Box::new(col("k")),
            list: vec![],
            negated,
        };
        let distinct = goose_ir::binary(membership, BinaryOp::IsDistinctFrom, lit(negated));
        let interval = |nullable| DataRange::Int32(NullRange::new((1, 3), nullable));
        assert!(rejects(&distinct, interval(true)));
        assert!(rejects(&distinct, interval(false)));
    }
}

#[test]
fn membership_preserves_unknown_and_checks_every_distinct_integer() {
    let membership = |list, negated| Expr::InList {
        expr: Box::new(col("k")),
        list,
        negated,
    };
    let interval = DataRange::Int32(NullRange::new((2, 4), true));
    let all = vec![lit(4i32), lit(2i32), lit(3i32)];
    assert!(rejects(&membership(all.clone(), true), interval.clone()));
    assert!(rejects(
        &unary(UnaryOp::Not, membership(all, false)),
        interval.clone()
    ));
    assert!(!rejects(
        &membership(vec![lit(2i32), lit(4i32), lit(4i32)], true),
        interval.clone()
    ));
    let with_null = vec![lit(2i32), lit(ScalarValue::Null(DataType::Int32))];
    assert!(rejects(
        &membership(with_null.clone(), true),
        interval.clone()
    ));
    assert!(!rejects(&membership(with_null.clone(), false), interval));
    assert!(rejects(
        &unary(UnaryOp::Not, membership(with_null, false)),
        DataRange::from_scalar(&ScalarValue::Int32(1))
    ));
    assert!(rejects(
        &membership(vec![lit(2i32)], true),
        DataRange::from_scalar(&ScalarValue::Int32(2))
    ));
}

#[test]
fn null_safe_comparisons_cover_nullable_singletons() {
    let value = |nullable| DataRange::Int32(NullRange::new((7, 7), nullable));
    let distinct = goose_ir::binary(col("k"), BinaryOp::IsDistinctFrom, lit(7i32));
    assert!(rejects(&distinct, value(false)));
    assert!(!rejects(&distinct, value(true)));
    let eq = goose_ir::binary(col("k"), BinaryOp::IsNotDistinctFrom, lit(8i32));
    assert!(rejects(&eq, value(true)));
    let null = goose_ir::binary(
        col("k"),
        BinaryOp::IsNotDistinctFrom,
        lit(ScalarValue::Null(DataType::Int32)),
    );
    assert!(rejects(&null, value(false)));
    assert!(!rejects(&null, value(true)));
}

#[test]
fn prefix_ranges_and_float_negation_keep_possible_matches() {
    let starts = scalar_fn(ScalarFunc::StartsWith, vec![col("k"), lit("É")]);
    let text = |a: &str, b: &str| DataRange::Utf8(NullRange::new((a.into(), b.into()), true));
    assert!(rejects(&starts, text("a", "z")));
    assert!(!rejects(&starts, text("Éclair", "ê")));
    assert!(rejects(&unary(UnaryOp::Not, starts), text("É", "Éz")));
    let floats = DataRange::from_scalar(&ScalarValue::Float64(2.0));
    for expr in [
        col("k").gt(lit(1.0_f64)),
        col("k").eq(lit(2.0_f64)),
        col("k").lt(lit(5.0_f64)),
    ] {
        assert!(!rejects(&unary(UnaryOp::Not, expr), floats.clone()));
    }
}

#[test]
fn eval_range_propagates_arithmetic_and_extract_year_for_zone_map_pruning() {
    let schema = Schema::new(vec![
        Field::new("price", DataType::Int64, false),
        Field::new("shipdate", DataType::Date32, false),
    ]);
    let col_ranges = vec![
        Some(DataRange::Int64(NullRange::non_null((10, 50)))),
        Some(DataRange::Date32(NullRange::non_null((
            goose_ir::days_from_civil(2022, 1, 1),
            goose_ir::days_from_civil(2023, 12, 31),
        )))),
    ];

    // price + 10 > 100 -> [20, 60] > 100 -> always false!
    let arith_pred = type_check(
        UntypedExpr::BinaryExpr {
            left: Box::new(UntypedExpr::BinaryExpr {
                left: Box::new(UntypedExpr::Column {
                    id: ColumnId::UNBOUND,
                    qualifier: None,
                    name: "price".into(),
                }),
                op: BinaryOp::Add,
                right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(10))),
            }),
            op: BinaryOp::Gt,
            right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(100))),
        },
        &schema,
    )
    .unwrap();
    let range = eval_expr_range(&arith_pred, &schema, &col_ranges).unwrap();
    assert!(range.is_always_false_or_null());

    // EXTRACT(YEAR FROM shipdate) = 2025 -> [2022, 2023] = 2025 -> always false!
    let year_pred = type_check(
        UntypedExpr::BinaryExpr {
            left: Box::new(UntypedExpr::ScalarFunction {
                func: ScalarFunc::ExtractYear,
                args: vec![UntypedExpr::Column {
                    id: ColumnId::UNBOUND,
                    qualifier: None,
                    name: "shipdate".into(),
                }],
            }),
            op: BinaryOp::Eq,
            right: Box::new(UntypedExpr::Literal(ScalarValue::Int32(2025))),
        },
        &schema,
    )
    .unwrap();
    let yr_range = eval_expr_range(&year_pred, &schema, &col_ranges).unwrap();
    assert!(yr_range.is_always_false_or_null());
}

#[test]
fn interval_all_widths_temporal_extract_and_soundness_snapshot() {
    let reg = FuncRegistry::get();
    let mut report = String::new();

    // 1. All integer widths for arith (+, -, *), neg, abs, cast
    macro_rules! check_signed_width {
        ($name:literal, $Variant:ident, $dt:expr, $lo:expr, $hi:expr) => {{
            let lhs = DataRange::$Variant(NullRange::non_null(($lo, $hi)));
            let rhs = DataRange::$Variant(NullRange::non_null((1, 2)));
            let add = eval_range_arith(BinaryOp::Add, &lhs, &rhs, &$dt);
            let sub = eval_range_arith(BinaryOp::Sub, &lhs, &rhs, &$dt);
            let mul = eval_range_arith(BinaryOp::Mul, &lhs, &rhs, &$dt);
            let neg = eval_range_neg(&lhs);
            let abs = eval_range_abs(&lhs);
            let same = eval_range_cast(&lhs, &$dt);
            let to_f64 = eval_range_cast(&lhs, &DataType::Float64);
            assert_eq!(same, Some(lhs.clone()));
            assert!(to_f64.is_some());
            report.push_str(&format!(
                "{} [{}, {}]: add={add:?} sub={sub:?} mul={mul:?} neg={neg:?} abs={abs:?}\n",
                $name, $lo, $hi
            ));
        }};
    }
    check_signed_width!("i8", Int8, DataType::Int8, -5_i8, 10_i8);
    check_signed_width!("i16", Int16, DataType::Int16, -20_i16, 30_i16);
    check_signed_width!("i32", Int32, DataType::Int32, -100_i32, 200_i32);

    macro_rules! check_unsigned_width {
        ($name:literal, $Variant:ident, $dt:expr, $lo:expr, $hi:expr) => {{
            let lhs = DataRange::$Variant(NullRange::non_null(($lo, $hi)));
            let rhs = DataRange::$Variant(NullRange::non_null((1, 2)));
            let add = eval_range_arith(BinaryOp::Add, &lhs, &rhs, &$dt);
            let sub = eval_range_arith(BinaryOp::Sub, &lhs, &rhs, &$dt);
            let mul = eval_range_arith(BinaryOp::Mul, &lhs, &rhs, &$dt);
            let abs = eval_range_abs(&lhs);
            assert_eq!(abs, Some(lhs.clone()));
            report.push_str(&format!(
                "{} [{}, {}]: add={add:?} sub={sub:?} mul={mul:?}\n",
                $name, $lo, $hi
            ));
        }};
    }
    check_unsigned_width!("u8", UInt8, DataType::UInt8, 5_u8, 10_u8);
    check_unsigned_width!("u16", UInt16, DataType::UInt16, 5_u16, 10_u16);
    check_unsigned_width!("u32", UInt32, DataType::UInt32, 5_u32, 10_u32);

    // Float32 neg / abs / AllNull
    let f32_span = DataRange::Float32(NullRange::new((OrderedF32(-3.5), OrderedF32(2.0)), true));
    let f32_pos = DataRange::Float32(NullRange::non_null((OrderedF32(2.0), OrderedF32(5.0))));
    assert_eq!(
        eval_range_neg(&f32_span),
        Some(DataRange::Float32(NullRange::new(
            (OrderedF32(-2.0), OrderedF32(3.5)),
            true
        )))
    );
    assert_eq!(
        eval_range_abs(&f32_span),
        Some(DataRange::Float32(NullRange::new(
            (OrderedF32(0.0), OrderedF32(3.5)),
            true
        )))
    );
    assert_eq!(eval_range_abs(&f32_pos), Some(f32_pos.clone()));
    assert_eq!(
        eval_range_neg(&DataRange::Float32(NullRange::AllNull)),
        Some(DataRange::Float32(NullRange::AllNull))
    );
    assert_eq!(
        eval_range_abs(&DataRange::Float32(NullRange::AllNull)),
        Some(DataRange::Float32(NullRange::AllNull))
    );
    assert_eq!(
        eval_range_abs(&DataRange::Int16(NullRange::AllNull)),
        Some(DataRange::Int16(NullRange::AllNull))
    );

    // Date32 ExtractYear / ExtractMonth / ExtractDay (same year/month, cross-month, cross-year,
    // AllNull)
    let d_jan_10 = goose_ir::days_from_civil(2024, 1, 10);
    let d_jan_20 = goose_ir::days_from_civil(2024, 1, 20);
    let d_mar_05 = goose_ir::days_from_civil(2024, 3, 5);
    let d_next_yr = goose_ir::days_from_civil(2025, 2, 1);
    for (label, dr) in [
        (
            "same-month",
            DataRange::Date32(NullRange::non_null((d_jan_10, d_jan_20))),
        ),
        (
            "same-year",
            DataRange::Date32(NullRange::new((d_jan_10, d_mar_05), true)),
        ),
        (
            "cross-year",
            DataRange::Date32(NullRange::non_null((d_jan_10, d_next_yr))),
        ),
        ("all-null", DataRange::Date32(NullRange::AllNull)),
    ] {
        for func in [
            ScalarFunc::ExtractYear,
            ScalarFunc::ExtractMonth,
            ScalarFunc::ExtractDay,
        ] {
            let out = reg.eval_range_scalar(func, &[&dr], &DataType::Int32);
            report.push_str(&format!("{func:?}({label}) => {out:?}\n"));
        }
    }

    // Pattern ranges with AllNull and non-singleton pattern
    let all_null_str = DataRange::Utf8(NullRange::AllNull);
    let non_singleton = DataRange::Utf8(NullRange::non_null(("a%".into(), "b%".into())));
    let sample_str = DataRange::Utf8(NullRange::non_null(("a".into(), "z".into())));
    assert_eq!(
        reg.eval_range_scalar(
            ScalarFunc::Like,
            &[
                &all_null_str,
                &DataRange::from_scalar(&ScalarValue::Utf8("a%".into()))
            ],
            &DataType::Boolean
        ),
        Some(DataRange::Boolean(NullRange::AllNull))
    );
    assert_eq!(
        reg.eval_range_scalar(
            ScalarFunc::Like,
            &[&sample_str, &non_singleton],
            &DataType::Boolean
        ),
        None
    );

    // Date32 -> Int32/Int64 and Decimal -> Float64 range casts
    let d_range = DataRange::Date32(NullRange::non_null((d_jan_10, d_jan_20)));
    assert_eq!(
        eval_range_cast(&d_range, &DataType::Int32),
        Some(DataRange::Int32(NullRange::non_null((d_jan_10, d_jan_20))))
    );
    let dec_range = DataRange::Decimal128 {
        precision: 10,
        scale: 2,
        range: NullRange::non_null((-250, 750)),
    };
    assert_eq!(
        eval_range_cast(&dec_range, &DataType::Float64),
        Some(double(-2.5, 7.5))
    );

    // Soundness oracle: for every pair in [-3..=3], runtime arithmetic lies inside interval bounds
    let corners = [-3_i64, -1, 0, 1, 3];
    for &(l0, l1) in &[(-3, -1), (-2, 2), (0, 3)] {
        for &(r0, r1) in &[(-3, 0), (-1, 2), (1, 3)] {
            for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
                let DataRange::Int64(NullRange::Range {
                    range: (lo, hi), ..
                }) = eval_range_arith(op, &bigint(l0, l1), &bigint(r0, r1), &DataType::Int64)
                    .unwrap()
                else {
                    panic!("expected Int64 range");
                };
                for &x in &corners {
                    if !(l0..=l1).contains(&x) {
                        continue;
                    }
                    for &y in &corners {
                        if !(r0..=r1).contains(&y) {
                            continue;
                        }
                        let actual = match op {
                            BinaryOp::Add => x + y,
                            BinaryOp::Sub => x - y,
                            BinaryOp::Mul => x * y,
                            _ => unreachable!(),
                        };
                        assert!(
                            (lo..=hi).contains(&actual),
                            "{x} {op:?} {y} = {actual} outside [{lo}, {hi}]"
                        );
                    }
                }
            }
        }
    }

    insta::assert_snapshot!("interval_all_widths_and_extract", report);
}
