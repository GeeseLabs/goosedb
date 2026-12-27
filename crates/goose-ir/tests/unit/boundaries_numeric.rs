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

//! Fixed-point arithmetic limits and window frame validation.

use goose_ir::decimal::arithmetic;
use goose_ir::decimal::arithmetic_type;
use goose_ir::decimal::fixed_arithmetic;
use goose_ir::*;

const E37: i128 = 10_i128.pow(37);

#[test]
fn arithmetic_result_types_at_precision_limits() {
    use BinaryOp::*;
    use DataType::*;
    let table = [
        (Int32, IntDiv, Int64, Some(Int64)),
        (Utf8, IntDiv, Int64, None),
        (Int64, IntDiv, Utf8, None),
        (Decimal(10, 2), IntDiv, Int64, Some(Decimal(38, 0))),
        (Int64, IntDiv, Decimal(10, 2), Some(Decimal(38, 0))),
        (Null, IntDiv, Null, Some(Null)),
        (Int32, Div, Float32, Some(Float64)),
        (Float32, Div, Float32, Some(Float32)),
        (Decimal(5, 1), Div, Decimal(5, 1), Some(Float64)),
        (Null, Div, Int64, Some(Float64)),
        (Float64, BitAnd, Int64, None),
        (Int32, BitOr, Int64, Some(Int64)),
        (Null, ShiftLeft, Null, Some(Null)),
        (Utf8, Add, Int64, None),
        (Decimal(10, 2), Add, Float64, Some(Float64)),
        (Float32, Mul, Decimal(10, 2), Some(Float64)),
        (Decimal(10, 2), Add, Null, Some(Decimal(11, 2))),
        (Null, Sub, Decimal(10, 2), Some(Decimal(11, 2))),
        (Decimal(38, 0), Add, Decimal(38, 38), Some(Decimal(38, 38))),
        (Decimal(10, 2), Mul, Decimal(5, 1), Some(Decimal(16, 3))),
        (Decimal(38, 20), Mul, Decimal(38, 20), Some(Decimal(38, 38))),
        (Decimal(10, 2), Mod, Decimal(5, 1), Some(Decimal(6, 2))),
        (Decimal(5, 5), Mod, Decimal(5, 5), Some(Decimal(5, 5))),
    ];
    for (a, op, b, expected) in table {
        assert_eq!(arithmetic_type(&a, op, &b), expected, "{a} {op:?} {b}");
    }
}

#[test]
fn scalar_arithmetic_propagates_null_and_rejects_zero_divisors() {
    use BinaryOp::*;
    let money = ScalarValue::Decimal128(150, 10, 2);
    let int = ScalarValue::Int64;
    assert_eq!(
        arithmetic(&money, Add, &int(2)),
        Ok(ScalarValue::Decimal128(350, 22, 2))
    );
    assert_eq!(
        arithmetic(&money, Add, &ScalarValue::Null(DataType::Int64)),
        Ok(ScalarValue::Null(DataType::Decimal(22, 2)))
    );
    for (a, b) in [(money.clone(), int(0)), (int(1), int(0))] {
        assert_eq!(
            arithmetic(&a, Div, &b),
            Err(IrError::division_by_zero("Division by zero"))
        );
    }
    assert_eq!(
        arithmetic(&money, Mod, &int(0)),
        Err(IrError::division_by_zero("Modulo by zero"))
    );
    assert_eq!(
        arithmetic(&ScalarValue::Float64(1.0), Div, &ScalarValue::Float64(0.0)),
        Ok(ScalarValue::Float64(f64::INFINITY))
    );
    let two = ScalarValue::Float64(2.0);
    for (op, expected) in [(Add, 3.5), (Sub, -0.5), (Mul, 3.0), (Mod, 1.5)] {
        assert_eq!(
            arithmetic(&money, op, &two),
            Ok(ScalarValue::Float64(expected))
        );
    }
    assert!(matches!(
        arithmetic(&money, Eq, &two),
        Err(IrError::TypeMismatch(_))
    ));
    assert!(matches!(
        arithmetic(&money, Add, &ScalarValue::Utf8("1".into())),
        Err(IrError::TypeMismatch(_))
    ));
}

#[test]
fn addition_widens_past_i128_intermediates() {
    use BinaryOp::*;
    // 18e36 rescaled to one decimal place exceeds i128, but the sum fits.
    let big = 18 * 10_i128.pow(36);
    let other = 9 * E37;
    for (x, op, y, expected) in [
        (big, Add, -other, 9 * E37),
        (big, Sub, other, 9 * E37),
        (-big, Add, other, -9 * E37),
        (-big, Sub, -other, -9 * E37),
    ] {
        assert_eq!(
            fixed_arithmetic((x, 0), op, (y, 1), 38, 1),
            Ok(expected),
            "{x} {op:?} {y}"
        );
        // Operand order only changes which side needs rescaling.
        if op == Add {
            assert_eq!(fixed_arithmetic((y, 1), op, (x, 0), 38, 1), Ok(expected));
        }
    }
    assert!(matches!(
        fixed_arithmetic((5 * E37, 0), Add, (1, 2), 38, 2),
        Err(IrError::Overflow(_))
    ));
}

#[test]
fn multiplication_rounds_wide_products_half_away_from_zero() {
    use BinaryOp::*;
    let x = 10_i128.pow(20) + 1;
    let y = 15 * 10_i128.pow(19);
    let rounded = 15 * 10_i128.pow(19) + 2;
    assert_eq!(fixed_arithmetic((x, 20), Mul, (y, 20), 38, 20), Ok(rounded));
    assert_eq!(
        fixed_arithmetic((-x, 20), Mul, (y, 20), 38, 20),
        Ok(-rounded)
    );
    assert_eq!(
        fixed_arithmetic((-x, 20), Mul, (-y, 20), 38, 20),
        Ok(rounded)
    );
    for (a, b) in [(E37, E37), (-E37, E37)] {
        assert!(matches!(
            fixed_arithmetic((a, 0), Mul, (b, 0), 38, 0),
            Err(IrError::Overflow(_))
        ));
    }
    assert_eq!(
        fixed_arithmetic((999, 0), Add, (1, 0), 3, 0),
        Err(IrError::overflow("DECIMAL(3,0) overflow"))
    );
}

#[test]
fn integer_division_truncates_across_scales() {
    use BinaryOp::*;
    let quotient = |x, sx, y, sy| fixed_arithmetic((x, sx), IntDiv, (y, sy), 38, 0);
    assert_eq!(quotient(12_345, 2, 2, 0), Ok(61));
    assert_eq!(quotient(-12_345, 2, 2, 0), Ok(-61));
    assert_eq!(quotient(12_345, 2, -2, 0), Ok(-61));
    assert_eq!(quotient(1, 0, 3, 2), Ok(33));
    assert_eq!(
        quotient(1, 0, 0, 0),
        Err(IrError::division_by_zero("Division by zero"))
    );
    for (x, y, sy) in [(E37, 1, 38), (2 * E37, 1, 1)] {
        assert_eq!(
            quotient(x, 0, y, sy),
            Err(IrError::overflow("DECIMAL division overflow"))
        );
    }
    assert!(matches!(
        fixed_arithmetic((1, 0), IntDiv, (1, 0), 38, 1),
        Err(IrError::TypeMismatch(_))
    ));
    assert!(matches!(
        fixed_arithmetic((1, 0), Div, (1, 0), 38, 0),
        Err(IrError::TypeMismatch(_))
    ));
}

#[test]
fn modulo_takes_digits_without_overflowing_u128() {
    use BinaryOp::*;
    // (5e37 * 10) mod 7e37 needs more than 128 bits before reduction.
    let (x, y) = (5 * E37, 7 * E37);
    assert_eq!(fixed_arithmetic((x, 0), Mod, (y, 1), 38, 1), Ok(E37));
    assert_eq!(fixed_arithmetic((-x, 0), Mod, (y, 1), 38, 1), Ok(-E37));
    assert_eq!(fixed_arithmetic((x, 0), Mod, (-y, 1), 38, 1), Ok(E37));
    // The divisor cannot be rescaled, so the dividend is already the remainder.
    assert_eq!(fixed_arithmetic((7, 2), Mod, (E37, 0), 38, 2), Ok(7));
    assert_eq!(fixed_arithmetic((-70, 1), Mod, (3, 0), 38, 1), Ok(-10));
}

fn window(func: WindowFunc, args: Vec<Expr>) -> WindowExpr {
    WindowExpr {
        func,
        args,
        partition_by: vec![],
        order_by: vec![],
        frame: None,
        filter: None,
        ignore_nulls: false,
        data_type: DataType::Null,
    }
}

fn input() -> Schema {
    Schema::new(vec![
        Field::new("i", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("d", DataType::Date32, false),
    ])
}

fn key(name: &str) -> SortExpr {
    SortExpr::new(col(name), true, false)
}

#[test]
fn range_offsets_reject_negative_and_non_finite_values() {
    assert_eq!(
        RangeOffset::new(&ScalarValue::Int64(5)),
        Ok(RangeOffset::Exact(5, 0))
    );
    let exact = RangeOffset::new(&ScalarValue::Decimal128(150, 5, 2)).expect("decimal offset");
    assert_eq!(exact, RangeOffset::Exact(150, 2));
    assert_eq!(exact.to_string(), "1.50");
    assert_eq!(exact.scalar(), ScalarValue::Decimal128(150, 38, 2));
    let float = RangeOffset::new(&ScalarValue::Float32(1.5)).expect("float offset");
    assert_eq!(float.scalar(), ScalarValue::Float64(1.5));
    let interval = RangeOffset::interval(1, 2).expect("interval offset");
    assert_eq!(interval.to_string(), "INTERVAL '1 months 2 microseconds'");
    assert_eq!(
        interval.scalar(),
        ScalarValue::Utf8("1 months 2 microseconds".into())
    );
    let invalid = IrError::invalid_sql("RANGE offset must be finite and nonnegative");
    for value in [
        ScalarValue::Int64(-1),
        ScalarValue::Float64(f64::NAN),
        ScalarValue::Float64(f64::INFINITY),
        ScalarValue::Float32(-1.0),
    ] {
        assert_eq!(RangeOffset::new(&value), Err(invalid.clone()), "{value}");
    }
    assert_eq!(RangeOffset::interval(-1, 0), Err(invalid.clone()));
    assert_eq!(RangeOffset::interval(0, -1), Err(invalid));
    assert_eq!(
        RangeOffset::new(&ScalarValue::Utf8("1".into())),
        Err(IrError::invalid_sql("RANGE offset must be numeric"))
    );
}

#[test]
fn every_frame_endpoint_pair_is_classified() {
    use FrameBound::*;
    let bounds: [FrameBound<u64>; 5] = [
        UnboundedPreceding,
        Preceding(1),
        CurrentRow,
        Following(1),
        UnboundedFollowing,
    ];
    let expected = [
        [false, true, true, true, true],
        [false, true, true, true, true],
        [false, false, true, true, true],
        [false, false, false, true, true],
        [false, false, false, false, false],
    ];
    for (start, row) in bounds.iter().zip(expected) {
        for (end, valid) in bounds.iter().zip(row) {
            let frame = WindowFrame::Rows {
                start: *start,
                end: *end,
            };
            assert_eq!(frame.validate().is_ok(), valid, "{start} {end}");
        }
    }
    let offset = |b: FrameBound<u64>| match b {
        UnboundedPreceding => UnboundedPreceding,
        Preceding(_) => Preceding(RangeOffset::Exact(-1, 0)),
        CurrentRow => CurrentRow,
        Following(_) => Following(RangeOffset::Exact(1, 0)),
        UnboundedFollowing => UnboundedFollowing,
    };
    // An invalid offset is rejected before the endpoint order.
    let negative = WindowFrame::Range {
        start: offset(Preceding(1)),
        end: CurrentRow,
    };
    assert_eq!(
        negative.validate(),
        Err(IrError::invalid_sql(
            "RANGE offset must be finite and nonnegative"
        ))
    );
    let whole = WindowFrame::Range {
        start: offset(UnboundedPreceding),
        end: offset(UnboundedFollowing),
    };
    assert!(whole.is_range() && whole.is_whole_partition() && whole.is_unbounded_start());
    assert!(!whole.has_range_offset());
}

#[test]
fn range_offsets_require_one_matching_order_key() {
    let schema = input();
    let range = |start, end| WindowFrame::Range { start, end };
    let numeric = FrameBound::Preceding(RangeOffset::Exact(1, 0));
    let interval = FrameBound::Following(RangeOffset::Interval {
        months: 0,
        micros: 1,
    });
    let current = FrameBound::CurrentRow;
    let peers = range(current, current);
    assert_eq!(peers.validate_order(&[], &schema), Ok(()));
    let by_number = range(numeric, current);
    assert!(by_number.has_range_offset());
    assert_eq!(by_number.validate_order(&[key("i")], &schema), Ok(()));
    for order in [vec![], vec![key("s")], vec![key("i"), key("i")]] {
        assert_eq!(
            by_number.validate_order(&order, &schema),
            Err(IrError::invalid_sql(
                "RANGE offset requires exactly one numeric ORDER BY expression"
            ))
        );
    }
    let by_time = range(current, interval);
    assert_eq!(by_time.validate_order(&[key("d")], &schema), Ok(()));
    for order in [vec![], vec![key("i")]] {
        assert!(by_time.validate_order(&order, &schema).is_err());
    }
    assert_eq!(
        range(numeric, interval).validate_order(&[key("d")], &schema),
        Err(IrError::invalid_sql(
            "RANGE frame cannot mix numeric and interval offsets"
        ))
    );
}

#[test]
fn window_fields_check_arity_and_modifiers() {
    use WindowFunc::*;
    let schema = input();
    let field = |w: &WindowExpr| w.field("w", &schema).map(|f| (f.data_type, f.nullable));
    let ok = |func, args: Vec<Expr>, data_type, nullable| {
        assert_eq!(
            field(&window(func, args)),
            Ok((data_type, nullable)),
            "{func:?}"
        );
    };
    ok(RowNumber, vec![], DataType::Int64, false);
    ok(Count, vec![], DataType::Int64, false);
    ok(Count, vec![col("s")], DataType::Int64, false);
    ok(Sum, vec![col("i")], DataType::Int64, true);
    ok(Avg, vec![col("i")], DataType::Float64, true);
    ok(Min, vec![col("s")], DataType::Utf8, true);
    ok(Ntile, vec![lit(2_i64)], DataType::Int64, true);
    ok(CumeDist, vec![], DataType::Float64, false);
    ok(
        Lag,
        vec![col("s"), lit(1_i64), lit("x")],
        DataType::Utf8,
        true,
    );
    ok(NthValue, vec![col("s"), lit(1_i64)], DataType::Utf8, true);
    ok(FirstValue, vec![col("d")], DataType::Date32, true);

    for (func, args) in [
        (RowNumber, vec![col("i")]),
        (Sum, vec![]),
        (Sum, vec![col("i"), col("i")]),
        (Ntile, vec![]),
        (PercentRank, vec![col("i")]),
        (Lead, vec![]),
        (Lead, vec![col("i"); 4]),
        (NthValue, vec![col("i")]),
        (LastValue, vec![col("i"), col("i")]),
    ] {
        assert!(
            matches!(field(&window(func, args)), Err(IrError::InvalidSql(_))),
            "{func:?}"
        );
    }
    for func in [Sum, Avg, SkewnessPop] {
        assert!(matches!(
            field(&window(func, vec![col("s")])),
            Err(IrError::TypeMismatch(_))
        ));
    }
    let ignoring = WindowExpr {
        ignore_nulls: true,
        ..window(Rank, vec![])
    };
    assert!(field(&ignoring).is_err());
    for (func, args, predicate) in [
        (RowNumber, vec![], lit(true)),
        (Sum, vec![col("i")], lit(1_i64)),
    ] {
        let filtered = WindowExpr {
            filter: Some(Box::new(predicate)),
            ..window(func, args)
        };
        assert!(field(&filtered).is_err());
    }
    let bad_keys = WindowExpr {
        partition_by: vec![col("gone")],
        ..window(RowNumber, vec![])
    };
    assert!(matches!(field(&bad_keys), Err(IrError::ColumnNotFound(_))));
}

#[test]
fn undeclared_window_types_follow_the_argument() {
    use WindowFunc::*;
    for func in [RowNumber, Rank, DenseRank, Ntile, Count] {
        assert_eq!(window(func, vec![]).get_type(), DataType::Int64);
    }
    for func in [StddevSamp, Avg, PercentRank, CumeDist, KurtosisSamp] {
        assert_eq!(window(func, vec![]).get_type(), DataType::Float64);
    }
    let small = col_typed(None, "i", DataType::Int32);
    assert_eq!(window(Sum, vec![small.clone()]).get_type(), DataType::Int64);
    assert_eq!(window(Max, vec![small]).get_type(), DataType::Int32);
    for func in [Sum, Min, Lag, LastValue] {
        assert_eq!(window(func, vec![]).get_type(), DataType::Null);
    }
}

#[test]
fn shared_prefix_keeps_the_most_inclusive_ranking() {
    use WindowFunc::*;
    let prefix = |funcs: &[WindowFunc]| {
        let windows: Vec<_> = funcs.iter().map(|&f| window(f, vec![])).collect();
        WindowExpr::prefix_function(&windows)
    };
    assert_eq!(prefix(&[]), None);
    assert_eq!(prefix(&[Count]), None);
    assert_eq!(prefix(&[RowNumber, Rank]), Some(Rank));
    assert_eq!(prefix(&[Rank, RowNumber]), Some(Rank));
    assert_eq!(prefix(&[DenseRank, Rank]), Some(DenseRank));
    assert_eq!(prefix(&[Rank, DenseRank]), Some(DenseRank));
    assert_eq!(prefix(&[RowNumber, Count]), Some(Rank));
    assert_eq!(prefix(&[DenseRank, Count]), Some(DenseRank));
    for func in [Ntile, PercentRank, CumeDist, NthValue] {
        assert_eq!(prefix(&[RowNumber, func]), None);
    }
    let following = WindowExpr {
        frame: Some(WindowFrame::Rows {
            start: FrameBound::CurrentRow,
            end: FrameBound::Following(1),
        }),
        ..window(RowNumber, vec![])
    };
    assert!(!WindowExpr::supports_prefix(&[following]));
}

#[test]
fn window_stage_rejects_inconsistent_inputs() {
    use WindowFunc::*;
    let schema = input();
    let number = window(RowNumber, vec![]);
    let stage = |windows: &[WindowExpr], names: &[&str], limit| {
        WindowExpr::stage_schema(windows, names, limit, &schema).map(|s| s.len())
    };
    assert_eq!(stage(std::slice::from_ref(&number), &["r"], Some(1)), Ok(4));
    for result in [
        stage(&[], &[], None),
        stage(std::slice::from_ref(&number), &[], None),
        stage(&[window(Ntile, vec![lit(1_i64)])], &["n"], Some(1)),
        stage(std::slice::from_ref(&number), &["i"], None),
        stage(&[number.clone(), number.clone()], &["r", "r"], None),
        stage(
            &[
                number.clone(),
                WindowExpr {
                    order_by: vec![key("i")],
                    ..number.clone()
                },
            ],
            &["a", "b"],
            None,
        ),
    ] {
        assert!(matches!(result, Err(IrError::InvalidPlan(_))));
    }
    assert!(number.can_share_stage());
    assert!(!window(Max, vec![scalar_fn(ScalarFunc::Random, vec![])]).can_share_stage());
}

#[test]
fn window_text_lists_each_clause() {
    let full = WindowExpr {
        func: WindowFunc::Count,
        partition_by: vec![col("s")],
        order_by: vec![key("i")],
        frame: Some(WindowFrame::Range {
            start: FrameBound::UnboundedPreceding,
            end: FrameBound::Following(RangeOffset::Exact(2, 0)),
        }),
        filter: Some(Box::new(lit(true))),
        ignore_nulls: true,
        ..window(WindowFunc::Count, vec![])
    };
    assert_eq!(
        full.to_string(),
        "COUNT(*) IGNORE NULLS FILTER (WHERE true) OVER (PARTITION BY s ORDER BY i ASC NULLS LAST \
         RANGE BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING)"
    );
}
