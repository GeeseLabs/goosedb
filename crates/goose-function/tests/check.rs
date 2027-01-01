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

use goose_function::test_utils::resolve_overload;
use goose_function::type_check;
use goose_function::type_check_window;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TypeDiagnostic;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::UntypedSortExpr;
use goose_ir::UntypedWindowExpr;
use goose_ir::WindowFunc;

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("i8", DataType::Int8, true),
        Field::new("i32", DataType::Int32, true),
        Field::new("i64", DataType::Int64, true),
        Field::new("u64", DataType::UInt64, true),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("dec", DataType::Decimal(10, 2), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Boolean, true),
        Field::new("d", DataType::Date32, true),
        Field::new("bin", DataType::Binary, true),
    ])
}

fn col(name: &str) -> UntypedExpr {
    UntypedExpr::Column {
        id: ColumnId::UNBOUND,
        qualifier: None,
        name: name.into(),
    }
}

fn lit(value: ScalarValue) -> UntypedExpr {
    UntypedExpr::Literal(value)
}

fn null() -> UntypedExpr {
    lit(ScalarValue::Null(DataType::Null))
}

fn binary(left: UntypedExpr, op: BinaryOp, right: UntypedExpr) -> UntypedExpr {
    UntypedExpr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

fn unary(op: UnaryOp, expr: UntypedExpr) -> UntypedExpr {
    UntypedExpr::UnaryExpr {
        op,
        expr: Box::new(expr),
    }
}

fn aggregate(func: AggFunc, args: Vec<UntypedExpr>) -> UntypedExpr {
    UntypedExpr::Aggregate {
        func,
        args,
        order_by: Vec::new(),
        distinct: false,
        filter: None,
        ignore_nulls: false,
        limit: None,
    }
}

fn window(func: WindowFunc, args: Vec<UntypedExpr>) -> UntypedWindowExpr {
    UntypedWindowExpr {
        func,
        args,
        partition_by: Vec::new(),
        order_by: Vec::new(),
        frame: None,
        filter: None,
        ignore_nulls: false,
    }
}

fn check(expr: UntypedExpr) -> Result<Expr, ErrorCode> {
    type_check(expr, &schema()).map_err(|err| err.code)
}

fn result_type(expr: UntypedExpr) -> Result<DataType, ErrorCode> {
    check(expr).map(|expr| expr.get_type())
}

fn is_column(expr: &Expr, expected: &str) -> bool {
    matches!(expr, Expr::Column { name, .. } if name == expected)
}

fn is_cast_to(expr: &Expr, target: &DataType) -> bool {
    matches!(expr, Expr::Cast { data_type, .. } if data_type == target)
}

fn operands(expr: &Expr) -> (&Expr, &Expr) {
    let Expr::BinaryExpr { left, right, .. } = expr else {
        panic!("expected a binary expression, got {expr:?}");
    };
    (left, right)
}

#[test]
fn unary_and_logical_operators_validate_operand_types() {
    let cases = [
        (unary(UnaryOp::Not, col("b")), Ok(DataType::Boolean)),
        (unary(UnaryOp::Not, null()), Ok(DataType::Boolean)),
        (
            unary(UnaryOp::Not, col("i64")),
            Err(ErrorCode::TypeMismatch),
        ),
        (unary(UnaryOp::Not, col("s")), Err(ErrorCode::TypeMismatch)),
        (unary(UnaryOp::BitNot, col("i8")), Ok(DataType::Int8)),
        (unary(UnaryOp::BitNot, col("u64")), Ok(DataType::UInt64)),
        (unary(UnaryOp::BitNot, null()), Ok(DataType::Null)),
        (
            unary(UnaryOp::BitNot, col("f64")),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            unary(UnaryOp::BitNot, col("dec")),
            Err(ErrorCode::TypeMismatch),
        ),
        (unary(UnaryOp::Neg, col("i8")), Ok(DataType::Int8)),
        (unary(UnaryOp::Neg, col("f32")), Ok(DataType::Float32)),
        (
            unary(UnaryOp::Neg, col("dec")),
            Ok(DataType::Decimal(10, 2)),
        ),
        (unary(UnaryOp::Neg, null()), Ok(DataType::Null)),
        (
            unary(UnaryOp::Neg, col("u64")),
            Err(ErrorCode::TypeMismatch),
        ),
        (unary(UnaryOp::Neg, col("s")), Err(ErrorCode::TypeMismatch)),
        (unary(UnaryOp::Neg, col("d")), Err(ErrorCode::TypeMismatch)),
        (
            binary(col("b"), BinaryOp::Or, col("i64")),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            binary(col("s"), BinaryOp::And, col("b")),
            Err(ErrorCode::TypeMismatch),
        ),
        (binary(null(), BinaryOp::Or, null()), Ok(DataType::Boolean)),
    ];
    for (expr, expected) in cases {
        let label = format!("{expr:?}");
        assert_eq!(result_type(expr), expected, "{label}");
    }
    // A NULL operand of a logical operator becomes a typed BOOLEAN NULL.
    let checked = check(binary(col("b"), BinaryOp::And, null())).unwrap();
    let (left, right) = operands(&checked);
    assert!(is_column(left, "b"));
    assert_eq!(right, &Expr::Literal(ScalarValue::Null(DataType::Boolean)));
    assert_eq!(check(col("missing")).unwrap_err(), ErrorCode::InvalidSql);
}

#[test]
fn arithmetic_types_follow_operand_families_and_date_rewrites() {
    let cases = [
        (
            binary(col("i8"), BinaryOp::Add, col("i32")),
            Ok(DataType::Int32),
        ),
        (
            binary(col("i64"), BinaryOp::Add, col("u64")),
            Ok(DataType::Decimal(20, 0)),
        ),
        (
            binary(col("i32"), BinaryOp::Div, col("i32")),
            Ok(DataType::Float64),
        ),
        (
            binary(col("i32"), BinaryOp::IntDiv, col("i64")),
            Ok(DataType::Int64),
        ),
        (
            binary(col("dec"), BinaryOp::Mul, col("dec")),
            Ok(DataType::Decimal(21, 4)),
        ),
        (
            binary(col("dec"), BinaryOp::Add, col("i32")),
            Ok(DataType::Decimal(13, 2)),
        ),
        (
            binary(col("dec"), BinaryOp::Add, col("f64")),
            Ok(DataType::Float64),
        ),
        (
            binary(col("i64"), BinaryOp::Sub, col("f32")),
            Ok(DataType::Float64),
        ),
        (
            binary(null(), BinaryOp::Add, col("i32")),
            Ok(DataType::Int32),
        ),
        (
            binary(col("d"), BinaryOp::Add, null()),
            Ok(DataType::Date32),
        ),
        (
            binary(col("d"), BinaryOp::Sub, null()),
            Ok(DataType::Date32),
        ),
        (
            binary(null(), BinaryOp::Add, col("d")),
            Ok(DataType::Date32),
        ),
        (binary(null(), BinaryOp::Sub, col("d")), Ok(DataType::Int64)),
        (
            binary(col("d"), BinaryOp::Sub, col("d")),
            Ok(DataType::Int64),
        ),
        (
            binary(col("d"), BinaryOp::Add, col("i8")),
            Ok(DataType::Date32),
        ),
        (
            binary(col("i64"), BinaryOp::Add, col("d")),
            Ok(DataType::Date32),
        ),
        (
            binary(col("i8"), BinaryOp::BitAnd, col("i32")),
            Ok(DataType::Int32),
        ),
        (
            binary(col("i64"), BinaryOp::Mod, col("f64")),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            binary(col("d"), BinaryOp::Mul, col("i32")),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            binary(col("d"), BinaryOp::Add, col("f64")),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            binary(col("i32"), BinaryOp::Sub, col("d")),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            binary(null(), BinaryOp::Add, col("s")),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            binary(col("s"), BinaryOp::Add, col("i64")),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            binary(col("f64"), BinaryOp::BitOr, col("f64")),
            Err(ErrorCode::TypeMismatch),
        ),
    ];
    for (expr, expected) in cases {
        let label = format!("{expr:?}");
        assert_eq!(result_type(expr), expected, "{label}");
    }

    // Mixing exact and approximate operands outside + - * / names the lossy conversion.
    let s = schema();
    for (expr, expected) in [
        (binary(col("d"), BinaryOp::Add, null()), DataType::Date32),
        (binary(col("d"), BinaryOp::Sub, null()), DataType::Date32),
        (binary(null(), BinaryOp::Add, col("d")), DataType::Date32),
        (binary(null(), BinaryOp::Sub, col("d")), DataType::Int64),
    ] {
        let checked = check(expr).unwrap();
        assert_eq!(checked.data_type(&s).unwrap(), expected);
    }
    for (left, right) in [("i64", "f64"), ("f64", "i64")] {
        let err = type_check(binary(col(left), BinaryOp::Mod, col(right)), &schema()).unwrap_err();
        assert_eq!(err.diagnostic, Some(TypeDiagnostic::LossyCastRequired));
        assert_eq!(
            err.conflicting_types.as_deref(),
            Some(&[DataType::Int64, DataType::Float64])
        );
    }

    // Integer division keeps both integer inputs so the kernel can detect a zero divisor.
    let checked = check(binary(col("i8"), BinaryOp::Div, col("i64"))).unwrap();
    let (left, right) = operands(&checked);
    assert!(is_column(left, "i8") && is_column(right, "i64"));
    // DATE - INTEGER becomes DATEADD('day', -n, date).
    let checked = check(binary(col("d"), BinaryOp::Sub, col("i8"))).unwrap();
    let Expr::ScalarFunction {
        func: ScalarFunc::DateAdd,
        args,
        ..
    } = &checked
    else {
        panic!("expected DATEADD, got {checked:?}");
    };
    assert_eq!(args[0], Expr::Literal(ScalarValue::Utf8("day".into())));
    assert!(matches!(
        &args[1],
        Expr::UnaryExpr { op: UnaryOp::Neg, expr, data_type: DataType::Int64 }
            if is_cast_to(expr, &DataType::Int64)
    ));
    assert!(is_column(&args[2], "d"));
}

#[test]
fn comparisons_narrow_literals_and_keep_exact_mixed_operands() {
    // A literal that fits the column type is narrowed instead of casting the column.
    let checked = check(binary(col("i32"), BinaryOp::Eq, lit(ScalarValue::Int64(1)))).unwrap();
    let (left, right) = operands(&checked);
    assert!(is_column(left, "i32"));
    assert_eq!(right, &Expr::Literal(ScalarValue::Int32(1)));
    let checked = check(binary(
        lit(ScalarValue::Int64(1 << 40)),
        BinaryOp::Lt,
        col("i32"),
    ))
    .unwrap();
    let (left, right) = operands(&checked);
    assert_eq!(left, &Expr::Literal(ScalarValue::Int64(1 << 40)));
    assert!(is_cast_to(right, &DataType::Int64));
    let checked = check(binary(col("d"), BinaryOp::GtEq, lit("2000-02-29".into()))).unwrap();
    assert_eq!(
        operands(&checked).1,
        &Expr::Literal(ScalarValue::Date32(11_016))
    );
    // 1900 is not a leap year, so the literal cannot be narrowed at bind time.
    let checked = check(binary(col("d"), BinaryOp::GtEq, lit("1900-02-29".into()))).unwrap();
    assert!(is_cast_to(operands(&checked).1, &DataType::Date32));

    // BIGINT against floating point compares exactly without a lossy cast.
    let checked = check(binary(col("i64"), BinaryOp::Eq, col("f64"))).unwrap();
    let (left, right) = operands(&checked);
    assert!(is_column(left, "i64") && is_column(right, "f64"));
    let checked = check(binary(col("f32"), BinaryOp::Lt, col("u64"))).unwrap();
    let (left, right) = operands(&checked);
    assert!(is_cast_to(left, &DataType::Float64) && is_column(right, "u64"));
    // Signed and unsigned 64-bit columns meet in a 20-digit decimal.
    let checked = check(binary(col("u64"), BinaryOp::Eq, col("i64"))).unwrap();
    let (left, right) = operands(&checked);
    assert!(is_cast_to(left, &DataType::Decimal(20, 0)));
    assert!(is_cast_to(right, &DataType::Decimal(20, 0)));
    // A decimal column stays exact against an integer column.
    let checked = check(binary(col("dec"), BinaryOp::Gt, col("i32"))).unwrap();
    let (left, right) = operands(&checked);
    assert!(is_column(left, "dec") && is_cast_to(right, &DataType::Decimal(10, 0)));

    for (left, right) in [("s", "i64"), ("b", "i64"), ("bin", "s"), ("d", "f64")] {
        assert_eq!(
            result_type(binary(col(left), BinaryOp::Eq, col(right))),
            Err(ErrorCode::TypeMismatch),
            "{left} = {right}"
        );
    }
    assert_eq!(
        result_type(binary(null(), BinaryOp::NotEq, col("s"))),
        Ok(DataType::Boolean)
    );
}

#[test]
fn casts_try_case_and_between_reject_invalid_shapes() {
    let cast = |data_type| UntypedExpr::Cast {
        expr: Box::new(col("i64")),
        data_type,
    };
    assert_eq!(
        result_type(cast(DataType::Decimal(39, 0))),
        Err(ErrorCode::InvalidSql)
    );
    assert_eq!(
        result_type(cast(DataType::Decimal(5, 6))),
        Err(ErrorCode::InvalidSql)
    );
    assert_eq!(
        result_type(cast(DataType::Decimal(0, 0))),
        Err(ErrorCode::InvalidSql)
    );
    // Casting to the input type adds no node.
    assert!(is_column(&check(cast(DataType::Int64)).unwrap(), "i64"));
    let try_cast = check(UntypedExpr::TryCast {
        expr: Box::new(col("s")),
        data_type: DataType::Int64,
    })
    .unwrap();
    assert!(matches!(
        try_cast,
        Expr::TryCast {
            data_type: DataType::Int64,
            ..
        }
    ));

    let try_expr = |inner| UntypedExpr::Try(Box::new(inner));
    assert_eq!(
        result_type(try_expr(aggregate(AggFunc::Sum, vec![col("i64")]))),
        Err(ErrorCode::InvalidSql)
    );
    assert_eq!(
        result_type(try_expr(binary(
            col("i64"),
            BinaryOp::Add,
            lit(ScalarValue::Int64(1))
        ))),
        Ok(DataType::Int64)
    );

    let case = UntypedExpr::Case {
        operand: None,
        when_then: vec![(col("i64"), col("s"))],
        else_expr: None,
    };
    assert_eq!(result_type(case), Err(ErrorCode::TypeMismatch));
    let case = UntypedExpr::Case {
        operand: None,
        when_then: vec![(null(), col("i8")), (col("b"), col("i32"))],
        else_expr: Some(Box::new(null())),
    };
    assert_eq!(result_type(case), Ok(DataType::Int32));

    let between = |expr, low, high| UntypedExpr::Between {
        expr: Box::new(expr),
        negated: false,
        low: Box::new(low),
        high: Box::new(high),
    };
    let checked = check(between(
        col("i32"),
        lit(ScalarValue::Int64(-1)),
        lit(ScalarValue::Int64(10)),
    ))
    .unwrap();
    let Expr::Between {
        expr, low, high, ..
    } = &checked
    else {
        panic!("expected BETWEEN, got {checked:?}");
    };
    assert!(is_column(expr, "i32"));
    assert_eq!(**low, Expr::Literal(ScalarValue::Int32(-1)));
    assert_eq!(**high, Expr::Literal(ScalarValue::Int32(10)));
    for key in ["i64", "u64"] {
        let checked = check(between(col(key), col("f32"), col("f64"))).unwrap();
        let Expr::Between {
            expr, low, high, ..
        } = &checked
        else {
            panic!("expected BETWEEN, got {checked:?}");
        };
        assert!(is_column(expr, key));
        assert!(is_cast_to(low, &DataType::Float64));
        assert!(is_column(high, "f64"));
    }
    let err = type_check(between(col("i8"), col("s"), col("s")), &schema()).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
    assert_eq!(err.diagnostic, Some(TypeDiagnostic::NoCommonType));
}

#[test]
fn aggregates_windows_and_functions_validate_arguments() {
    let cases = [
        (
            aggregate(AggFunc::Sum, vec![col("s")]),
            Err(ErrorCode::TypeMismatch),
        ),
        (
            aggregate(AggFunc::Sum, vec![col("i8")]),
            Ok(DataType::Int64),
        ),
        (
            aggregate(AggFunc::Avg, vec![col("u64")]),
            Ok(DataType::Float64),
        ),
        (aggregate(AggFunc::Min, vec![col("s")]), Ok(DataType::Utf8)),
        (aggregate(AggFunc::Count, vec![]), Ok(DataType::Int64)),
        (
            aggregate(
                AggFunc::PercentileCont,
                vec![col("f64"), lit(ScalarValue::Float64(1.5))],
            ),
            Err(ErrorCode::InvalidSql),
        ),
        (
            aggregate(
                AggFunc::PercentileCont,
                vec![col("f64"), lit(ScalarValue::Float64(f64::NAN))],
            ),
            Err(ErrorCode::InvalidSql),
        ),
        (
            aggregate(AggFunc::PercentileCont, vec![col("f64"), col("s")]),
            Err(ErrorCode::InvalidSql),
        ),
        (
            aggregate(
                AggFunc::PercentileCont,
                vec![col("i32"), lit(ScalarValue::Int64(1))],
            ),
            Ok(DataType::Float64),
        ),
        (
            aggregate(AggFunc::PercentileCont, vec![col("i32"), null()]),
            Ok(DataType::Float64),
        ),
        (
            aggregate(
                AggFunc::ApproxCountDistinct,
                vec![col("s"), lit(ScalarValue::Float64(0.5))],
            ),
            Err(ErrorCode::InvalidSql),
        ),
        (
            aggregate(
                AggFunc::ApproxCountDistinct,
                vec![col("s"), lit(ScalarValue::Float64(0.0325))],
            ),
            Ok(DataType::Int64),
        ),
        (
            UntypedExpr::ScalarFunction {
                func: ScalarFunc::GenerateSeries,
                args: vec![col("i64")],
            },
            Err(ErrorCode::InvalidSql),
        ),
        (
            UntypedExpr::ScalarFunction {
                func: ScalarFunc::GenerateSeries,
                args: vec![col("f64"), col("i64")],
            },
            Err(ErrorCode::TypeMismatch),
        ),
        (
            UntypedExpr::ScalarFunction {
                func: ScalarFunc::Abs,
                args: vec![col("s")],
            },
            Err(ErrorCode::TypeMismatch),
        ),
    ];
    for (expr, expected) in cases {
        let label = format!("{expr:?}");
        assert_eq!(result_type(expr), expected, "{label}");
    }

    // AVG over UInt64 accumulates exactly in a 20-digit decimal.
    let checked = check(aggregate(AggFunc::Avg, vec![col("u64")])).unwrap();
    let Expr::Aggregate { args, .. } = &checked else {
        panic!("expected an aggregate");
    };
    assert!(is_cast_to(&args[0], &DataType::Decimal(20, 0)));
    // Exact inputs use the centered sample standard deviation.
    for (column, func) in [
        ("i64", AggFunc::StddevSampCentered),
        ("dec", AggFunc::StddevSampCentered),
        ("f64", AggFunc::StddevSamp),
    ] {
        let checked = check(aggregate(AggFunc::StddevSamp, vec![col(column)])).unwrap();
        assert!(
            matches!(checked, Expr::Aggregate { func: f, .. } if f == func),
            "{column}"
        );
    }

    let with = |distinct, filter: Option<UntypedExpr>, order_by: Vec<UntypedSortExpr>| {
        UntypedExpr::Aggregate {
            func: AggFunc::VarPop,
            args: vec![col("f64")],
            order_by,
            distinct,
            filter: filter.map(Box::new),
            ignore_nulls: false,
            limit: None,
        }
    };
    let order_by = || {
        vec![UntypedSortExpr {
            expr: col("i64"),
            asc: true,
            nulls_first: false,
        }]
    };
    assert_eq!(
        result_type(with(true, None, Vec::new())),
        Err(ErrorCode::InvalidSql)
    );
    assert_eq!(
        result_type(with(false, Some(col("i64")), Vec::new())),
        Err(ErrorCode::InvalidSql)
    );
    assert_eq!(
        result_type(with(false, Some(col("b")), Vec::new())),
        Ok(DataType::Float64)
    );
    assert_eq!(
        result_type(with(false, None, order_by())),
        Err(ErrorCode::InvalidSql)
    );
}

#[test]
fn overload_resolution_uses_all_argument_costs_and_is_order_independent() {
    use DataType::Int8;
    use DataType::Int16;
    use DataType::Int32;
    use DataType::Int64;
    use DataType::UInt64;

    let a = &[Int64, Int16][..];
    let b = &[Int16, Int32][..];
    for candidates in [[a, b], [b, a]] {
        // Both parameters widen on both routes. The second route takes
        // three steps, versus four for the first.
        assert_eq!(
            resolve_overload("f", &[Int8, Int8], &candidates, a).unwrap(),
            b
        );
        assert_eq!(resolve_overload("f", a, &candidates, a).unwrap(), a);
        assert_eq!(
            resolve_overload("f", &[DataType::Null, DataType::Null], &candidates, a).unwrap(),
            a
        );
        let same_cost = [&[Int16, Int32][..], &[Int32, Int16][..]];
        let tied = resolve_overload("f", &[Int8, Int8], &same_cost, same_cost[0]).unwrap_err();
        assert_eq!(tied.diagnostic, Some(TypeDiagnostic::AmbiguousSignature));
        let rejected = resolve_overload("f", &[UInt64, Int8], &candidates, a).unwrap_err();
        assert_eq!(
            rejected.diagnostic,
            Some(TypeDiagnostic::NoMatchingSignature)
        );
    }
}

#[test]
fn type_check_inserts_explicit_casts_and_stamps_o1_get_type() {
    let schema = Schema::new(vec![
        Field::new("i32_col", DataType::Int32, false),
        Field::new("i64_col", DataType::Int64, false),
        Field::new("dec_col", DataType::Decimal(10, 2), false),
        Field::new("f64_col", DataType::Float64, false),
    ]);

    let ucol = |name: &str| UntypedExpr::Column {
        id: ColumnId::UNBOUND,
        qualifier: None,
        name: name.into(),
    };

    // Int32 + Int64 -> Cast(i32_col AS Int64) + i64_col, type Int64
    let untyped = UntypedExpr::BinaryExpr {
        left: Box::new(ucol("i32_col")),
        op: BinaryOp::Add,
        right: Box::new(ucol("i64_col")),
    };
    let checked = type_check(untyped, &schema).unwrap();
    assert_eq!(checked.get_type(), DataType::Int64);
    assert!(matches!(
        &checked,
        Expr::BinaryExpr { left, .. }
            if matches!(left.as_ref(), Expr::Cast { data_type: DataType::Int64, .. })
    ));

    // Decimal division returns DOUBLE and keeps the original operand types for zero checks.
    let dec_div = UntypedExpr::BinaryExpr {
        left: Box::new(ucol("dec_col")),
        op: BinaryOp::Div,
        right: Box::new(ucol("i32_col")),
    };
    let checked_div = type_check(dec_div, &schema).unwrap();
    assert_eq!(checked_div.get_type(), DataType::Float64);
    assert!(matches!(
        &checked_div,
        Expr::BinaryExpr { left, right, .. }
            if matches!(left.as_ref(), Expr::Column { .. })
                && matches!(right.as_ref(), Expr::Column { .. })
    ));

    // CASE widens integer branches and requires an explicit cast across numeric families.
    let case_expr = |else_col| UntypedExpr::Case {
        operand: None,
        when_then: vec![(
            UntypedExpr::Literal(ScalarValue::Boolean(true)),
            ucol("i32_col"),
        )],
        else_expr: Some(Box::new(ucol(else_col))),
    };
    let error = type_check(case_expr("f64_col"), &schema).expect_err("integer and float");
    assert_eq!(error.diagnostic, Some(TypeDiagnostic::NoCommonType));
    let checked_case = type_check(case_expr("i64_col"), &schema).unwrap();
    assert_eq!(checked_case.get_type(), DataType::Int64);
    assert!(matches!(
        &checked_case,
        Expr::Case { when_then, .. }
            if matches!(&when_then[0].1, Expr::Cast { data_type: DataType::Int64, .. })
    ));
}

#[test]
fn stacksafe_deep_2000_and_chain_type_checks_without_overflow() {
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let mut expr = UntypedExpr::BinaryExpr {
        left: Box::new(UntypedExpr::Column {
            id: ColumnId::UNBOUND,
            qualifier: None,
            name: "x".into(),
        }),
        op: BinaryOp::Gt,
        right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(0))),
    };
    for i in 1..2000i64 {
        let term = UntypedExpr::BinaryExpr {
            left: Box::new(UntypedExpr::Column {
                id: ColumnId::UNBOUND,
                qualifier: None,
                name: "x".into(),
            }),
            op: BinaryOp::GtEq,
            right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(i % 10))),
        };
        expr = UntypedExpr::BinaryExpr {
            left: Box::new(expr),
            op: BinaryOp::And,
            right: Box::new(term),
        };
    }
    let checked = type_check(expr, &schema).unwrap();
    assert_eq!(checked.get_type(), DataType::Boolean);
    let cloned = checked.clone();
    assert_eq!(checked, cloned);
}

#[test]
fn common_type_and_coerce_literal_matrix_snapshot() {
    use goose_function::FunctionError;
    use goose_function::common_type::TypeInput;
    use goose_function::common_type::coerce_literal;
    use goose_function::common_type::common_type;
    use goose_ir::IrError;
    use goose_ir::SourceSpan;

    let mut report = String::new();

    // 1. coerce_literal boundary matrix
    let coerce_cases: &[(&str, ScalarValue, DataType)] = &[
        (
            "null->Int32",
            ScalarValue::Null(DataType::Null),
            DataType::Int32,
        ),
        ("same Int64", ScalarValue::Int64(7), DataType::Int64),
        (
            "Utf8->Date32 ok",
            ScalarValue::Utf8("2024-02-29".into()),
            DataType::Date32,
        ),
        (
            "Utf8->Date32 bad",
            ScalarValue::Utf8("not-a-date".into()),
            DataType::Date32,
        ),
        (
            "Utf8->Ts ok",
            ScalarValue::Utf8("2024-02-29 12:30:00".into()),
            DataType::TimestampMicros,
        ),
        ("Int64->Int8 ok", ScalarValue::Int64(127), DataType::Int8),
        (
            "Int64->Int8 overflow",
            ScalarValue::Int64(128),
            DataType::Int8,
        ),
        (
            "Float32->Float64",
            ScalarValue::Float32(1.5),
            DataType::Float64,
        ),
        (
            "Float64->Float32 exact",
            ScalarValue::Float64(1.5),
            DataType::Float32,
        ),
        (
            "Float64->Float32 exact 2^24",
            ScalarValue::Float64(16_777_216.0),
            DataType::Float32,
        ),
        (
            "Float64->Float32 inexact 2^24+1",
            ScalarValue::Float64(16_777_217.0),
            DataType::Float32,
        ),
        (
            "Float64->Float32 inexact 0.1",
            ScalarValue::Float64(0.1),
            DataType::Float32,
        ),
        (
            "Decimal(0.5)->Float32 exact",
            ScalarValue::Decimal128(5, 10, 1),
            DataType::Float32,
        ),
        (
            "Decimal(0.25)->Float64 exact",
            ScalarValue::Decimal128(25, 10, 2),
            DataType::Float64,
        ),
        (
            "Decimal(0.0)->Float32 exact",
            ScalarValue::Decimal128(0, 10, 2),
            DataType::Float32,
        ),
        (
            "Decimal(0.1)->Float64 inexact",
            ScalarValue::Decimal128(1, 10, 1),
            DataType::Float64,
        ),
        (
            "Decimal(2^24+1)->Float32 inexact",
            ScalarValue::Decimal128(16_777_217, 10, 0),
            DataType::Float32,
        ),
        (
            "Decimal(2^53+1)->Float64 inexact",
            ScalarValue::Decimal128(9_007_199_254_740_993, 20, 0),
            DataType::Float64,
        ),
        (
            "Decimal(1.00)->Int64 exact",
            ScalarValue::Decimal128(100, 10, 2),
            DataType::Int64,
        ),
        (
            "Decimal(1.50)->Int64 inexact",
            ScalarValue::Decimal128(150, 10, 2),
            DataType::Int64,
        ),
        (
            "Decimal(1.50)->Decimal(5,1) exact",
            ScalarValue::Decimal128(150, 10, 2),
            DataType::Decimal(5, 1),
        ),
        (
            "Decimal(1.55)->Decimal(5,1) inexact",
            ScalarValue::Decimal128(155, 10, 2),
            DataType::Decimal(5, 1),
        ),
        (
            "Decimal(1.5)->Utf8 unsupported",
            ScalarValue::Decimal128(15, 10, 1),
            DataType::Utf8,
        ),
    ];
    for (label, value, target) in coerce_cases {
        let got = coerce_literal(value, target);
        report.push_str(&format!("coerce_literal({label}) => {got:?}\n"));
    }

    // 2. common_type boundary matrix with spans and diagnostics
    let s1 = Some(SourceSpan { start: 0, end: 4 });
    let s2 = Some(SourceSpan { start: 7, end: 12 });
    let lit_bad_date = ScalarValue::Utf8("nope".into());
    let lit_ok_date = ScalarValue::Utf8("2024-02-29".into());
    let lit_half = ScalarValue::Decimal128(5, 10, 1);
    let lit_tenth = ScalarValue::Decimal128(1, 10, 1);
    let lit_null = ScalarValue::Null(DataType::Null);

    let ct_cases: Vec<(&str, Vec<TypeInput<'_>>)> = vec![
        (
            "all Null",
            vec![
                TypeInput::typed(DataType::Null, s1),
                TypeInput::literal(&lit_null, s2),
            ],
        ),
        (
            "Int16 + UInt16",
            vec![
                TypeInput::typed(DataType::Int16, s1),
                TypeInput::typed(DataType::UInt16, s2),
            ],
        ),
        (
            "Date32 + Timestamp",
            vec![
                TypeInput::typed(DataType::Date32, s1),
                TypeInput::typed(DataType::TimestampMicros, s2),
            ],
        ),
        (
            "Timestamp + Date32",
            vec![
                TypeInput::typed(DataType::TimestampMicros, s1),
                TypeInput::typed(DataType::Date32, s2),
            ],
        ),
        (
            "Date32 + valid Utf8 lit",
            vec![
                TypeInput::typed(DataType::Date32, s1),
                TypeInput::literal(&lit_ok_date, s2),
            ],
        ),
        (
            "Date32 + invalid Utf8 lit",
            vec![
                TypeInput::typed(DataType::Date32, s1),
                TypeInput::literal(&lit_bad_date, s2),
            ],
        ),
        (
            "Float32 + exact Decimal(0.5) lit",
            vec![
                TypeInput::typed(DataType::Float32, s1),
                TypeInput::literal(&lit_half, s2),
            ],
        ),
        (
            "Float32 + inexact Decimal(0.1) lit",
            vec![
                TypeInput::typed(DataType::Float32, s1),
                TypeInput::literal(&lit_tenth, s2),
            ],
        ),
        (
            "Decimal(30,0) + Decimal(20,10) overflow",
            vec![
                TypeInput::typed(DataType::Decimal(30, 0), s1),
                TypeInput::typed(DataType::Decimal(20, 10), s2),
            ],
        ),
        (
            "Decimal(20,10) + Decimal(30,0) overflow rev",
            vec![
                TypeInput::typed(DataType::Decimal(20, 10), s1),
                TypeInput::typed(DataType::Decimal(30, 0), s2),
            ],
        ),
        (
            "Int64 + Utf8 incompatible",
            vec![
                TypeInput::typed(DataType::Int64, s1),
                TypeInput::typed(DataType::Utf8, s2),
            ],
        ),
    ];
    for (label, inputs) in ct_cases {
        let outcome = match common_type(&inputs, "test") {
            Ok(dt) => format!("Ok({dt})"),
            Err(err) => format!(
                "Err(code={:?}, diag={:?}, span={:?}, rel={:?}, conflict={:?}, msg={:?})",
                err.code,
                err.diagnostic,
                err.span,
                err.related_span,
                err.conflicting_types,
                err.message
            ),
        };
        report.push_str(&format!("common_type({label}) => {outcome}\n"));
    }

    // 3. FunctionError constructors, Display, and From<IrError>
    let err_col = FunctionError::column_not_found("missing col");
    assert_eq!(err_col.code, ErrorCode::InvalidSql);
    assert_eq!(format!("{err_col}"), "missing col");
    let ir_err = IrError::InvalidSql("bad ir".into());
    let from_ir: FunctionError = ir_err.into();
    assert_eq!(from_ir.code, ErrorCode::InvalidSql);
    assert!(from_ir.to_string().contains("bad ir"));

    insta::assert_snapshot!("common_type_and_coerce_literal_matrix", report);
}

#[test]
fn type_check_covers_try_windows_aggregates_subqueries_and_spans() {
    use goose_function::test_utils::validate_try_operand;
    use goose_ir::LogicalPlan;
    use goose_ir::SourceSpan;
    use goose_ir::TableScanSpec;

    let s = schema();

    // validate_try_operand rejects non-scalar nodes and accepts scalar nodes
    assert!(validate_try_operand(&UntypedExpr::Literal(ScalarValue::Int64(1))).is_ok());
    for forbidden in [
        UntypedExpr::Aggregate {
            func: AggFunc::Count,
            args: vec![],
            order_by: vec![],
            distinct: false,
            filter: None,
            ignore_nulls: false,
            limit: None,
        },
        UntypedExpr::ScalarFunction {
            func: ScalarFunc::Unnest,
            args: vec![col("v")],
        },
    ] {
        assert_eq!(
            validate_try_operand(&forbidden).unwrap_err().code,
            ErrorCode::InvalidSql
        );
        assert_eq!(
            type_check(UntypedExpr::Try(Box::new(forbidden)), &s)
                .unwrap_err()
                .code,
            ErrorCode::InvalidSql
        );
    }
    let ok_try = type_check(
        UntypedExpr::Try(Box::new(UntypedExpr::Cast {
            expr: Box::new(col("s")),
            data_type: DataType::Int64,
        })),
        &s,
    )
    .unwrap();
    assert_eq!(ok_try.get_type(), DataType::Int64);

    // Located span propagation, OuterColumn, IsNull, IsNotNull
    let located_err = type_check(
        UntypedExpr::Located {
            span: SourceSpan { start: 10, end: 20 },
            expr: Box::new(col("no_such_col")),
        },
        &s,
    )
    .unwrap_err();
    assert_eq!(located_err.span, Some(SourceSpan { start: 10, end: 20 }));

    let outer = type_check(
        UntypedExpr::OuterColumn {
            id: ColumnId::UNBOUND,
            qualifier: Some("t".into()),
            name: "x".into(),
            data_type: DataType::Int32,
            nullable: true,
            depth: 1,
        },
        &s,
    )
    .unwrap();
    assert_eq!(outer.get_type(), DataType::Int32);

    // Subqueries: ScalarSubquery (1 col ok, 2 cols err), Exists, InSubquery (coercion + 2-col err)
    let one_col_plan = LogicalPlan::TableScan(TableScanSpec::new(
        "sub",
        Schema::new(vec![Field::new("k", DataType::Int64, true)]),
    ));
    let two_col_plan = LogicalPlan::TableScan(TableScanSpec::new(
        "sub2",
        Schema::new(vec![
            Field::new("k1", DataType::Int64, true),
            Field::new("k2", DataType::Int64, true),
        ]),
    ));
    assert!(
        type_check(
            UntypedExpr::ScalarSubquery(Box::new(one_col_plan.clone())),
            &s
        )
        .is_ok()
    );
    assert_eq!(
        type_check(
            UntypedExpr::ScalarSubquery(Box::new(two_col_plan.clone())),
            &s
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
    assert!(
        type_check(
            UntypedExpr::Exists {
                subquery: Box::new(one_col_plan.clone()),
                negated: true,
            },
            &s
        )
        .is_ok()
    );
    let in_sub = type_check(
        UntypedExpr::InSubquery {
            comparison: BinaryOp::Eq,
            expr: Box::new(col("i32")),
            subquery: Box::new(one_col_plan.clone()),
            negated: false,
        },
        &s,
    )
    .unwrap();
    assert!(matches!(in_sub, Expr::InSubquery { .. }));
    // InSubquery where subquery output needs coercion (Int32 subquery vs Int64 probe)
    let narrow_plan = LogicalPlan::TableScan(TableScanSpec::new(
        "sub_narrow",
        Schema::new(vec![Field::new("k", DataType::Int32, true)]),
    ));
    let coerced_sub = type_check(
        UntypedExpr::InSubquery {
            comparison: BinaryOp::Eq,
            expr: Box::new(col("i64")),
            subquery: Box::new(narrow_plan),
            negated: false,
        },
        &s,
    )
    .unwrap();
    assert!(matches!(
        coerced_sub,
        Expr::InSubquery { ref subquery, .. } if matches!(subquery.as_ref(), LogicalPlan::Project { .. })
    ));
    assert_eq!(
        type_check(
            UntypedExpr::InSubquery {
                comparison: BinaryOp::Eq,
                expr: Box::new(col("i32")),
                subquery: Box::new(two_col_plan),
                negated: false,
            },
            &s
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );

    // Unary operator errors
    for (op, col_name) in [
        (UnaryOp::Not, "i32"),
        (UnaryOp::BitNot, "f64"),
        (UnaryOp::Neg, "u64"),
        (UnaryOp::Neg, "s"),
    ] {
        assert_eq!(
            type_check(
                UntypedExpr::UnaryExpr {
                    op,
                    expr: Box::new(col(col_name)),
                },
                &s
            )
            .unwrap_err()
            .code,
            ErrorCode::TypeMismatch
        );
    }

    // Aggregate checks: FILTER validation, StringAgg coercion, PercentileCont / PercentileDisc
    // quantile bounds, ApproxCountDistinct error bounds, StddevSamp centering on integers,
    // ORDER BY validation
    let valid_pct = type_check(
        UntypedExpr::Aggregate {
            func: AggFunc::PercentileCont,
            args: vec![col("f64"), UntypedExpr::Literal(ScalarValue::Float64(0.5))],
            order_by: vec![],
            distinct: false,
            filter: Some(Box::new(UntypedExpr::Literal(ScalarValue::Boolean(true)))),
            ignore_nulls: false,
            limit: None,
        },
        &s,
    )
    .unwrap();
    assert_eq!(valid_pct.get_type(), DataType::Float64);

    let valid_disc = type_check(
        UntypedExpr::Aggregate {
            func: AggFunc::PercentileDisc,
            args: vec![col("f64"), UntypedExpr::Literal(ScalarValue::Float64(0.5))],
            order_by: vec![UntypedSortExpr {
                expr: col("f64"),
                asc: true,
                nulls_first: false,
            }],
            distinct: false,
            filter: None,
            ignore_nulls: false,
            limit: None,
        },
        &s,
    )
    .unwrap();
    assert_eq!(valid_disc.get_type(), DataType::Float64);

    // Invalid quantile (> 1.0, non-numeric, non-constant) and missing WITHIN GROUP order key
    for bad_q in [
        UntypedExpr::Literal(ScalarValue::Float64(1.5)),
        UntypedExpr::Literal(ScalarValue::Utf8("0.5".into())),
        col("f64"),
    ] {
        assert_eq!(
            type_check(
                UntypedExpr::Aggregate {
                    func: AggFunc::PercentileCont,
                    args: vec![col("f64"), bad_q],
                    order_by: vec![],
                    distinct: false,
                    filter: None,
                    ignore_nulls: false,
                    limit: None,
                },
                &s
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSql
        );
    }
    assert_eq!(
        type_check(
            UntypedExpr::Aggregate {
                func: AggFunc::PercentileDisc,
                args: vec![col("f64"), UntypedExpr::Literal(ScalarValue::Float64(0.5))],
                order_by: vec![],
                distinct: false,
                filter: None,
                ignore_nulls: false,
                limit: None,
            },
            &s
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );

    // ApproxCountDistinct with explicit error tolerance
    assert!(
        type_check(
            UntypedExpr::Aggregate {
                func: AggFunc::ApproxCountDistinct,
                args: vec![col("i64"), UntypedExpr::Literal(ScalarValue::Float64(0.05)),],
                order_by: vec![],
                distinct: false,
                filter: None,
                ignore_nulls: false,
                limit: None,
            },
            &s
        )
        .is_ok()
    );
    for bad_err in [
        UntypedExpr::Literal(ScalarValue::Float64(0.5)),
        UntypedExpr::Literal(ScalarValue::Utf8("0.05".into())),
        col("f64"),
    ] {
        assert_eq!(
            type_check(
                UntypedExpr::Aggregate {
                    func: AggFunc::ApproxCountDistinct,
                    args: vec![col("i64"), bad_err],
                    order_by: vec![],
                    distinct: false,
                    filter: None,
                    ignore_nulls: false,
                    limit: None,
                },
                &s
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSql
        );
    }

    // Window checks: arity/type/non-aggregate FILTER rejected, negative LAG offset rejected,
    // LAG default widened
    for (w, expected) in [
        (
            window(WindowFunc::RowNumber, vec![col("i64")]),
            Err(ErrorCode::InvalidSql),
        ),
        (
            window(
                WindowFunc::Lag,
                vec![col("i64"), lit(ScalarValue::Int64(-1))],
            ),
            Err(ErrorCode::InvalidSql),
        ),
        (
            window(
                WindowFunc::Lag,
                vec![col("i32"), lit(ScalarValue::Int64(1)), col("i64")],
            ),
            Ok(DataType::Int64),
        ),
        (
            window(WindowFunc::Sum, vec![col("s")]),
            Err(ErrorCode::TypeMismatch),
        ),
    ] {
        assert_eq!(
            type_check_window(w, &s)
                .map(|win| win.get_type())
                .map_err(|e| e.code),
            expected
        );
    }

    let bad_win_filter = type_check_window(
        UntypedWindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: Some(Box::new(UntypedExpr::Literal(ScalarValue::Boolean(true)))),
            ignore_nulls: false,
        },
        &s,
    );
    assert_eq!(bad_win_filter.unwrap_err().code, ErrorCode::InvalidSql);

    let bad_lag_offset = type_check_window(
        UntypedWindowExpr {
            func: WindowFunc::Lag,
            args: vec![col("i32"), UntypedExpr::Literal(ScalarValue::Int64(-1))],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: None,
            ignore_nulls: false,
        },
        &s,
    );
    assert_eq!(bad_lag_offset.unwrap_err().code, ErrorCode::InvalidSql);

    let ok_lag_default = type_check_window(
        UntypedWindowExpr {
            func: WindowFunc::Lag,
            args: vec![
                col("i32"),
                UntypedExpr::Literal(ScalarValue::Int32(1)),
                col("i64"),
            ],
            partition_by: vec![col("s")],
            order_by: vec![UntypedSortExpr {
                expr: col("i64"),
                asc: true,
                nulls_first: false,
            }],
            frame: None,
            filter: None,
            ignore_nulls: false,
        },
        &s,
    )
    .unwrap();
    assert_eq!(ok_lag_default.get_type(), DataType::Int64);
}

#[test]
fn unary_not_coerces_null_typed_operands_to_boolean() {
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let null_case = UntypedExpr::Case {
        operand: None,
        when_then: vec![(
            UntypedExpr::BinaryExpr {
                left: Box::new(UntypedExpr::Column {
                    id: ColumnId::UNBOUND,
                    qualifier: None,
                    name: "x".into(),
                }),
                op: BinaryOp::Gt,
                right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(0))),
            },
            UntypedExpr::Literal(ScalarValue::Null(DataType::Null)),
        )],
        else_expr: None,
    };
    let double_not = UntypedExpr::UnaryExpr {
        op: UnaryOp::Not,
        expr: Box::new(UntypedExpr::UnaryExpr {
            op: UnaryOp::Not,
            expr: Box::new(null_case),
        }),
    };
    let checked = type_check(double_not, &schema).unwrap();
    assert_eq!(checked.get_type(), DataType::Boolean);
    let Expr::UnaryExpr {
        op: UnaryOp::Not,
        expr: inner_not,
        ..
    } = &checked
    else {
        panic!("expected outer Not, got {checked:?}");
    };
    let Expr::UnaryExpr {
        op: UnaryOp::Not,
        expr: coerced_case,
        ..
    } = inner_not.as_ref()
    else {
        panic!("expected inner Not, got {inner_not:?}");
    };
    assert_eq!(coerced_case.get_type(), DataType::Boolean);

    let lit_not = type_check(
        UntypedExpr::UnaryExpr {
            op: UnaryOp::Not,
            expr: Box::new(UntypedExpr::Literal(ScalarValue::Null(DataType::Null))),
        },
        &schema,
    )
    .unwrap();
    assert!(matches!(
        &lit_not,
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            data_type: DataType::Boolean,
        } if **expr == Expr::Literal(ScalarValue::Null(DataType::Boolean))
    ));
}

#[test]
fn approx_quantiles_validates_each_element_exactly() {
    let one = 10i128.pow(37);
    let decimal = |v: i128| ScalarValue::Decimal128(v, 38, 37);
    let quantile = |element: ScalarValue| {
        let mut builder = goose_ir::VariantBuilder::new();
        builder.begin_array();
        let ScalarValue::Variant(element) = element.cast_to(&DataType::Variant).unwrap() else {
            panic!("expected a Variant");
        };
        builder.add_value(element.as_ref()).unwrap();
        builder.end_array().unwrap();
        let array = lit(ScalarValue::Variant(builder.finish().unwrap()));
        let checked = check(aggregate(AggFunc::ApproxQuantiles, vec![col("f64"), array]))?;
        let Expr::Aggregate { args, .. } = &checked else {
            panic!("expected an aggregate, got {checked:?}");
        };
        let Expr::Literal(ScalarValue::Variant(quantiles)) = &args[1] else {
            panic!("expected constant quantiles, got {args:?}");
        };
        Ok(quantiles.as_ref().get_index(0).and_then(|q| match q {
            goose_ir::VariantRef::Float(f) => Some(f),
            _ => None,
        }))
    };
    for (element, expected) in [
        (0i64.into(), 0.0),
        (1u64.into(), 1.0),
        (0.25f32.into(), 0.25),
        (0.1f32.into(), f64::from(0.1f32)),
        (0.9f64.into(), 0.9),
        (decimal(0), 0.0),
        (decimal(one), 1.0),
        (decimal(one / 10), 0.1),
        (ScalarValue::Decimal128(7, 1, 1), 0.7),
    ] {
        assert_eq!(quantile(element), Ok(Some(expected)));
    }
    // These round to a double inside the range.
    for element in [decimal(one + 1), decimal(-1)] {
        assert_eq!(quantile(element), Err(ErrorCode::InvalidSql));
    }
    for element in [
        2i64.into(),
        (-1i64).into(),
        f32::NAN.into(),
        1.5f32.into(),
        f64::INFINITY.into(),
        "0.5".into(),
        true.into(),
    ] {
        assert_eq!(quantile(element), Err(ErrorCode::InvalidSql));
    }
}

#[test]
fn typed_untyped_expr_passes_through_without_rechecking_and_still_guards_try() {
    let schema = schema();
    let typed_col = type_check(col("i64"), &schema).unwrap();
    // Already-typed subtrees pass straight through type_check even against an empty schema.
    let passthrough = type_check(UntypedExpr::Typed(typed_col.clone()), &Schema::empty()).unwrap();
    assert_eq!(passthrough, typed_col);

    // TRY must still reject aggregates hidden inside an already-typed alias subtree.
    let typed_agg = type_check(aggregate(AggFunc::Sum, vec![col("i64")]), &schema).unwrap();
    let err = type_check(
        UntypedExpr::Try(Box::new(UntypedExpr::Typed(typed_agg))),
        &schema,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
}
