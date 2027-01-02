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

//! Boundary tables for expression identity, typing, nullability and totality.

use std::collections::HashSet;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use goose_ir::*;

fn hash_of<T: Hash>(value: &T) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

fn typed(name: &str, data_type: DataType) -> Expr {
    col_typed(None, name, data_type)
}

fn null(data_type: DataType) -> Expr {
    lit(ScalarValue::Null(data_type))
}

fn case(operand: Option<Expr>, when_then: Vec<(Expr, Expr)>, else_expr: Option<Expr>) -> Expr {
    let data_type = when_then
        .first()
        .map_or(DataType::Null, |(_, then)| then.get_type());
    Expr::Case {
        operand: operand.map(Box::new),
        when_then,
        else_expr: else_expr.map(Box::new),
        data_type,
    }
}

fn between(expr: Expr, low: Expr, high: Expr) -> Expr {
    Expr::Between {
        expr: Box::new(expr),
        negated: false,
        low: Box::new(low),
        high: Box::new(high),
    }
}

fn in_list(expr: Expr, list: Vec<Expr>) -> Expr {
    Expr::InList {
        expr: Box::new(expr),
        list,
        negated: false,
    }
}

fn one_column_subquery(data_type: DataType) -> LogicalPlan {
    LogicalPlan::empty(Schema::new(vec![Field::new("s", data_type, false)]))
}

#[test]
fn subquery_walk_preserves_scope_order_and_early_exit() {
    let filter = |predicate, input| LogicalPlan::Filter {
        predicate,
        input: Box::new(input),
    };
    let scalar = Expr::ScalarSubquery(Box::new(filter(
        lit(false),
        one_column_subquery(DataType::Boolean),
    )));
    let membership = Expr::InSubquery {
        expr: Box::new(lit(true)),
        comparison: BinaryOp::Eq,
        subquery: Box::new(filter(scalar, one_column_subquery(DataType::Boolean))),
        negated: false,
    };
    let mut is_literal = |e: &Expr| matches!(e, Expr::Literal(_));
    assert!(membership.any_expr(&mut is_literal));
    let exists = Expr::Exists {
        subquery: Box::new(filter(membership, LogicalPlan::one_row())),
        negated: false,
    };
    assert!(!exists.any_expr(&mut is_literal));
    assert!(exists.any_expr_with_subqueries(&mut is_literal));
    let plan = filter(exists, filter(lit(true), LogicalPlan::one_row()));
    let mut nodes = Vec::new();
    plan.try_visit_exprs_with_subqueries(&mut |e| {
        nodes.push(e);
        Ok::<_, ()>(())
    })
    .unwrap();
    assert!(matches!(
        nodes.as_slice(),
        [
            Expr::Exists { .. },
            Expr::InSubquery { .. },
            Expr::Literal(ScalarValue::Boolean(true)),
            Expr::ScalarSubquery(_),
            Expr::Literal(ScalarValue::Boolean(false)),
            Expr::Literal(ScalarValue::Boolean(true)),
        ]
    ));
    assert!(!plan.any_expr(&mut |e| e == &lit(false)));
    for (i, target) in nodes.iter().enumerate() {
        let mut seen = 0;
        let stopped = plan.try_visit_exprs_with_subqueries(&mut |e| {
            seen += 1;
            if std::ptr::eq(e, *target) {
                Err(e)
            } else {
                Ok(())
            }
        });
        assert_eq!(stopped, Err(*target));
        assert_eq!(seen, i + 1);
    }
}

#[test]
fn deeply_nested_subqueries_propagate_visitor_errors() {
    let mut expr = lit(true);
    for _ in 0..2048 {
        expr = Expr::Exists {
            subquery: Box::new(LogicalPlan::Filter {
                predicate: expr,
                input: Box::new(LogicalPlan::one_row()),
            }),
            negated: false,
        };
    }
    let result = expr.try_visit_exprs_with_subqueries(&mut |e| match e {
        Expr::Literal(v) => Err(v),
        _ => Ok(()),
    });
    assert_eq!(result, Err(&ScalarValue::Boolean(true)));
}

#[test]
fn variant_literals_that_render_differently_are_distinct_expressions() {
    let parse = |json| goose_ir::variant::json::parse_json(json).expect("valid JSON");
    for (integer, float) in [
        ("1", "1.0"),
        ("[1,2]", "[1.0,2]"),
        (r#"{"a":1}"#, r#"{"a":1.0}"#),
    ] {
        let (integer, float) = (parse(integer), parse(float));
        // SQL equality stays numeric.
        assert_eq!(integer, float);
        assert_ne!(integer.to_json_string(), float.to_json_string());
        let a = lit(ScalarValue::Variant(integer.clone()));
        let b = lit(ScalarValue::Variant(float));
        assert_ne!(a, b);
        assert_ne!(
            scalar_fn(ScalarFunc::ToJson, vec![a.clone()]),
            scalar_fn(ScalarFunc::ToJson, vec![b.clone()])
        );
        assert_eq!(HashSet::from([a.clone(), b]).len(), 2);
        let again = lit(ScalarValue::Variant(integer));
        assert_eq!(a, again);
        assert_eq!(hash_of(&a), hash_of(&again));
    }
}

#[test]
fn literal_identity_keeps_type_scale_and_float_sign() {
    let decimal = |v, p, s| lit(ScalarValue::Decimal128(v, p, s));
    let distinct = [
        lit(0.0_f64),
        lit(-0.0_f64),
        lit(ScalarValue::Float32(0.0)),
        lit(ScalarValue::Float32(-0.0)),
        decimal(10, 5, 1),
        decimal(100, 5, 2),
        decimal(10, 6, 1),
        lit(1_i64),
        lit(ScalarValue::Int32(1)),
        null(DataType::Int64),
        null(DataType::Utf8),
        null(DataType::Null),
    ];
    for (i, a) in distinct.iter().enumerate() {
        for (j, b) in distinct.iter().enumerate() {
            assert_eq!(a == b, i == j, "{a} vs {b}");
        }
        assert_eq!(hash_of(a), hash_of(&a.clone()));
    }
    assert_eq!(Expr::default(), null(DataType::Null));
    let mut taken = lit(7_i64);
    assert_eq!(taken.take(), lit(7_i64));
    assert_eq!(taken, Expr::default());
}

#[test]
fn column_identity_prefers_bound_ids_over_spelling() {
    let bound =
        |id, q: &str, n: &str| col_with_id(ColumnId(id), Some(q.into()), n, DataType::Int64);
    assert_eq!(bound(1, "a", "x"), bound(1, "b", "y"));
    assert_eq!(hash_of(&bound(1, "a", "x")), hash_of(&bound(1, "b", "y")));
    assert_ne!(bound(1, "a", "x"), bound(2, "a", "x"));
    assert_ne!(
        bound(1, "a", "x"),
        col_typed(Some("a".into()), "x", DataType::Int64)
    );
    assert_eq!(col("x"), typed("x", DataType::Utf8));
    assert_eq!(hash_of(&col("x")), hash_of(&typed("x", DataType::Utf8)));
    assert_ne!(col("x"), col("y"));
    assert_ne!(col("x"), qualified_col("a", "x"));

    let outer = |id, depth, nullable| Expr::OuterColumn {
        id: ColumnId(id),
        qualifier: None,
        name: "x".into(),
        data_type: DataType::Int64,
        nullable,
        depth,
    };
    assert_eq!(outer(1, 1, true), outer(1, 1, false));
    assert_eq!(hash_of(&outer(1, 1, true)), hash_of(&outer(1, 1, false)));
    assert_ne!(outer(1, 1, true), outer(2, 1, true));
    assert_ne!(outer(1, 1, true), outer(1, 2, true));
    assert_ne!(outer(1, 1, true), bound(1, "a", "x"));
    assert!(!outer(1, 1, false).nullable(&Schema::empty()));
    assert!(outer(1, 1, true).nullable(&Schema::empty()));
    assert_eq!(outer(1, 1, true).get_type(), DataType::Int64);
    assert_eq!(
        outer(1, 1, true).data_type(&Schema::empty()),
        Ok(DataType::Int64)
    );
}

#[test]
fn nullability_follows_each_operator_contract() {
    let schema = Schema::new(vec![
        Field::new("r", DataType::Int64, false),
        Field::new("n", DataType::Int64, true),
        Field::new("v", DataType::Variant, false),
    ]);
    let (r, n, v) = (
        typed("r", DataType::Int64),
        typed("n", DataType::Int64),
        typed("v", DataType::Variant),
    );
    let f = |func, args| scalar_fn(func, args);
    let table: Vec<(Expr, bool)> = vec![
        (r.clone(), false),
        (n.clone(), true),
        (col("missing"), true),
        (lit(1_i64), false),
        (null(DataType::Int64), true),
        (r.clone().add(r.clone()), false),
        (r.clone().add(n.clone()), true),
        (n.clone().add(r.clone()), true),
        (r.clone().div(r.clone()), true),
        (r.clone().rem(r.clone()), true),
        (binary(r.clone(), BinaryOp::IntDiv, r.clone()), true),
        (
            binary(n.clone(), BinaryOp::IsDistinctFrom, n.clone()),
            false,
        ),
        (
            binary(n.clone(), BinaryOp::IsNotDistinctFrom, n.clone()),
            false,
        ),
        (unary(UnaryOp::Neg, r.clone()), false),
        (unary(UnaryOp::Neg, n.clone()), true),
        (cast(r.clone(), DataType::Utf8), false),
        (cast(v.clone(), DataType::Int64), true),
        (cast(v.clone(), DataType::Variant), false),
        (try_cast(r.clone(), DataType::Int32), true),
        (Expr::Try(Box::new(r.clone())), true),
        (is_null(n.clone()), false),
        (is_not_null(n.clone()), false),
        (count(n.clone()), false),
        (sum(r.clone()), true),
        (min(r.clone()), true),
        (between(r.clone(), r.clone(), r.clone()), false),
        (between(r.clone(), n.clone(), r.clone()), true),
        (between(r.clone(), r.clone(), n.clone()), true),
        (between(n.clone(), r.clone(), r.clone()), true),
        (in_list(r.clone(), vec![lit(1_i64)]), false),
        (in_list(r.clone(), vec![lit(1_i64), n.clone()]), true),
        (in_list(n.clone(), vec![]), true),
        (
            case(None, vec![(lit(true), r.clone())], Some(r.clone())),
            false,
        ),
        (case(None, vec![(lit(true), r.clone())], None), true),
        (
            case(None, vec![(lit(true), n.clone())], Some(r.clone())),
            true,
        ),
        (
            case(None, vec![(lit(true), r.clone())], Some(n.clone())),
            true,
        ),
        (f(ScalarFunc::Coalesce, vec![n.clone(), r.clone()]), false),
        (f(ScalarFunc::Coalesce, vec![n.clone(), n.clone()]), true),
        (f(ScalarFunc::Greatest, vec![n.clone(), r.clone()]), false),
        (f(ScalarFunc::Least, vec![n.clone(), n.clone()]), true),
        (f(ScalarFunc::NullIf, vec![r.clone(), r.clone()]), true),
        (f(ScalarFunc::Abs, vec![r.clone()]), false),
        (f(ScalarFunc::Abs, vec![n.clone()]), true),
        (f(ScalarFunc::Concat, vec![n.clone()]), false),
        (f(ScalarFunc::ConcatWs, vec![lit(","), n.clone()]), false),
        (
            f(ScalarFunc::ConcatWs, vec![null(DataType::Utf8), lit("a")]),
            true,
        ),
        (f(ScalarFunc::ConcatWs, vec![]), true),
        (f(ScalarFunc::Xxhash64, vec![n.clone()]), false),
        (f(ScalarFunc::ZeroIfNull, vec![n.clone()]), false),
        (f(ScalarFunc::Pi, vec![]), false),
    ];
    for (expr, expected) in table {
        assert_eq!(expr.nullable(&schema), expected, "{expr}");
    }
}

#[test]
fn typing_errors_name_the_missing_operand() {
    let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
    let kind = |expr: Expr| expr.data_type(&schema).expect_err("typing error");
    assert_eq!(
        kind(col("gone")),
        IrError::column_not_found("Column 'gone' not found in schema: [i]")
    );
    assert_eq!(
        kind(col_typed(Some("t".into()), "gone", DataType::Int64)),
        IrError::column_not_found("Column 't.gone' not found in schema: [i]")
    );
    let two = LogicalPlan::empty(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    for plan in [two, LogicalPlan::empty(Schema::empty())] {
        assert_eq!(
            kind(Expr::ScalarSubquery(Box::new(plan))),
            IrError::invalid_sql("Scalar subquery requires one column")
        );
    }
    let aggregate = |func| Expr::Aggregate {
        func,
        args: vec![],
        order_by: vec![],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type: DataType::Int64,
    };
    assert_eq!(
        kind(aggregate(AggFunc::Sum)),
        IrError::invalid_sql("SUM requires 1 argument")
    );
    assert_eq!(
        kind(aggregate(AggFunc::Min)),
        IrError::invalid_sql("Min requires 1 argument")
    );
    assert_eq!(
        kind(aggregate(AggFunc::Max)),
        IrError::invalid_sql("Max requires 1 argument")
    );
    for (func, message) in [
        (ScalarFunc::Round, "ROUND expects a number"),
        (ScalarFunc::NullIf, "Missing argument"),
        (ScalarFunc::Abs, "ABS requires 1 argument"),
    ] {
        assert_eq!(kind(scalar_fn(func, vec![])), IrError::invalid_sql(message));
    }
    assert!(matches!(
        kind(scalar_fn(ScalarFunc::Coalesce, vec![lit(1_i64), lit(true)])),
        IrError::TypeMismatch(_)
    ));
    assert!(matches!(
        kind(case(None, vec![(lit(true), lit(1_i64))], Some(lit(true)))),
        IrError::TypeMismatch(_)
    ));
    assert!(matches!(
        kind(lit(true).add(lit(1_i64))),
        IrError::TypeMismatch(_)
    ));
    // Errors in any operand surface even when the result type is fixed.
    for expr in [
        unary(UnaryOp::Not, col("gone")),
        cast(col("gone"), DataType::Int64),
        count(col("gone")),
        avg(col("gone")),
        case(Some(col("gone")), vec![(lit(1_i64), lit(1_i64))], None),
        case(None, vec![(col("gone"), lit(1_i64))], None),
        scalar_fn(ScalarFunc::Upper, vec![col("gone")]),
        scalar_fn(ScalarFunc::DateTrunc, vec![col("gone")]),
    ] {
        assert!(matches!(kind(expr), IrError::ColumnNotFound(_)));
    }
}

#[test]
fn bound_decimal_annotations_apply_only_at_the_native_scale() {
    let schema = Schema::empty();
    let annotated = |op, data_type| Expr::BinaryExpr {
        left: Box::new(lit(ScalarValue::Decimal128(1, 10, 2))),
        op,
        right: Box::new(lit(ScalarValue::Decimal128(1, 10, 2))),
        data_type,
    };
    let typed_as = |op, data_type| annotated(op, data_type).data_type(&schema);
    assert_eq!(
        typed_as(BinaryOp::Add, DataType::Decimal(20, 2)),
        Ok(DataType::Decimal(20, 2))
    );
    // A different scale or an invalid precision falls back to the native type.
    for annotation in [
        DataType::Decimal(20, 3),
        DataType::Decimal(39, 2),
        DataType::Decimal(1, 2),
        DataType::Null,
    ] {
        assert_eq!(
            typed_as(BinaryOp::Add, annotation),
            Ok(DataType::Decimal(11, 2))
        );
    }
    assert_eq!(
        typed_as(BinaryOp::Div, DataType::Decimal(20, 2)),
        Ok(DataType::Float64)
    );
}

#[test]
fn output_names_and_fields_cover_modifiers() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false).with_id(ColumnId(7)),
    ]);
    assert_eq!(count_star().output_name(), "COUNT(*)");
    assert_eq!(count_distinct(col("a")).output_name(), "COUNT(DISTINCT a)");
    let mut filtered = count(col("a"));
    if let Expr::Aggregate { filter, .. } = &mut filtered {
        *filter = Some(Box::new(lit(true)));
    }
    assert_eq!(filtered.output_name(), "COUNT(a) FILTER (WHERE true)");
    for modifier in 0..3 {
        let mut aggregate = count(col("a"));
        if let Expr::Aggregate {
            order_by,
            ignore_nulls,
            limit,
            ..
        } = &mut aggregate
        {
            match modifier {
                0 => order_by.push(SortExpr::new(col("a"), true, false)),
                1 => *ignore_nulls = true,
                _ => *limit = Some(0),
            }
        }
        assert_eq!(aggregate.output_name(), aggregate.to_string());
    }
    let subquery = |name: &str| {
        Expr::ScalarSubquery(Box::new(LogicalPlan::empty(Schema::new(vec![Field::new(
            name,
            DataType::Int64,
            false,
        )]))))
    };
    assert_eq!(subquery("s").output_name(), "s");
    assert_eq!(subquery("").output_name(), "scalar_subquery");
    assert_eq!(subquery("s").get_type(), DataType::Int64);
    assert_eq!(
        scalar_fn(ScalarFunc::Upper, vec![col("a")]).output_name(),
        "UPPER(a)"
    );

    let by_name = col("a").to_field(&schema).expect("field");
    assert_eq!(by_name.column_id(), ColumnId::UNBOUND);
    let by_id = col_with_id(ColumnId(7), None, "a", DataType::Int64)
        .to_named_field(&schema, "renamed")
        .expect("field");
    assert_eq!(
        (by_id.name.as_str(), by_id.column_id()),
        ("renamed", ColumnId(7))
    );
}

#[test]
fn variant_paths_flatten_only_exact_object_reads() {
    let get = |func, input, key: &str| scalar_fn(func, vec![input, lit(key)]);
    let v = typed("v", DataType::Variant);
    let path = |expr: &Expr| {
        expr.exact_variant_path()
            .map(|(root, fields, text)| (root.clone(), fields, text))
    };
    let owned = |fields: &[&str]| fields.iter().map(|f| (*f).to_owned()).collect::<Vec<_>>();
    let inner = get(ScalarFunc::JsonExtract, v.clone(), "a.b");
    let outer = get(ScalarFunc::VariantGetFieldStr, inner, "c.d");
    assert_eq!(
        path(&outer),
        Some((v.clone(), owned(&["a", "b", "c.d"]), true))
    );
    // A text read below another read reparses, so the walk stops there.
    let text = get(ScalarFunc::VariantGetStr, v.clone(), "a");
    let over_text = get(ScalarFunc::VariantGetField, text.clone(), "b");
    assert_eq!(path(&over_text), Some((text, owned(&["b"]), false)));
    for key in ["a[0]", "$", "a["] {
        assert_eq!(
            path(&get(ScalarFunc::VariantGet, v.clone(), key)),
            None,
            "{key}"
        );
    }
    assert_eq!(path(&get(ScalarFunc::Upper, v.clone(), "a")), None);
    assert_eq!(path(&v), None);
}

#[test]
fn scalar_function_registry_round_trips_and_classifies_volatility() {
    let mut names = HashSet::new();
    for &func in ScalarFunc::ALL {
        assert_eq!(ScalarFunc::from_name(func.name()), Some(func));
        assert!(names.insert(func.name()), "{}", func.name());
        let volatile = matches!(
            func,
            ScalarFunc::Random | ScalarFunc::Uuid | ScalarFunc::UuidV7 | ScalarFunc::SamplePriority
        );
        assert_eq!(func.volatility() == Volatility::Volatile, volatile);
        assert_eq!(
            func.is_deterministic(),
            !volatile && func != ScalarFunc::Unnest
        );
    }
    assert_eq!(ScalarFunc::from_name("upper"), None);
    assert!(
        ScalarFunc::Unnest
            .effects()
            .contains(ExprEffects::SET_RETURNING)
    );
}

#[test]
fn scalar_result_types_depend_on_argument_types() {
    use DataType::*;
    let decimal = || typed("d", Decimal(10, 3));
    let date = || typed("day", Date32);
    let table: Vec<(ScalarFunc, Vec<Expr>, DataType)> = vec![
        (ScalarFunc::Round, vec![decimal()], Decimal(10, 0)),
        (
            ScalarFunc::Round,
            vec![decimal(), lit(2_i64)],
            Decimal(10, 2),
        ),
        (
            ScalarFunc::Round,
            vec![decimal(), lit(9_i64)],
            Decimal(10, 3),
        ),
        (
            ScalarFunc::Round,
            vec![decimal(), lit(-9_i64)],
            Decimal(10, 0),
        ),
        (
            ScalarFunc::Round,
            vec![decimal(), unary(UnaryOp::Neg, lit(2_i64))],
            Decimal(10, 0),
        ),
        (ScalarFunc::Round, vec![decimal(), col("n")], Decimal(10, 3)),
        (ScalarFunc::Round, vec![lit(1.5_f64)], Float64),
        (ScalarFunc::Round, vec![], Null),
        (ScalarFunc::Floor, vec![decimal()], Decimal(10, 0)),
        (ScalarFunc::Ceil, vec![lit(1.5_f64)], Float64),
        (ScalarFunc::Trunc, vec![], Null),
        (ScalarFunc::Abs, vec![], Null),
        (ScalarFunc::ZeroIfNull, vec![], Int64),
        (ScalarFunc::ZeroIfNull, vec![null(Null)], Int64),
        (ScalarFunc::ZeroIfNull, vec![decimal()], Decimal(10, 3)),
        (ScalarFunc::Greatest, vec![null(Null), lit(1_i64)], Int64),
        (ScalarFunc::Least, vec![], Null),
        (
            ScalarFunc::Coalesce,
            vec![null(Null), lit(1_i64), lit(1.5_f64)],
            Float64,
        ),
        (ScalarFunc::DateTrunc, vec![lit("month"), date()], Date32),
        (ScalarFunc::DateTrunc, vec![lit("MONTHS"), date()], Date32),
        (
            ScalarFunc::DateTrunc,
            vec![lit("hour"), date()],
            TimestampMicros,
        ),
        (
            ScalarFunc::DateTrunc,
            vec![col("u"), date()],
            TimestampMicros,
        ),
        (ScalarFunc::DateTrunc, vec![], TimestampMicros),
        (
            ScalarFunc::DateTrunc,
            vec![lit("month"), date(), lit("UTC")],
            TimestampMicros,
        ),
        (
            ScalarFunc::DateAdd,
            vec![lit("day"), lit(1_i64), date()],
            Date32,
        ),
        (
            ScalarFunc::DateAdd,
            vec![lit("minute"), lit(1_i64), date()],
            TimestampMicros,
        ),
        (
            ScalarFunc::TimeBucket,
            vec![lit("week"), lit(1_i64), date()],
            Date32,
        ),
        (
            ScalarFunc::TimeBucket,
            vec![lit("week"), lit(1_i64), date(), typed("o", TimestampMicros)],
            TimestampMicros,
        ),
    ];
    for (func, args, expected) in table {
        assert_eq!(scalar_fn(func, args).get_type(), expected, "{func:?}");
    }
}

#[test]
fn operator_classification_tables() {
    use BinaryOp::*;
    for (op, flipped) in [
        (Eq, Some(Eq)),
        (NotEq, Some(NotEq)),
        (Lt, Some(Gt)),
        (LtEq, Some(GtEq)),
        (Gt, Some(Lt)),
        (GtEq, Some(LtEq)),
        (Add, None),
        (And, None),
        (IsDistinctFrom, None),
    ] {
        assert_eq!(op.flip_comparison(), flipped);
        assert_eq!(op.is_comparison(), flipped.is_some());
    }
    for op in [Add, Sub, Mul, Div, IntDiv, Mod] {
        assert!(op.is_arithmetic() && !op.is_bitwise() && !op.is_logical());
    }
    for op in [BitAnd, BitOr, BitXor, ShiftLeft, ShiftRight] {
        assert!(op.is_bitwise() && !op.is_arithmetic());
    }
    assert!(And.is_logical() && Or.is_logical());
    assert!(IsNotDistinctFrom.is_distinct_comparison());

    assert!(AggFunc::Mode.accepts_order_by() && !AggFunc::Sum.accepts_order_by());
    assert!(AggFunc::JsonObjectAgg.supports_ignore_nulls() && !AggFunc::Count.supports_limit());
    assert!(AggFunc::Corr.uses_pairs() && AggFunc::Corr.uses_moments());
    assert!(AggFunc::KurtosisPop.uses_moments() && AggFunc::KurtosisPop.uses_higher_moments());
    assert!(!AggFunc::Avg.uses_moments() && !AggFunc::Avg.is_extended());
    assert!(AggFunc::Median.is_holistic() && AggFunc::Median.is_extended());
    assert_eq!(AggFunc::ArgMin.partial_width(), 2);
    assert_eq!(AggFunc::Min.partial_width(), 1);

    let x = col_with_id(ColumnId(1), None, "x", DataType::Int64);
    let y = col_with_id(ColumnId(2), None, "y", DataType::Int64);
    let order = [SortExpr::new(x.clone(), true, false)];
    assert!(AggFunc::Mode.valid_ordered_set(std::slice::from_ref(&x), &order));
    assert!(!AggFunc::Mode.valid_ordered_set(&[y], &order));
    assert!(!AggFunc::Mode.valid_ordered_set(std::slice::from_ref(&x), &[]));
    assert!(!AggFunc::PercentileDisc.valid_ordered_set(std::slice::from_ref(&x), &order));
    assert!(AggFunc::PercentileDisc.valid_ordered_set(&[x, lit(0.5_f64)], &order));
    assert!(AggFunc::Count.valid_ordered_set(&[], &[]));
}

#[test]
fn borrowed_conjuncts_match_owned_order_and_keep_non_and_subtrees() {
    let expr = col("a")
        .and(col("b"))
        .and(col("c").or(col("d")).and(col("e")));
    let Expr::BinaryExpr { left, .. } = &expr else {
        unreachable!()
    };
    let Expr::BinaryExpr { left: first, .. } = left.as_ref() else {
        unreachable!()
    };
    let first_ptr = std::ptr::from_ref(first.as_ref());
    let terms = split_conjunction_ref(&expr);
    assert!(std::ptr::eq(terms[0], first_ptr));
    assert_eq!(terms.len(), 4);
    let owned_terms = split_conjunction(expr);
    assert!(
        split_conjunction_ref(&combine_conjunction(owned_terms.clone()).unwrap())
            .into_iter()
            .eq(owned_terms.iter())
    );

    let deep = (0..8192).fold(col("x"), |tree, _| tree.and(lit(true)));
    assert_eq!(split_conjunction_ref(&deep).len(), 8193);
}

#[test]
fn conjunctions_split_in_order_and_recombine() {
    let (a, b, c) = (col("a"), col("b"), col("c"));
    let joined = combine_conjunction(vec![a.clone(), b.clone(), c.clone()]).expect("terms");
    assert_eq!(split_conjunction(joined), vec![a.clone(), b.clone(), c]);
    assert_eq!(combine_conjunction(vec![]), None);
    let or = a.or(b);
    let expected = vec![or.clone()];
    assert_eq!(split_conjunction(or), expected);
}

#[test]
fn casts_are_total_only_when_every_source_value_converts() {
    use DataType::*;
    let table = [
        (Int32, Int64, true),
        (Int64, Int32, false),
        (UInt32, Int64, true),
        (Int32, UInt64, false),
        (Float32, Float64, true),
        (Float64, Float32, false),
        (Int64, Float64, true),
        (Int64, Float32, false),
        (Decimal(10, 2), Float64, true),
        (Decimal(10, 2), Decimal(12, 2), true),
        (Decimal(10, 2), Decimal(10, 3), false),
        (Int64, Utf8, true),
        (Date32, Utf8, true),
        (TimestampMicros, Utf8, true),
        (Utf8, Utf8, true),
        (Utf8, Int64, false),
        (Utf8, Float64, false),
        (Date32, Int32, true),
        (Date32, Int64, true),
        (Int32, Date32, true),
        (Int64, Date32, false),
        (Int64, TimestampMicros, true),
        (Date32, TimestampMicros, false),
        (TimestampMicros, Date32, true),
        (TimestampMicros, Int64, true),
        (TimestampMicros, Int32, false),
        (Boolean, Float32, true),
        (Boolean, Int8, true),
        (Null, Int64, false),
    ];
    for (from, to, total) in table {
        let expr = cast(typed("x", from.clone()), to.clone());
        assert_eq!(expr.is_infallible(), total, "{from} -> {to}");
        assert!(try_cast(typed("x", from), to).is_infallible());
    }
    // Only a schema can confirm that a Null type is real rather than unresolved.
    let schema = Schema::new(vec![Field::new("x", Null, true)]);
    let expr = cast(typed("x", Null), Int64);
    assert!(expr.is_infallible_with(Some(&schema), true, &|_| false, None));
    assert!(cast(null(Null), Int64).is_infallible());
    assert!(cast(lit(1_i64), Int32).is_infallible());
    assert!(!cast(lit(1_i64 << 40), Int32).is_infallible());
}

#[test]
fn arithmetic_totality_depends_on_types_and_literal_divisors() {
    use DataType::*;
    let i = || typed("i", Int64);
    let j = || typed("j", Int32);
    let f = || typed("f", Float64);
    let d = |p| typed("d", Decimal(p, 2));
    let b = || typed("b", Boolean);
    let s = || typed("s", Utf8);
    let op = |l, op, r| binary(l, op, r);
    use BinaryOp::*;
    let table = vec![
        (op(i(), Add, i()), false),
        (op(f(), Add, f()), true),
        (op(f(), Mul, i()), true),
        (op(d(10), Add, d(10)), true),
        (op(d(38), Add, d(38)), false),
        (op(i(), Div, lit(2_i64)), true),
        (op(i(), Div, lit(0_i64)), false),
        (op(i(), Div, lit(f64::NAN)), false),
        (op(i(), Div, lit(f64::INFINITY)), false),
        (op(i(), Div, i()), false),
        (op(i(), Mod, lit(2_i64)), true),
        (op(i(), Mod, lit(0_i64)), false),
        (op(i(), Mod, lit(-1_i64)), false),
        (op(i(), IntDiv, i()), false),
        (op(i(), IntDiv, lit(3_i64)), true),
        (op(d(10), IntDiv, lit(2_i64)), true),
        (op(d(10), IntDiv, lit(0_i64)), false),
        (op(d(10), IntDiv, i()), false),
        (op(f(), Mod, lit(2.0_f64)), false),
        (op(i(), BitAnd, i()), true),
        (op(i(), BitXor, j()), false),
        (op(i(), ShiftLeft, lit(1_i64)), false),
        (op(i(), Eq, f()), true),
        (op(s(), Eq, i()), false),
        (op(s(), Eq, null(Null)), true),
        (op(null(Null), Lt, s()), true),
        (op(s(), IsDistinctFrom, s()), true),
        (op(b(), And, b()), true),
        (op(b(), Or, null(Null)), true),
        (op(b(), And, i()), false),
        (op(op(i(), Div, i()), Eq, i()), false),
        (unary(UnaryOp::Neg, i()), false),
        (unary(UnaryOp::Not, b()), true),
        (unary(UnaryOp::BitNot, i()), true),
        (between(i(), lit(1_i64), f()), true),
        (between(s(), lit("a"), lit("z")), true),
        (between(s(), lit(1_i64), lit("z")), false),
        (
            in_list(i(), vec![lit(1_i64), null(Null), lit(1.0_f64)]),
            true,
        ),
        (in_list(i(), vec![lit("1")]), false),
        (case(None, vec![(b(), lit(1_i64))], Some(lit(2_i64))), true),
        (case(None, vec![(i(), lit(1_i64))], None), false),
        (case(Some(i()), vec![(lit(1_i64), lit(1_i64))], None), true),
        (case(Some(i()), vec![(s(), lit(1_i64))], None), false),
        (case(None, vec![(b(), lit(1_i64))], Some(s())), false),
    ];
    for (expr, total) in table {
        assert_eq!(expr.is_infallible(), total, "{expr}");
    }
}

#[test]
fn scalar_call_totality_checks_literal_arguments() {
    use DataType::*;
    let s = || typed("s", Utf8);
    let v = || typed("v", Variant);
    let day = || typed("day", Date32);
    let f = |func, args| scalar_fn(func, args);
    use ScalarFunc::*;
    let table = vec![
        (f(Length, vec![lit("ab")]), true),
        (
            f(OctetLength, vec![lit(ScalarValue::Binary(vec![1]))]),
            true,
        ),
        (f(Length, vec![null(Utf8)]), true),
        (f(Length, vec![lit(1_i64)]), false),
        (f(Length, vec![s()]), false),
        (f(Like, vec![s(), lit("a%")]), true),
        (f(Like, vec![s(), lit("a\\\\"), lit("\\")]), true),
        (f(Like, vec![s(), lit("a\\"), lit("\\")]), false),
        (f(Like, vec![s(), lit("a"), lit("ab")]), false),
        (f(Like, vec![s(), lit("a"), lit("")]), true),
        (f(Like, vec![s(), s(), lit("\\")]), false),
        (f(Like, vec![s()]), false),
        (f(Like, vec![lit(1_i64), lit("a")]), false),
        (f(ArrayElement, vec![v(), lit(1_i64)]), true),
        (f(ArraySlice, vec![s(), lit(1_i64)]), false),
        (f(VariantGetField, vec![v(), lit("a")]), true),
        (f(VariantGet, vec![v(), lit("a.b")]), true),
        (f(VariantGet, vec![v(), lit("a[")]), false),
        (f(VariantGet, vec![v(), typed("k", Int64)]), true),
        (f(VariantGet, vec![v(), s()]), false),
        (f(VariantGet, vec![s(), lit("a")]), false),
        (f(VariantGet, vec![v()]), false),
        (f(JsonExtractScalar, vec![v(), lit("$.a")]), true),
        (f(JsonExtractScalar, vec![v(), lit("a")]), false),
        (f(JsonExtractScalar, vec![s(), lit("$.a")]), false),
        (f(DatePart, vec![lit("year"), day()]), true),
        (f(DatePart, vec![lit(" ISODOW "), day()]), true),
        (f(DatePart, vec![lit("fortnight"), day()]), false),
        (f(DatePart, vec![lit("year"), s()]), false),
        (f(DateTrunc, vec![lit("day"), day()]), true),
        (f(DateTrunc, vec![lit("month"), day()]), false),
        (
            f(
                DateTrunc,
                vec![lit("month"), cast(typed("t", TimestampMicros), Date32)],
            ),
            true,
        ),
        (f(DateTrunc, vec![lit("bogus"), day()]), false),
        (f(ExtractEpoch, vec![day()]), true),
        (f(TypeOf, vec![typed("i", Int32)]), true),
        (f(Upper, vec![s()]), false),
    ];
    for (expr, total) in table {
        assert_eq!(expr.is_infallible(), total, "{expr}");
    }
    let coalesce = f(Coalesce, vec![typed("a", Int32), lit(1_i64)]);
    assert!(coalesce.is_infallible());
    assert!(!coalesce.is_infallible_with(None, true, &|_| false, None));
    let fallible_coalesce = Expr::ScalarFunction {
        func: Coalesce,
        args: vec![s(), lit(1_i64)],
        data_type: Int64,
    };
    assert!(!fallible_coalesce.is_infallible());
}

#[test]
fn aggregate_totality_bounds_accumulation() {
    use DataType::*;
    let typed_sum = |t| sum(typed("x", t));
    for (expr, total) in [
        (typed_sum(Int64), false),
        (typed_sum(Float32), true),
        (typed_sum(Decimal(18, 2)), true),
        (typed_sum(Decimal(19, 2)), false),
        (avg(typed("x", Int64)), true),
        (avg(typed("x", Decimal(10, 2))), false),
        (min(typed("x", Utf8)), true),
        (max(typed("x", Utf8)), true),
        (count_star(), true),
        (count(typed("x", Int64).add(typed("x", Int64))), false),
    ] {
        assert_eq!(expr.is_infallible(), total, "{expr}");
    }
    assert!(!AggFunc::Median.accumulation_is_infallible(&Float64, Some(Float64)));
}

#[test]
fn effects_and_volatility_form_a_lattice() {
    use Volatility::*;
    assert_eq!(Immutable.join(Stable), Stable);
    assert_eq!(Volatile.join(Stable), Volatile);
    assert_eq!(
        Fallibility::Infallible.join(Fallibility::Fallible),
        Fallibility::Fallible
    );
    assert_eq!(
        Fallibility::Fallible.join(Fallibility::Infallible),
        Fallibility::Fallible
    );
    let mut effects = ExprEffects::EMPTY;
    assert!(effects.is_empty());
    effects |= ExprEffects::COLUMN | ExprEffects::TRY;
    assert!(effects.intersects(ExprEffects::TRY));
    assert!(!effects.contains(ExprEffects::TRY | ExprEffects::SUBQUERY));
    assert_eq!(effects.without(ExprEffects::TRY), ExprEffects::COLUMN);

    let column = typed("x", DataType::Int64);
    let random = scalar_fn(ScalarFunc::Random, vec![]);
    let subquery = Expr::ScalarSubquery(Box::new(one_column_subquery(DataType::Int64)));
    let exists = Expr::Exists {
        subquery: Box::new(one_column_subquery(DataType::Int64)),
        negated: true,
    };
    let in_subquery = Expr::InSubquery {
        comparison: BinaryOp::Eq,
        expr: Box::new(column.clone()),
        subquery: Box::new(one_column_subquery(DataType::Int64)),
        negated: false,
    };
    let outer = Expr::OuterColumn {
        id: ColumnId::UNBOUND,
        qualifier: None,
        name: "o".into(),
        data_type: DataType::Int64,
        nullable: false,
        depth: 1,
    };
    for expr in [&subquery, &exists, &in_subquery] {
        let props = expr.intrinsic_properties();
        assert!(props.effects.contains(ExprEffects::SUBQUERY));
        assert!(!props.can_cse() && !props.can_speculate() && !props.is_deterministic_scalar());
        assert!(!Expr::Try(Box::new(expr.clone())).is_infallible());
    }
    assert!(!random.is_deterministic() && !random.intrinsic_properties().can_cache_result());
    assert!(lit(1_i64).intrinsic_properties().can_constant_fold());
    assert!(!column.intrinsic_properties().can_constant_fold());
    assert!(!random.intrinsic_properties().can_constant_fold());

    let total =
        |e: &Expr, outer_in_scope| e.is_infallible_with(None, outer_in_scope, &|_| true, None);
    assert!(total(&outer, true));
    assert!(!total(&outer, false));
    assert!(total(&Expr::Try(Box::new(outer.clone())), true));
    assert!(!total(&Expr::Try(Box::new(outer)), false));
    let guarded = Expr::Try(Box::new(cast(typed("s", DataType::Utf8), DataType::Int64)));
    assert!(guarded.is_infallible());
    let props = guarded.properties_with(None, true, &|_| true, None);
    assert!(props.effects.contains(ExprEffects::TRY));
    assert!(props.can_reorder());
}
