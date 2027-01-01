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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::col;
use goose_ir::lit;
use goose_optimizer::test_utils::bindings::slot;
use goose_optimizer::test_utils::outer::*;
#[test]
fn null_extension_survives_empty_not_in_and_disjunction() {
    let side_schema = Schema::new(vec![
        Field::new("nullable_side", DataType::Int64, true).with_id(goose_ir::next_column_id()),
    ]);
    let side = |e: &Expr| slot(e, &side_schema).is_some();
    let value = Box::new(goose_ir::col_ref(side_schema.field(0)));
    let other = goose_ir::col_with_id(
        goose_ir::next_column_id(),
        None,
        "other_side",
        DataType::Int64,
    );
    let membership = |list, negated| Expr::InList {
        expr: value.clone(),
        list,
        negated,
    };
    assert!(!rejects(&membership(vec![], true), &side));
    assert!(rejects(&membership(vec![], false), &side));
    assert!(rejects(&membership(vec![lit(1i64)], true), &side));
    assert!(!rejects(
        &Expr::BinaryExpr {
            left: Box::new(Expr::IsNotNull(value)),
            op: BinaryOp::Or,
            right: Box::new(Expr::IsNull(Box::new(other))),
            data_type: DataType::Boolean,
        },
        &side
    ));
}

fn test_scan(name: &str, cols: &[&str]) -> LogicalPlan {
    let fields = cols
        .iter()
        .map(|c| Field::new(*c, DataType::Int64, false).with_id(goose_ir::next_column_id()))
        .collect();
    LogicalPlan::TableScan(goose_ir::TableScanSpec::new(name, Schema::new(fields)))
}

fn test_join(
    left: LogicalPlan,
    right: LogicalPlan,
    join_type: JoinType,
    on: Vec<(Expr, Expr)>,
    filter: Option<Expr>,
) -> LogicalPlan {
    let mut r_schema = right.schema();
    if matches!(join_type, JoinType::Left | JoinType::Full) {
        for f in &mut r_schema.fields {
            f.nullable = true;
        }
    }
    let schema = left.schema().merge(&r_schema);
    goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(join_type),
        condition: goose_ir::join_condition(on, filter),
        schema,
    })
}

#[test]
fn inner_below_left_pushes_through_project_and_symmetric_side() {
    let a = test_scan("a", &["a_k", "a_d", "a_i"]);
    let b = test_scan("b", &["b_k", "b_v"]);
    let d = test_scan("d", &["d_k"]);
    let item = test_scan("item", &["i_k"]);

    // First push wraps Left in a column-reordering Project.
    let ab = test_join(a, b, JoinType::Left, vec![(col("a_k"), col("b_k"))], None);
    let ab_with_d = test_join(ab, d, JoinType::Inner, vec![(col("a_d"), col("d_k"))], None);
    let first = rewrite(ab_with_d);
    assert!(first.transformed);
    assert!(matches!(first.data, LogicalPlan::Project { .. }));

    // Second inner join (`item`) sits above `Project(Left(Inner(a, d), b))` on the right.
    let with_item_right = test_join(
        first.data.clone(),
        item.clone(),
        JoinType::Inner,
        vec![(col("a_i"), col("i_k"))],
        None,
    );
    let second = rewrite(with_item_right.clone());
    assert!(second.transformed);
    assert_eq!(second.data.schema(), with_item_right.schema());
    let LogicalPlan::Project { input, .. } = &second.data else {
        panic!("expected top Project after pushing item below Left");
    };
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        left,
        ..
    } = input.as_ref()
    else {
        panic!("expected Left join under top Project");
    };
    assert!(
        matches!(
            left.as_ref(),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                left: il,
                right: ir,
                condition,
                ..
            } if {
                let (on, _) = goose_optimizer::test_utils::bindings::split_join_condition_infallible(
                    condition.as_ref(),
                    &il.schema_ref(),
                    &ir.schema_ref(),
                );
                on.len() == 1 && on[0].0.to_string() == "a_i" && on[0].1.to_string() == "i_k"
            }
        ),
        "expected item inner join pushed below Left, got: {left:?}"
    );

    // Symmetric orientation: `Inner(item, Project(Left(Inner(a, d), b)))`.
    let with_item_left = test_join(
        item,
        first.data,
        JoinType::Inner,
        vec![(col("i_k"), col("a_i"))],
        None,
    );
    let sym = rewrite(with_item_left.clone());
    assert!(sym.transformed);
    assert_eq!(sym.data.schema(), with_item_left.schema());
    let LogicalPlan::Project { input, .. } = &sym.data else {
        panic!("expected top Project after symmetric push");
    };
    assert!(matches!(
        input.as_ref(),
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            ..
        }
    ));
}

#[test]
fn inner_below_left_rejects_nullable_side_coalesce_and_is_null() {
    let a = test_scan("a", &["a_k", "a_i"]);
    let b = test_scan("b", &["b_k", "b_v"]);
    let d = test_scan("d", &["d_k"]);
    let c = test_scan("c", &["c_k", "c_v"]);

    let ab = test_join(a, b, JoinType::Left, vec![(col("a_k"), col("b_k"))], None);
    let projected_left = rewrite(test_join(
        ab,
        d,
        JoinType::Inner,
        vec![(col("a_k"), col("d_k"))],
        None,
    ))
    .data;
    assert!(matches!(projected_left, LogicalPlan::Project { .. }));

    // 1. Inner ON touches nullable-side column via COALESCE(b_v, 0) = c_v.
    let coalesce_on = test_join(
        projected_left.clone(),
        c.clone(),
        JoinType::Inner,
        vec![(
            Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::Coalesce,
                args: vec![col("b_v"), lit(0i64)],
                data_type: DataType::Int64,
            },
            col("c_v"),
        )],
        None,
    );
    assert!(inner_below_left(&coalesce_on).is_none());

    // 2. Inner ON touches preserved side, but residual filter checks `b_v IS NULL`.
    let is_null_filter = test_join(
        projected_left.clone(),
        c.clone(),
        JoinType::Inner,
        vec![(col("a_i"), col("c_k"))],
        Some(Expr::IsNull(Box::new(col("b_v")))),
    );
    assert!(inner_below_left(&is_null_filter).is_none());

    // 3. Symmetric side with nullable-side key must also be rejected.
    let sym_nullable = test_join(
        c,
        projected_left,
        JoinType::Inner,
        vec![(col("c_v"), col("b_v"))],
        None,
    );
    assert!(inner_below_left(&sym_nullable).is_none());
}

#[test]
fn inner_below_left_handles_nested_left_joins_with_projects() {
    let x = test_scan("x", &["x_k", "x_y", "x_c"]);
    let y = test_scan("y", &["y_k", "y_v"]);
    let b = test_scan("b", &["b_k"]);
    let c = test_scan("c", &["c_k"]);

    // Inner Left wrapped in a subset/reorder Project.
    let xy = test_join(x, y, JoinType::Left, vec![(col("x_y"), col("y_k"))], None);
    let xy_schema = xy.schema();
    let proj_xy = LogicalPlan::Project {
        input: Box::new(xy),
        exprs: vec![
            goose_ir::col_ref(&xy_schema.fields[0]),
            goose_ir::col_ref(&xy_schema.fields[2]),
            goose_ir::col_ref(&xy_schema.fields[4]),
        ],
        schema: Schema::new(vec![
            xy_schema.fields[0].clone(),
            xy_schema.fields[2].clone(),
            xy_schema.fields[4].clone(),
        ]),
    };
    // Outer Left wrapped in a reorder Project.
    let xyb = test_join(
        proj_xy,
        b,
        JoinType::Left,
        vec![(col("x_k"), col("b_k"))],
        None,
    );
    let xyb_schema = xyb.schema();
    let proj_xyb = LogicalPlan::Project {
        input: Box::new(xyb),
        exprs: xyb_schema.fields.iter().map(goose_ir::col_ref).collect(),
        schema: xyb_schema,
    };

    // Case A: `c` references `x_c` (preserved through both Left joins) -> pushes past outer
    // Left, then past inner Left too.
    let plan_x = test_join(
        proj_xyb.clone(),
        c.clone(),
        JoinType::Inner,
        vec![(col("x_c"), col("c_k"))],
        None,
    );
    let step1 = rewrite(plan_x);
    assert!(step1.transformed);
    let LogicalPlan::Project { input: outer_l, .. } = &step1.data else {
        panic!("expected outer Project");
    };
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        left: inner_join,
        ..
    } = outer_l.as_ref()
    else {
        panic!("expected outer Left");
    };
    let step2 = rewrite((**inner_join).clone());
    assert!(
        step2.transformed,
        "c referencing x_c should push past the nested inner Left too"
    );

    // Case B: `c` references `y_v` (preserved by outer Left, nullable in inner Left) ->
    // pushes past outer Left, MUST NOT push past inner Left.
    let plan_y = test_join(
        proj_xyb,
        c,
        JoinType::Inner,
        vec![(col("y_v"), col("c_k"))],
        None,
    );
    let step1_y = rewrite(plan_y);
    assert!(step1_y.transformed);
    let LogicalPlan::Project { input: outer_l, .. } = &step1_y.data else {
        panic!("expected outer Project");
    };
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        left: inner_join_y,
        ..
    } = outer_l.as_ref()
    else {
        panic!("expected outer Left");
    };
    assert!(
        inner_below_left(inner_join_y).is_none(),
        "c referencing y_v must not push past the inner Left where y is nullable"
    );
}

#[test]
fn searched_case_rejects_null_extension_only_when_every_arm_is_null_under_side() {
    let right_schema = Schema::new(vec![
        Field::new("r_val", DataType::Float64, true),
        Field::new("r_flag", DataType::Boolean, true),
    ])
    .with_global_ids();
    let r_val = goose_ir::col_ref(right_schema.field(0));
    let r_flag = goose_ir::col_ref(right_schema.field(1));
    let l_val = goose_ir::col_with_id(goose_ir::next_column_id(), None, "l_val", DataType::Float64);
    let l_fallback = goose_ir::col_with_id(
        goose_ir::next_column_id(),
        None,
        "l_fallback",
        DataType::Float64,
    );
    let right = |e: &Expr| slot(e, &right_schema).is_some();
    let null_f64 = Expr::Literal(goose_ir::ScalarValue::Null(DataType::Float64));

    // Correlated scalar-subquery pattern (e.g. TPC-DS Q01/Q06/Q30/Q32/Q81/Q92, TPC-H Q20):
    // l_val > CASE WHEN true THEN CASE WHEN (r_flag IS NULL) THEN NULL ELSE r_val END ELSE NULL
    // END
    let inner_case = Expr::Case {
        operand: None,
        when_then: vec![(Expr::IsNull(Box::new(r_flag.clone())), null_f64.clone())],
        else_expr: Some(Box::new(r_val.clone())),
        data_type: DataType::Float64,
    };
    let outer_case = Expr::Case {
        operand: None,
        when_then: vec![(lit(true), inner_case)],
        else_expr: Some(Box::new(null_f64.clone())),
        data_type: DataType::Float64,
    };
    let cmp = Expr::BinaryExpr {
        left: Box::new(l_val.clone()),
        op: BinaryOp::Gt,
        right: Box::new(outer_case),
        data_type: DataType::Boolean,
    };
    assert!(rejects(&cmp, &right));

    // COUNT(*) decorrelation pattern (THEN 0 ELSE r_val) is NOT null-rejecting.
    let count_case = Expr::Case {
        operand: None,
        when_then: vec![(Expr::IsNull(Box::new(r_flag)), lit(0.0_f64))],
        else_expr: Some(Box::new(r_val.clone())),
        data_type: DataType::Float64,
    };
    let count_cmp = Expr::BinaryExpr {
        left: Box::new(l_val),
        op: BinaryOp::Gt,
        right: Box::new(count_case),
        data_type: DataType::Boolean,
    };
    assert!(!rejects(&count_cmp, &right));

    // CASE with only literal NULL arms (no reference to `right`) is not strict in `right`.
    let const_null_case = Expr::Case {
        operand: None,
        when_then: vec![(lit(true), null_f64.clone())],
        else_expr: Some(Box::new(null_f64)),
        data_type: DataType::Float64,
    };
    assert!(!strict(&const_null_case, &right));

    // CASE whose ELSE returns a non-strict left column must not reject right null-extension.
    let left_fallback_case = Expr::Case {
        operand: None,
        when_then: vec![(lit(true), r_val)],
        else_expr: Some(Box::new(l_fallback)),
        data_type: DataType::Float64,
    };
    assert!(!strict(&left_fallback_case, &right));
}

#[test]
fn three_valued_rejection_distinguishes_false_from_unknown() {
    let x = goose_ir::col_with_id(goose_ir::next_column_id(), None, "x", DataType::Int64);
    let y = goose_ir::col_with_id(goose_ir::next_column_id(), None, "y", DataType::Int64);
    let side = |e: &Expr| *e == x;
    let not = |e| goose_ir::unary(UnaryOp::Not, e);
    let cmp = x.clone().eq(lit(1i64));
    let is_null = Expr::IsNull(Box::new(x.clone()));
    let present = Expr::IsNotNull(Box::new(x.clone()));
    let other = y.clone().eq(lit(1i64));
    for e in [
        present.clone(),
        not(is_null.clone()),
        not(cmp.clone()),
        cmp.clone().and(other.clone()),
        cmp.clone().or(present.clone()),
        goose_ir::try_cast(x.clone(), DataType::Int32).eq(lit(1i32)),
    ] {
        assert!(rejects(&e, &side), "{e}");
    }
    for e in [
        is_null,
        not(present),
        cmp.clone().or(other),
        goose_ir::binary(x.clone(), BinaryOp::IsDistinctFrom, lit(1i64)),
        goose_ir::binary(
            x.clone(),
            BinaryOp::IsNotDistinctFrom,
            lit(ScalarValue::Null(DataType::Int64)),
        ),
    ] {
        assert!(!rejects(&e, &side), "{e}");
    }
    let between = |expr, low| Expr::Between {
        expr: Box::new(expr),
        low: Box::new(low),
        high: Box::new(lit(3i64)),
        negated: false,
    };
    assert!(strict(&between(x.clone(), lit(1i64)), &side));
    assert!(!rejects(&not(between(lit(5i64), x.clone())), &side));
    for negated in [true, false] {
        assert!(!strict(
            &Expr::InList {
                expr: Box::new(x.clone()),
                list: vec![],
                negated
            },
            &side
        ));
    }
    let case = |fallback| Expr::Case {
        operand: None,
        when_then: vec![(cmp.clone(), lit(true)), (y.clone(), lit(false))],
        else_expr: fallback,
        data_type: DataType::Boolean,
    };
    assert!(rejects(&case(None), &side));
    assert!(rejects(&case(Some(Box::new(lit(false)))), &side));
    assert!(!rejects(&case(Some(Box::new(lit(true)))), &side));
}

#[test]
fn only_strict_string_calls_and_null_fallbacks_propagate_null() {
    let x = goose_ir::col_with_id(goose_ir::next_column_id(), None, "x", DataType::Utf8);
    let side = |e: &Expr| *e == x;
    let call = |func, fallback| Expr::ScalarFunction {
        func,
        args: vec![x.clone(), fallback],
        data_type: DataType::Utf8,
    };
    let text = lit(ScalarValue::Utf8("fallback".into()));
    assert!(strict(&call(ScalarFunc::ConcatStrict, text.clone()), &side));
    assert!(!strict(&call(ScalarFunc::Concat, text.clone()), &side));
    assert!(!strict(&call(ScalarFunc::Coalesce, text), &side));
    assert!(strict(
        &call(ScalarFunc::Coalesce, lit(ScalarValue::Null(DataType::Utf8))),
        &side
    ));
    assert!(strict(&call(ScalarFunc::Coalesce, x.clone()), &side));
    assert!(!strict(
        &Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args: vec![lit(ScalarValue::Null(DataType::Utf8))],
            data_type: DataType::Utf8,
        },
        &side
    ));

    // GREATEST / LEAST ignore individual NULLs and are strict only when every argument is
    // strict in `side` or literal NULL.
    let n = goose_ir::col_with_id(goose_ir::next_column_id(), None, "n", DataType::Int64);
    let n_side = |e: &Expr| *e == n;
    for func in [ScalarFunc::Greatest, ScalarFunc::Least] {
        assert!(!strict(
            &Expr::ScalarFunction {
                func,
                args: vec![n.clone(), lit(1_i64)],
                data_type: DataType::Int64,
            },
            &n_side
        ));
        assert!(strict(
            &Expr::ScalarFunction {
                func,
                args: vec![n.clone(), lit(ScalarValue::Null(DataType::Int64))],
                data_type: DataType::Int64,
            },
            &n_side
        ));
    }

    // Newly covered strict functions propagate NULL, while NonStrict functions do not.
    assert!(strict(
        &Expr::ScalarFunction {
            func: ScalarFunc::Div0,
            args: vec![lit(1.0_f64), n.clone()],
            data_type: DataType::Float64,
        },
        &n_side
    ));
    assert!(strict(
        &Expr::ScalarFunction {
            func: ScalarFunc::OctetLength,
            args: vec![x.clone()],
            data_type: DataType::Int32,
        },
        &side
    ));
    for non_strict in [
        ScalarFunc::ZeroIfNull,
        ScalarFunc::TypeOf,
        ScalarFunc::Xxhash64,
        ScalarFunc::MakeArray,
    ] {
        assert!(
            !strict(
                &Expr::ScalarFunction {
                    func: non_strict,
                    args: vec![n.clone()],
                    data_type: DataType::Int64,
                },
                &n_side
            ),
            "{non_strict:?} must not be strict"
        );
    }
    assert!(!strict(
        &Expr::ScalarFunction {
            func: ScalarFunc::NullIf,
            args: vec![lit(1_i64), n.clone()],
            data_type: DataType::Int64,
        },
        &n_side
    ));
    assert!(!strict(
        &call(ScalarFunc::ConcatWs, lit(ScalarValue::Utf8(",".into()))),
        &side
    ));
}

#[test]
fn shared_display_names_bind_by_id_through_alias_and_residual() {
    let scan = |name: &str, id| {
        LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
            name,
            Schema::new(vec![
                Field::new("id", DataType::Int64, false).with_id(goose_ir::ColumnId(id)),
            ]),
        ))
    };
    let a = scan("a", 1);
    let b = scan("b", 2);
    let c = scan("c", 3);
    let key = |p: &LogicalPlan| goose_ir::col_ref(p.schema().field(0));
    let (ak, bk, ck) = (key(&a), key(&b), key(&c));
    let ab = test_join(a, b, JoinType::Left, vec![(ak.clone(), bk.clone())], None);
    let filtered = |e| {
        rewrite(LogicalPlan::Filter {
            input: Box::new(ab.clone()),
            predicate: Expr::IsNotNull(Box::new(e)),
        })
    };
    assert!(!filtered(col("id")).transformed);
    assert!(!filtered(ak.clone()).transformed);
    assert!(filtered(bk.clone()).transformed);
    let renamed = Schema::new(vec![
        Field::new("payload", DataType::Int64, true).with_qualifier("q"),
        Field::new("key", DataType::Int64, false).with_qualifier("q"),
    ]);
    let projected = LogicalPlan::Project {
        input: Box::new(ab),
        exprs: vec![bk.clone(), ak.clone()],
        schema: renamed,
    };
    let inner = |filter| {
        test_join(
            projected.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(goose_ir::qualified_col("q", "key"), ck.clone())],
            filter,
        )
    };
    let moved = rewrite(inner(None)).data;
    let LogicalPlan::Project { exprs, .. } = &moved else {
        panic!()
    };
    assert_eq!(*exprs, vec![bk, ak, ck.clone()]);
    let result = rewrite(inner(Some(
        goose_ir::qualified_col("q", "payload").eq(ck.clone()),
    )));
    assert!(result.transformed);
    let LogicalPlan::Join { left, .. } = &result.data else {
        panic!()
    };
    assert!(matches!(
        projected_join(left),
        Some((
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                ..
            },
            _
        ))
    ));
}
