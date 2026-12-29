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

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LiteralIdentity;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::UnaryOp;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::unary;
use goose_optimizer::Optimizer;
use goose_optimizer::test_utils::subquery::*;

#[test]
fn scalar_key_visits_inherited_wide_schemas_once() {
    const N: usize = 4096;
    let schema = Schema::new(
        (0..N)
            .map(|i| Field::new(format!("k{i}"), DataType::Int64, false))
            .collect(),
    );
    let output = schema.project(&[0]).unwrap();
    let mut plan = LogicalPlan::Values {
        schema,
        rows: vec![],
    };
    for _ in 0..N {
        plan = LogicalPlan::Limit {
            input: Box::new(plan),
            skip: 0,
            fetch: Some(1),
        };
    }
    let scalar = Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
        input: Box::new(plan),
        exprs: vec![col_ref(output.field(0))],
        schema: output,
    }));
    TEST_IDENTITY_PLANS.set(0);
    TEST_IDENTITY_SCHEMAS.set(0);
    TEST_IDENTITY_FIELDS.set(0);
    let (_, identity) = subquery_key(&scalar);
    assert_eq!(TEST_IDENTITY_PLANS.get(), N + 2);
    assert_eq!(TEST_IDENTITY_SCHEMAS.get(), 2);
    assert_eq!(TEST_IDENTITY_FIELDS.get(), N + 1);
    assert_eq!(identity.schema_field_count(), N + 1);
}

#[test]
fn scalar_key_records_each_schema_and_literal_once() {
    let key = |f: f32, decimal| {
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Values {
                schema: Schema::new(vec![Field::new("d", DataType::Decimal(5, 1), false)]),
                rows: vec![vec![decimal]],
            }),
            exprs: vec![lit(f)],
            schema: Schema::new(vec![Field::new("f", DataType::Float32, false)]),
        };
        subquery_key(&Expr::ScalarSubquery(Box::new(plan)))
    };
    let original = key(-0.0, ScalarValue::Decimal128(10, 5, 1));
    assert_eq!(original.1.schema_count(), 2);
    assert_eq!(original.1.literal_count(), 2);
    assert!(original == key(-0.0, ScalarValue::Decimal128(10, 5, 1)));
    assert!(original != key(0.0, ScalarValue::Decimal128(10, 5, 1)));
    assert!(original != key(-0.0, ScalarValue::Decimal128(1, 5, 0)));
}

fn sales_scan() -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        "sales",
        Schema::new(vec![
            Field::new("qty", DataType::Int64, true).with_id(next_column_id()),
            Field::new("amt", DataType::Decimal(7, 2), true).with_id(next_column_id()),
            Field::new("net", DataType::Decimal(7, 2), true).with_id(next_column_id()),
        ]),
    ))
}

fn outer_scan() -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        "outer_tbl",
        Schema::new(vec![
            Field::new("flag", DataType::Int64, false).with_id(next_column_id()),
        ]),
    ))
}

fn scalar_agg_subquery(
    scan: LogicalPlan,
    filter: Option<Expr>,
    func: AggFunc,
    arg: Option<Expr>,
    out_ty: DataType,
) -> Expr {
    let input = match filter {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(scan),
            predicate,
        },
        None => scan,
    };
    let aggr = Expr::Aggregate {
        func,
        args: arg.into_iter().collect(),
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: out_ty.clone(),
        ignore_nulls: false,
        limit: None,
    };
    let agg_field = Field::new("agg_out", out_ty, func != AggFunc::Count).with_id(next_column_id());
    let agg_plan = LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![aggr],
        default_groups: vec![],
        schema: Schema::new(vec![agg_field.clone()]),
    };
    let proj_field = agg_field.clone();
    Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
        input: Box::new(agg_plan),
        exprs: vec![col_ref(&agg_field)],
        schema: Schema::new(vec![proj_field]),
    }))
}

fn count_table_scans(plan: &LogicalPlan, name: &str) -> usize {
    let mut n = usize::from(matches!(
        plan,
        LogicalPlan::TableScan(s) if s.table_name == name
    ));
    for child in plan.children() {
        n += count_table_scans(child, name);
    }
    n
}

fn has_left_semi(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Join {
            kind: JoinKind::Regular(JoinType::LeftSemi),
            ..
        }
    ) || plan.children().into_iter().any(has_left_semi)
}

#[test]
fn case_shared_infallible_scalar_aggregates_fuse_into_one_scan() {
    let s1 = sales_scan();
    let q1 = col_ref(s1.schema().field(0));
    let cnt = scalar_agg_subquery(
        s1,
        Some(binary(q1, BinaryOp::LtEq, lit(20i64))),
        AggFunc::Count,
        None,
        DataType::Int64,
    );

    let s2 = sales_scan();
    let q2 = col_ref(s2.schema().field(0));
    let amt = col_ref(s2.schema().field(1));
    let avg_amt = scalar_agg_subquery(
        s2,
        Some(binary(q2, BinaryOp::LtEq, lit(20i64))),
        AggFunc::Avg,
        Some(amt),
        DataType::Float64,
    );

    let s3 = sales_scan();
    let q3 = col_ref(s3.schema().field(0));
    let net = col_ref(s3.schema().field(2));
    let avg_net = scalar_agg_subquery(
        s3,
        Some(binary(q3, BinaryOp::LtEq, lit(20i64))),
        AggFunc::Avg,
        Some(net),
        DataType::Float64,
    );

    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![(cnt.gt(lit(10i64)), avg_amt)],
        else_expr: Some(Box::new(avg_net)),
        data_type: DataType::Float64,
    };
    let root = LogicalPlan::Project {
        input: Box::new(outer_scan()),
        exprs: vec![case_expr],
        schema: Schema::new(vec![
            Field::new("bucket", DataType::Float64, true).with_id(next_column_id()),
        ]),
    };

    let optimized = Optimizer::new().optimize(root).unwrap();
    assert_eq!(
        count_table_scans(&optimized, "sales"),
        1,
        "shared infallible CASE scalar aggs should fuse into one scan:\n{}",
        optimized.display_tree()
    );
    assert!(
        !has_left_semi(&optimized),
        "shared infallible CASE scalar aggs should not retain LeftSemi guards:\n{}",
        optimized.display_tree()
    );
}

#[test]
fn coalesce_shared_infallible_scalar_aggregates_fuse_into_one_scan() {
    let s1 = sales_scan();
    let q1 = col_ref(s1.schema().field(0));
    let amt = col_ref(s1.schema().field(1));
    let a1 = scalar_agg_subquery(
        s1,
        Some(binary(q1, BinaryOp::LtEq, lit(20i64))),
        AggFunc::Avg,
        Some(amt),
        DataType::Float64,
    );

    let s2 = sales_scan();
    let q2 = col_ref(s2.schema().field(0));
    let net = col_ref(s2.schema().field(2));
    let a2 = scalar_agg_subquery(
        s2,
        Some(q2.gt(lit(20i64))),
        AggFunc::Avg,
        Some(net),
        DataType::Float64,
    );

    let coalesce = Expr::ScalarFunction {
        func: ScalarFunc::Coalesce,
        args: vec![a1, a2],
        data_type: DataType::Float64,
    };
    let root = LogicalPlan::Project {
        input: Box::new(outer_scan()),
        exprs: vec![coalesce],
        schema: Schema::new(vec![
            Field::new("val", DataType::Float64, true).with_id(next_column_id()),
        ]),
    };

    let optimized = Optimizer::new().optimize(root).unwrap();
    assert_eq!(
        count_table_scans(&optimized, "sales"),
        1,
        "shared infallible COALESCE scalar aggs should fuse into one scan:\n{}",
        optimized.display_tree()
    );
}

#[test]
fn case_fallible_scalar_aggregate_keeps_left_semi_guard() {
    let s1 = sales_scan();
    let cnt = scalar_agg_subquery(s1, None, AggFunc::Count, None, DataType::Int64);

    let s2 = sales_scan();
    let q2 = col_ref(s2.schema().field(0));
    let div_expr = binary(lit(1i64), BinaryOp::Div, q2);
    let fallible_avg =
        scalar_agg_subquery(s2, None, AggFunc::Avg, Some(div_expr), DataType::Float64);

    let s3 = sales_scan();
    let net = col_ref(s3.schema().field(2));
    let safe_avg = scalar_agg_subquery(s3, None, AggFunc::Avg, Some(net), DataType::Float64);

    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![(cnt.lt(lit(0i64)), fallible_avg)],
        else_expr: Some(Box::new(safe_avg)),
        data_type: DataType::Float64,
    };
    let root = LogicalPlan::Project {
        input: Box::new(outer_scan()),
        exprs: vec![case_expr],
        schema: Schema::new(vec![
            Field::new("bucket", DataType::Float64, true).with_id(next_column_id()),
        ]),
    };

    let optimized = Optimizer::new().optimize(root).unwrap();
    assert!(
        has_left_semi(&optimized),
        "CASE containing a fallible scalar aggregate must retain its LeftSemi guard:\n{}",
        optimized.display_tree()
    );
}

#[test]
fn case_overflow_prone_int_sum_keeps_left_semi_guard() {
    let s1 = sales_scan();
    let cnt = scalar_agg_subquery(s1, None, AggFunc::Count, None, DataType::Int64);

    let s2 = sales_scan();
    let q2 = col_ref(s2.schema().field(0));
    let int_sum = scalar_agg_subquery(s2, None, AggFunc::Sum, Some(q2), DataType::Int64);

    let s3 = sales_scan();
    let cnt2 = scalar_agg_subquery(s3, None, AggFunc::Count, None, DataType::Int64);

    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![(cnt.lt(lit(0i64)), int_sum)],
        else_expr: Some(Box::new(cnt2)),
        data_type: DataType::Int64,
    };
    let root = LogicalPlan::Project {
        input: Box::new(outer_scan()),
        exprs: vec![case_expr],
        schema: Schema::new(vec![
            Field::new("bucket", DataType::Int64, true).with_id(next_column_id()),
        ]),
    };

    let optimized = Optimizer::new().optimize(root).unwrap();
    assert!(
        has_left_semi(&optimized),
        "CASE containing an overflow-prone integer SUM must retain its LeftSemi guard:\n{}",
        optimized.display_tree()
    );
}

#[test]
fn case_unshared_single_table_branch_keeps_left_semi_guard() {
    let outer = outer_scan();
    let flag = col_ref(outer.schema().field(0));

    let s1 = sales_scan();
    let amt = col_ref(s1.schema().field(1));
    let avg_amt = scalar_agg_subquery(s1, None, AggFunc::Avg, Some(amt), DataType::Float64);

    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![(flag.gt(lit(0i64)), avg_amt)],
        else_expr: Some(Box::new(lit(0.0f64))),
        data_type: DataType::Float64,
    };
    let root = LogicalPlan::Project {
        input: Box::new(outer),
        exprs: vec![case_expr],
        schema: Schema::new(vec![
            Field::new("bucket", DataType::Float64, true).with_id(next_column_id()),
        ]),
    };

    let optimized = Optimizer::new().optimize(root).unwrap();
    assert!(
        has_left_semi(&optimized),
        "unshared single-table CASE arm should keep LeftSemi short-circuit guard:\n{}",
        optimized.display_tree()
    );
}

fn has_cross_join(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Join {
            kind: JoinKind::Regular(JoinType::Cross),
            ..
        }
    ) || plan.children().into_iter().any(has_cross_join)
}

fn cross_join(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
    let mut fields = left.schema().fields.into_vec();
    fields.extend(right.schema().fields.iter().cloned());
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Cross),
        condition: None,
        schema: Schema::new(fields),
    }
}

fn non_null_scan(name: &str, cols: &[(&str, DataType)]) -> LogicalPlan {
    let fields = cols
        .iter()
        .map(|(c, dt)| Field::new(*c, dt.clone(), false).with_id(next_column_id()))
        .collect();
    LogicalPlan::TableScan(TableScanSpec::new(name, Schema::new(fields)))
}

#[test]
fn non_nullable_and_empty_leading_predicates_lift_fallible_in_subquery_without_cross_join() {
    for case in [
        "ds58_non_nullable_lead",
        "empty_lead",
        "single_table_lead",
        "two_key_non_nullable_lead",
    ] {
        let ss = non_null_scan(
            "store_sales",
            &[
                ("ss_item_sk", DataType::Int64),
                ("ss_sold_date_sk", DataType::Int64),
                ("ss_store_sk", DataType::Int64),
                ("ss_ext_sales_price", DataType::Float64),
            ],
        );
        let item = non_null_scan(
            "item",
            &[
                ("i_item_sk", DataType::Int64),
                ("i_store_sk", DataType::Int64),
                ("i_item_id", DataType::Utf8),
            ],
        );
        let date = non_null_scan(
            "date_dim",
            &[
                ("d_date_sk", DataType::Int64),
                ("d_date", DataType::Utf8),
                ("d_week_seq", DataType::Int64),
            ],
        );

        let ss_item_sk = col_ref(ss.schema().field(0));
        let ss_sold_date_sk = col_ref(ss.schema().field(1));
        let ss_store_sk = col_ref(ss.schema().field(2));
        let i_item_sk = col_ref(item.schema().field(0));
        let i_store_sk = col_ref(item.schema().field(1));
        let i_item_id = col_ref(item.schema().field(2));
        let d_date_sk = col_ref(date.schema().field(0));
        let d_date = col_ref(date.schema().field(1));

        // Uncorrelated fallible IN subquery: `d_date IN (SELECT d_date FROM date_dim WHERE
        // d_week_seq = (SELECT d_week_seq FROM date_dim WHERE d_date = '2000-01-03'))`
        let inner_d = non_null_scan(
            "date_dim",
            &[("d_date", DataType::Utf8), ("d_week_seq", DataType::Int64)],
        );
        let scalar_d = non_null_scan(
            "date_dim",
            &[("d_date", DataType::Utf8), ("d_week_seq", DataType::Int64)],
        );
        let scalar_sub = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(scalar_d.clone()),
                predicate: col_ref(scalar_d.schema().field(0)).eq(lit("2000-01-03")),
            }),
            exprs: vec![col_ref(scalar_d.schema().field(1))],
            schema: Schema::new(vec![scalar_d.schema().field(1).clone()]),
        };
        let in_sub = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(inner_d.clone()),
                predicate: col_ref(inner_d.schema().field(1))
                    .eq(Expr::ScalarSubquery(Box::new(scalar_sub))),
            }),
            exprs: vec![col_ref(inner_d.schema().field(0))],
            schema: Schema::new(vec![inner_d.schema().field(0).clone()]),
        };
        let in_pred = Expr::InSubquery {
            expr: Box::new(d_date),
            subquery: Box::new(in_sub),
            negated: false,
            comparison: BinaryOp::Eq,
        };

        let predicate = match case {
            "ds58_non_nullable_lead" => ss_item_sk
                .eq(i_item_sk)
                .and(in_pred)
                .and(ss_sold_date_sk.eq(d_date_sk)),
            "empty_lead" => in_pred
                .and(ss_item_sk.eq(i_item_sk))
                .and(ss_sold_date_sk.eq(d_date_sk)),
            "single_table_lead" => i_item_id
                .eq(lit("A"))
                .and(in_pred)
                .and(ss_item_sk.eq(i_item_sk))
                .and(ss_sold_date_sk.eq(d_date_sk)),
            "two_key_non_nullable_lead" => ss_item_sk
                .eq(i_item_sk)
                .and(ss_store_sk.eq(i_store_sk))
                .and(in_pred)
                .and(ss_sold_date_sk.eq(d_date_sk)),
            _ => unreachable!(),
        };

        let root = LogicalPlan::Filter {
            input: Box::new(cross_join(cross_join(ss, item), date)),
            predicate,
        };
        let optimized = Optimizer::new()
            .with_verify_each(true)
            .optimize(root)
            .unwrap();
        assert!(
            !has_cross_join(&optimized),
            "case `{case}` must lift fallible IN subquery without any CrossJoin:\n{}",
            optimized.display_tree()
        );
    }
}

#[test]
fn fallible_exists_lifts_without_cross_join_and_guards_empty_outer() {
    let a = non_null_scan("t0", &[("nn_k", DataType::Int64), ("v", DataType::Int64)]);
    let b = non_null_scan("t1", &[("nn_k", DataType::Int64), ("v", DataType::Int64)]);
    let s = non_null_scan("t2", &[("v", DataType::Int64)]);

    let a_k = col_ref(a.schema().field(0));
    let b_k = col_ref(b.schema().field(0));
    let s_v = col_ref(s.schema().field(0));

    let fallible_exists = |negated| Expr::Exists {
        subquery: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(s.clone()),
                predicate: binary(lit(100i64), BinaryOp::Div, s_v.clone()).eq(lit(999_999i64)),
            }),
            exprs: vec![lit(1i64)],
            schema: Schema::new(vec![
                Field::new("one", DataType::Int64, false).with_id(next_column_id()),
            ]),
        }),
        negated,
    };

    // 1. Comma join with fallible EXISTS before non-nullable equi-join joins `t0` and `t1` via
    //    `Join (Inner)` and builds a `limit=1` `LeftSemi` permission CTE without any `t0 x t1`
    //    cross join.
    for negated in [false, true] {
        let root = LogicalPlan::Filter {
            input: Box::new(cross_join(a.clone(), b.clone())),
            predicate: fallible_exists(negated).and(a_k.clone().eq(b_k.clone())),
        };
        let optimized = Optimizer::new()
            .with_verify_each(true)
            .optimize(root)
            .unwrap();
        let tree = optimized.display_tree();
        assert!(
            tree.contains("Join (Inner): on=[nn_k = nn_k]")
                && tree.contains("WithCtes")
                && tree.contains("TableScan: t0 projection=[], limit=1")
                && tree.contains("TableScan: t1 projection=[], limit=1"),
            "fallible EXISTS (negated={negated}) must join via Inner and guard with limit=1 permission CTE:\n{tree}"
        );
    }

    // 2. Single unfiltered TableScan with fallible EXISTS as the sole WHERE conjunct lifts cleanly
    //    to a direct `Join (LeftSemi)` without injecting a redundant permission `WithCtes`; empty
    //    outer short-circuiting is enforced by the physical join executor.
    let single_root = LogicalPlan::Filter {
        input: Box::new(a),
        predicate: fallible_exists(false),
    };
    let single_opt = Optimizer::new()
        .with_verify_each(true)
        .optimize(single_root)
        .unwrap();
    let tree = single_opt.display_tree();
    assert!(
        !tree.contains("WithCtes") && tree.contains("Join (LeftSemi)"),
        "fallible EXISTS on unfiltered TableScan should lift directly to LeftSemi without redundant WithCtes:\n{tree}"
    );
}

fn exists(subquery: LogicalPlan) -> Expr {
    Expr::Exists {
        subquery: Box::new(subquery),
        negated: false,
    }
}

fn in_subquery(probe: Expr, subquery: LogicalPlan, comparison: BinaryOp, negated: bool) -> Expr {
    Expr::InSubquery {
        expr: Box::new(probe),
        subquery: Box::new(subquery),
        negated,
        comparison,
    }
}

fn max_qty(filter: Option<Expr>) -> Expr {
    let scan = sales_scan();
    let qty = col_ref(scan.schema().field(0));
    scalar_agg_subquery(scan, filter, AggFunc::Max, Some(qty), DataType::Int64)
}

#[test]
fn uncorrelated_conjunct_kinds() {
    #[derive(Debug, PartialEq)]
    enum Want {
        Scalar,
        In,
        Exists(bool),
        Neither,
    }
    let outer = outer_scan();
    let schema = outer.schema();
    let field = schema.field(0);
    let flag = || col_ref(field);
    let outer_ref = || Expr::OuterColumn {
        id: field.id,
        qualifier: None,
        name: field.name.clone(),
        data_type: field.data_type.clone(),
        nullable: field.nullable,
        depth: 1,
    };
    let ids = |filter: Option<Expr>| {
        let scan = sales_scan();
        let qty = col_ref(scan.schema().field(0));
        let output = scan.schema().project(&[0]).unwrap();
        let input = match filter {
            Some(predicate) => LogicalPlan::Filter {
                input: Box::new(scan),
                predicate,
            },
            None => scan,
        };
        LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![qty],
            schema: output,
        }
    };
    let correlated = || Some(lit(1i64).eq(outer_ref()));
    let fallible = || binary(lit(1i64), BinaryOp::Div, flag());
    let max = || max_qty(None);
    let cases = [
        ("comparison", flag().gt(max()), Want::Scalar),
        ("two scalars", max().eq(max()), Want::Scalar),
        ("no subquery", flag().gt(lit(1i64)), Want::Neither),
        (
            "correlated scalar",
            flag().gt(max_qty(correlated())),
            Want::Neither,
        ),
        (
            "fallible around scalar",
            binary(flag(), BinaryOp::Div, max()).gt(lit(1i64)),
            Want::Neither,
        ),
        ("under AND", flag().gt(max()).and(lit(true)), Want::Neither),
        ("under OR", flag().gt(max()).or(lit(true)), Want::Neither),
        (
            "under CASE",
            Expr::Case {
                operand: None,
                when_then: vec![(flag().gt(max()), lit(true))],
                else_expr: None,
                data_type: DataType::Boolean,
            },
            Want::Neither,
        ),
        ("beside outer column", outer_ref().gt(max()), Want::Neither),
        ("EXISTS", exists(ids(None)), Want::Exists(false)),
        (
            "EXISTS negated",
            Expr::Exists {
                subquery: Box::new(ids(None)),
                negated: true,
            },
            Want::Exists(true),
        ),
        (
            "correlated EXISTS",
            exists(ids(correlated())),
            Want::Neither,
        ),
        (
            "NOT EXISTS",
            unary(UnaryOp::Not, exists(ids(None))),
            Want::Neither,
        ),
        (
            "beside EXISTS",
            is_null(max()).eq(exists(ids(None))),
            Want::Neither,
        ),
        (
            "IN",
            in_subquery(flag(), ids(None), BinaryOp::Eq, false),
            Want::In,
        ),
        (
            "NOT IN",
            in_subquery(flag(), ids(None), BinaryOp::Eq, true),
            Want::Neither,
        ),
        (
            "quantified",
            in_subquery(flag(), ids(None), BinaryOp::Lt, false),
            Want::Neither,
        ),
        (
            "fallible probe",
            in_subquery(fallible(), ids(None), BinaryOp::Eq, false),
            Want::Neither,
        ),
        (
            "subquery probe",
            in_subquery(max(), ids(None), BinaryOp::Eq, false),
            Want::Neither,
        ),
        (
            "correlated IN",
            in_subquery(flag(), ids(correlated()), BinaryOp::Eq, false),
            Want::Neither,
        ),
    ];
    for (name, expr, want) in cases {
        let got = match UncorrelatedConjunctKind::classify(&expr, &schema) {
            Some(UncorrelatedConjunctKind::Scalar) => Want::Scalar,
            Some(UncorrelatedConjunctKind::In { .. }) => Want::In,
            Some(UncorrelatedConjunctKind::Exists { negated, .. }) => Want::Exists(negated),
            None => Want::Neither,
        };
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn subquery_guard_policies() {
    use SubqueryGuardPolicy::Free;
    use SubqueryGuardPolicy::Fusible;
    use SubqueryGuardPolicy::Required;

    let (a, b) = (max_qty(None), max_qty(None));
    let siblings = [a.clone(), b];
    let exists = exists(sales_scan());
    let cases = [
        ("no subquery", lit(1i64).gt(lit(0i64)), &siblings[..], Free),
        ("shared aggregate", a.clone(), &siblings[..], Fusible),
        ("unshared aggregate", a.clone(), &siblings[..1], Required),
        ("EXISTS", exists.clone(), &siblings[..], Required),
        (
            "IN",
            in_subquery(lit(1i64), sales_scan(), BinaryOp::Eq, false),
            &siblings[..],
            Required,
        ),
        (
            "shared aggregate, then EXISTS",
            is_null(a.clone()).or(exists),
            &siblings[..],
            Required,
        ),
    ];
    for (name, expr, siblings, want) in cases {
        assert_eq!(guard_policy(&expr, siblings), want, "{name}");
    }
    for (policy, unmasked, masked) in [
        (Free, false, false),
        (Fusible, false, true),
        (Required, true, true),
    ] {
        assert_eq!(policy.needs_mask(false), unmasked, "{policy:?}");
        assert_eq!(policy.needs_mask(true), masked, "{policy:?}");
    }
}

#[test]
fn values_subquery_keys_keep_literal_representation() {
    let variant = |json| ScalarValue::Variant(goose_ir::variant::json::parse_json(json).unwrap());
    let key = |value: &ScalarValue| {
        let schema = Schema::new(vec![Field::new("v", value.data_type(), false)]);
        subquery_key(&Expr::ScalarSubquery(Box::new(LogicalPlan::Values {
            schema,
            rows: vec![vec![value.clone()]],
        })))
        .1
    };
    for (left, right) in [
        (variant("1"), variant("1.0")),
        (ScalarValue::Float32(-0.0), ScalarValue::Float32(0.0)),
        (ScalarValue::Float64(-0.0), ScalarValue::Float64(0.0)),
        (
            ScalarValue::Decimal128(10, 4, 1),
            ScalarValue::Decimal128(100, 4, 2),
        ),
    ] {
        assert!(LiteralIdentity::needs_representation_identity(&left));
        assert_ne!(
            LiteralIdentity(left.clone()),
            LiteralIdentity(right.clone())
        );
        assert!(key(&left) == key(&left), "{left:?}");
        assert!(key(&left) != key(&right), "{left:?} {right:?}");
        assert_eq!(key(&left).literal_count(), 1);
        let set = std::collections::HashSet::from([
            LiteralIdentity(left.clone()),
            LiteralIdentity(left),
            LiteralIdentity(right),
        ]);
        assert_eq!(set.len(), 2);
    }
    let integer = ScalarValue::Int64(1);
    assert!(!LiteralIdentity::needs_representation_identity(&integer));
    assert_eq!(key(&integer).literal_count(), 0);
}

#[test]
fn infallible_scalar_subquery_guard_keeps_permission_ctes_scoped_and_roots_largest_leaf() {
    use goose_ir::StatisticsProvider;
    use goose_ir::TableStatistics;
    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;

    struct FactStats;
    impl StatisticsProvider for FactStats {
        fn table_stats(&self, table: &str) -> Option<TableStatistics> {
            let rows = match table {
                "dim_a" => 100,
                "fact_sales" => 10_000_000,
                "dim_d" => 500,
                _ => return None,
            };
            Some(TableStatistics {
                num_rows: Some(Estimate::Exact {
                    value: rows,
                    source: Provenance::Catalog,
                }),
                total_byte_size: Some(rows * 32),
            })
        }
    }

    let a_k = Field::new("a_k", DataType::Int32, true).with_id(next_column_id());
    let f_ak = Field::new("f_ak", DataType::Int32, true).with_id(next_column_id());
    let f_dk = Field::new("f_dk", DataType::Int32, true).with_id(next_column_id());
    let d_k = Field::new("d_k", DataType::Int32, true).with_id(next_column_id());
    let d_seq = Field::new("d_seq", DataType::Int32, true).with_id(next_column_id());

    let dim_a = LogicalPlan::TableScan(TableScanSpec::new("dim_a", Schema::new(vec![a_k.clone()])));
    let fact = LogicalPlan::TableScan(TableScanSpec::new(
        "fact_sales",
        Schema::new(vec![f_ak.clone(), f_dk.clone()]),
    ));
    let dim_d = LogicalPlan::TableScan(TableScanSpec::new(
        "dim_d",
        Schema::new(vec![d_k.clone(), d_seq.clone()]),
    ));

    let cross_ab = LogicalPlan::Join {
        left: Box::new(dim_a),
        right: Box::new(fact),
        kind: JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema: Schema::new(vec![a_k.clone(), f_ak.clone(), f_dk.clone()]),
    };
    let cross_all = LogicalPlan::Join {
        left: Box::new(cross_ab),
        right: Box::new(dim_d),
        kind: JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema: Schema::new(vec![
            a_k.clone(),
            f_ak.clone(),
            f_dk.clone(),
            d_k.clone(),
            d_seq.clone(),
        ]),
    };

    // Case 1: Internally infallible `SELECT DISTINCT d_seq FROM dim_d` scalar subquery (`DS06`
    // shape).
    let sub_d_seq = Field::new("d_seq", DataType::Int32, true).with_id(next_column_id());
    let sub_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "dim_d",
        Schema::new(vec![sub_d_seq.clone()]),
    ));
    let distinct_sub = LogicalPlan::Aggregate {
        input: Box::new(sub_scan),
        group_exprs: vec![col_ref(&sub_d_seq)],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![sub_d_seq.clone()]),
    };
    let ds06_pred = col_ref(&a_k)
        .eq(col_ref(&f_ak))
        .and(col_ref(&f_dk).eq(col_ref(&d_k)))
        .and(col_ref(&d_seq).eq(Expr::ScalarSubquery(Box::new(distinct_sub))));
    let ds06_plan = LogicalPlan::Filter {
        input: Box::new(cross_all.clone()),
        predicate: ds06_pred,
    };
    let opt = Optimizer::new();
    let ds06_out = opt
        .optimize_with_stats(ds06_plan, Some(&FactStats))
        .unwrap();
    // Top-level CTEs must NOT include `fact_sales` (the outer permission CTEs stay scoped
    // inside the `LeftSemi(permission, sub_multi)` branch and are skipped when `COUNT(*) <= 1`).
    if let LogicalPlan::WithCtes { ctes, .. } = &ds06_out {
        for cte in ctes {
            assert_eq!(
                count_table_scans(&cte.plan, "fact_sales"),
                0,
                "top-level CTE {} must not materialize fact_sales: {ds06_out:#?}",
                cte.id
            );
        }
    }

    // Case 2: Internally fallible `SELECT DISTINCT d_seq + 1 FROM dim_d` (`DS54` shape).
    // Even though permission must be hoisted, largest-leaf rooting puts `fact_sales` on the
    // `LIMIT 1` probe spine rather than materializing `fact_sales` as a child LeftMark CTE.
    let sub_d_seq2 = Field::new("d_seq", DataType::Int32, true).with_id(next_column_id());
    let sub_plus_field = Field::new("plus_one", DataType::Int32, true).with_id(next_column_id());
    let sub_scan2 = LogicalPlan::TableScan(TableScanSpec::new(
        "dim_d",
        Schema::new(vec![sub_d_seq2.clone()]),
    ));
    let sub_proj = LogicalPlan::Project {
        input: Box::new(sub_scan2),
        exprs: vec![binary(col_ref(&sub_d_seq2), BinaryOp::Add, lit(1i32))],
        schema: Schema::new(vec![sub_plus_field.clone()]),
    };
    let fallible_distinct_sub = LogicalPlan::Aggregate {
        input: Box::new(sub_proj),
        group_exprs: vec![col_ref(&sub_plus_field)],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![sub_plus_field]),
    };
    let ds54_pred = col_ref(&a_k)
        .eq(col_ref(&f_ak))
        .and(col_ref(&f_dk).eq(col_ref(&d_k)))
        .and(col_ref(&d_seq).eq(Expr::ScalarSubquery(Box::new(fallible_distinct_sub))));
    let ds54_plan = LogicalPlan::Filter {
        input: Box::new(cross_all),
        predicate: ds54_pred,
    };
    let ds54_out = opt
        .optimize_with_stats(ds54_plan, Some(&FactStats))
        .unwrap();
    let mut fact_in_left_mark_build = false;
    fn check_left_mark_build(plan: &LogicalPlan, hit: &mut bool) {
        if let LogicalPlan::Join {
            right,
            kind: JoinKind::Regular(JoinType::LeftMark),
            ..
        } = plan
            && count_table_scans(right, "fact_sales") > 0
        {
            *hit = true;
        }
        for child in plan.children() {
            check_left_mark_build(child, hit);
        }
    }
    check_left_mark_build(&ds54_out, &mut fact_in_left_mark_build);
    assert!(
        !fact_in_left_mark_build,
        "largest-leaf root selection must never place fact_sales on a LeftMark build side: {ds54_out:#?}"
    );
    // Case 2 (`DS54` shape) now also scopes `permission`'s helper CTEs inside `LeftSemi(...,
    // sub_fail)` so no un-gated top-level CTE scans `fact_sales`!
    fn has_ungated_fact_scan(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::TableScan(scan) => scan.table_name == "fact_sales",
            LogicalPlan::Join {
                kind: JoinKind::Regular(JoinType::LeftSemi),
                condition: None,
                ..
            } => false,
            _ => plan.children().into_iter().any(has_ungated_fact_scan),
        }
    }
    if let LogicalPlan::WithCtes { ctes, .. } = &ds54_out {
        for cte in ctes {
            assert!(
                !has_ungated_fact_scan(&cte.plan),
                "DS54 top-level CTE {} must not scan fact_sales outside a LeftSemi gate: {ds54_out:#?}",
                cte.id
            );
        }
    }
}

#[test]
fn checked_expr_error_predicate_is_exact_across_all_i8_and_u8_pairs() {
    use goose_ir::ScalarValue;
    use goose_ir::UnaryOp;
    use goose_optimizer::test_utils::subquery::checked_expr_error_predicate;

    fn eval_bool_i8(expr: &Expr, x: i8) -> bool {
        match expr {
            Expr::Literal(ScalarValue::Boolean(b)) => *b,
            Expr::BinaryExpr {
                left,
                op: BinaryOp::Or,
                right,
                ..
            } => eval_bool_i8(left, x) || eval_bool_i8(right, x),
            Expr::BinaryExpr {
                left, op, right, ..
            } => {
                let Expr::Column { .. } = left.as_ref() else {
                    panic!("unexpected lhs: {left:?}");
                };
                let Expr::Literal(ScalarValue::Int8(rhs)) = right.as_ref() else {
                    panic!("unexpected rhs: {right:?}");
                };
                match op {
                    BinaryOp::Eq => x == *rhs,
                    BinaryOp::Lt => x < *rhs,
                    BinaryOp::Gt => x > *rhs,
                    _ => panic!("unexpected op: {op:?}"),
                }
            }
            _ => panic!("unexpected expr: {expr:?}"),
        }
    }

    fn eval_bool_u8(expr: &Expr, x: u8) -> bool {
        match expr {
            Expr::Literal(ScalarValue::Boolean(b)) => *b,
            Expr::BinaryExpr {
                left,
                op: BinaryOp::Or,
                right,
                ..
            } => eval_bool_u8(left, x) || eval_bool_u8(right, x),
            Expr::BinaryExpr {
                left, op, right, ..
            } => {
                let Expr::Column { .. } = left.as_ref() else {
                    panic!("unexpected lhs: {left:?}");
                };
                let Expr::Literal(ScalarValue::UInt8(rhs)) = right.as_ref() else {
                    panic!("unexpected rhs: {right:?}");
                };
                match op {
                    BinaryOp::Eq => x == *rhs,
                    BinaryOp::Lt => x < *rhs,
                    BinaryOp::Gt => x > *rhs,
                    _ => panic!("unexpected op: {op:?}"),
                }
            }
            _ => panic!("unexpected expr: {expr:?}"),
        }
    }

    let f_i8 = Field::new("x", DataType::Int8, true).with_id(next_column_id());
    let s_i8 = Schema::new(vec![f_i8.clone()]);
    let neg_expr = Expr::UnaryExpr {
        op: UnaryOp::Neg,
        expr: Box::new(col_ref(&f_i8)),
        data_type: DataType::Int8,
    };
    let neg_pred = checked_expr_error_predicate(&neg_expr, &s_i8).unwrap();
    for x in i8::MIN..=i8::MAX {
        assert_eq!(eval_bool_i8(&neg_pred, x), x.checked_neg().is_none());
    }

    type I8Case = (Expr, fn(i8, i8) -> Option<i8>);
    for c in i8::MIN..=i8::MAX {
        let cases: [I8Case; 5] = [
            (
                binary(col_ref(&f_i8), BinaryOp::Add, lit(c)),
                i8::checked_add,
            ),
            (binary(lit(c), BinaryOp::Add, col_ref(&f_i8)), |x, k| {
                k.checked_add(x)
            }),
            (
                binary(col_ref(&f_i8), BinaryOp::Sub, lit(c)),
                i8::checked_sub,
            ),
            (binary(lit(c), BinaryOp::Sub, col_ref(&f_i8)), |x, k| {
                k.checked_sub(x)
            }),
            (
                binary(col_ref(&f_i8), BinaryOp::Mul, lit(c)),
                i8::checked_mul,
            ),
        ];
        for (expr, oracle) in cases {
            let pred = checked_expr_error_predicate(&expr, &s_i8).unwrap();
            for x in i8::MIN..=i8::MAX {
                assert_eq!(
                    eval_bool_i8(&pred, x),
                    oracle(x, c).is_none(),
                    "i8 mismatch for x={x}, c={c}, expr={expr:?}, pred={pred:?}"
                );
            }
        }
    }

    let f_u8 = Field::new("x", DataType::UInt8, true).with_id(next_column_id());
    let s_u8 = Schema::new(vec![f_u8.clone()]);
    type U8Case = (Expr, fn(u8, u8) -> Option<u8>);
    for c in u8::MIN..=u8::MAX {
        let cases: [U8Case; 4] = [
            (
                binary(col_ref(&f_u8), BinaryOp::Add, lit(c)),
                u8::checked_add,
            ),
            (
                binary(col_ref(&f_u8), BinaryOp::Sub, lit(c)),
                u8::checked_sub,
            ),
            (binary(lit(c), BinaryOp::Sub, col_ref(&f_u8)), |x, k| {
                k.checked_sub(x)
            }),
            (
                binary(col_ref(&f_u8), BinaryOp::Mul, lit(c)),
                u8::checked_mul,
            ),
        ];
        for (expr, oracle) in cases {
            let pred = checked_expr_error_predicate(&expr, &s_u8).unwrap();
            for x in u8::MIN..=u8::MAX {
                assert_eq!(
                    eval_bool_u8(&pred, x),
                    oracle(x, c).is_none(),
                    "u8 mismatch for x={x}, c={c}, expr={expr:?}, pred={pred:?}"
                );
            }
        }
    }

    // Negative guardrail: division or variable-by-variable checked arithmetic returns `None`.
    let f_y = Field::new("y", DataType::Int8, true).with_id(next_column_id());
    let s_xy = Schema::new(vec![f_i8.clone(), f_y.clone()]);
    assert!(
        checked_expr_error_predicate(&binary(col_ref(&f_i8), BinaryOp::Div, lit(0i8)), &s_xy)
            .is_none()
    );
    assert!(
        checked_expr_error_predicate(&binary(col_ref(&f_i8), BinaryOp::Add, col_ref(&f_y)), &s_xy)
            .is_none()
    );
}
