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
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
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

fn has_domain_gate_single(plan: &LogicalPlan) -> bool {
    let is_gate = |p: &LogicalPlan| {
        matches!(
            p,
            LogicalPlan::Limit {
                skip: 0,
                fetch: Some(1),
                ..
            } if p.schema_ref().is_empty()
        )
    };
    matches!(
        plan,
        LogicalPlan::Join {
            left,
            kind: JoinKind::Regular(JoinType::Single),
            condition: None,
            ..
        } if is_gate(left)
    ) || plan.children().into_iter().any(has_domain_gate_single)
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
        kind: JoinKind::Regular(JoinType::Cross),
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

    let optimized = Optimizer::new()
        .with_verify_each(true)
        .optimize(root)
        .unwrap();
    assert_eq!(
        count_table_scans(&optimized, "sales"),
        1,
        "shared infallible CASE scalar aggs should fuse into one scan:\n{}",
        optimized.display_tree()
    );
    assert!(
        !has_left_semi(&optimized) && !has_domain_gate_single(&optimized),
        "infallible CASE scalar aggs should not synthesize domain gates:\n{}",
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

    let optimized = Optimizer::new()
        .with_verify_each(true)
        .optimize(root)
        .unwrap();
    assert_eq!(
        count_table_scans(&optimized, "sales"),
        1,
        "shared infallible COALESCE scalar aggs should fuse into one scan:\n{}",
        optimized.display_tree()
    );
}

#[test]
fn case_fallible_and_overflow_prone_scalar_aggregates_use_domain_gate() {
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

    let div_case = Expr::Case {
        operand: None,
        when_then: vec![(cnt.lt(lit(0i64)), fallible_avg)],
        else_expr: Some(Box::new(safe_avg)),
        data_type: DataType::Float64,
    };
    let div_root = LogicalPlan::Project {
        input: Box::new(outer_scan()),
        exprs: vec![div_case],
        schema: Schema::new(vec![
            Field::new("bucket", DataType::Float64, true).with_id(next_column_id()),
        ]),
    };
    let div_opt = Optimizer::new()
        .with_verify_each(true)
        .optimize(div_root)
        .unwrap();
    assert!(
        has_domain_gate_single(&div_opt),
        "CASE containing a fallible scalar aggregate must use a 1-row domain gate:\n{}",
        div_opt.display_tree()
    );

    let s4 = sales_scan();
    let cnt4 = scalar_agg_subquery(s4, None, AggFunc::Count, None, DataType::Int64);
    let s5 = sales_scan();
    let q5 = col_ref(s5.schema().field(0));
    let int_sum = scalar_agg_subquery(s5, None, AggFunc::Sum, Some(q5), DataType::Int64);
    let s6 = sales_scan();
    let cnt6 = scalar_agg_subquery(s6, None, AggFunc::Count, None, DataType::Int64);
    let sum_case = Expr::Case {
        operand: None,
        when_then: vec![(cnt4.lt(lit(0i64)), int_sum)],
        else_expr: Some(Box::new(cnt6)),
        data_type: DataType::Int64,
    };
    let sum_root = LogicalPlan::Project {
        input: Box::new(outer_scan()),
        exprs: vec![sum_case],
        schema: Schema::new(vec![
            Field::new("bucket", DataType::Int64, true).with_id(next_column_id()),
        ]),
    };
    let sum_opt = Optimizer::new()
        .with_verify_each(true)
        .optimize(sum_root)
        .unwrap();
    assert!(
        has_domain_gate_single(&sum_opt),
        "CASE containing an overflow-prone integer SUM must use a 1-row domain gate:\n{}",
        sum_opt.display_tree()
    );
}

#[test]
fn case_infallible_unshared_scalar_aggregate_skips_domain_gate() {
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

    let optimized = Optimizer::new()
        .with_verify_each(true)
        .optimize(root)
        .unwrap();
    assert!(
        !has_domain_gate_single(&optimized) && !has_left_semi(&optimized),
        "infallible guaranteed-single-row CASE arm should lift directly without a domain gate:\n{}",
        optimized.display_tree()
    );
}

#[test]
fn non_nullable_and_empty_leading_predicates_lift_fallible_in_subquery_without_cross_join() {
    for case in [
        "non_nullable_lead",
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

        // Uncorrelated fallible IN subquery with nested scalar subquery.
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
            "non_nullable_lead" => ss_item_sk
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

    // 1. Comma join with fallible [NOT] EXISTS before an infallible equi-join joins `t0` and `t1`
    //    via `Join (Inner)` below `Join (LeftSemi/LeftAnti)` with zero Cartesian cross join.
    for (negated, join_label) in [(false, "Join (LeftSemi)"), (true, "Join (LeftAnti)")] {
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
            !has_cross_join(&optimized)
                && tree.contains("Join (Inner): on=[nn_k = nn_k]")
                && tree.contains(join_label),
            "fallible EXISTS (negated={negated}) must join via Inner without CrossJoin:\n{tree}"
        );
    }

    // 2. Single unfiltered TableScan with fallible EXISTS as the sole WHERE conjunct lifts cleanly
    //    to a direct `Join (LeftSemi)` without injecting a redundant `WithCtes`.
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
fn multi_table_fallible_scalar_subqueries_use_domain_gate_without_cross_join() {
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
    let cross_all = cross_join(cross_join(dim_a, fact), dim_d);

    // Case 1: Potentially multi-row `SELECT DISTINCT d_seq FROM dim_d`.
    let sub_d_seq = Field::new("d_seq", DataType::Int32, true).with_id(next_column_id());
    let distinct_sub = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim_d",
            Schema::new(vec![sub_d_seq.clone()]),
        ))),
        group_exprs: vec![col_ref(&sub_d_seq)],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![sub_d_seq]),
    };

    // Case 2: Internally fallible `SELECT DISTINCT d_seq + 1 FROM dim_d`.
    let sub_d_seq2 = Field::new("d_seq", DataType::Int32, true).with_id(next_column_id());
    let sub_plus_field = Field::new("plus_one", DataType::Int32, true).with_id(next_column_id());
    let fallible_distinct_sub = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "dim_d",
                Schema::new(vec![sub_d_seq2.clone()]),
            ))),
            exprs: vec![binary(col_ref(&sub_d_seq2), BinaryOp::Add, lit(1i32))],
            schema: Schema::new(vec![sub_plus_field.clone()]),
        }),
        group_exprs: vec![col_ref(&sub_plus_field)],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![sub_plus_field]),
    };

    for (label, sub, expect_optimistic_union) in [
        ("distinct_scalar", distinct_sub, true),
        ("fallible_distinct_scalar", fallible_distinct_sub, false),
    ] {
        let pred = col_ref(&a_k)
            .eq(col_ref(&f_ak))
            .and(col_ref(&f_dk).eq(col_ref(&d_k)))
            .and(col_ref(&d_seq).eq(Expr::ScalarSubquery(Box::new(sub))));
        let plan = LogicalPlan::Filter {
            input: Box::new(cross_all.clone()),
            predicate: pred,
        };
        let out = Optimizer::new()
            .with_verify_each(true)
            .optimize(plan)
            .unwrap();
        assert!(
            !has_cross_join(&out),
            "{label} must not introduce a CrossJoin:\n{}",
            out.display_tree()
        );
        if expect_optimistic_union {
            let tree = out.display_tree();
            assert!(
                tree.contains("Join (Single)")
                    && tree.contains("UnionAll")
                    && tree.contains("Limit: skip=0, fetch=Some(1)"),
                "{label} must use optimistic 1-row cardinality gate without materializing outer join:\n{tree}"
            );
        } else {
            assert!(
                has_domain_gate_single(&out),
                "{label} must guard scalar subquery with a 0-column 1-row Domain Gate:\n{}",
                out.display_tree()
            );
        }
        if let LogicalPlan::WithCtes { ctes, .. } = &out {
            assert!(
                ctes.iter().all(|c| !goose_ir::is_permission_cte_id(c.id)),
                "{label} must not synthesize permission-tagged CTEs:\n{}",
                out.display_tree()
            );
        }
    }
}
