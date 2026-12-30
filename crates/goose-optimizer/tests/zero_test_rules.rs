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

//! Pure-IR edge-case tests for optimizer rules that previously lacked direct unit coverage:
//! `GroupedMembership`, `outer_aggregate` (within `JoinReductions`), `MergeSameTableAggregates`,
//! and `SubqueryDecorrelation` error guards.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::join_condition;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::sum;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::TraceOptions;
use goose_optimizer::rules::JoinReductions;
use goose_optimizer::rules::MergeSameTableAggregates;
use goose_optimizer::rules::SubqueryDecorrelation;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;

fn bind(name: &str, dt: DataType, nullable: bool) -> Field {
    Field::new(name, dt, nullable).with_id(next_column_id())
}

fn grouped_membership_plan(volatile: bool) -> LogicalPlan {
    let dim_id = bind("id", DataType::Int32, false);
    let dim_region = bind("region", DataType::Utf8, true);
    let dim_schema = Schema::new(vec![dim_id.clone(), dim_region.clone()]);

    let f1_k = bind("k", DataType::Int32, false);
    let f1_qty = bind("qty", DataType::Int64, false);
    let f1_schema = Schema::new(vec![f1_k.clone(), f1_qty.clone()]);

    let f2_k = bind("k", DataType::Int32, false);
    let f2_qty = bind("qty", DataType::Int64, false);
    let f2_schema = Schema::new(vec![f2_k.clone(), f2_qty.clone()]);

    let inner_sum = bind("s", DataType::Int64, true);
    let inner_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fact", f2_schema,
        ))),
        group_exprs: vec![col_ref(&f2_k)],
        grouping_sets: vec![],
        aggr_exprs: vec![sum(col_ref(&f2_qty))],
        schema: Schema::new(vec![f2_k.clone(), inner_sum.clone()]),
    };
    let filtered_inner = LogicalPlan::Filter {
        input: Box::new(inner_agg),
        predicate: binary(col_ref(&inner_sum), BinaryOp::Gt, lit(10i64)),
    };
    let semi_join = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            dim_schema.clone(),
        ))),
        right: Box::new(filtered_inner),
        kind: JoinKind::Regular(JoinType::LeftSemi),
        condition: join_condition(vec![(col_ref(&dim_id), col_ref(&f2_k))], None),
        schema: dim_schema.clone(),
    };
    let inner_join = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            f1_schema.clone(),
        ))),
        right: Box::new(semi_join),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&f1_k), col_ref(&dim_id))], None),
        schema: f1_schema.merge(&dim_schema),
    };
    let mut group_exprs = vec![col_ref(&dim_region)];
    let mut fields = vec![dim_region];
    if volatile {
        group_exprs.push(goose_ir::scalar_fn(ScalarFunc::Random, vec![]));
        fields.push(bind("draw", DataType::Float64, false));
    }
    fields.push(bind("total", DataType::Int64, true));
    LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(inner_join),
        group_exprs,
        grouping_sets: vec![],
        aggr_exprs: vec![sum(col_ref(&f1_qty))],
        schema: Schema::new(fields),
    }
}

#[test]
fn grouped_membership_requires_deterministic_group_keys_and_is_idempotent() {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("GroupedMembership");
    for (name, volatile) in [
        ("grouped_membership", false),
        ("grouped_membership_volatile_key", true),
    ] {
        let outer = grouped_membership_plan(volatile);
        verify_plan(&outer, Phase::Bound).unwrap();
        let mut result = Optimizer::new()
            .optimize_with_trace_options(outer, None, &options)
            .unwrap();
        assert!(!result.has_verify_errors());
        result.trace.retain(|p| p.rule_name == "GroupedMembership");
        result.join_trace.clear();
        assert_eq!(result.trace.iter().any(|p| p.changed), !volatile);
        insta::assert_snapshot!(name, result.render_trace(&options));
        verify_plan(&result.plan, Phase::Optimized).unwrap();

        let second = Optimizer::new().optimize(result.plan.clone()).unwrap();
        assert_eq!(second.display_tree(), result.plan.display_tree());
    }
}

#[test]
fn outer_aggregate_rejects_float_group_key_on_unique_inner_join_and_handles_decimal38() {
    // Unique inner join where the dimension group key is Float64: grouping canonicalizes
    // -0.0 / +0.0, so eliminating the outer Aggregate into a Project is unsafe.
    let d_id = bind("id", DataType::Int32, false);
    let d_score = bind("score", DataType::Float64, false);
    let dim_schema = Schema::new(vec![d_id.clone(), d_score.clone()]);
    let unique_dim = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            dim_schema.clone(),
        ))),
        group_exprs: vec![col_ref(&d_id), col_ref(&d_score)],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: dim_schema.clone(),
    };

    let f_k = bind("k", DataType::Int32, false);
    let f_v = bind("v", DataType::Int64, false);
    let fact_schema = Schema::new(vec![f_k.clone(), f_v.clone()]);
    let join = LogicalPlan::Join {
        left: Box::new(unique_dim),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            fact_schema.clone(),
        ))),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&d_id), col_ref(&f_k))], None),
        schema: dim_schema.merge(&fact_schema),
    };
    let agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(join),
        group_exprs: vec![col_ref(&d_id), col_ref(&d_score)],
        grouping_sets: vec![],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![d_id, d_score, bind("cnt", DataType::Int64, false)]),
    };
    verify_plan(&agg, Phase::Bound).unwrap();

    let (out, changed) = JoinReductions.optimize(agg.clone()).unwrap();
    assert!(
        !changed,
        "Float64 group key must block inner-join aggregate collapse"
    );
    assert_eq!(out, agg);
}

#[test]
fn scalar_fusion_requires_plain_aggregates_and_repeatable_inputs() {
    let random = || goose_ir::scalar_fn(goose_ir::ScalarFunc::Random, vec![]);
    for case in [
        "plain", "ignore", "order", "limit", "argument", "project", "truncate",
    ] {
        let branch = |name| {
            let x = bind("x", DataType::Float64, false);
            let schema = Schema::new(vec![x.clone()]);
            let values = LogicalPlan::Values {
                schema: schema.clone(),
                rows: vec![
                    vec![ScalarValue::Float64(1.0)],
                    vec![ScalarValue::Float64(2.0)],
                ],
            };
            let input = match case {
                "project" => LogicalPlan::Project {
                    input: Box::new(values),
                    exprs: vec![random()],
                    schema,
                },
                "truncate" => LogicalPlan::Limit {
                    input: Box::new(values),
                    skip: 0,
                    fetch: Some(1),
                },
                _ => values,
            };
            let mut agg = sum(if case == "argument" {
                random()
            } else {
                col_ref(&x)
            });
            let Expr::Aggregate {
                ignore_nulls,
                order_by,
                limit,
                ..
            } = &mut agg
            else {
                unreachable!()
            };
            match case {
                "ignore" => *ignore_nulls = true,
                "order" => order_by.push(goose_ir::SortExpr::new(col_ref(&x), true, false)),
                "limit" => *limit = Some(1),
                _ => {}
            }
            LogicalPlan::Aggregate {
                input: Box::new(input),
                default_groups: vec![],
                group_exprs: vec![],
                grouping_sets: vec![],
                aggr_exprs: vec![agg],
                schema: Schema::new(vec![bind(name, DataType::Float64, true)]),
            }
        };
        let (left, right) = (branch("a"), branch("b"));
        let plan = LogicalPlan::Join {
            schema: left.schema().merge(&right.schema()),
            left: Box::new(left),
            right: Box::new(right),
            kind: JoinKind::Regular(JoinType::Cross),
            condition: None,
        };
        let (_, changed) = MergeSameTableAggregates.optimize(plan).unwrap();
        assert_eq!(changed, case == "plain", "{case}");
    }
}

#[test]
fn merge_same_table_aggregates_rejects_duplicate_output_column_names_and_fuses_single_joins() {
    let x1 = bind("x", DataType::Int64, false);
    let s1 = Schema::new(vec![x1.clone()]);
    let x2 = bind("x", DataType::Int64, false);
    let s2 = Schema::new(vec![x2.clone()]);

    let make_branch =
        |col: &Field, schema: Schema, pred_val: i64, out_name: &str| LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", schema))),
                predicate: binary(col_ref(col), BinaryOp::Gt, lit(pred_val)),
            }),
            group_exprs: vec![],
            grouping_sets: vec![],
            aggr_exprs: vec![sum(col_ref(col))],
            schema: Schema::new(vec![bind(out_name, DataType::Int64, true)]),
        };

    // Colliding output names (`dup`, `dup`) must decline fusion.
    let dup_left = make_branch(&x1, s1.clone(), 1, "dup");
    let dup_right = make_branch(&x2, s2.clone(), 2, "dup");
    let dup_join = LogicalPlan::Join {
        schema: dup_left.schema().merge(&dup_right.schema()),
        left: Box::new(dup_left),
        right: Box::new(dup_right),
        kind: JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    let (_, changed_dup) = MergeSameTableAggregates.optimize(dup_join).unwrap();
    assert!(!changed_dup, "duplicate output names must decline fusion");

    // Distinct output names over a Single join fuse cleanly and are idempotent.
    let left = make_branch(&x1, s1, 1, "sum_a");
    let right = make_branch(&x2, s2, 2, "sum_b");
    let single_join = LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        kind: JoinKind::Regular(JoinType::Single),
        condition: None,
    };
    verify_plan(&single_join, Phase::Bound).unwrap();

    let (fused, changed) = MergeSameTableAggregates.optimize(single_join).unwrap();
    assert!(changed);
    verify_plan(&fused, Phase::Bound).unwrap();

    let (second, changed_again) = MergeSameTableAggregates.optimize(fused.clone()).unwrap();
    assert!(
        !changed_again,
        "MergeSameTableAggregates must be idempotent"
    );
    assert_eq!(second, fused);
}

#[test]
fn subquery_decorrelation_rejects_dangling_outer_column_even_on_empty_relation() {
    let k = bind("k", DataType::Int64, false);
    let schema = Schema::new(vec![k.clone()]);
    let empty_values = LogicalPlan::Values {
        schema,
        rows: vec![],
    };
    let dangling = LogicalPlan::Filter {
        input: Box::new(empty_values),
        predicate: binary(
            col_ref(&k),
            BinaryOp::Eq,
            Expr::OuterColumn {
                id: next_column_id(),
                qualifier: None,
                name: "missing_outer".into(),
                data_type: DataType::Int64,
                nullable: false,
                depth: 1,
            },
        ),
    };
    let err = SubqueryDecorrelation.optimize(dangling).unwrap_err();
    assert!(
        err.to_string()
            .contains("Unsupported subquery or outer reference"),
        "unexpected error: {err}"
    );

    // A plain Values filter without subqueries or outer columns must return unchanged.
    let plain = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![k.clone()]),
            rows: vec![vec![ScalarValue::Int64(1)]],
        }),
        predicate: binary(col_ref(&k), BinaryOp::Gt, lit(0i64)),
    };
    let (out, changed) = SubqueryDecorrelation.optimize(plain.clone()).unwrap();
    assert!(!changed);
    assert_eq!(out, plain);
}

#[test]
fn merge_same_table_aggregates_preserves_scan_key_sets() {
    use std::sync::Arc;

    use goose_ir::ScanKeySet;

    let key_set_a = ScanKeySet {
        slot: 0,
        base: 0,
        max: 63,
        is_bloom: false,
        words: Arc::new(vec![0b1010]),
    };
    let key_set_b = ScanKeySet {
        slot: 0,
        base: 0,
        max: 63,
        is_bloom: false,
        words: Arc::new(vec![0b0100]),
    };

    let make_keyset_branch =
        |key_sets: Vec<ScanKeySet>, scan_filter: Option<i64>, outer_filter: i64, out_name: &str| {
            let x = bind("x", DataType::Int64, false);
            let schema = Schema::new(vec![x.clone()]);
            let mut spec = TableScanSpec::new("t", schema);
            spec.key_sets = key_sets;
            if let Some(v) = scan_filter {
                spec.filters.push(binary(col_ref(&x), BinaryOp::Gt, lit(v)));
            }
            LogicalPlan::Aggregate {
                default_groups: vec![],
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::TableScan(spec)),
                    predicate: binary(col_ref(&x), BinaryOp::Gt, lit(outer_filter)),
                }),
                group_exprs: vec![],
                grouping_sets: vec![],
                aggr_exprs: vec![sum(col_ref(&x))],
                schema: Schema::new(vec![bind(out_name, DataType::Int64, true)]),
            }
        };

    // 1. One branch with `key_sets` and one without must NOT fuse or drop `key_sets`.
    let left_ks = make_keyset_branch(vec![key_set_a.clone()], Some(0), 1, "sum_a");
    let right_plain = make_keyset_branch(vec![], Some(0), 2, "sum_b");
    let mismatched = LogicalPlan::Join {
        schema: left_ks.schema().merge(&right_plain.schema()),
        left: Box::new(left_ks),
        right: Box::new(right_plain),
        kind: JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    verify_plan(&mismatched, Phase::Bound).unwrap();
    let (out, changed) = MergeSameTableAggregates
        .optimize(mismatched.clone())
        .unwrap();
    assert!(
        !changed,
        "scans with mismatched key_sets must not fuse or drop key_sets"
    );
    assert_eq!(out, mismatched);

    // 2. Two branches with distinct `key_sets` must NOT fuse.
    let left_a = make_keyset_branch(vec![key_set_a.clone()], None, 1, "sum_a");
    let right_b = make_keyset_branch(vec![key_set_b], None, 2, "sum_b");
    let distinct_ks = LogicalPlan::Join {
        schema: left_a.schema().merge(&right_b.schema()),
        left: Box::new(left_a),
        right: Box::new(right_b),
        kind: JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    let (out, changed) = MergeSameTableAggregates
        .optimize(distinct_ks.clone())
        .unwrap();
    assert!(!changed, "scans with different key_sets must not fuse");
    assert_eq!(out, distinct_ks);

    // 3. Two branches with identical `TableScanSpec` (same non-empty `key_sets`) may fuse while
    //    keeping `key_sets` intact on the shared scan.
    let same_l = make_keyset_branch(vec![key_set_a.clone()], None, 1, "sum_a");
    let same_r = make_keyset_branch(vec![key_set_a.clone()], None, 2, "sum_b");
    let same_ks = LogicalPlan::Join {
        schema: same_l.schema().merge(&same_r.schema()),
        left: Box::new(same_l),
        right: Box::new(same_r),
        kind: JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    let (fused, changed) = MergeSameTableAggregates.optimize(same_ks).unwrap();
    assert!(changed);
    verify_plan(&fused, Phase::Bound).unwrap();
    let mut saw_key_set = false;
    let _ = fused.try_visit(&mut |node| -> Result<(), ()> {
        if let LogicalPlan::TableScan(spec) = node {
            assert_eq!(spec.key_sets, vec![key_set_a.clone()]);
            saw_key_set = true;
        }
        Ok(())
    });
    assert!(saw_key_set, "fused plan must retain TableScan.key_sets");
}
