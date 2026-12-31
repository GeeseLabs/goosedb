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

//! Positive and negative transform-trace snapshot tests, `why-not` diagnostics,
//! per-pass verification linkage, and `WithCtes` algebraic facts rendering.

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::TraceOptions;
use goose_optimizer::VerifyStatus;
use goose_optimizer::rules::ConstantFolding;
use goose_optimizer::rules::PredicatePushdown;
use goose_optimizer::rules::ProjectionPruning;
use goose_optimizer::rules::SubqueryDecorrelation;
use goose_optimizer::test_utils::trace::display_tree_with_facts;

fn bound_scan(table: &str, cols: &[(u32, &str, DataType, bool)]) -> LogicalPlan {
    let fields = cols
        .iter()
        .map(|(id, name, dt, nullable)| {
            Field::new(*name, dt.clone(), *nullable).with_id(ColumnId(*id))
        })
        .collect();
    LogicalPlan::TableScan(TableScanSpec::new(table, Schema::new(fields)))
}

fn fresh_scan(table: &str, cols: &[(&str, DataType, bool)]) -> LogicalPlan {
    let fields = cols
        .iter()
        .map(|(name, dt, nullable)| {
            Field::new(*name, dt.clone(), *nullable).with_id(next_column_id())
        })
        .collect();
    LogicalPlan::TableScan(TableScanSpec::new(table, Schema::new(fields)))
}

#[test]
fn constant_case_folds_only_the_selected_arm() {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("ConstantFolding");
    for (name, hit) in [("case_hit", true), ("case_error", false)] {
        let fail = || binary(lit(1i64), BinaryOp::Mod, lit(0i64));
        let expr = Expr::Case {
            operand: Some(Box::new(lit(hit))),
            when_then: vec![(lit(false), fail()), (lit(true), lit(7i64))],
            else_expr: Some(Box::new(fail())),
            data_type: DataType::Int64,
        };
        let plan = LogicalPlan::Project {
            input: Box::new(bound_scan("t", &[(1, "x", DataType::Int64, false)])),
            exprs: vec![expr],
            schema: Schema::new(vec![
                Field::new("v", DataType::Int64, true).with_id(ColumnId(2)),
            ]),
        };
        let result = Optimizer::with_rules(vec![Box::new(ConstantFolding)], 1)
            .optimize_with_trace_options(plan, None, &options)
            .unwrap();
        assert!(
            !result.has_verify_errors(),
            "{:?}",
            result.first_verify_error()
        );
        assert_eq!(result.trace.iter().any(|pass| pass.changed), hit);
        insta::assert_snapshot!(name, result.render_trace(&options));
    }
}

#[test]
fn pushdown_preserves_projected_values() {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("PredicatePushdown");
    for (name, volatile) in [("project_column", false), ("project_random", true)] {
        // The alias shadows the nullable input used on the other side of the comparison.
        let scan = bound_scan(
            "t",
            &[
                (1, "x", DataType::Float64, false),
                (3, "r", DataType::Float64, true),
            ],
        );
        let threshold = col_ref(scan.schema().field(1));
        let value = if volatile {
            goose_ir::scalar_fn(ScalarFunc::Random, vec![])
        } else {
            col_ref(scan.schema().field(0))
        };
        let r = Field::new("r", DataType::Float64, false).with_id(ColumnId(2));
        let limit = Field::new("lim", DataType::Float64, true).with_id(ColumnId(4));
        let plan = LogicalPlan::Filter {
            predicate: col_ref(&r)
                .gt(lit(0.5))
                .and(col_ref(&r).gt(col_ref(&limit))),
            input: Box::new(LogicalPlan::Project {
                input: Box::new(scan),
                exprs: vec![value, threshold],
                schema: Schema::new(vec![r, limit]),
            }),
        };
        let result = Optimizer::with_rules(vec![Box::new(PredicatePushdown)], 1)
            .optimize_with_trace_options(plan, None, &options)
            .unwrap();
        assert!(!result.has_verify_errors());
        assert_eq!(result.trace.iter().any(|pass| pass.changed), !volatile);
        insta::assert_snapshot!(name, result.render_trace(&options));
    }
}

#[test]
fn positive_equivalence_and_pushdown_trace_snapshot() {
    let left = bound_scan(
        "orders",
        &[
            (1, "o_id", DataType::Int64, false),
            (2, "o_cust", DataType::Int64, true),
            (3, "o_extra", DataType::Utf8, true),
        ],
    );
    let right = bound_scan(
        "customers",
        &[
            (4, "c_id", DataType::Int64, false),
            (5, "c_tier", DataType::Int64, true),
        ],
    );
    let o_cust = col_with_id(ColumnId(2), None, "o_cust", DataType::Int64);
    let c_id = col_with_id(ColumnId(4), None, "c_id", DataType::Int64);
    let c_tier = col_with_id(ColumnId(5), None, "c_tier", DataType::Int64);

    let join_schema = left.schema().merge(&right.schema());
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(o_cust.clone().eq(c_id.clone())),
        schema: join_schema,
    };
    let filtered = LogicalPlan::Filter {
        input: Box::new(join),
        predicate: o_cust
            .clone()
            .eq(lit(42_i64))
            .and(c_tier.clone().gt(lit(5_i64))),
    };
    let projected = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![
            col_with_id(ColumnId(1), None, "o_id", DataType::Int64),
            c_id,
        ],
        schema: Schema::new(vec![
            Field::new("o_id", DataType::Int64, false).with_id(ColumnId(1)),
            Field::new("c_id", DataType::Int64, false).with_id(ColumnId(4)),
        ]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(projected, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    assert_eq!(result.initial_verify, VerifyStatus::Ok);
    assert_eq!(result.final_verify, VerifyStatus::Ok);

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("== Initial Logical Plan == [verify: ok]"));
    assert!(rendered.contains("EquivalencePropagation (APPLIED) [verify: ok]"));
    assert!(rendered.contains("PredicatePushdown (APPLIED) [verify: ok]"));
    assert!(rendered.contains("facts:"));
    assert!(rendered.contains("== Final Logical Plan == [verify: ok]"));

    insta::assert_snapshot!("positive_equivalence_and_pushdown", rendered);
}

#[test]
fn negative_guard_why_not_left_join_without_unique_key_snapshot() {
    let left = bound_scan("l", &[(1, "k", DataType::Int64, false)]);
    let right = bound_scan(
        "r",
        &[
            (2, "rk", DataType::Int64, true),
            (3, "rv", DataType::Int64, true),
        ],
    );
    let k = col_with_id(ColumnId(1), None, "k", DataType::Int64);
    let rk = col_with_id(ColumnId(2), None, "rk", DataType::Int64);
    let join_schema = left.schema().merge(&right.schema());
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(k.clone().eq(rk)),
        schema: join_schema,
    };
    let projected = LogicalPlan::Project {
        input: Box::new(join),
        exprs: vec![k],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
        ]),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("JoinReductions");
    let result = Optimizer::new()
        .optimize_with_trace_options(projected, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors());
    assert!(
        result
            .trace
            .iter()
            .filter(|e| e.rule_name == "JoinReductions")
            .all(|e| !e.changed),
        "JoinReductions must not eliminate a LEFT JOIN without proven uniqueness on right key"
    );

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("JoinReductions (unchanged) -- why-not:"));
    assert!(rendered.contains("no unique keys proven"));

    insta::assert_snapshot!("negative_guard_join_reductions_why_not", rendered);
}

#[test]
fn skipped_rule_is_recorded_with_why_not_and_all_passes() {
    let scan = bound_scan("t", &[(1, "a", DataType::Int64, false)]);
    let a = col_with_id(ColumnId(1), None, "a", DataType::Int64);
    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: a.gt(lit(10_i64)),
    };

    let options = TraceOptions::default()
        .with_all_passes(true)
        .with_why_not("PredicatePushdown");
    let result = Optimizer::new()
        .without_rule("PredicatePushdown")
        .optimize_with_trace_options(filtered, None, &options)
        .unwrap();

    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("PredicatePushdown (skipped) -- why-not: skipped via --without-rule"),
        "expected skipped why-not line:\n{rendered}"
    );
    // Filter remains above TableScan because PredicatePushdown was skipped.
    assert!(matches!(result.plan, LogicalPlan::Filter { .. }));
}

struct CorruptTypeRule;

impl OptimizerRule for CorruptTypeRule {
    fn name(&self) -> &'static str {
        "CorruptTypeRule"
    }

    fn optimize_with_memo_id(
        &self,
        mut plan: LogicalPlan,
        root_id: goose_ir::memo::PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        _memo: &mut goose_ir::memo::PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<goose_ir::memo::PlanId>), IrError> {
        let LogicalPlan::Filter { predicate, .. } = &mut plan else {
            return Ok((plan, false, Some(root_id)));
        };
        // Deliberately write a mismatched stored column type (Utf8 vs Int64) to trigger verifier.
        let bad_col = Expr::Column {
            id: ColumnId(1),
            qualifier: None,
            name: "a".to_owned(),
            data_type: DataType::Utf8,
        };
        *predicate = bad_col.eq(lit(1_i64));
        Ok((plan, true, None))
    }
}

struct NeverReachedRule;

impl OptimizerRule for NeverReachedRule {
    fn name(&self) -> &'static str {
        "NeverReachedRule"
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: goose_ir::memo::PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        _memo: &mut goose_ir::memo::PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<goose_ir::memo::PlanId>), IrError> {
        Ok((plan, false, Some(root_id)))
    }
}

#[test]
fn per_pass_verifier_attributes_failure_and_halts_on_first_error() {
    let scan = bound_scan("t", &[(1, "a", DataType::Int64, false)]);
    let a = col_with_id(ColumnId(1), None, "a", DataType::Int64);
    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: a.eq(lit(1_i64)),
    };

    let optimizer = Optimizer::with_rules(
        vec![Box::new(CorruptTypeRule), Box::new(NeverReachedRule)],
        2,
    );
    let options = TraceOptions::default()
        .with_all_passes(true)
        .with_verify(true)
        .with_stop_on_verify_error(true);
    let result = optimizer
        .optimize_with_trace_options(filtered, None, &options)
        .unwrap();

    assert!(result.has_verify_errors());
    let (offending, msg) = result.first_verify_error().expect("verify error expected");
    assert_eq!(offending, "CorruptTypeRule");
    assert!(!msg.is_empty());
    assert_eq!(
        result.trace.len(),
        1,
        "stop_on_verify_error must halt before NeverReachedRule"
    );

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("CorruptTypeRule (APPLIED) [verify: ERROR:"));
    assert!(!rendered.contains("NeverReachedRule"));
}

#[test]
fn with_ctes_facts_tree_renders_and_propagates_cte_properties() {
    let scan = bound_scan("t", &[(1, "x", DataType::Int64, true)]);
    let x = col_with_id(ColumnId(1), None, "x", DataType::Int64);
    let cte_plan = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: x.eq(lit(7_i64)),
    };
    let consumer_schema = Schema::new(vec![
        Field::new("x", DataType::Int64, true).with_id(ColumnId(2)),
    ]);
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 99,
            plan: cte_plan,
            materialized: false,
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 99,
            schema: consumer_schema,
        }),
    };

    let tree = display_tree_with_facts(&plan);
    assert!(tree.contains("WithCtes"), "{tree}");
    assert!(tree.contains("├─ CTE 1:"), "{tree}");
    assert!(tree.contains("└─ Body:"), "{tree}");
    assert!(tree.contains("const={x=7}"), "{tree}");
    assert!(tree.contains("not_null=[x]"), "{tree}");
}

#[test]
fn positive_cte_ref_ssa_self_join_equivalence_snapshot() {
    let cte_plan = bound_scan(
        "t",
        &[
            (1, "k", DataType::Int64, true),
            (2, "v", DataType::Int64, true),
        ],
    );
    let c1_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true)
            .with_id(ColumnId(10))
            .with_qualifier("c1"),
        Field::new("v", DataType::Int64, true)
            .with_id(ColumnId(11))
            .with_qualifier("c1"),
    ]);
    let c2_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true)
            .with_id(ColumnId(20))
            .with_qualifier("c2"),
        Field::new("v", DataType::Int64, true)
            .with_id(ColumnId(21))
            .with_qualifier("c2"),
    ]);
    let c1 = LogicalPlan::CteRef {
        id: 1,
        schema: c1_schema.clone(),
    };
    let c2 = LogicalPlan::CteRef {
        id: 1,
        schema: c2_schema.clone(),
    };
    let c1_k = col_with_id(ColumnId(10), Some("c1".into()), "k", DataType::Int64);
    let c2_k = col_with_id(ColumnId(20), Some("c2".into()), "k", DataType::Int64);
    let c2_v = col_with_id(ColumnId(21), Some("c2".into()), "v", DataType::Int64);
    let join = LogicalPlan::Join {
        left: Box::new(c1),
        right: Box::new(c2),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(c1_k.clone().eq(c2_k)),
        schema: c1_schema.merge(&c2_schema),
    };
    let filtered = LogicalPlan::Filter {
        input: Box::new(join),
        predicate: c1_k.clone().eq(lit(7_i64)),
    };
    let body = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![c1_k, c2_v],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, true)
                .with_id(ColumnId(10))
                .with_qualifier("c1"),
            Field::new("v", DataType::Int64, true)
                .with_id(ColumnId(21))
                .with_qualifier("c2"),
        ]),
    };
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            plan: cte_plan,
            materialized: true,
        }],
        body: Box::new(body),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("EquivalencePropagation (APPLIED) [verify: ok]"));
    assert!(rendered.contains("const={k=7}"));
    insta::assert_snapshot!("positive_cte_ref_ssa_self_join_equivalence", rendered);
}

#[test]
fn negative_guard_cte_ref_ssa_isolated_unfiltered_sibling_snapshot() {
    let cte_plan = bound_scan(
        "t",
        &[
            (1, "k", DataType::Int64, false),
            (2, "v", DataType::Int64, true),
        ],
    );
    let c1_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(10)),
        Field::new("v", DataType::Int64, true).with_id(ColumnId(11)),
    ]);
    let c2_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(20)),
        Field::new("v", DataType::Int64, true).with_id(ColumnId(21)),
    ]);
    let c1 = LogicalPlan::CteRef {
        id: 1,
        schema: c1_schema.clone(),
    };
    let c2 = LogicalPlan::CteRef {
        id: 1,
        schema: c2_schema,
    };
    let c1_v = col_with_id(ColumnId(11), None, "v", DataType::Int64);
    let filtered_c1 = LogicalPlan::Filter {
        input: Box::new(c1),
        predicate: c1_v.gt(lit(100_i64)),
    };
    let union = LogicalPlan::Union {
        inputs: vec![filtered_c1, c2],
        schema: c1_schema,
    };
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            plan: cte_plan,
            materialized: true,
        }],
        body: Box::new(union),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("PredicatePushdown");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    // CTE definition must remain unfiltered because the second CteRef consumer has no filter.
    let LogicalPlan::WithCtes { ctes, .. } = &result.plan else {
        panic!("expected WithCtes, got:\n{}", result.plan.display_tree());
    };
    assert!(
        matches!(ctes[0].plan, LogicalPlan::TableScan(ref ts) if ts.filters.is_empty()),
        "filtered sibling must not leak predicate into shared CTE definition:\n{}",
        result.plan.display_tree()
    );

    let rendered = result.render_trace(&options);
    insta::assert_snapshot!("negative_guard_cte_ref_ssa_isolated_sibling", rendered);
}

#[test]
fn positive_same_name_distinct_column_ids_pushdown_and_pruning_snapshot() {
    let left = bound_scan(
        "a",
        &[
            (1, "k", DataType::Int64, false),
            (2, "v", DataType::Int64, true),
            (5, "unused_a", DataType::Int64, true),
        ],
    );
    let right = bound_scan(
        "b",
        &[
            (3, "k", DataType::Int64, false),
            (4, "v", DataType::Int64, true),
            (6, "unused_b", DataType::Int64, true),
        ],
    );
    let a_k = col_with_id(ColumnId(1), None, "k", DataType::Int64);
    let a_v = col_with_id(ColumnId(2), None, "v", DataType::Int64);
    let b_k = col_with_id(ColumnId(3), None, "k", DataType::Int64);
    let b_v = col_with_id(ColumnId(4), None, "v", DataType::Int64);
    let join = LogicalPlan::Join {
        left: Box::new(left.clone()),
        right: Box::new(right.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(a_k.clone().eq(b_k)),
        schema: left.schema().merge(&right.schema()),
    };
    let filtered = LogicalPlan::Filter {
        input: Box::new(join),
        predicate: a_v.eq(lit(10_i64)),
    };
    let projected = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![a_k, b_v],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
            Field::new("v", DataType::Int64, true).with_id(ColumnId(4)),
        ]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(projected, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("PredicatePushdown (APPLIED) [verify: ok]"));
    assert!(rendered.contains("ProjectionPruning (APPLIED) [verify: ok]"));
    insta::assert_snapshot!(
        "positive_same_name_distinct_column_ids_pushdown_and_pruning",
        rendered
    );
}

#[test]
fn negative_guard_same_name_distinct_column_ids_left_join_snapshot() {
    let left = bound_scan(
        "a",
        &[
            (1, "k", DataType::Int64, false),
            (2, "v", DataType::Int64, false),
        ],
    );
    let right = bound_scan(
        "b",
        &[
            (3, "k", DataType::Int64, false),
            (4, "v", DataType::Int64, true),
        ],
    );
    let a_k = col_with_id(ColumnId(1), None, "k", DataType::Int64);
    let b_k = col_with_id(ColumnId(3), None, "k", DataType::Int64);
    let b_v = col_with_id(ColumnId(4), None, "v", DataType::Int64);
    let join_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("v", DataType::Int64, false).with_id(ColumnId(2)),
        Field::new("k", DataType::Int64, true).with_id(ColumnId(3)),
        Field::new("v", DataType::Int64, true).with_id(ColumnId(4)),
    ]);
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(a_k.clone().eq(b_k)),
        schema: join_schema,
    };
    let filtered = LogicalPlan::Filter {
        input: Box::new(join),
        predicate: goose_ir::is_null(b_v.clone()),
    };
    let projected = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![a_k, b_v],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
            Field::new("v", DataType::Int64, true).with_id(ColumnId(4)),
        ]),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("JoinReductions");
    let result = Optimizer::new()
        .optimize_with_trace_options(projected, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    // b.v#4 IS NULL must NOT be folded to false using a.v#2's non-nullability despite identical
    // name "v".
    assert!(
        !result.plan.is_empty_values(),
        "must not confuse b.v#4 with non-null a.v#2:\n{}",
        result.plan.display_tree()
    );

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("JoinReductions (unchanged) -- why-not:"));
    insta::assert_snapshot!(
        "negative_guard_same_name_distinct_column_ids_left_join",
        rendered
    );
}

#[test]
fn positive_ordered_limit_union_pushdown_and_empty_values_collapse() {
    let live_a = bound_scan(
        "live_a",
        &[
            (1, "k", DataType::Int64, false),
            (2, "v", DataType::Int64, true),
        ],
    );
    let live_b = bound_scan(
        "live_b",
        &[
            (3, "k", DataType::Int64, false),
            (4, "v", DataType::Int64, true),
        ],
    );
    let dead_c = bound_scan(
        "dead_c",
        &[
            (5, "k", DataType::Int64, false),
            (6, "v", DataType::Int64, true),
        ],
    );
    let c_k = col_with_id(ColumnId(5), None, "k", DataType::Int64);
    let dead_branch = LogicalPlan::Filter {
        input: Box::new(dead_c),
        predicate: c_k.clone().gt(lit(10_i64)).and(c_k.lt(lit(5_i64))),
    };

    let union_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(7)),
        Field::new("v", DataType::Int64, true).with_id(ColumnId(8)),
    ]);
    let u_k = col_with_id(ColumnId(7), None, "k", DataType::Int64);
    let union = LogicalPlan::Union {
        inputs: vec![live_a, live_b, dead_branch],
        schema: union_schema,
    };
    let sorted = LogicalPlan::Sort {
        input: Box::new(union),
        exprs: vec![SortExpr::new(u_k.clone(), false, true)],
    };
    let projected = LogicalPlan::Project {
        input: Box::new(sorted),
        exprs: vec![u_k],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(9)),
        ]),
    };
    let plan = LogicalPlan::Limit {
        input: Box::new(projected),
        skip: 0,
        fetch: Some(5),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    let mut branch_ordered_limits = 0usize;
    result
        .plan
        .try_visit(&mut |p| {
            if let LogicalPlan::Limit {
                input,
                skip: 0,
                fetch: Some(5),
            } = p
                && let LogicalPlan::Sort { input: src, .. } = input.as_ref()
                && matches!(src.as_ref(), LogicalPlan::TableScan(_))
            {
                branch_ordered_limits += 1;
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(
        branch_ordered_limits,
        2,
        "expected pushed Limit(Sort) on both surviving UnionAll branches:\n{}",
        result.plan.display_tree()
    );

    let rendered = result.render_trace(&options);
    insta::assert_snapshot!(
        "positive_ordered_limit_union_pushdown_and_empty_values_collapse",
        rendered
    );
}

#[test]
fn negative_guard_fallible_zero_limit_sort_blocks_pushdown() {
    let a = bound_scan("a", &[(1, "k", DataType::Int64, false)]);
    let b = bound_scan("b", &[(2, "k", DataType::Int64, false)]);
    let union_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(3)),
    ]);
    let u_k = col_with_id(ColumnId(3), None, "k", DataType::Int64);
    let union = LogicalPlan::Union {
        inputs: vec![a, b],
        schema: union_schema,
    };
    let sorted = LogicalPlan::Sort {
        input: Box::new(union),
        exprs: vec![SortExpr::new(
            binary(lit(1_i64), BinaryOp::Div, u_k),
            true,
            false,
        )],
    };
    let plan = LogicalPlan::Limit {
        input: Box::new(sorted),
        skip: 0,
        fetch: Some(0),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("LimitPushdown");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    let mut limit_count = 0usize;
    result
        .plan
        .try_visit(&mut |p| {
            if matches!(p, LogicalPlan::Limit { .. }) {
                limit_count += 1;
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(
        limit_count,
        1,
        "fallible LIMIT 0 over Sort must not push Limit into UnionAll branches:\n{}",
        result.plan.display_tree()
    );

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("LimitPushdown (unchanged) -- why-not:"));
    insta::assert_snapshot!(
        "negative_guard_fallible_zero_limit_sort_blocks_pushdown",
        rendered
    );
}

#[test]
fn positive_desugared_distinct_filter_pushdown_and_dedup_elision() {
    let scan = bound_scan(
        "events",
        &[
            (1, "k", DataType::Int64, false),
            (2, "v", DataType::Int64, true),
        ],
    );
    let inner_distinct = LogicalPlan::distinct(scan);
    let outer_distinct = LogicalPlan::distinct(inner_distinct);
    let k = col_with_id(ColumnId(1), None, "k", DataType::Int64);
    let plan = LogicalPlan::Filter {
        input: Box::new(outer_distinct),
        predicate: k.gt(lit(10_i64)),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    let mut agg_count = 0usize;
    result
        .plan
        .try_visit(&mut |p| {
            if matches!(p, LogicalPlan::Aggregate { .. }) {
                agg_count += 1;
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(
        agg_count,
        1,
        "redundant outer DISTINCT aggregate must be elided leaving 1 Aggregate:\n{}",
        result.plan.display_tree()
    );

    let rendered = result.render_trace(&options);
    insta::assert_snapshot!(
        "positive_desugared_distinct_filter_pushdown_and_dedup_elision",
        rendered
    );
}

#[test]
fn negative_guard_distinct_non_substitutable_float_and_zero_col_empty() {
    // 1. Zero-column DISTINCT over an empty relation desugars to Limit(1) (never a global scalar
    //    Aggregate that would synthesize 1 row) and collapses to 0 rows.
    let zero_col_distinct = LogicalPlan::distinct(LogicalPlan::empty(Schema::empty()));
    assert!(matches!(
        zero_col_distinct,
        LogicalPlan::Limit {
            skip: 0,
            fetch: Some(1),
            ..
        }
    ));
    let zero_col_opt = Optimizer::new().optimize(zero_col_distinct).unwrap();
    assert!(
        zero_col_opt.is_empty_values(),
        "zero-column empty DISTINCT must stay empty:\n{}",
        zero_col_opt.display_tree()
    );

    // 2. Float64 is not representation-substitutable (-0.0 vs +0.0 / NaN), so RedundantElimination
    //    must NOT elide a nested DISTINCT Aggregate on Float64.
    let scan = bound_scan("measurements", &[(1, "x", DataType::Float64, false)]);
    let plan = LogicalPlan::distinct(LogicalPlan::distinct(scan));

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("RedundantElimination");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    let mut agg_count = 0usize;
    result
        .plan
        .try_visit(&mut |p| {
            if matches!(p, LogicalPlan::Aggregate { .. }) {
                agg_count += 1;
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(
        agg_count,
        2,
        "non-substitutable Float64 DISTINCT aggregate must not be elided:\n{}",
        result.plan.display_tree()
    );

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("RedundantElimination (unchanged) -- why-not:"));
    insta::assert_snapshot!(
        "negative_guard_distinct_non_substitutable_float_and_zero_col_empty",
        rendered
    );
}

#[test]
fn positive_asof_join_left_predicate_pushdown_and_pruning() {
    let left = bound_scan(
        "quotes",
        &[
            (1, "sym", DataType::Int64, false),
            (2, "ts", DataType::Int64, false),
            (3, "id", DataType::Int64, false),
            (4, "unused_l", DataType::Int64, false),
        ],
    );
    let right = bound_scan(
        "ticks",
        &[
            (5, "r_sym", DataType::Int64, false),
            (6, "r_ts", DataType::Int64, false),
            (7, "price", DataType::Int64, false),
            (8, "unused_r", DataType::Int64, false),
        ],
    );
    let ls = left.schema();
    let rs = right.schema();
    let join_schema = Schema::new(goose_ir::JoinType::Left.output_columns(
        ls.fields.clone(),
        rs.fields.clone(),
        |f| f.nullable = true,
    ));
    let asof = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::asof(
            goose_ir::AsofJoinType::Left,
            col_with_id(ColumnId(2), None, "ts", DataType::Int64),
            col_with_id(ColumnId(6), None, "r_ts", DataType::Int64),
            goose_ir::AsofMatchOp::GtEq,
        ),
        condition: Some(
            col_with_id(ColumnId(1), None, "sym", DataType::Int64).eq(col_with_id(
                ColumnId(5),
                None,
                "r_sym",
                DataType::Int64,
            )),
        ),
        schema: join_schema.clone(),
    };
    let filtered = LogicalPlan::Filter {
        input: Box::new(asof),
        predicate: col_with_id(ColumnId(1), None, "sym", DataType::Int64).gt(lit(10_i64)),
    };
    let plan = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![
            col_with_id(ColumnId(3), None, "id", DataType::Int64),
            col_with_id(ColumnId(7), None, "price", DataType::Int64),
        ],
        schema: Schema::new(vec![
            join_schema.field(2).clone(),
            join_schema.field(6).clone(),
        ]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let tree = result.plan.display_tree();
    assert!(
        tree.contains("AsofJoin (Left)"),
        "ASOF join kind must be preserved:\n{tree}"
    );
    assert!(
        !tree.contains("unused_l") && !tree.contains("unused_r"),
        "unused columns must be pruned on both ASOF inputs:\n{tree}"
    );
    let rendered = result.render_trace(&options);
    insta::assert_snapshot!(
        "positive_asof_join_left_predicate_pushdown_and_pruning",
        rendered
    );
}

#[test]
fn negative_guard_asof_join_blocks_right_filter_pushdown_and_reorder() {
    let left = bound_scan(
        "quotes",
        &[
            (1, "sym", DataType::Int64, false),
            (2, "ts", DataType::Int64, false),
        ],
    );
    let right = bound_scan(
        "ticks",
        &[
            (3, "r_sym", DataType::Int64, false),
            (4, "r_ts", DataType::Int64, false),
            (5, "price", DataType::Int64, false),
        ],
    );
    let join_schema = left.schema().merge(&right.schema());
    let asof = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::asof(
            goose_ir::AsofJoinType::Inner,
            col_with_id(ColumnId(2), None, "ts", DataType::Int64),
            col_with_id(ColumnId(4), None, "r_ts", DataType::Int64),
            goose_ir::AsofMatchOp::GtEq,
        ),
        condition: Some(
            col_with_id(ColumnId(1), None, "sym", DataType::Int64).eq(col_with_id(
                ColumnId(3),
                None,
                "r_sym",
                DataType::Int64,
            )),
        ),
        schema: join_schema,
    };
    let plan = LogicalPlan::Filter {
        input: Box::new(asof),
        predicate: col_with_id(ColumnId(5), None, "price", DataType::Int64).gt(lit(100_i64)),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("PredicatePushdown");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    // Right-side predicate MUST stay above the ASOF join so closest-timestamp selection is
    // unchanged.
    assert!(
        matches!(result.plan, LogicalPlan::Filter { .. }),
        "right-side filter must remain above AsofJoin:\n{}",
        result.plan.display_tree()
    );
    let rendered = result.render_trace(&options);
    assert!(rendered.contains("PredicatePushdown (unchanged) -- why-not:"));
    insta::assert_snapshot!(
        "negative_guard_asof_join_blocks_right_filter_pushdown_and_reorder",
        rendered
    );
}

#[test]
fn positive_desugared_intersect_mirrored_filter_and_distinct_elision() {
    let left_base = bound_scan(
        "changes",
        &[
            (1, "k", DataType::Int64, true),
            (2, "v", DataType::Int64, true),
        ],
    );
    let left_distinct = LogicalPlan::distinct(left_base);
    let right = bound_scan(
        "prior",
        &[
            (3, "rk", DataType::Int64, true),
            (4, "rv", DataType::Int64, true),
        ],
    );
    let ls = left_distinct.schema();
    let rs = right.schema();
    let key_filter = goose_ir::binary(
        col_with_id(ColumnId(1), None, "k", DataType::Int64),
        BinaryOp::IsNotDistinctFrom,
        col_with_id(ColumnId(3), None, "rk", DataType::Int64),
    )
    .and(goose_ir::binary(
        col_with_id(ColumnId(2), None, "v", DataType::Int64),
        BinaryOp::IsNotDistinctFrom,
        col_with_id(ColumnId(4), None, "rv", DataType::Int64),
    ));
    let join = LogicalPlan::Join {
        left: Box::new(left_distinct),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: Some(key_filter),
        schema: ls.clone(),
    };
    let out_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true).with_id(ColumnId(5)),
        Field::new("v", DataType::Int64, true).with_id(ColumnId(6)),
    ]);
    let intersect = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(join),
        group_exprs: vec![
            col_with_id(ColumnId(1), None, "k", DataType::Int64),
            col_with_id(ColumnId(2), None, "v", DataType::Int64),
        ],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: out_schema,
    };
    let k_out = col_with_id(ColumnId(5), None, "k", DataType::Int64);
    let plan = LogicalPlan::Filter {
        input: Box::new(intersect),
        predicate: goose_ir::is_null(k_out.clone()).or(k_out.lte(lit(4_i64))),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    // Filter must reach BOTH scans (`changes` and `prior`), and only 1 distinct aggregate remains
    // (the redundant post-join distinct is elided because `left` is already unique).
    let mut distinct_aggs = 0usize;
    let mut scan_filters = 0usize;
    result
        .plan
        .try_visit(&mut |node| -> Result<(), ()> {
            if node.is_distinct_aggregate() {
                distinct_aggs += 1;
            }
            if let LogicalPlan::TableScan(spec) = node
                && !spec.filters.is_empty()
            {
                scan_filters += 1;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(distinct_aggs, 1, "redundant outer distinct must be elided");
    assert_eq!(
        scan_filters,
        2,
        "filter must push into both changes and prior:\n{}",
        result.plan.display_tree()
    );
    let _ = rs;
    insta::assert_snapshot!(
        "positive_desugared_intersect_mirrored_filter_and_distinct_elision",
        result.render_trace(&options)
    );
}

#[test]
fn negative_guard_null_safe_anti_join_blocks_float_signed_zero_mirror() {
    let left = bound_scan(
        "a",
        &[
            (1, "k", DataType::Int64, true),
            (2, "f", DataType::Float64, true),
        ],
    );
    let right = bound_scan(
        "b",
        &[
            (3, "rk", DataType::Int64, true),
            (4, "rf", DataType::Float64, true),
        ],
    );
    let ls = left.schema();
    let key_filter = goose_ir::binary(
        col_with_id(ColumnId(1), None, "k", DataType::Int64),
        BinaryOp::IsNotDistinctFrom,
        col_with_id(ColumnId(3), None, "rk", DataType::Int64),
    )
    .and(goose_ir::binary(
        col_with_id(ColumnId(2), None, "f", DataType::Float64),
        BinaryOp::IsNotDistinctFrom,
        col_with_id(ColumnId(4), None, "rf", DataType::Float64),
    ));
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
        condition: Some(key_filter),
        schema: ls,
    };
    let except = LogicalPlan::distinct(join);
    let plan = LogicalPlan::Filter {
        input: Box::new(except),
        predicate: goose_ir::cast(
            col_with_id(ColumnId(2), None, "f", DataType::Float64),
            DataType::Utf8,
        )
        .eq(lit("-0")),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("PredicatePushdown");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    assert!(
        matches!(result.plan, LogicalPlan::Filter { .. }),
        "Float64 signed-zero filter must stay above desugared EXCEPT:\n{}",
        result.plan.display_tree()
    );
    let rendered = result.render_trace(&options);
    assert!(rendered.contains("PredicatePushdown (unchanged) -- why-not:"));
    insta::assert_snapshot!(
        "negative_guard_null_safe_anti_join_blocks_float_signed_zero_mirror",
        rendered
    );
}

#[test]
fn positive_grouping_sets_pruning_and_invariant_key_pushdown() {
    let scan = bound_scan(
        "t",
        &[
            (1, "a", DataType::Int64, false),
            (2, "b", DataType::Int64, false),
        ],
    );
    let agg_schema = Schema::new(vec![
        Field::new("a", DataType::Int64, true).with_id(ColumnId(1)),
        Field::new("b", DataType::Int64, true).with_id(ColumnId(2)),
        Field::new("gid", DataType::Int64, false).with_id(ColumnId(3)),
        Field::new("cnt", DataType::Int64, false).with_id(ColumnId(4)),
    ]);
    let rollup = LogicalPlan::Aggregate {
        input: Box::new(scan),
        group_exprs: vec![
            col_with_id(ColumnId(1), None, "a", DataType::Int64),
            col_with_id(ColumnId(2), None, "b", DataType::Int64),
        ],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0, 1],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![0],
            },
            goose_ir::GroupingSet {
                id: 2,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![goose_ir::count_star()],
        default_groups: vec![vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(2),
        ]],
        schema: agg_schema,
    };
    let plan = LogicalPlan::Filter {
        input: Box::new(rollup),
        predicate: col_with_id(ColumnId(1), None, "a", DataType::Int64).eq(lit(5_i64)),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let LogicalPlan::Aggregate {
        grouping_sets,
        default_groups,
        input,
        ..
    } = &result.plan
    else {
        panic!(
            "expected filter pushed below grouping-set aggregate:\n{}",
            result.plan.display_tree()
        );
    };
    assert!(default_groups.is_empty(), "grand-total default must prune");
    assert_eq!(
        grouping_sets.len(),
        2,
        "empty grouping set must prune (3 -> 2)"
    );
    assert!(
        input.any_expr(
            &mut |e| e == &col_with_id(ColumnId(1), None, "a", DataType::Int64).eq(lit(5_i64))
        ),
        "invariant key predicate `a = 5` must push down to scan:\n{}",
        result.plan.display_tree()
    );
    insta::assert_snapshot!(
        "positive_grouping_sets_pruning_and_invariant_key_pushdown",
        result.render_trace(&options)
    );
}

#[test]
fn negative_guard_grouping_sets_blocks_non_invariant_null_pushdown() {
    let scan = bound_scan(
        "t",
        &[
            (1, "a", DataType::Int64, true),
            (2, "b", DataType::Int64, true),
        ],
    );
    let agg_schema = Schema::new(vec![
        Field::new("a", DataType::Int64, true).with_id(ColumnId(1)),
        Field::new("b", DataType::Int64, true).with_id(ColumnId(2)),
        Field::new("gid", DataType::Int64, false).with_id(ColumnId(3)),
        Field::new("cnt", DataType::Int64, false).with_id(ColumnId(4)),
    ]);
    let rollup = LogicalPlan::Aggregate {
        input: Box::new(scan),
        group_exprs: vec![
            col_with_id(ColumnId(1), None, "a", DataType::Int64),
            col_with_id(ColumnId(2), None, "b", DataType::Int64),
        ],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0, 1],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![0],
            },
            goose_ir::GroupingSet {
                id: 2,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![goose_ir::count_star()],
        default_groups: vec![vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(2),
        ]],
        schema: agg_schema,
    };
    let plan = LogicalPlan::Filter {
        input: Box::new(rollup),
        predicate: goose_ir::is_null(col_with_id(ColumnId(2), None, "b", DataType::Int64)),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("PredicatePushdown");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let LogicalPlan::Filter { input, .. } = &result.plan else {
        panic!(
            "b IS NULL must remain above ROLLUP aggregate:\n{}",
            result.plan.display_tree()
        );
    };
    let LogicalPlan::Aggregate {
        grouping_sets,
        default_groups,
        ..
    } = input.as_ref()
    else {
        panic!("expected aggregate under filter");
    };
    assert_eq!(grouping_sets.len(), 3, "no grouping set may be pruned");
    assert_eq!(default_groups.len(), 1, "default group must remain");
    let rendered = result.render_trace(&options);
    assert!(rendered.contains("PredicatePushdown (unchanged) -- why-not:"));
    insta::assert_snapshot!(
        "negative_guard_grouping_sets_blocks_non_invariant_null_pushdown",
        rendered
    );
}

#[test]
fn positive_unified_join_condition_splits_equi_keys_and_pushes_single_side_filter() {
    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("lx", DataType::Int64, false).with_id(ColumnId(2)),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false).with_id(ColumnId(3)),
        Field::new("ry", DataType::Int64, false).with_id(ColumnId(4)),
    ]);
    let join_schema = left_schema.merge(&right_schema);
    let left = LogicalPlan::TableScan(TableScanSpec::new("l", left_schema));
    let right = LogicalPlan::TableScan(TableScanSpec::new("r", right_schema));
    let lk = col_with_id(ColumnId(1), None, "lk", DataType::Int64);
    let lx = col_with_id(ColumnId(2), None, "lx", DataType::Int64);
    let rk = col_with_id(ColumnId(3), None, "rk", DataType::Int64);
    let ry = col_with_id(ColumnId(4), None, "ry", DataType::Int64);

    let plan = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(lk.clone().eq(rk).and(lk.gt(lit(5_i64))).and(lx.lt(ry))),
        schema: join_schema,
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let tree = result.plan.display_tree();
    assert!(
        tree.contains("on=[lk = rk]") && tree.contains("filter=(lx < ry)"),
        "expected derived equi-key and residual preserved in display:\n{tree}"
    );
    let LogicalPlan::Join { left, right, .. } = &result.plan else {
        panic!("expected join root:\n{tree}");
    };
    assert!(
        matches!(
            left.as_ref(),
            LogicalPlan::Filter { input, .. }
                if matches!(input.as_ref(), LogicalPlan::TableScan(s) if !s.filters.is_empty())
        ),
        "single-side conjunct lk > 5 should push to left scan:\n{tree}"
    );
    assert!(
        matches!(
            right.as_ref(),
            LogicalPlan::Filter { input, .. }
                if matches!(input.as_ref(), LogicalPlan::TableScan(s) if !s.filters.is_empty())
        ),
        "equi-key lk = rk should propagate rk > 5 to right scan:\n{tree}"
    );
    let rendered = result.render_trace(&options);
    insta::assert_snapshot!(
        "positive_unified_join_condition_splits_equi_keys_and_pushes_single_side_filter",
        rendered
    );
}

#[test]
fn negative_guard_join_condition_fallible_prefix_blocks_key_hoist() {
    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("lv", DataType::Int64, false).with_id(ColumnId(2)),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false).with_id(ColumnId(3)),
        Field::new("rd", DataType::Int64, false).with_id(ColumnId(4)),
    ]);
    let join_schema = left_schema.merge(&right_schema);
    let left = LogicalPlan::TableScan(TableScanSpec::new("l", left_schema));
    let right = LogicalPlan::TableScan(TableScanSpec::new("r", right_schema));
    let lk = col_with_id(ColumnId(1), None, "lk", DataType::Int64);
    let lv = col_with_id(ColumnId(2), None, "lv", DataType::Int64);
    let rk = col_with_id(ColumnId(3), None, "rk", DataType::Int64);
    let rd = col_with_id(ColumnId(4), None, "rd", DataType::Int64);

    let fallible_guard = goose_ir::binary(lit(1_i64), goose_ir::BinaryOp::Div, rd).gt(lit(0_i64));
    let plan = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(fallible_guard.and(lk.eq(rk)).and(lv.gt(lit(10_i64)))),
        schema: join_schema,
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("PredicatePushdown");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let tree = result.plan.display_tree();
    assert!(
        tree.contains("on=[]") && tree.contains("filter="),
        "fallible prefix must keep trailing equi-key in residual order:\n{tree}"
    );
    let LogicalPlan::Join { left, right, .. } = &result.plan else {
        panic!("expected join root:\n{tree}");
    };
    assert!(
        left.display_tree().contains("filters=[(lv > 10)]"),
        "infallible single-side predicate must push down past fallible ON prefix:\n{tree}"
    );
    assert!(
        matches!(right.as_ref(), LogicalPlan::TableScan(s) if s.filters.is_empty()),
        "fallible ON predicate must not push down to right scan:\n{tree}"
    );
    let rendered = result.render_trace(&options);
    assert!(rendered.contains("PredicatePushdown (APPLIED) [verify: ok]"));
    insta::assert_snapshot!(
        "negative_guard_join_condition_fallible_prefix_blocks_key_hoist",
        rendered
    );
}

#[test]
fn positive_algebra_equiv_basis_and_bounded_offset_reorder() {
    struct BoundedStats;
    impl goose_ir::StatisticsProvider for BoundedStats {
        fn table_stats(&self, table: &str) -> Option<goose_ir::TableStatistics> {
            let rows = match table {
                "big" => 100_000,
                "mid" => 5_000,
                "small" => 50,
                _ => return None,
            };
            Some(goose_ir::TableStatistics {
                num_rows: Some(goose_ir::stats::Estimate::Exact {
                    value: rows,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
                total_byte_size: None,
            })
        }

        fn integer_bounds(&self, _table: &str, col: &str) -> Option<(i128, i128)> {
            (col == "sv" || col == "bv").then_some((0, 1_000))
        }
    }

    let big = bound_scan(
        "big",
        &[
            (1, "bk", DataType::Int64, false),
            (2, "bv", DataType::Int64, false),
        ],
    );
    let mid = bound_scan("mid", &[(3, "mk", DataType::Int64, false)]);
    let small = bound_scan(
        "small",
        &[
            (4, "sk", DataType::Int64, false),
            (5, "sv", DataType::Int64, false),
        ],
    );
    let bk = col_with_id(ColumnId(1), None, "bk", DataType::Int64);
    let bv = col_with_id(ColumnId(2), None, "bv", DataType::Int64);
    let mk = col_with_id(ColumnId(3), None, "mk", DataType::Int64);
    let sk = col_with_id(ColumnId(4), None, "sk", DataType::Int64);
    let sv = col_with_id(ColumnId(5), None, "sv", DataType::Int64);

    let bm_schema = big.schema().merge(&mid.schema());
    let bm = LogicalPlan::Join {
        left: Box::new(big),
        right: Box::new(mid),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(bk.eq(mk.clone())),
        schema: bm_schema.clone(),
    };
    let root_schema = bm_schema.merge(&small.schema());
    let plan = LogicalPlan::Join {
        left: Box::new(bm),
        right: Box::new(small),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(mk.eq(sk).and(bv.eq(sv + lit(1_i64)))),
        schema: root_schema,
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, Some(&BoundedStats), &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    assert!(
        result.join_trace.contains("chosen tree="),
        "bounded integer offset and equivalence basis must enable join reorder:\n{}",
        result.join_trace
    );
    let rendered = result.render_trace(&options);
    insta::assert_snapshot!(
        "positive_algebra_equiv_basis_and_bounded_offset_reorder",
        rendered
    );
}

#[test]
fn negative_guard_algebra_unbounded_offset_blocks_reorder() {
    struct OutOfRangeStats;
    impl goose_ir::StatisticsProvider for OutOfRangeStats {
        fn table_stats(&self, table: &str) -> Option<goose_ir::TableStatistics> {
            let rows = match table {
                "big" => 100_000,
                "mid" => 5_000,
                "small" => 50,
                _ => return None,
            };
            Some(goose_ir::TableStatistics {
                num_rows: Some(goose_ir::stats::Estimate::Exact {
                    value: rows,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
                total_byte_size: None,
            })
        }

        fn integer_bounds(&self, _table: &str, col: &str) -> Option<(i128, i128)> {
            // Out-of-range for Int8 ([-128, 127]) so checked_integer_bound must reject.
            (col == "sv").then_some((-129, 10))
        }
    }

    let big = bound_scan(
        "big",
        &[
            (1, "bk", DataType::Int64, false),
            (2, "bv", DataType::Int8, false),
        ],
    );
    let mid = bound_scan("mid", &[(3, "mk", DataType::Int64, false)]);
    let small = bound_scan(
        "small",
        &[
            (4, "sk", DataType::Int64, false),
            (5, "sv", DataType::Int8, false),
        ],
    );
    let bk = col_with_id(ColumnId(1), None, "bk", DataType::Int64);
    let bv = col_with_id(ColumnId(2), None, "bv", DataType::Int8);
    let mk = col_with_id(ColumnId(3), None, "mk", DataType::Int64);
    let sk = col_with_id(ColumnId(4), None, "sk", DataType::Int64);
    let sv = col_with_id(ColumnId(5), None, "sv", DataType::Int8);

    let bm_schema = big.schema().merge(&mid.schema());
    let bm = LogicalPlan::Join {
        left: Box::new(big),
        right: Box::new(mid),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(bk.eq(mk.clone())),
        schema: bm_schema.clone(),
    };
    let root_schema = bm_schema.merge(&small.schema());
    let plan = LogicalPlan::Join {
        left: Box::new(bm),
        right: Box::new(small),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(mk.eq(sk).and(bv.eq(sv + lit(1_i8)))),
        schema: root_schema,
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("JoinReorder");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, Some(&OutOfRangeStats), &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    assert!(
        result
            .join_trace
            .contains("reason=fallible join expression"),
        "out-of-range Int8 stats must reject join reorder:\n{}",
        result.join_trace
    );
    let rendered = result.render_trace(&options);
    assert!(rendered.contains("JoinReorder (unchanged) -- why-not:"));
    insta::assert_snapshot!(
        "negative_guard_algebra_unbounded_offset_blocks_reorder",
        rendered
    );
}

#[test]
fn positive_single_pass_const_propagation_join_key_drop_and_group_elim() {
    let left = LogicalPlan::Filter {
        input: Box::new(bound_scan(
            "orders",
            &[
                (1, "k1", DataType::Int64, false),
                (2, "tag_l", DataType::Int64, false),
                (3, "val", DataType::Int64, false),
            ],
        )),
        predicate: col_with_id(ColumnId(2), None, "tag_l", DataType::Int64).eq(lit(7_i64)),
    };
    let right = LogicalPlan::Filter {
        input: Box::new(bound_scan(
            "dim",
            &[
                (4, "k2", DataType::Int64, false),
                (5, "tag_r", DataType::Int64, false),
            ],
        )),
        predicate: col_with_id(ColumnId(5), None, "tag_r", DataType::Int64).eq(lit(7_i64)),
    };
    let k1 = col_with_id(ColumnId(1), None, "k1", DataType::Int64);
    let tag_l = col_with_id(ColumnId(2), None, "tag_l", DataType::Int64);
    let k2 = col_with_id(ColumnId(4), None, "k2", DataType::Int64);
    let tag_r = col_with_id(ColumnId(5), None, "tag_r", DataType::Int64);

    let join_schema = left.schema().merge(&right.schema());
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(k1.clone().eq(k2).and(tag_l.clone().eq(tag_r))),
        schema: join_schema,
    };
    let agg_schema = Schema::new(vec![
        Field::new("k1", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("tag_l", DataType::Int64, false).with_id(ColumnId(2)),
        Field::new("cnt", DataType::Int64, false).with_id(ColumnId(6)),
    ]);
    let agg = LogicalPlan::Aggregate {
        input: Box::new(join),
        group_exprs: vec![k1.clone(), tag_l.clone()],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::count_star()],
        default_groups: vec![],
        schema: agg_schema,
    };
    let plan = LogicalPlan::Project {
        input: Box::new(agg),
        exprs: vec![
            k1,
            tag_l + lit(1_i64),
            col_with_id(ColumnId(6), None, "cnt", DataType::Int64),
        ],
        schema: Schema::new(vec![
            Field::new("k1", DataType::Int64, false).with_id(ColumnId(1)),
            Field::new("next_tag", DataType::Int64, false).with_id(ColumnId(7)),
            Field::new("cnt", DataType::Int64, false).with_id(ColumnId(6)),
        ]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    let tree = result.plan.display_tree();
    assert!(
        !tree.contains("tag_l = tag_r"),
        "redundant same-constant equijoin key must be dropped:\n{tree}"
    );
    assert!(
        tree.contains("8 AS next_tag"),
        "constant column substituted and folded to literal 8:\n{tree}"
    );
    let mut max_group_keys = 0usize;
    result
        .plan
        .try_visit(&mut |p| {
            if let LogicalPlan::Aggregate { group_exprs, .. } = p {
                max_group_keys = max_group_keys.max(group_exprs.len());
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(
        max_group_keys, 1,
        "constant group key tag_l must be eliminated leaving only k1:\n{tree}"
    );

    let rendered = result.render_trace(&options);
    insta::assert_snapshot!(
        "positive_single_pass_const_propagation_join_key_drop_and_group_elim",
        rendered
    );
}

#[test]
fn negative_guard_fallible_outer_join_blocks_indirect_const_substitution() {
    // A fallible right side of a LeftJoin blocks inequality-derived propagation on the preserved
    // left side (`allow_ineq = false`), so `a = 5 AND a <= b AND b <= a` must not deduce or
    // substitute `b -> 5` in the left projection.
    let left_scan = bound_scan(
        "lhs",
        &[
            (1, "lk", DataType::Int64, false),
            (2, "a", DataType::Int64, false),
            (3, "b", DataType::Int64, false),
        ],
    );
    let lk = col_with_id(ColumnId(1), None, "lk", DataType::Int64);
    let a = col_with_id(ColumnId(2), None, "a", DataType::Int64);
    let b = col_with_id(ColumnId(3), None, "b", DataType::Int64);
    let left_filter = LogicalPlan::Filter {
        input: Box::new(left_scan),
        predicate: a
            .clone()
            .eq(lit(5_i64))
            .and(a.clone().lte(b.clone()))
            .and(b.clone().lte(a)),
    };
    let left_proj = LogicalPlan::Project {
        input: Box::new(left_filter),
        exprs: vec![lk.clone(), b],
        schema: Schema::new(vec![
            Field::new("lk", DataType::Int64, false).with_id(ColumnId(1)),
            Field::new("b", DataType::Int64, false).with_id(ColumnId(3)),
        ]),
    };

    let right_scan = bound_scan(
        "rhs",
        &[
            (4, "rk", DataType::Int64, false),
            (5, "raw", DataType::Utf8, false),
        ],
    );
    let rk = col_with_id(ColumnId(4), None, "rk", DataType::Int64);
    let raw = col_with_id(ColumnId(5), None, "raw", DataType::Utf8);
    let right_fallible = LogicalPlan::Project {
        input: Box::new(right_scan),
        exprs: vec![rk.clone(), goose_ir::cast(raw, DataType::Int64)],
        schema: Schema::new(vec![
            Field::new("rk", DataType::Int64, false).with_id(ColumnId(4)),
            Field::new("parsed", DataType::Int64, true).with_id(ColumnId(6)),
        ]),
    };

    let join_schema = Schema::new(JoinType::Left.output_columns(
        left_proj.schema().fields.clone(),
        right_fallible.schema().fields.clone(),
        |f| f.nullable = true,
    ));
    let plan = LogicalPlan::Join {
        left: Box::new(left_proj),
        right: Box::new(right_fallible),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(lk.eq(rk)),
        schema: join_schema,
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("EquivalencePropagation");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");

    let tree = result.plan.display_tree();
    assert!(
        !tree.contains("5 AS b"),
        "fallible outer join right side must block inequality-derived constant substitution of b:\n{tree}"
    );
    let rendered = result.render_trace(&options);
    assert!(rendered.contains("EquivalencePropagation (unchanged) -- why-not:"));
    insta::assert_snapshot!(
        "negative_guard_fallible_outer_join_blocks_indirect_const_substitution",
        rendered
    );
}

#[test]
fn positive_canonicalize_unifies_or_chains_factors_disjunction_and_folds_bounded_arith() {
    let scan = bound_scan(
        "items",
        &[
            (1, "a", DataType::Int64, true),
            (2, "b", DataType::Int64, true),
        ],
    );
    let a = col_with_id(ColumnId(1), None, "a", DataType::Int64);
    let b = col_with_id(ColumnId(2), None, "b", DataType::Int64);

    // Filter combines literal-on-left comparison, factored disjunction + OR equality chain,
    // and range bound on `a` enabling bounded opposite-sign arithmetic in the Project above.
    let pred = lit(0i64)
        .lte(a.clone())
        .and(a.clone().lte(lit(100i64)))
        .and(
            a.clone()
                .eq(lit(10i64))
                .and(lit(3i64).eq(b.clone()))
                .or(lit(10i64).eq(a.clone()).and(b.clone().eq(lit(2i64)))),
        );
    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: pred,
    };
    let shifted = goose_ir::binary(
        goose_ir::binary(a.clone(), BinaryOp::Add, lit(10i64)),
        BinaryOp::Sub,
        lit(3i64),
    );
    let plan = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![shifted, b],
        schema: Schema::new(vec![
            Field::new("shifted", DataType::Int64, true).with_id(ColumnId(3)),
            Field::new("b", DataType::Int64, true).with_id(ColumnId(2)),
        ]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("Canonicalize (APPLIED) [verify: ok]"),
        "expected Canonicalize to fire and verify cleanly:\n{rendered}"
    );
    insta::assert_snapshot!(
        "positive_canonicalize_unifies_or_chains_factors_disjunction_and_folds_bounded_arith",
        rendered
    );
}

#[test]
fn negative_guard_canonicalize_preserves_float_unbounded_arith_and_fallible_barrier() {
    let scan = bound_scan(
        "raw",
        &[
            (1, "a", DataType::Int64, true),
            (2, "f", DataType::Float64, true),
        ],
    );
    let a = col_with_id(ColumnId(1), None, "a", DataType::Int64);
    let f = col_with_id(ColumnId(2), None, "f", DataType::Float64);

    // Already canonical: fallible division stays strictly after its zero-guard,
    // float addition keeps +0.0 and non-associated chain, and unbounded opposite-sign
    // integer arithmetic stays unmerged.
    let guard = a
        .clone()
        .neq(lit(0i64))
        .and(goose_ir::binary(lit(10i64), BinaryOp::Div, a.clone()).gt(lit(1i64)));
    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: guard,
    };
    let float_expr = goose_ir::binary(
        goose_ir::binary(f, BinaryOp::Add, lit(0.0f64)),
        BinaryOp::Add,
        lit(1.0f64),
    );
    let int_expr = goose_ir::binary(
        goose_ir::binary(a, BinaryOp::Add, lit(10i64)),
        BinaryOp::Sub,
        lit(5i64),
    );
    let plan = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![float_expr, int_expr],
        schema: Schema::new(vec![
            Field::new("f_out", DataType::Float64, true).with_id(ColumnId(3)),
            Field::new("i_out", DataType::Int64, true).with_id(ColumnId(4)),
        ]),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("Canonicalize");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("Canonicalize (unchanged) [verify: ok] -- why-not:"),
        "expected Canonicalize unchanged + verify ok:\n{rendered}"
    );
    insta::assert_snapshot!(
        "negative_guard_canonicalize_preserves_float_unbounded_arith_and_fallible_barrier",
        rendered
    );
}

fn scalar_agg_subquery_for_trace(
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
    Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
        input: Box::new(agg_plan),
        exprs: vec![col_ref(&agg_field)],
        schema: Schema::new(vec![agg_field]),
    }))
}

#[test]
fn positive_case_coalesce_shared_scalar_aggregates_fuse_into_single_scan() {
    let outer = fresh_scan("outer_tbl", &[("flag", DataType::Int64, false)]);
    let sales = || {
        fresh_scan(
            "sales",
            &[
                ("qty", DataType::Int64, true),
                ("amt", DataType::Decimal(7, 2), true),
                ("net", DataType::Decimal(7, 2), true),
            ],
        )
    };

    let s1 = sales();
    let q1 = col_ref(s1.schema().field(0));
    let cnt = scalar_agg_subquery_for_trace(
        s1,
        Some(binary(q1, BinaryOp::LtEq, lit(20i64))),
        AggFunc::Count,
        None,
        DataType::Int64,
    );
    let s2 = sales();
    let q2 = col_ref(s2.schema().field(0));
    let amt2 = col_ref(s2.schema().field(1));
    let avg_amt = scalar_agg_subquery_for_trace(
        s2,
        Some(binary(q2, BinaryOp::LtEq, lit(20i64))),
        AggFunc::Avg,
        Some(amt2),
        DataType::Float64,
    );
    let s3 = sales();
    let q3 = col_ref(s3.schema().field(0));
    let net3 = col_ref(s3.schema().field(2));
    let avg_net = scalar_agg_subquery_for_trace(
        s3,
        Some(binary(q3, BinaryOp::LtEq, lit(20i64))),
        AggFunc::Avg,
        Some(net3),
        DataType::Float64,
    );
    let s4 = sales();
    let q4 = col_ref(s4.schema().field(0));
    let amt4 = col_ref(s4.schema().field(1));
    let coal_a = scalar_agg_subquery_for_trace(
        s4,
        Some(q4.gt(lit(20i64))),
        AggFunc::Avg,
        Some(amt4),
        DataType::Float64,
    );
    let s5 = sales();
    let q5 = col_ref(s5.schema().field(0));
    let net5 = col_ref(s5.schema().field(2));
    let coal_b = scalar_agg_subquery_for_trace(
        s5,
        Some(q5.gt(lit(20i64))),
        AggFunc::Avg,
        Some(net5),
        DataType::Float64,
    );

    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![(cnt.gt(lit(10i64)), avg_amt)],
        else_expr: Some(Box::new(avg_net)),
        data_type: DataType::Float64,
    };
    let coalesce_expr = Expr::ScalarFunction {
        func: ScalarFunc::Coalesce,
        args: vec![coal_a, coal_b],
        data_type: DataType::Float64,
    };
    let plan = LogicalPlan::Project {
        input: Box::new(outer),
        exprs: vec![case_expr, coalesce_expr],
        schema: Schema::new(vec![
            Field::new("bucket", DataType::Float64, true).with_id(next_column_id()),
            Field::new("fallback", DataType::Float64, true).with_id(next_column_id()),
        ]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("MergeSameTableAggregates (APPLIED) [verify: ok]"),
        "expected MergeSameTableAggregates to fuse CASE/COALESCE scalar aggs:\n{rendered}"
    );
    assert!(
        !result.plan.display_tree().contains("LeftSemi"),
        "fused CASE/COALESCE scalar aggs should not leave LeftSemi guards:\n{}",
        result.plan.display_tree()
    );
    insta::assert_snapshot!(
        "positive_case_coalesce_shared_scalar_aggregates_fuse_into_single_scan",
        rendered
    );
}

#[test]
fn negative_guard_case_fallible_int_sum_use_domain_gate_while_infallible_skips_gate() {
    let outer = fresh_scan("outer_tbl", &[("flag", DataType::Int64, false)]);
    let flag = col_ref(outer.schema().field(0));
    let sales = || {
        fresh_scan(
            "sales",
            &[
                ("qty", DataType::Int64, true),
                ("amt", DataType::Decimal(7, 2), true),
            ],
        )
    };
    let other = fresh_scan("other_tbl", &[("v", DataType::Decimal(7, 2), true)]);

    // 1. Fallible division inside THEN arm uses 1-row Domain Gate.
    let s1 = sales();
    let cnt1 = scalar_agg_subquery_for_trace(s1, None, AggFunc::Count, None, DataType::Int64);
    let s2 = sales();
    let q2 = col_ref(s2.schema().field(0));
    let div_avg = scalar_agg_subquery_for_trace(
        s2,
        None,
        AggFunc::Avg,
        Some(binary(lit(1i64), BinaryOp::Div, q2)),
        DataType::Float64,
    );
    let s3 = sales();
    let amt3 = col_ref(s3.schema().field(1));
    let safe_avg =
        scalar_agg_subquery_for_trace(s3, None, AggFunc::Avg, Some(amt3), DataType::Float64);
    let fallible_case = Expr::Case {
        operand: None,
        when_then: vec![(cnt1.lt(lit(0i64)), div_avg)],
        else_expr: Some(Box::new(safe_avg)),
        data_type: DataType::Float64,
    };

    // 2. Overflow-prone integer SUM inside THEN arm uses 1-row Domain Gate.
    let s4 = sales();
    let cnt4 = scalar_agg_subquery_for_trace(s4, None, AggFunc::Count, None, DataType::Int64);
    let s5 = sales();
    let q5 = col_ref(s5.schema().field(0));
    let int_sum = scalar_agg_subquery_for_trace(s5, None, AggFunc::Sum, Some(q5), DataType::Int64);
    let s6 = sales();
    let cnt6 = scalar_agg_subquery_for_trace(s6, None, AggFunc::Count, None, DataType::Int64);
    let sum_case = Expr::Case {
        operand: None,
        when_then: vec![(cnt4.lt(lit(0i64)), int_sum)],
        else_expr: Some(Box::new(cnt6)),
        data_type: DataType::Int64,
    };

    // 3. Infallible single-row scalar agg arm (`other_tbl`) lifts directly without a gate.
    let ov = col_ref(other.schema().field(0));
    let safe_unshared_avg =
        scalar_agg_subquery_for_trace(other, None, AggFunc::Avg, Some(ov), DataType::Float64);
    let safe_case = Expr::Case {
        operand: None,
        when_then: vec![(flag.gt(lit(0i64)), safe_unshared_avg)],
        else_expr: Some(Box::new(lit(0.0f64))),
        data_type: DataType::Float64,
    };

    let plan = LogicalPlan::Project {
        input: Box::new(outer),
        exprs: vec![fallible_case, sum_case, safe_case],
        schema: Schema::new(vec![
            Field::new("fallible_out", DataType::Float64, true).with_id(next_column_id()),
            Field::new("sum_out", DataType::Int64, true).with_id(next_column_id()),
            Field::new("safe_out", DataType::Float64, true).with_id(next_column_id()),
        ]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let tree = result.plan.display_tree();
    assert!(
        tree.contains("Limit: skip=0, fetch=Some(1)") && tree.contains("Join (Single)"),
        "fallible CASE branches must retain 1-row Domain Gate:\n{tree}"
    );
    insta::assert_snapshot!(
        "negative_guard_case_fallible_int_sum_use_domain_gate_while_infallible_skips_gate",
        result.render_trace(&options)
    );
}

#[test]
fn positive_canonicalize_folds_contiguous_integer_interval_disjunction() {
    let scan = bound_scan(
        "events",
        &[
            (1, "qty", DataType::Int64, true),
            (2, "val", DataType::Int64, true),
        ],
    );
    let qty = col_with_id(ColumnId(1), None, "qty", DataType::Int64);
    let between = |lo: i64, hi: i64| Expr::Between {
        expr: Box::new(qty.clone()),
        negated: false,
        low: Box::new(lit(lo)),
        high: Box::new(lit(hi)),
    };
    let pred = between(1, 20).or(between(21, 40)).or(between(41, 60));
    let plan = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: pred,
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("Canonicalize (APPLIED) [verify: ok]"),
        "expected Canonicalize to fold contiguous integer intervals:\n{rendered}"
    );
    assert!(
        !result.plan.display_tree().contains(" OR "),
        "contiguous integer intervals should collapse without OR:\n{}",
        result.plan.display_tree()
    );
    insta::assert_snapshot!(
        "positive_canonicalize_folds_contiguous_integer_interval_disjunction",
        rendered
    );
}

#[test]
fn negative_guard_disjoint_integer_intervals_stay_unmerged() {
    let scan = bound_scan("events", &[(1, "qty", DataType::Int64, true)]);
    let qty = col_with_id(ColumnId(1), None, "qty", DataType::Int64);
    let between = |lo: i64, hi: i64| Expr::Between {
        expr: Box::new(qty.clone()),
        negated: false,
        low: Box::new(lit(lo)),
        high: Box::new(lit(hi)),
    };
    let plan = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: between(1, 10).or(between(20, 30)),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        result.plan.display_tree().contains(" OR "),
        "disjoint integer intervals must not merge:\n{}",
        result.plan.display_tree()
    );
    insta::assert_snapshot!(
        "negative_guard_disjoint_integer_intervals_stay_unmerged",
        rendered
    );
}

/// `SELECT (SELECT COUNT(*) FROM b WHERE b.k = o.k HAVING COUNT(*) > <limit>) FROM o`
fn scalar_count_with_having(limit: impl FnOnce(&Schema) -> Expr) -> LogicalPlan {
    let outer = fresh_scan(
        "o",
        &[("k", DataType::Int64, true), ("v", DataType::Int64, true)],
    );
    let outer_schema = outer.schema();
    let inner = fresh_scan("b", &[("k", DataType::Int64, true)]);
    let count = Field::new("n", DataType::Int64, false).with_id(next_column_id());
    let matching = col_ref(inner.schema().field(0)).eq(outer_ref(outer_schema.field(0)));
    let subquery = LogicalPlan::Filter {
        predicate: col_ref(&count).gt(limit(&outer_schema)),
        input: Box::new(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(inner),
                predicate: matching,
            }),
            group_exprs: vec![],
            grouping_sets: vec![],
            aggr_exprs: vec![goose_ir::count_star()],
            default_groups: vec![],
            schema: Schema::new(vec![count]),
        }),
    };
    LogicalPlan::Project {
        input: Box::new(outer),
        exprs: vec![Expr::ScalarSubquery(Box::new(subquery))],
        schema: Schema::new(vec![
            Field::new("n", DataType::Int64, true).with_id(next_column_id()),
        ]),
    }
}

fn outer_ref(field: &Field) -> Expr {
    Expr::OuterColumn {
        id: field.column_id(),
        qualifier: None,
        name: field.name.clone(),
        data_type: field.data_type.clone(),
        nullable: field.nullable,
        depth: 1,
    }
}

#[test]
fn positive_outer_having_restores_empty_groups_over_binding_domain() {
    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::with_rules(vec![Box::new(SubqueryDecorrelation)], 1)
        .optimize_with_trace_options(
            scalar_count_with_having(|outer| outer_ref(outer.field(1))),
            None,
            &options,
        )
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    insta::assert_snapshot!(
        "positive_outer_having_restores_empty_groups_over_binding_domain",
        result.render_trace(&options)
    );
}

// A HAVING clause that reads only the group keeps the direct equijoin and its empty-group
// defaults. It must not pay for a shared outer input or a binding domain.
#[test]
fn negative_guard_local_having_skips_binding_domain() {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("SubqueryDecorrelation");
    let result = Optimizer::with_rules(vec![Box::new(SubqueryDecorrelation)], 1)
        .optimize_with_trace_options(scalar_count_with_having(|_| lit(1i64)), None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let tree = result.plan.display_tree();
    assert!(
        !tree.contains("CteRef"),
        "unexpected binding domain:\n{tree}"
    );
    insta::assert_snapshot!(
        "negative_guard_local_having_skips_binding_domain",
        result.render_trace(&options)
    );
}

#[test]
fn projected_scalar_comparison_requires_null_rejection() {
    let left = bound_scan("l", &[(1, "k", DataType::Int64, false)]);
    let right = bound_scan("r", &[(2, "v", DataType::Int64, true)]);
    let schema = left.schema().merge(&right.schema());
    let projected = LogicalPlan::Project {
        exprs: schema.fields.iter().rev().map(col_ref).collect(),
        schema: Schema::new(schema.fields.iter().rev().cloned().collect()),
        input: Box::new(LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::Single),
            condition: None,
            schema,
        }),
    };
    let trace = |predicate| {
        let options = TraceOptions::default()
            .with_facts(true)
            .with_verify(true)
            .with_all_passes(true)
            .with_why_not("JoinReductions");
        let plan = LogicalPlan::Filter {
            input: Box::new(projected.clone()),
            predicate,
        };
        let result = Optimizer::with_rules(
            vec![Box::new(
                goose_optimizer::test_utils::join_reductions::JoinReductions,
            )],
            1,
        )
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
        assert!(!result.has_verify_errors());
        result.render_trace(&options)
    };
    let v = col_ref(projected.schema().field(0));
    let comparison = v.clone().lt(col_ref(projected.schema().field(1)));
    insta::assert_snapshot!(trace(comparison.clone()), @r"
== Initial Logical Plan == [verify: ok]
Filter: (v < k)
│ facts: fallible
└─ Project: [v, k]
   │ facts: fallible
   └─ Join (Single): on=[]
      │ facts: fallible
      ├─ TableScan: l projection=[*]
      └─ TableScan: r projection=[*]

== Optimization Passes ==
[main iter 0] JoinReductions (APPLIED) [verify: ok]
Project: [v, k]
│ facts: fallible
└─ Join (Inner): on=[], filter=(v < k)
   │ facts: fallible
   ├─ TableScan: l projection=[*]
   └─ Join (Single): on=[]
      │ facts: rows=1..=1, fallible
      ├─ Values: 1 rows, schema=[]
      │    facts: rows=1..=1
      └─ TableScan: r projection=[*]

== Final Logical Plan == [verify: ok]
Project: [v, k]
│ facts: fallible
└─ Join (Inner): on=[], filter=(v < k)
   │ facts: fallible
   ├─ TableScan: l projection=[*]
   └─ Join (Single): on=[]
      │ facts: rows=1..=1, fallible
      ├─ Values: 1 rows, schema=[]
      │    facts: rows=1..=1
      └─ TableScan: r projection=[*]
    ");
    insta::assert_snapshot!(trace(comparison.or(Expr::IsNull(Box::new(v)))), @r"
== Initial Logical Plan == [verify: ok]
Filter: ((v < k) OR (v IS NULL))
│ facts: fallible
└─ Project: [v, k]
   │ facts: fallible
   └─ Join (Single): on=[]
      │ facts: fallible
      ├─ TableScan: l projection=[*]
      └─ TableScan: r projection=[*]

== Optimization Passes ==
[main iter 0] JoinReductions (unchanged) -- why-not: 1 join(s) present (outer=0), no unique keys proven to justify join elimination or narrowing
(0 passes modified the plan)

== Final Logical Plan == [verify: ok]
Filter: ((v < k) OR (v IS NULL))
│ facts: fallible
└─ Project: [v, k]
   │ facts: fallible
   └─ Join (Single): on=[]
      │ facts: fallible
      ├─ TableScan: l projection=[*]
      └─ TableScan: r projection=[*]
    ");
}

fn eager_distinct_join_plan() -> LogicalPlan {
    let fact = fresh_scan(
        "fact",
        &[
            ("f_key", DataType::Int64, false),
            ("f_grp", DataType::Int64, false),
        ],
    );
    let dim = fresh_scan(
        "dim",
        &[
            ("d_key", DataType::Int64, false),
            ("d_val", DataType::Int64, false),
        ],
    );
    let f_key = col_ref(fact.schema().field(0));
    let f_grp = col_ref(fact.schema().field(1));
    let d_key = col_ref(dim.schema().field(0));
    let d_val = col_ref(dim.schema().field(1));
    let join = LogicalPlan::Join {
        left: Box::new(fact.clone()),
        right: Box::new(dim.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(f_key.eq(d_key)),
        schema: fact.schema().merge(&dim.schema()),
    };
    let out_schema = Schema::new(vec![
        fact.schema().field(1).clone(),
        dim.schema().field(1).clone(),
    ]);
    LogicalPlan::Aggregate {
        input: Box::new(join),
        group_exprs: vec![f_grp, d_val],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: out_schema,
    }
}

#[test]
fn positive_eager_distinct_pushdown_trace_snapshot() {
    let plan = eager_distinct_join_plan();
    let stats =
        goose_optimizer::test_utils::MockStats::rows([("fact", 1_000_000), ("dim", 10_000)])
            .with_ndvs([
                ("fact", "f_key", 1_000),
                ("fact", "f_grp", 10),
                ("dim", "d_key", 10_000),
                ("dim", "d_val", 100),
            ]);
    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, Some(&stats), &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("EagerDistinctPushdown (APPLIED) [verify: ok]"),
        "expected EagerDistinctPushdown to fire:\n{rendered}"
    );
    insta::assert_snapshot!("positive_eager_distinct_pushdown", rendered);
}

#[test]
fn negative_guard_eager_distinct_pushdown_without_stats_why_not() {
    let plan = eager_distinct_join_plan();
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("EagerDistinctPushdown");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains(
            "EagerDistinctPushdown (unchanged) -- why-not: no catalog statistics provided"
        ),
        "expected EagerDistinctPushdown why-not diagnostic:\n{rendered}"
    );
    insta::assert_snapshot!("negative_guard_eager_distinct_pushdown_why_not", rendered);
}

#[test]
fn positive_constant_substitution_preserves_derived_types_snapshot() {
    let n_field = Field::new("n", DataType::Int64, false).with_id(next_column_id());
    let values = LogicalPlan::Values {
        rows: vec![vec![ScalarValue::Int64(2)]],
        schema: Schema::new(vec![n_field.clone()]),
    };
    let expr = binary(col_ref(&n_field), BinaryOp::Add, lit(3_i64));
    let out_field = Field::new("out", DataType::Int64, false).with_id(next_column_id());
    let plan = LogicalPlan::Project {
        input: Box::new(values),
        exprs: vec![expr],
        schema: Schema::new(vec![out_field]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("EquivalencePropagation (APPLIED) [verify: ok]"),
        "expected safe constant substitution to fire:\n{rendered}"
    );
    insta::assert_snapshot!(
        "positive_constant_substitution_preserves_derived_types",
        rendered
    );
}

#[test]
fn negative_guard_literal_sensitive_date_add_blocks_const_substitution() {
    let day_field = Field::new("day", DataType::Utf8, false).with_id(next_column_id());
    let d_field = Field::new("d", DataType::Date32, false).with_id(next_column_id());
    let values = LogicalPlan::Values {
        rows: vec![vec![
            ScalarValue::Utf8("year".to_owned()),
            ScalarValue::Date32(18013),
        ]],
        schema: Schema::new(vec![day_field.clone(), d_field.clone()]),
    };
    // With a non-literal unit column, the binder derives TimestampMicros for DATE_ADD(day, 2, d).
    // Substituting the constant 'year' into the unit slot would silently change the derived type
    // to Date32, violating expression type invariants.
    let date_add = Expr::ScalarFunction {
        func: ScalarFunc::DateAdd,
        args: vec![col_ref(&day_field), lit(2_i64), col_ref(&d_field)],
        data_type: DataType::TimestampMicros,
    };
    let out_field = Field::new("ts", DataType::TimestampMicros, false).with_id(next_column_id());
    let plan = LogicalPlan::Project {
        input: Box::new(values),
        exprs: vec![date_add],
        schema: Schema::new(vec![out_field]),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("EquivalencePropagation");
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let final_tree = result.plan.display_tree();
    assert!(
        final_tree.contains("DATE_ADD(day, 2, d)") || final_tree.contains("date_add(day, 2, d)"),
        "unit column must not be substituted with literal 'year':\n{final_tree}"
    );
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("EquivalencePropagation (unchanged) -- why-not:"),
        "expected EquivalencePropagation guard diagnostic:\n{rendered}"
    );
    insta::assert_snapshot!(
        "negative_guard_literal_sensitive_date_add_blocks_const_substitution",
        rendered
    );
}

#[test]
fn indexed_pruning_on_wide_unique_id_schema_and_rejects_duplicate_ids() {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("ProjectionPruning");
    for unused in [true, false] {
        // A wide schema (>= 16 columns) selects the sparse ID index lookup.
        let kept: Vec<Field> = (0..16)
            .map(|i| {
                Field::new(format!("c{i}"), DataType::Int64, false).with_id(ColumnId(i as u32 + 1))
            })
            .collect();
        let mut fields = kept.clone();
        if unused {
            fields.push(Field::new("unused", DataType::Int64, false).with_id(ColumnId(17)));
        }
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", Schema::new(fields)));
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Limit {
                input: Box::new(scan),
                skip: 0,
                fetch: Some(5),
            }),
            exprs: kept.iter().map(col_ref).collect(),
            schema: Schema::new(kept),
        };
        let result = Optimizer::with_rules(vec![Box::new(ProjectionPruning)], 1)
            .optimize_with_trace_options(plan, None, &options)
            .unwrap();
        assert!(
            !result.has_verify_errors(),
            "{}",
            result.render_trace(&options)
        );
        assert_eq!(result.trace.iter().any(|pass| pass.changed), unused);
        let LogicalPlan::Project { input, .. } = &result.plan else {
            panic!("expected the output projection");
        };
        assert_eq!(input.schema_ref().len(), 16);
    }

    // Duplicate ColumnIds in one node schema are now rejected fail-closed by the verifier.
    let dup = Field::new("k", DataType::Int64, false).with_id(ColumnId(1));
    let dup_scan =
        LogicalPlan::TableScan(TableScanSpec::new("t", Schema::new(vec![dup.clone(); 16])));
    let err =
        goose_optimizer::verify::verify_plan(&dup_scan, goose_optimizer::verify::Phase::Bound)
            .unwrap_err();
    assert_eq!(
        err.kind,
        goose_optimizer::verify::VerifyErrorKind::DuplicateSchemaColumnId {
            index: 1,
            name: "k".into(),
            id: ColumnId(1),
        }
    );
}

#[test]
fn unused_sum_prunes_non_volatile_and_retains_volatile() {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("ProjectionPruning");
    for (name, ty) in [
        ("prune_float_sum", DataType::Float64),
        ("retain_integer_sum", DataType::Int64),
    ] {
        let scan = bound_scan("t", &[(1, "x", ty.clone(), false)]);
        let sum = goose_ir::sum(col_ref(scan.schema().field(0)));
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Aggregate {
                input: Box::new(scan),
                group_exprs: vec![],
                grouping_sets: vec![],
                default_groups: vec![],
                aggr_exprs: vec![sum],
                schema: Schema::new(vec![Field::new("s", ty.clone(), true).with_id(ColumnId(2))]),
            }),
            exprs: vec![lit(1_i64)],
            schema: Schema::new(vec![
                Field::new("v", DataType::Int64, false).with_id(ColumnId(3)),
            ]),
        };
        let result = Optimizer::with_rules(vec![Box::new(ProjectionPruning)], 1)
            .optimize_with_trace_options(plan, None, &options)
            .unwrap();
        assert!(!result.has_verify_errors());
        assert!(result.trace.iter().any(|pass| pass.changed));
        insta::assert_snapshot!(name, result.render_trace(&options));
    }

    // Negative guard: an unused volatile projection (`RANDOM()`) must stay retained.
    let scan = bound_scan("t", &[(1, "x", DataType::Int64, false)]);
    let volatile_plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![goose_ir::scalar_fn(ScalarFunc::Random, vec![])],
            schema: Schema::new(vec![
                Field::new("r", DataType::Float64, false).with_id(ColumnId(2)),
            ]),
        }),
        exprs: vec![lit(1_i64)],
        schema: Schema::new(vec![
            Field::new("v", DataType::Int64, false).with_id(ColumnId(3)),
        ]),
    };
    let volatile_result = Optimizer::with_rules(vec![Box::new(ProjectionPruning)], 1)
        .optimize_with_trace_options(volatile_plan, None, &options)
        .unwrap();
    assert!(!volatile_result.has_verify_errors());
    assert!(
        volatile_result
            .plan
            .display_tree()
            .contains("RANDOM() AS r"),
        "volatile unused projection must remain:\n{}",
        volatile_result.plan.display_tree()
    );
    insta::assert_snapshot!(
        "negative_guard_retain_volatile_projection",
        volatile_result.render_trace(&options)
    );
}

#[test]
fn one_way_refinement_pushdown_positive_and_negative_guard_snapshots() {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("PredicatePushdown");

    // Positive: infallible predicate crosses a Project carrying a non-volatile fallible
    // sibling (`CAST(s AS BIGINT)`).
    let scan = bound_scan(
        "t",
        &[
            (1, "x", DataType::Int64, false),
            (2, "s", DataType::Utf8, true),
        ],
    );
    let x = col_ref(scan.schema().field(0));
    let s = col_ref(scan.schema().field(1));
    let y_field = Field::new("y", DataType::Int64, false).with_id(ColumnId(3));
    let n_field = Field::new("n", DataType::Int64, true).with_id(ColumnId(4));
    let positive_plan = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![
                x,
                Expr::Cast {
                    expr: Box::new(s),
                    data_type: DataType::Int64,
                },
            ],
            schema: Schema::new(vec![y_field.clone(), n_field]),
        }),
        predicate: col_ref(&y_field).gt(lit(10_i64)),
    };
    let positive = Optimizer::with_rules(vec![Box::new(PredicatePushdown)], 1)
        .optimize_with_trace_options(positive_plan, None, &options)
        .unwrap();
    assert!(!positive.has_verify_errors());
    assert!(positive.trace.iter().any(|pass| pass.changed));
    assert!(
        positive.plan.display_tree().contains("filters=[(x > 10)]"),
        "expected infallible predicate pushed past non-volatile CAST sibling:\n{}",
        positive.plan.display_tree()
    );
    insta::assert_snapshot!(
        "positive_pushdown_across_fallible_non_volatile_sibling",
        positive.render_trace(&options)
    );

    // Negative guard: a fallible predicate (`100 DIV r_v > 5`) in a LEFT JOIN ON clause must
    // never push down onto the right scan (would raise spurious errors on unmatched rows).
    let left = bound_scan("l", &[(1, "lk", DataType::Int64, false)]);
    let right = bound_scan(
        "r",
        &[
            (2, "rk", DataType::Int64, false),
            (3, "rv", DataType::Int64, false),
        ],
    );
    let lk = col_ref(left.schema().field(0));
    let rk = col_ref(right.schema().field(0));
    let rv = col_ref(right.schema().field(1));
    let join_schema = left.schema().merge(&Schema::new(
        right
            .schema()
            .fields
            .into_iter()
            .map(|f| f.with_nullable(true))
            .collect(),
    ));
    let negative_plan = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(
            lk.eq(rk)
                .and(binary(lit(100_i64), BinaryOp::IntDiv, rv).gt(lit(5_i64))),
        ),
        schema: join_schema,
    };
    let negative = Optimizer::with_rules(vec![Box::new(PredicatePushdown)], 1)
        .optimize_with_trace_options(negative_plan, None, &options)
        .unwrap();
    assert!(!negative.has_verify_errors());
    assert!(
        !negative.trace.iter().any(|pass| pass.changed),
        "fallible LEFT JOIN ON predicate must stay guarded:\n{}",
        negative.plan.display_tree()
    );
    insta::assert_snapshot!(
        "negative_guard_fallible_left_join_on_stays_guarded",
        negative.render_trace(&options)
    );
}

#[test]
fn positive_scope_pipeline_select_where_pushdown_trace_snapshot() {
    // Models `FROM t SELECT b, a WHERE a > 1`: pipeline SELECT projects [b, a] before WHERE a > 1.
    // PredicatePushdown + ProjectionPruning push the filter into the scan and prune unused `c`.
    let scan = bound_scan(
        "t",
        &[
            (1, "a", DataType::Int64, true),
            (2, "b", DataType::Int64, true),
            (3, "c", DataType::Int64, true),
        ],
    );
    let a = col_ref(scan.schema().field(0));
    let b = col_ref(scan.schema().field(1));
    let proj_schema = Schema::new(vec![
        scan.schema().field(1).clone(),
        scan.schema().field(0).clone(),
    ]);
    let plan = LogicalPlan::Filter {
        predicate: a.gt(lit(1_i64)),
        input: Box::new(LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![b, col_with_id(ColumnId(1), None, "a", DataType::Int64)],
            schema: proj_schema,
        }),
    };
    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::with_rules(
        vec![Box::new(PredicatePushdown), Box::new(ProjectionPruning)],
        2,
    )
    .optimize_with_trace_options(plan, None, &options)
    .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("PredicatePushdown (APPLIED) [verify: ok]"),
        "expected PredicatePushdown to fire:\n{rendered}"
    );
    assert!(
        rendered.contains("ProjectionPruning (APPLIED) [verify: ok]"),
        "expected ProjectionPruning to fire:\n{rendered}"
    );
    insta::assert_snapshot!("positive_scope_pipeline_select_where_pushdown", rendered);
}

#[test]
fn negative_guard_scope_pipeline_limit_blocks_filter_pushdown_why_not() {
    // Models `FROM t LIMIT 10 WHERE a > 1`: LIMIT is a row-slicing barrier that blocks filter
    // pushdown.
    let scan = bound_scan(
        "t",
        &[
            (1, "a", DataType::Int64, true),
            (2, "b", DataType::Int64, true),
            (3, "c", DataType::Int64, true),
        ],
    );
    let a = col_ref(scan.schema().field(0));
    let plan = LogicalPlan::Filter {
        predicate: a.gt(lit(1_i64)),
        input: Box::new(LogicalPlan::Limit {
            input: Box::new(scan),
            skip: 0,
            fetch: Some(10),
        }),
    };
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("PredicatePushdown");
    let result = Optimizer::with_rules(vec![Box::new(PredicatePushdown)], 1)
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    assert!(
        !result.trace.iter().any(|pass| pass.changed),
        "PredicatePushdown must not cross LIMIT"
    );
    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("PredicatePushdown (unchanged) -- why-not:"),
        "expected why-not diagnostic:\n{rendered}"
    );
    insta::assert_snapshot!(
        "negative_guard_scope_pipeline_limit_blocks_filter_pushdown_why_not",
        rendered
    );
}

#[test]
fn reorder_windows_merges_deterministic_stages_and_guards_volatile_order() {
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;
    use goose_optimizer::rules::ReorderWindows;

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("ReorderWindows");
    for (name, volatile) in [
        ("positive_reorder_windows_merges_deterministic_order", false),
        ("negative_guard_reorder_windows_volatile_random_order", true),
    ] {
        let scan = bound_scan("t", &[(1, "x", DataType::Int64, false)]);
        let x_col = col_ref(scan.schema().field(0));
        let make_key = || {
            if volatile {
                goose_ir::scalar_fn(ScalarFunc::Random, vec![])
            } else {
                x_col.clone()
            }
        };
        let w1_expr = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(make_key(), true, false)],
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        };
        let mut s1 = WindowExpr::stage_schema(
            std::slice::from_ref(&w1_expr),
            &["rn1"],
            None,
            &scan.schema(),
        )
        .unwrap();
        s1.fields[1].id = ColumnId(2);
        let stage1 = LogicalPlan::Window {
            input: Box::new(scan),
            window_exprs: vec![w1_expr],
            partition_limit: None,
            schema: s1,
        };

        let w2_expr = WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(make_key(), true, false)],
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        };
        let mut s2 = WindowExpr::stage_schema(
            std::slice::from_ref(&w2_expr),
            &["rnk2"],
            None,
            &stage1.schema(),
        )
        .unwrap();
        s2.fields[2].id = ColumnId(3);
        let plan = LogicalPlan::Window {
            input: Box::new(stage1),
            window_exprs: vec![w2_expr],
            partition_limit: None,
            schema: s2,
        };

        let result = Optimizer::with_rules(vec![Box::new(ReorderWindows)], 1)
            .optimize_with_trace_options(plan, None, &options)
            .unwrap();
        assert!(!result.has_verify_errors());
        assert_eq!(result.trace.iter().any(|pass| pass.changed), !volatile);
        insta::assert_snapshot!(name, result.render_trace(&options));
    }
}

fn left_join_limit_plan(
    b_col_name: &str,
    b_col_type: DataType,
    right_expr: Expr,
    right_out_name: &str,
    right_out_type: DataType,
    right_out_nullable: bool,
) -> LogicalPlan {
    let a = bound_scan("a", &[(1, "k", DataType::Int32, true)]);
    let b = bound_scan(
        "b",
        &[
            (2, "k", DataType::Int32, true),
            (3, b_col_name, b_col_type, true),
        ],
    );
    let b_k = col_with_id(ColumnId(2), None, "k", DataType::Int32);
    let out_field =
        Field::new(right_out_name, right_out_type.clone(), right_out_nullable).with_id(ColumnId(4));
    let right_proj = LogicalPlan::Project {
        input: Box::new(b),
        exprs: vec![b_k.clone(), right_expr],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int32, true).with_id(ColumnId(2)),
            out_field.clone(),
        ]),
    };
    let a_k = col_with_id(ColumnId(1), None, "k", DataType::Int32);
    let right_join_fields = right_proj
        .schema()
        .fields
        .iter()
        .map(|f| f.clone().with_nullable(true))
        .collect();
    let join_schema = a.schema().merge(&Schema::new(right_join_fields));
    let join = LogicalPlan::Join {
        left: Box::new(a),
        right: Box::new(right_proj),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(a_k.clone().eq(b_k)),
        schema: join_schema,
    };
    let proj_out = Field::new(right_out_name, right_out_type, true).with_id(ColumnId(4));
    let proj = LogicalPlan::Project {
        input: Box::new(join),
        exprs: vec![a_k, col_ref(&proj_out)],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int32, true).with_id(ColumnId(1)),
            proj_out,
        ]),
    };
    LogicalPlan::Limit {
        input: Box::new(proj),
        skip: 0,
        fetch: Some(5),
    }
}

#[test]
fn positive_and_negative_left_join_limit_pushdown_totality_snapshots() {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("LimitPushdown");

    // Positive: `TYPEOF(i)` is total under `ScalarFunc::is_total`, so `Limit(5)` pushes onto
    // the preserved left scan of the `LEFT JOIN`.
    let typeof_expr = goose_ir::scalar_fn(
        ScalarFunc::TypeOf,
        vec![col_with_id(ColumnId(3), None, "i", DataType::Int32)],
    );
    let positive = Optimizer::new()
        .optimize_with_trace_options(
            left_join_limit_plan(
                "i",
                DataType::Int32,
                typeof_expr,
                "t",
                DataType::Utf8,
                false,
            ),
            None,
            &options,
        )
        .unwrap();
    assert!(!positive.has_verify_errors());
    assert!(
        positive
            .plan
            .display_tree()
            .contains("TableScan: a projection=[*], limit=5"),
        "total TYPEOF(i) on LEFT JOIN right side must allow LimitPushdown:\n{}",
        positive.plan.display_tree()
    );
    insta::assert_snapshot!(
        "positive_left_join_typeof_limit_pushdown",
        positive.render_trace(&options)
    );

    // Negative: fallible `CAST(s AS INT)` on the `LEFT JOIN` right side must keep `Limit(5)`
    // above the join so rows beyond the left prefix cannot mask runtime cast errors.
    let cast_expr = Expr::Cast {
        expr: Box::new(col_with_id(ColumnId(3), None, "s", DataType::Utf8)),
        data_type: DataType::Int32,
    };
    let negative = Optimizer::new()
        .optimize_with_trace_options(
            left_join_limit_plan("s", DataType::Utf8, cast_expr, "n", DataType::Int32, true),
            None,
            &options,
        )
        .unwrap();
    assert!(!negative.has_verify_errors());
    assert!(
        !negative.plan.display_tree().contains("limit=5"),
        "fallible CAST(s AS INT) on LEFT JOIN right side must block LimitPushdown:\n{}",
        negative.plan.display_tree()
    );
    insta::assert_snapshot!(
        "negative_left_join_fallible_cast_limit_pushdown",
        negative.render_trace(&options)
    );
}

#[test]
fn volatile_join_residual_is_not_relocated_by_join_reorder() {
    let a = bound_scan("a", &[(1, "ak", DataType::Int32, false)]);
    let b = bound_scan("b", &[(2, "bk", DataType::Int32, false)]);
    let c = bound_scan("c", &[(3, "ck", DataType::Int32, false)]);
    let ak = col_with_id(ColumnId(1), None, "ak", DataType::Int32);
    let bk = col_with_id(ColumnId(2), None, "bk", DataType::Int32);
    let ck = col_with_id(ColumnId(3), None, "ck", DataType::Int32);
    let ab_schema = a.schema().merge(&b.schema());
    let ab = LogicalPlan::Join {
        left: Box::new(a),
        right: Box::new(b),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(ak.eq(bk.clone())),
        schema: ab_schema,
    };
    let abc_schema = ab.schema().merge(&c.schema());
    let rand_lt = goose_ir::scalar_fn(ScalarFunc::Random, vec![]).lt(lit(0.5_f64));
    let abc = LogicalPlan::Join {
        left: Box::new(ab),
        right: Box::new(c),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(bk.eq(ck).and(rand_lt)),
        schema: abc_schema,
    };
    let result = Optimizer::new()
        .optimize_with_trace_options(abc, None, &TraceOptions::default().with_verify(true))
        .unwrap();
    assert!(!result.has_verify_errors());
    // The volatile residual must remain attached to the outer join above `a JOIN b`, never
    // relocated onto the inner `a JOIN b` join.
    let LogicalPlan::Join {
        left, condition, ..
    } = &result.plan
    else {
        panic!("expected top-level Join:\n{}", result.plan.display_tree());
    };
    assert!(
        condition
            .as_ref()
            .is_some_and(|c| c.to_string().contains("RANDOM()")),
        "RANDOM() residual must stay on outer join:\n{}",
        result.plan.display_tree()
    );
    assert!(
        !left.display_tree().contains("RANDOM()"),
        "RANDOM() must not be relocated into inner a JOIN b:\n{}",
        result.plan.display_tree()
    );
}

#[test]
fn distinct_self_join_preserves_per_pair_draws() {
    use goose_ir::col;
    use goose_ir::scalar_fn;
    use goose_optimizer::rules::ExistentialSelfJoin;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::project_named;
    use goose_optimizer::test_utils::scan;

    let side = |k, v| project_named(scan("t", &["k", "v"]), vec![(col("k"), k), (col("v"), v)]);
    let pairs = join(
        side("ak", "av"),
        side("bk", "bv"),
        JoinType::Inner,
        vec![(col("ak"), col("bk"))],
        Some(col("av").lt(col("bv"))),
    );
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("ExistentialSelfJoin");
    for (name, value, collapses) in [
        ("existential_self_join_key", col("bk"), true),
        (
            "existential_self_join_uuid",
            scalar_fn(ScalarFunc::Uuid, vec![]),
            false,
        ),
    ] {
        let plan = LogicalPlan::distinct(project_named(
            pairs.clone(),
            vec![(col("ak"), "k"), (value, "u")],
        ));
        let result = Optimizer::with_rules(vec![Box::new(ExistentialSelfJoin)], 1)
            .optimize_with_trace_options(plan, None, &options)
            .unwrap();
        assert!(!result.has_verify_errors());
        assert_eq!(result.trace.iter().any(|pass| pass.changed), collapses);
        insta::assert_snapshot!(name, result.render_trace(&options));
    }
}

#[test]
fn positive_and_negative_subquery_domain_gate_snapshots() {
    let options = TraceOptions::default().with_facts(true).with_verify(true);

    // Positive: multi-table join `fact x dim` with `f.k = d.dk` followed by chained fallible
    // uncorrelated `IN`, `NOT EXISTS`, and `CAST(d.dseq AS INT) <= (SELECT rval FROM one_row)`.
    // Lifts cleanly using 1-row Domain Gates with zero Cartesian `Cross` joins and zero
    // permission-tagged CTEs.
    let fk_id = next_column_id();
    let dk_id = next_column_id();
    let dseq_id = next_column_id();
    let tsval_id = next_column_id();
    let sval_id = next_column_id();
    let u_id = next_column_id();
    let eval_id = next_column_id();
    let one_id = next_column_id();
    let rval_id = next_column_id();
    let cnt_id = next_column_id();

    let fact = bound_scan("fact", &[(fk_id.0, "fk", DataType::Int32, true)]);
    let dim = bound_scan(
        "dim",
        &[
            (dk_id.0, "dk", DataType::Int32, true),
            (dseq_id.0, "dseq", DataType::Int64, true),
        ],
    );
    let cross_fd = LogicalPlan::Join {
        left: Box::new(fact.clone()),
        right: Box::new(dim.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema: fact.schema().merge(&dim.schema()),
    };

    let sub_zero = bound_scan("sub_zero", &[(tsval_id.0, "tsval", DataType::Int64, true)]);
    let sub_two = bound_scan("sub_two", &[(sval_id.0, "sval", DataType::Int64, true)]);
    let u_field = Field::new("v", DataType::Int64, true).with_id(u_id);
    let u_proj = LogicalPlan::Project {
        input: Box::new(sub_two),
        exprs: vec![Expr::Cast {
            expr: Box::new(Expr::Cast {
                expr: Box::new(col_with_id(sval_id, None, "sval", DataType::Int64)),
                data_type: DataType::Int32,
            }),
            data_type: DataType::Int64,
        }],
        schema: Schema::new(vec![u_field.clone()]),
    };
    let in_join_schema = sub_zero.schema().merge(&u_proj.schema());
    let in_join = LogicalPlan::Join {
        left: Box::new(sub_zero),
        right: Box::new(u_proj),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(
            col_with_id(tsval_id, None, "tsval", DataType::Int64).eq(col_ref(&u_field)),
        ),
        schema: in_join_schema,
    };
    let in_subquery = LogicalPlan::Project {
        input: Box::new(in_join),
        exprs: vec![col_with_id(tsval_id, None, "tsval", DataType::Int64)],
        schema: Schema::new(vec![
            Field::new("tsval", DataType::Int64, true).with_id(tsval_id),
        ]),
    };
    let in_conjunct = Expr::InSubquery {
        expr: Box::new(col_with_id(dseq_id, None, "dseq", DataType::Int64)),
        subquery: Box::new(in_subquery),
        negated: false,
        comparison: BinaryOp::Eq,
    };

    let sub_err = bound_scan("sub_err", &[(eval_id.0, "eval", DataType::Int64, true)]);
    let exists_subquery = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(sub_err),
            predicate: Expr::Cast {
                expr: Box::new(col_with_id(eval_id, None, "eval", DataType::Int64)),
                data_type: DataType::Int32,
            }
            .eq(lit(5_i32)),
        }),
        exprs: vec![lit(1_i64)],
        schema: Schema::new(vec![
            Field::new("one", DataType::Int64, false).with_id(one_id),
        ]),
    };
    let not_exists_conjunct = Expr::Exists {
        subquery: Box::new(exists_subquery),
        negated: true,
    };

    let one_row = bound_scan("one_row", &[(rval_id.0, "rval", DataType::Int64, true)]);
    let cast_dseq = Expr::Cast {
        expr: Box::new(Expr::Cast {
            expr: Box::new(col_with_id(dseq_id, None, "dseq", DataType::Int64)),
            data_type: DataType::Int32,
        }),
        data_type: DataType::Int64,
    };
    let cast_scalar_conjunct = cast_dseq.lte(Expr::ScalarSubquery(Box::new(one_row)));

    let fk = col_with_id(fk_id, None, "fk", DataType::Int32);
    let dk = col_with_id(dk_id, None, "dk", DataType::Int32);
    let pos_filter = LogicalPlan::Filter {
        input: Box::new(cross_fd),
        predicate: fk
            .eq(dk)
            .and(in_conjunct)
            .and(not_exists_conjunct)
            .and(cast_scalar_conjunct),
    };
    let pos_plan = LogicalPlan::Aggregate {
        input: Box::new(pos_filter),
        group_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        aggr_exprs: vec![goose_ir::count_star()],
        schema: Schema::new(vec![
            Field::new("cnt", DataType::Int64, false).with_id(cnt_id),
        ]),
    };

    let pos_result = Optimizer::new()
        .optimize_with_trace_options(pos_plan, None, &options)
        .unwrap();
    assert!(
        !pos_result.has_verify_errors(),
        "unexpected verify failure on positive domain gate chain:\n{}",
        pos_result.render_trace(&options)
    );
    let pos_tree = pos_result.plan.display_tree();
    assert!(
        !pos_tree.contains("Join (Cross)"),
        "chained fallible subqueries must not materialize a Cross join:\n{pos_tree}"
    );
    assert!(
        pos_tree.contains("Limit: skip=0, fetch=Some(1)") && pos_tree.contains("Project: []"),
        "expected 0-column 1-row Domain Gate:\n{pos_tree}"
    );
    if let LogicalPlan::WithCtes { ctes, .. } = &pos_result.plan {
        assert!(
            ctes.iter().all(|c| !goose_ir::is_permission_cte_id(c.id)),
            "domain gate must not synthesize permission-tagged CTEs:\n{pos_tree}"
        );
    }
    insta::assert_snapshot!(
        "positive_domain_gate_chains_in_exists_cast_without_cross_join",
        pos_result.render_trace(&options)
    );

    // Negative guard 1: infallible uncorrelated `EXISTS`, `IN`, and scalar `MAX` over `fact x dim`
    // lift directly without synthesizing any Domain Gate or `WithCtes`.
    let fk2_id = next_column_id();
    let dk2_id = next_column_id();
    let dseq2_id = next_column_id();
    let v2_id = next_column_id();
    let e2_id = next_column_id();
    let m2_id = next_column_id();
    let mx2_id = next_column_id();
    let cnt2_id = next_column_id();

    let fact2 = bound_scan("fact", &[(fk2_id.0, "fk", DataType::Int32, true)]);
    let dim2 = bound_scan(
        "dim",
        &[
            (dk2_id.0, "dk", DataType::Int32, true),
            (dseq2_id.0, "dseq", DataType::Int64, true),
        ],
    );
    let cross_fd2 = LogicalPlan::Join {
        left: Box::new(fact2.clone()),
        right: Box::new(dim2.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema: fact2.schema().merge(&dim2.schema()),
    };
    let safe_in_scan = bound_scan("safe_in", &[(v2_id.0, "v", DataType::Int64, true)]);
    let safe_in = Expr::InSubquery {
        expr: Box::new(col_with_id(dseq2_id, None, "dseq", DataType::Int64)),
        subquery: Box::new(safe_in_scan),
        negated: false,
        comparison: BinaryOp::Eq,
    };
    let safe_exists = Expr::Exists {
        subquery: Box::new(bound_scan(
            "safe_exists",
            &[(e2_id.0, "e", DataType::Int32, true)],
        )),
        negated: false,
    };
    let safe_max_scan = bound_scan("safe_max", &[(m2_id.0, "m", DataType::Int64, true)]);
    let max_field = Field::new("mx", DataType::Int64, true).with_id(mx2_id);
    let safe_max = Expr::ScalarSubquery(Box::new(LogicalPlan::Aggregate {
        input: Box::new(safe_max_scan),
        group_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        aggr_exprs: vec![goose_ir::max(col_with_id(
            m2_id,
            None,
            "m",
            DataType::Int64,
        ))],
        schema: Schema::new(vec![max_field]),
    }));
    let neg_filter = LogicalPlan::Filter {
        input: Box::new(cross_fd2),
        predicate: col_with_id(fk2_id, None, "fk", DataType::Int32)
            .eq(col_with_id(dk2_id, None, "dk", DataType::Int32))
            .and(safe_in)
            .and(safe_exists)
            .and(col_with_id(dseq2_id, None, "dseq", DataType::Int64).lte(safe_max)),
    };
    let neg_plan = LogicalPlan::Aggregate {
        input: Box::new(neg_filter),
        group_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        aggr_exprs: vec![goose_ir::count_star()],
        schema: Schema::new(vec![
            Field::new("cnt", DataType::Int64, false).with_id(cnt2_id),
        ]),
    };

    let neg_options = options
        .with_all_passes(true)
        .with_why_not("SubqueryDecorrelation");
    let neg_result = Optimizer::new()
        .optimize_with_trace_options(neg_plan, None, &neg_options)
        .unwrap();
    assert!(
        !neg_result.has_verify_errors(),
        "unexpected verify failure on infallible uncorrelated subquery plan:\n{}",
        neg_result.render_trace(&neg_options)
    );
    let neg_tree = neg_result.plan.display_tree();
    assert!(
        !neg_tree.contains("WithCtes") && !neg_tree.contains("Join (Cross)"),
        "infallible uncorrelated subqueries must skip domain gates and Cross joins:\n{neg_tree}"
    );
    insta::assert_snapshot!(
        "negative_domain_gate_skips_infallible_uncorrelated_subqueries",
        neg_result.render_trace(&neg_options)
    );
}

#[test]
fn positive_and_negative_dependent_join_lowering_trace_snapshots() {
    let options = TraceOptions::default().with_facts(true).with_verify(true);

    let build_correlated_sum = |qty_ty: DataType, divide_sum: bool| {
        let outer_id = Field::new("id", DataType::Int64, false).with_id(next_column_id());
        let outer = LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            Schema::new(vec![outer_id.clone()]),
        ));
        let fk = Field::new("k", DataType::Int64, false).with_id(next_column_id());
        let qty = Field::new("qty", qty_ty, false).with_id(next_column_id());
        let fact = LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            Schema::new(vec![fk.clone(), qty.clone()]),
        ));
        let filtered = LogicalPlan::Filter {
            input: Box::new(fact),
            predicate: col_ref(&fk).eq(outer_ref(&outer_id)),
        };
        let sum_expr = goose_ir::sum(col_ref(&qty));
        let sum_field = Field::new("s", sum_expr.get_type(), true).with_id(next_column_id());
        let agg = LogicalPlan::Aggregate {
            input: Box::new(filtered),
            group_exprs: vec![],
            grouping_sets: vec![],
            default_groups: vec![],
            aggr_exprs: vec![sum_expr],
            schema: Schema::new(vec![sum_field.clone()]),
        };
        let sub_plan = if divide_sum {
            let div_field = Field::new("q", DataType::Float64, true).with_id(next_column_id());
            LogicalPlan::Project {
                input: Box::new(agg),
                exprs: vec![binary(lit(10.0_f64), BinaryOp::Div, col_ref(&sum_field))],
                schema: Schema::new(vec![div_field]),
            }
        } else {
            agg
        };
        let res_field = Field::new("res", sub_plan.schema().field(0).data_type.clone(), true)
            .with_id(next_column_id());
        LogicalPlan::Project {
            input: Box::new(outer),
            exprs: vec![col_ref(&outer_id), Expr::ScalarSubquery(Box::new(sub_plan))],
            schema: Schema::new(vec![outer_id, res_field]),
        }
    };

    // Positive: fallible post-aggregate expression routes through standard `DependentJoin`
    // (`WithCtes` + distinct outer binding domain + `IS NOT DISTINCT FROM`).
    let pos_result = Optimizer::with_rules(vec![Box::new(SubqueryDecorrelation)], 1)
        .optimize_with_trace_options(build_correlated_sum(DataType::Int64, true), None, &options)
        .unwrap();
    assert!(
        !pos_result.has_verify_errors(),
        "unexpected verify failure:\n{}",
        pos_result.render_trace(&options)
    );
    let pos_tree = pos_result.plan.display_tree();
    assert!(
        pos_tree.contains("WithCtes") && pos_tree.contains("IS NOT DISTINCT FROM"),
        "expected DependentJoin lowering with binding domain CTE:\n{pos_tree}"
    );
    insta::assert_snapshot!(
        "positive_dependent_join_lowers_fallible_correlated_subquery",
        pos_result.render_trace(&options)
    );

    // Negative: infallible equi-correlated `SUM(Float64)` stays on direct predicate lifting
    // with no shared outer CTE and no binding domain.
    let neg_result = Optimizer::with_rules(vec![Box::new(SubqueryDecorrelation)], 1)
        .optimize_with_trace_options(
            build_correlated_sum(DataType::Float64, false),
            None,
            &options,
        )
        .unwrap();
    assert!(
        !neg_result.has_verify_errors(),
        "unexpected verify failure:\n{}",
        neg_result.render_trace(&options)
    );
    let neg_tree = neg_result.plan.display_tree();
    assert!(
        !neg_tree.contains("WithCtes") && !neg_tree.contains("CteRef"),
        "infallible equi-correlated subquery must skip DependentJoin:\n{neg_tree}"
    );
    insta::assert_snapshot!(
        "negative_direct_lifting_skips_dependent_join_for_infallible_correlated_subquery",
        neg_result.render_trace(&options)
    );
}
