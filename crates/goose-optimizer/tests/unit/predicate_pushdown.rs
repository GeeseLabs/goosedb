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
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::split_conjunction_ref;
use goose_optimizer::test_utils::bindings::positional_key;
use goose_optimizer::test_utils::bindings::same_physical_expr;
use goose_optimizer::test_utils::bindings::slot;
mod offset {
    pub use goose_optimizer::test_utils::algebra::bounds_test_counters as test_counters;
    pub use goose_optimizer::test_utils::algebra::reset_bounds_test_counters as reset_test_counters;
}
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::col_typed;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_optimizer::OptimizerRule;
use goose_optimizer::test_utils::algebra::CteBlockAnalysis;
use goose_optimizer::test_utils::algebra::TEST_CROSS_INVALIDATE_STEPS;
use goose_optimizer::test_utils::disjunction::TEST_FOLD_EXPR_NODES;
use goose_optimizer::test_utils::filter;
use goose_optimizer::test_utils::join;
use goose_optimizer::test_utils::predicate_pushdown::*;
use goose_optimizer::test_utils::project;
use goose_optimizer::test_utils::scan;

fn push(p: LogicalPlan) -> LogicalPlan {
    crate::assert_converges(&p);
    PredicatePushdown.optimize(p).unwrap().0
}

fn qualified_x_scan() -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(
            ["l", "r"]
                .map(|q| {
                    Field::new("x", DataType::Int64, true)
                        .with_qualifier(q)
                        .with_id(goose_ir::next_column_id())
                })
                .to_vec(),
        ),
    ))
}

fn missing_x(q: &str) -> Expr {
    goose_ir::col_with_id(goose_ir::ColumnId(17), Some(q.into()), "x", DataType::Int64)
}

#[test]
fn mapped_and_stacked_filters_index_each_resolved_slot_once() {
    let input = qualified_x_scan();
    let schema = input.schema();
    let xl = col_ref(schema.field(0));
    let xr = col_ref(schema.field(1));
    let projected =
        goose_optimizer::test_utils::project_named(input, vec![(xl, "a"), (xr.clone(), "b")]);
    let pred = col("a")
        .eq(lit(1i64))
        .and(col("b").eq(lit(1i64)))
        .and(col("a").eq(lit(1i64)));
    TEST_MAPPED_PARTS.with(|c| c.set(0));
    let (out, changed) = PredicatePushdown.optimize(filter(projected, pred)).unwrap();
    assert!(changed);
    assert_eq!(TEST_MAPPED_PARTS.with(std::cell::Cell::get), 3);
    let LogicalPlan::Project { input, .. } = &out else {
        panic!()
    };
    let again = filter((**input).clone(), xr.eq(lit(1i64)));
    TEST_SCAN_FILTER_PROBES.with(|c| c.set(0));
    let (merged, _) = PredicatePushdown.optimize(again).unwrap();
    let LogicalPlan::Filter { input, predicate } = &merged else {
        panic!()
    };
    let LogicalPlan::TableScan(scan) = input.as_ref() else {
        panic!()
    };
    let scan_refs: Vec<&Expr> = scan.filters.iter().collect();
    for parts in [split_conjunction_ref(predicate), scan_refs] {
        let slots: Vec<_> = parts
            .into_iter()
            .map(|p| goose_optimizer::test_utils::bindings::single_slot(p, |e| slot(e, &schema)))
            .collect();
        assert_eq!(slots, [Some(0), Some(1)]);
    }
    assert_eq!(TEST_SCAN_FILTER_PROBES.with(std::cell::Cell::get), 4);
}

#[test]
fn scan_does_not_redirect_a_missing_id_to_a_hidden_column() {
    let mut input = qualified_x_scan();
    let LogicalPlan::TableScan(scan) = &mut input else {
        panic!()
    };
    scan.schema.fields[0].id = goose_ir::ColumnId(17);
    scan.projection = Some(vec![1]);
    let plan = filter(input, missing_x("r").eq(lit(1i64)));
    assert_eq!(
        PredicatePushdown.optimize(plan.clone()).unwrap(),
        (plan, false)
    );
}

#[test]
fn partition_matching_probes_only_resolved_subexpressions() {
    let input = qualified_x_scan();
    let schema = input.schema();
    let xl = col_ref(schema.field(0));
    let xr = col_ref(schema.field(1));
    let partition = goose_ir::is_null(xl.clone());
    let keys = vec![PartitionKeys::new(&[partition], &schema)];
    for (expr, matches, probes) in [(xl, true, 1), (xr, false, 2)] {
        TEST_PARTITION_PROBES.with(|c| c.set(0));
        let candidate = goose_ir::is_null(expr);
        assert_eq!(
            partition_filter(&candidate, &schema, &schema, &keys, || true),
            matches
        );
        assert_eq!(TEST_PARTITION_PROBES.with(std::cell::Cell::get), probes);
    }
}

#[test]
fn nested_window_predicate_builds_keys_only_for_matching_sizes() {
    const DEPTH: usize = 512;
    let schema = qualified_x_scan().schema();
    let xl = col_ref(schema.field(0));
    let xr = col_ref(schema.field(1));
    let chain = |base: &Expr, depth| (0..depth).fold(base.clone(), |e, _| goose_ir::is_null(e));
    let candidate = chain(&xr, DEPTH);
    for (depth, key_nodes) in [(DEPTH + 1, 0), (DEPTH, DEPTH + 1), (1, 2)] {
        let keys = [PartitionKeys::new(&[chain(&xl, depth)], &schema)];
        TEST_PARTITION_PROBES.set(0);
        TEST_PARTITION_KEY_NODES.set(0);
        assert!(!partition_filter(
            &candidate,
            &schema,
            &schema,
            &keys,
            || panic!()
        ));
        assert_eq!(TEST_PARTITION_PROBES.get(), DEPTH + 1);
        assert_eq!(TEST_PARTITION_KEY_NODES.get(), key_nodes);
    }
}

#[test]
fn join_filters_only_use_forwarded_output_positions() {
    let values = |names: &[&str]| LogicalPlan::Values {
        schema: Schema::new(
            names
                .iter()
                .map(|n| {
                    Field::new(*n, DataType::Boolean, true).with_id(goose_ir::next_column_id())
                })
                .collect(),
        ),
        rows: vec![],
    };
    let left = values(&["k", "m"]);
    let right = values(&["j"]);
    let k_ref = col_ref(left.schema().field(0));
    let j_ref = col_ref(right.schema().field(0));
    let result = Field::new("m", DataType::Boolean, true).with_id(goose_ir::ColumnId(17));
    let mut output = left.schema();
    output.fields.push(result.clone());
    for kind in [JoinType::LeftMark, JoinType::LeftMarkIn, JoinType::Single] {
        let columns = JoinColumns::new(&left, &right, Some((&output, kind)));
        TEST_JOIN_OUTPUT_LOOKUPS.with(|c| c.set(0));
        assert_eq!(columns.side(&k_ref), JoinSide::Left);
        assert_eq!(columns.side(&col_ref(&result)), JoinSide::Unresolved);
        // The scalar output can also happen to match the right input's slot.
        let merged = left.schema().merge(&right.schema());
        let columns = JoinColumns::new(&left, &right, Some((&merged, kind)));
        assert_eq!(columns.side(&j_ref), JoinSide::Unresolved);
        assert_eq!(TEST_JOIN_OUTPUT_LOOKUPS.with(std::cell::Cell::get), 3);
    }
    let probe = left.schema();
    for kind in [JoinType::LeftSemi, JoinType::LeftAnti] {
        let columns = JoinColumns::new(&left, &right, Some((&probe, kind)));
        assert_eq!(columns.side(&j_ref), JoinSide::Unresolved);
    }
    assert_eq!(
        JoinColumns::new(&left, &right, None).side(&j_ref),
        JoinSide::Right
    );
}

#[test]
fn single_join_derives_right_cardinality_once_for_many_conjuncts() {
    const N: i64 = 4096;
    let right = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
        rows: (0..N).map(|i| vec![ScalarValue::Int64(i)]).collect(),
    };
    let single = join(scan("t", &["k"]), right, JoinType::Single, vec![], None);
    let predicate = (0..N)
        .map(|i| col("k").neq(lit(i)))
        .reduce(Expr::and)
        .unwrap();
    TEST_SINGLE_RIGHT_DERIVATIONS.with(|c| c.set(0));
    let (out, changed) = PredicatePushdown
        .optimize(filter(single, predicate))
        .unwrap();
    assert_eq!(TEST_SINGLE_RIGHT_DERIVATIONS.with(std::cell::Cell::get), 1);
    assert!(!changed);
    let LogicalPlan::Filter { predicate, .. } = &out else {
        panic!()
    };
    assert_eq!(split_conjunction_ref(predicate).len(), N as usize);
}

#[test]
fn total_functions_cross_unnest_join_and_project() {
    let base = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("d", DataType::Date32, true),
        ])
        .with_global_ids(),
    ));
    let trim = scalar_fn(ScalarFunc::Trim, vec![col("s")]);
    let text = scalar_fn(ScalarFunc::Coalesce, vec![trim, lit("")]);
    let year = scalar_fn(ScalarFunc::ExtractYear, vec![col("d")]);
    let p = goose_optimizer::test_utils::project_named(base, vec![(text, "name"), (year, "year")]);
    let left = LogicalPlan::Unnest {
        mode: goose_ir::UnnestMode::Unnest,
        input: Box::new(p),
        outer_on: None,
        exprs: vec![scalar_fn(ScalarFunc::MakeArray, vec![lit(1i64)])],
        fields: vec![Field::new("v", DataType::Variant, true).with_id(goose_ir::next_column_id())],
    };
    let pred = scalar_fn(ScalarFunc::Trim, vec![col("name")])
        .eq(lit("a"))
        .and(col("year").eq(lit(2025i32)));
    let out = push(filter(left, pred));
    assert!(
        matches!(&out, LogicalPlan::Unnest { input, .. } if matches!(&**input, LogicalPlan::Project { input, .. } if matches!(&**input,LogicalPlan::Filter { .. })))
    );
    let cond = scalar_fn(ScalarFunc::Coalesce, vec![col("x"), lit(0i64)]).gt(lit(2i64));
    let out = push(join(
        scan("l", &["x"]),
        scan("r", &["y"]),
        JoinType::Inner,
        vec![],
        Some(cond),
    ));
    assert!(matches!(
        out,
        LogicalPlan::Join {
            condition: None,
            ..
        }
    ));
}

#[test]
fn affine_inverse_checks_both_operations() {
    let base = scan("t", &["x"]);
    let bounded = filter(base.clone(), col("x").lte(lit(100i64)));
    let plan = |input, n: i64| {
        filter(
            goose_optimizer::test_utils::project_named(input, vec![(col("x") + lit(5i64), "y")]),
            col("y").gt(lit(n)),
        )
    };
    let out = push(plan(bounded.clone(), 10));
    assert!(out.any_expr(&mut |e| e.to_string() == "(x > 5)"));
    for p in [plan(base, 10), plan(bounded, i64::MIN)] {
        assert!(matches!(push(p), LogicalPlan::Filter { .. }));
    }
}

#[test]
fn pushdown_crosses_non_volatile_fallible_siblings_and_guards_volatile_unnest() {
    let t = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ])
        .with_global_ids(),
    ));
    let tx = col_ref(t.schema().field(0));
    let ts = col_ref(t.schema().field(1));
    let cast = goose_ir::cast(ts.clone(), DataType::Int64);
    let unnest = LogicalPlan::Unnest {
        mode: goose_ir::UnnestMode::Unnest,
        input: Box::new(t.clone()),
        exprs: vec![scalar_fn(ScalarFunc::MakeArray, vec![cast])],
        fields: vec![Field::new("v", DataType::Variant, true).with_id(goose_ir::next_column_id())],
        outer_on: Some(lit(true)),
    };
    assert!(matches!(
        push(filter(unnest, tx.clone().eq(lit(1i64)))),
        LogicalPlan::Unnest { .. }
    ));
    let volatile_unnest = LogicalPlan::Unnest {
        mode: goose_ir::UnnestMode::Unnest,
        input: Box::new(t.clone()),
        exprs: vec![scalar_fn(
            ScalarFunc::MakeArray,
            vec![scalar_fn(ScalarFunc::Random, vec![])],
        )],
        fields: vec![Field::new("v", DataType::Variant, true).with_id(goose_ir::next_column_id())],
        outer_on: Some(lit(true)),
    };
    assert!(matches!(
        push(filter(volatile_unnest, tx.clone().eq(lit(1i64)))),
        LogicalPlan::Filter { .. }
    ));
    let q = goose_optimizer::test_utils::project_named(
        filter(t, tx.clone().lte(lit(10i64))),
        vec![
            (tx.clone() + lit(1i64), "y"),
            (goose_ir::cast(ts, DataType::Int64), "n"),
        ],
    );
    let out = push(filter(q, col("y").gt(lit(1i64))));
    assert!(out.any_expr(&mut |e| e == &tx.clone().gt(lit(0i64))));
}

#[test]
fn infallible_join_conjuncts_commute_past_fallible_prefix_while_fallible_stays_above() {
    let field = |q: &str, name: &str| {
        Field::new(name, DataType::Int64, false)
            .with_qualifier(q)
            .with_id(goose_ir::next_column_id())
    };
    let left = LogicalPlan::Values {
        schema: Schema::new(vec![
            field("l", "k"),
            Field::new("s", DataType::Utf8, false)
                .with_qualifier("l")
                .with_id(goose_ir::next_column_id()),
        ]),
        rows: vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
            vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
        ],
    };
    let right = LogicalPlan::TableScan(TableScanSpec::new(
        "u",
        Schema::new(vec![field("r", "k"), field("r", "b")]),
    ));
    let lk = col_ref(left.schema().field(0));
    let ls = col_ref(left.schema().field(1));
    let rk = col_ref(right.schema().field(0));
    let cast = goose_ir::cast(ls, DataType::Int64).gt(lit(0i64));
    for (kind, on, later) in [
        (
            JoinType::Left,
            vec![(lk.clone(), rk.clone())],
            lk.clone().eq(lit(1i64)),
        ),
        (JoinType::Cross, vec![], lk.lt(rk)),
    ] {
        let plan = filter(
            join(left.clone(), right.clone(), kind, on, None),
            cast.clone().and(later),
        );
        let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
        assert!(changed);
        // The fallible CAST predicate itself must remain above the join.
        let LogicalPlan::Filter { predicate, .. } = &out else {
            panic!("expected fallible CAST predicate to stay above join:\n{out}");
        };
        assert_eq!(*predicate, cast);
    }
}

#[test]
fn division_guard_must_exclude_zero_on_the_divisor_slot() {
    let schema = scan("l", &["x", "y"]).schema();
    let x = col_ref(schema.field(0));
    let y = col_ref(schema.field(1));
    let case = |guard| Expr::Case {
        operand: None,
        when_then: vec![(guard, binary(lit(1i64), BinaryOp::Div, x.clone()))],
        else_expr: Some(Box::new(lit(ScalarValue::Null(DataType::Float64)))),
        data_type: DataType::Float64,
    };
    assert!(expr_is_total_for_filter(
        &case(x.clone().gt(lit(0i64))),
        &schema
    ));
    assert!(!expr_is_total_for_filter(&case(y.gt(lit(0i64))), &schema));
    assert!(!expr_is_total_for_filter(
        &case(x.clone().gte(lit(0i64))),
        &schema
    ));
}

#[test]
fn positional_join_keys_preserve_qualified_slots() {
    let field = |q: &str| {
        Field::new("x", DataType::Int64, false)
            .with_qualifier(q)
            .with_id(goose_ir::next_column_id())
    };
    let fl = field("l");
    let fr = field("r");
    let fs = field("s");
    let left = LogicalPlan::TableScan(TableScanSpec::new("l", Schema::new(vec![fl.clone()])));
    let right = LogicalPlan::TableScan(TableScanSpec::new(
        "r",
        Schema::new(vec![fr.clone(), fs.clone()]),
    ));
    let schema = left.schema().merge(&right.schema());
    let xl = col_ref(&fl);
    let xr = col_ref(&fr);
    let xs = col_ref(&fs);
    assert!(!same_physical_expr(
        &positional_key(&xl, &schema, 0).unwrap(),
        &positional_key(&xr, &schema, 0).unwrap(),
    ));
    let pred = xr
        .clone()
        .lt(xl.clone())
        .and(xs.clone().eq(xl.clone()))
        .and(xr.clone().eq(xl.clone()));
    let input = join(
        left,
        right,
        JoinType::Inner,
        vec![(xl.clone(), xr.clone())],
        Some(xl.clone().lt(xr.clone())),
    );
    let (out, changed) = PredicatePushdown.optimize(filter(input, pred)).unwrap();
    assert!(changed);
    let LogicalPlan::Join {
        left,
        right,
        condition,
        ..
    } = &out
    else {
        panic!()
    };
    let (on, filter) = goose_optimizer::test_utils::bindings::split_join_condition_infallible(
        condition.as_ref(),
        &left.schema_ref(),
        &right.schema_ref(),
    );
    assert_eq!(on, vec![(xl.clone(), xr.clone()), (xl.clone(), xs)]);
    assert_eq!(filter, Some(xl.clone().lt(xr.clone()).and(xr.lt(xl))));
}

#[test]
fn cross_equality_invalidation_visits_each_filter_bucket_once() {
    let base = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ])
        .with_global_ids(),
    ));
    let mut stack = goose_optimizer::test_utils::project_named(
        base,
        vec![
            (col("x"), "x"),
            (goose_ir::cast(col("s"), DataType::Int64), "y"),
        ],
    );
    let sx = col_ref(stack.schema().field(0));
    let sy = col_ref(stack.schema().field(1));
    for i in 0..100i64 {
        stack = filter(stack, sx.clone().gt(lit(i)));
    }
    let plan = join(stack, scan("r", &["k"]), JoinType::Cross, vec![], None);
    let LogicalPlan::Join { left, .. } = &plan else {
        panic!()
    };
    let mut memo = goose_ir::memo::PlanMemo::new();
    let root_id = memo.intern(&plan);
    let mut analysis = CteBlockAnalysis::analyze_with_memo(&plan, root_id, &mut memo);
    let pred = (sx + lit(1i64)).eq(sy);
    TEST_CROSS_INSIDE_STEPS.with(|c| c.set(0));
    TEST_CROSS_INVALIDATE_STEPS.with(|c| c.set(0));
    for _ in 0..2 {
        assert!(!is_cross_side_in_join(
            &pred,
            left,
            &left.schema_ref(),
            &mut analysis
        ));
    }
    assert_eq!(TEST_CROSS_INSIDE_STEPS.with(std::cell::Cell::get), 101);
    analysis.forget_subtree(left);
    let steps = TEST_CROSS_INVALIDATE_STEPS.with(std::cell::Cell::get);
    assert_eq!(steps, 102);
    let mut node = left.as_ref();
    loop {
        assert_eq!(
            analysis.get_cross_eq(std::ptr::from_ref(node) as usize, &[0, 0, 1, 1]),
            None
        );
        let LogicalPlan::Filter { input, .. } = node else {
            break;
        };
        node = input;
    }
}

#[test]
fn infallible_residuals_promote_past_fallible_prefix_while_fallible_stays_above() {
    let input = join(
        scan("t", &["a", "c"]),
        scan("u", &["b"]),
        JoinType::Inner,
        vec![],
        None,
    );
    let div_pred = (lit(1i64) / col("c")).gt(lit(0.0));
    let pred = div_pred
        .clone()
        .and(col("a").lt(col("b")))
        .and(col("b").lt(col("a")));
    let out = push(filter(input, pred));
    let LogicalPlan::Filter {
        input: join_node,
        predicate,
    } = &out
    else {
        panic!("expected fallible division to remain above join")
    };
    assert_eq!(predicate.to_string(), div_pred.to_string());
    assert!(matches!(
        join_node.as_ref(),
        LogicalPlan::Join {
            condition: Some(_),
            ..
        }
    ));
}

#[test]
fn unbounded_sum_prunes_rejected_rollup_defaults_under_one_way_refinement() {
    let input = scan("t", &["k", "v"]);
    let agg = LogicalPlan::Aggregate {
        aggr_exprs: vec![goose_ir::sum(col_ref(input.schema_ref().field(1)))],
        group_exprs: vec![col_ref(input.schema_ref().field(0))],
        input: Box::new(input),
        grouping_sets: vec![],
        schema: scan("agg", &["k", "total"]).schema(),
        default_groups: vec![vec![ScalarValue::Null(DataType::Int64)]],
    };
    let out = push(filter(agg, goose_ir::is_not_null(col("k"))));
    let LogicalPlan::Aggregate {
        default_groups,
        input,
        ..
    } = &out
    else {
        panic!("expected rollup default pruned and k IS NOT NULL pushed below Aggregate")
    };
    assert!(default_groups.is_empty());
    assert!(matches!(input.as_ref(), LogicalPlan::Filter { .. }));
}

#[test]
fn repeated_projection_substitution_is_bounded() {
    let mut plan = scan("t", &["s"]);
    for _ in 0..20 {
        let s = col_ref(plan.schema_ref().field(0));
        plan = goose_optimizer::test_utils::project_named(
            plan,
            vec![(scalar_fn(ScalarFunc::Coalesce, vec![s.clone(), s]), "s")],
        );
    }
    let direct = goose_optimizer::Optimizer::new()
        .optimize(filter(plan.clone(), col("s").eq(lit(1i64))))
        .unwrap();
    let mut node = &direct;
    while let LogicalPlan::Project { input, .. } = node {
        node = input;
    }
    let LogicalPlan::Filter { predicate, .. } = node else {
        panic!("{node}")
    };
    let mut count = 0;
    predicate.any_expr(&mut |_| {
        count += 1;
        false
    });
    assert!((4..=MAX_SUBSTITUTED_PREDICATE_NODES).contains(&count));

    let body = LogicalPlan::CteRef {
        id: 1,
        schema: plan.schema(),
    };
    let cte_plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan,
        }],
        body: Box::new(filter(body, col("s").eq(lit(1i64)))),
    };
    let out = goose_optimizer::Optimizer::new()
        .optimize(cte_plan)
        .unwrap();
    let LogicalPlan::WithCtes { ctes, .. } = &out else {
        panic!()
    };
    assert!(existing_filter_nodes(&ctes[0].plan) <= 128);
}

#[test]
fn projection_and_expand_use_output_slots() {
    let values = |names: &[&str], a: i64, b: i64| LogicalPlan::Values {
        schema: scan("t", names).schema(),
        rows: vec![vec![ScalarValue::Int64(a), ScalarValue::Int64(b)]],
    };
    let proj = goose_optimizer::test_utils::project_named(
        values(&["k", "a"], 0, 8),
        vec![(col("a"), "k"), (col("k"), "original")],
    );
    let k = col_ref(proj.schema().field(0));
    let expand = LogicalPlan::Aggregate {
        input: Box::new(values(&["a", "b"], 1, 2)),
        group_exprs: vec![col("a"), col("b")],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0, 1],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_qualifier("l"),
            Field::new("x", DataType::Int64, true).with_qualifier("r"),
            Field::new("gid", DataType::Int64, false),
        ]),
    };
    for (input, key, n) in [
        (proj, k, 8i64),
        (expand, goose_ir::qualified_col("l", "x"), 1),
    ] {
        let plan = goose_ir::test_support::bind_test_plan(filter(input, key.eq(lit(n))));
        let out = PredicatePushdown.optimize(plan).unwrap().0;
        let expected = format!("(a = {n})");
        assert!(
            matches!(out.children()[0], LogicalPlan::Filter { predicate, .. } if predicate.to_string() == expected)
        );
    }
}

#[test]
fn non_volatile_expand_and_sort_allow_pushdown_while_volatile_blocks() {
    let t = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ])
        .with_global_ids(),
    ));
    let ta = col_ref(t.schema().field(0));
    let ts = col_ref(t.schema().field(1));
    let cast = goose_ir::cast(ts, DataType::Int64);
    let sort = LogicalPlan::Sort {
        input: Box::new(t.clone()),
        exprs: vec![goose_ir::SortExpr::new(cast.clone(), true, false)],
    };
    let expand = LogicalPlan::Aggregate {
        input: Box::new(t.clone()),
        group_exprs: vec![ta.clone(), cast],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0, 1],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![0],
            },
        ],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("n", DataType::Int64, true),
            Field::new("gid", DataType::Int64, false),
        ])
        .with_global_ids(),
    };
    let pred = col("a").eq(col("n")).and(col("n").lte(lit(2i64)));
    let inferred = goose_optimizer::test_utils::equivalence::EquivalencePropagation
        .optimize(goose_ir::test_support::bind_test_plan(filter(expand, pred)))
        .unwrap()
        .0;
    let pushed_expand = push(inferred);
    assert!(
        pushed_expand.display_tree().contains("filters=["),
        "expected inferred bound on `a` to push below non-volatile grouping-set Aggregate: {pushed_expand}"
    );
    let pushed_sort = push(filter(sort, ta.clone().eq(lit(1i64))));
    assert!(matches!(
        &pushed_sort,
        LogicalPlan::Sort { input, .. } if matches!(**input, LogicalPlan::Filter { .. })
    ));
    // Volatile sort key must still block pushdown.
    let volatile_sort = LogicalPlan::Sort {
        input: Box::new(t),
        exprs: vec![goose_ir::SortExpr::new(
            scalar_fn(ScalarFunc::Random, vec![]),
            true,
            false,
        )],
    };
    assert!(matches!(
        push(filter(volatile_sort, ta.eq(lit(1i64)))),
        LogicalPlan::Filter { .. }
    ));
}

#[test]
fn outer_unnest_requires_array_or_null() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let variant = |v| lit(ScalarValue::Variant(v));
    use goose_ir::variant::VariantValue;
    assert!(!unnest_arg_is_safe_array(
        &variant(VariantValue::int(1)),
        &schema
    ));
    assert!(unnest_arg_is_safe_array(
        &variant(VariantValue::json_null()),
        &schema
    ));
    assert!(unnest_arg_is_safe_array(
        &scalar_fn(ScalarFunc::MakeArray, vec![lit(1i64)]),
        &schema
    ));
    assert!(!unnest_arg_is_safe_array(
        &scalar_fn(ScalarFunc::MakeArray, vec![col("s"); 512]),
        &schema
    ));
}

#[test]
fn round4_guards_join_columns_single_join_budget_and_or_absorption() {
    // 1. Qualified join columns classify by merged slot.
    let left_schema = Schema::new(vec![
        Field::new("x", DataType::Utf8, true)
            .with_qualifier("l")
            .with_id(goose_ir::next_column_id()),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("x", DataType::Utf8, true)
            .with_qualifier("r")
            .with_id(goose_ir::next_column_id()),
    ]);
    let rx = col_ref(right_schema.field(0));
    let l_scan = LogicalPlan::TableScan(TableScanSpec::new("l", left_schema));
    let r_scan = LogicalPlan::TableScan(TableScanSpec::new("r", right_schema));
    let residual = scalar_fn(ScalarFunc::Trim, vec![rx]).eq(lit("ok"));
    let pushed_join = push(join(
        l_scan,
        r_scan,
        JoinType::Inner,
        vec![],
        Some(residual),
    ));
    let LogicalPlan::Join { left, right, .. } = &pushed_join else {
        panic!("{pushed_join}")
    };
    assert!(matches!(left.as_ref(), LogicalPlan::TableScan(_)));
    assert!(matches!(right.as_ref(), LogicalPlan::Filter { .. }));

    // 2. SingleJoin with unbounded right side does not push left predicates.
    let vals = |name: &str, xs: &[i64]| LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new(name, DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
        rows: xs.iter().map(|&v| vec![ScalarValue::Int64(v)]).collect(),
    };
    let single = join(
        vals("k", &[0, 1]),
        vals("v", &[7, 8]),
        JoinType::Single,
        vec![],
        Some(col("k").eq(lit(0i64))),
    );
    let single_out = push(filter(single, col("k").eq(lit(1i64))));
    assert!(matches!(single_out, LogicalPlan::Filter { .. }));

    // 3. Oversized conjunct does not starve an independent later conjunct's budget.
    let wide_t = scan("t", &["k", "p"]);
    let proj = goose_optimizer::test_utils::project_named(
        wide_t,
        vec![(col("k"), "id"), (col("p"), "pk")],
    );
    let big_in = Expr::InList {
        expr: Box::new(col("id")),
        list: (0..100i64)
            .map(|i| scalar_fn(ScalarFunc::Coalesce, vec![col("id"), lit(i)]))
            .collect(),
        negated: false,
    };
    let budget_out = push(filter(proj, big_in.and(col("pk").eq(lit(7i64)))));
    assert!(matches!(
        &budget_out,
        LogicalPlan::Filter { input, .. }
            if matches!(
                input.as_ref(),
                LogicalPlan::Project { input, .. }
                    if matches!(input.as_ref(), LogicalPlan::Filter { .. })
            )
    ));

    // 4. Transparent Distinct/Sort are counted in existing_filter_nodes.
    let base = scan("t", &["a", "b"]);
    let big_filter = filter(
        base,
        Expr::InList {
            expr: Box::new(col("a")),
            list: (0..84i64)
                .map(|i| scalar_fn(ScalarFunc::Coalesce, vec![col("a"), lit(i)]))
                .collect(),
            negated: false,
        },
    );
    let distinct = LogicalPlan::distinct(big_filter);
    let proj_d = goose_optimizer::test_utils::project_named(
        distinct,
        vec![(
            scalar_fn(ScalarFunc::Coalesce, vec![col("b"), lit(0i64)]),
            "y",
        )],
    );
    let over_d = push(filter(proj_d, col("y").gt(lit(0i64))));
    assert!(matches!(over_d, LogicalPlan::Filter { .. }));

    // 5. OR absorption with fallible remainder must not drop the error.
    let k0 = col("k").eq(lit(0i64));
    let div = (lit(1i64) / col("c")).gt(lit(0.0));
    assert!(
        !factor_common_conjuncts(k0.clone().and(div).or(k0))
            .unwrap()
            .transformed
    );

    // 6. OR-side extraction uses merged-slot classification for qualified columns.
    let mix_left = Schema::new(vec![
        Field::new("x", DataType::Int64, true)
            .with_qualifier("l")
            .with_id(goose_ir::next_column_id()),
        Field::new("y", DataType::Int64, true)
            .with_qualifier("l")
            .with_id(goose_ir::next_column_id()),
    ]);
    let mix_right = Schema::new(vec![
        Field::new("x", DataType::Int64, true)
            .with_qualifier("r")
            .with_id(goose_ir::next_column_id()),
    ]);
    let mix_ly = col_ref(mix_left.field(1));
    let mix_rx = col_ref(mix_right.field(0));
    let mix_l = LogicalPlan::TableScan(TableScanSpec::new("l", mix_left));
    let mix_r = LogicalPlan::TableScan(TableScanSpec::new("r", mix_right));
    let or_pred = mix_rx
        .clone()
        .eq(lit(1i64))
        .and(mix_ly.clone().eq(lit(2i64)))
        .or(mix_rx.eq(lit(3i64)).and(mix_ly.eq(lit(4i64))));
    let mix_out = push(filter(
        join(mix_l, mix_r, JoinType::Left, vec![], None),
        or_pred,
    ));
    let LogicalPlan::Filter { input, .. } = &mix_out else {
        panic!("{mix_out}")
    };
    let LogicalPlan::Join { left, .. } = input.as_ref() else {
        panic!("{mix_out}")
    };
    let LogicalPlan::Filter { predicate, .. } = left.as_ref() else {
        panic!("{left}")
    };
    assert!(
        !predicate.to_string().contains("r.x"),
        "right-side column leaked into left join input: {predicate}"
    );

    // 6b. Fallible prefix blocks OR-side extraction across a LEFT JOIN.
    let fallible_or_left = Schema::new(vec![
        Field::new("s", DataType::Utf8, true)
            .with_qualifier("l")
            .with_id(goose_ir::next_column_id()),
        Field::new("y", DataType::Int64, true)
            .with_qualifier("l")
            .with_id(goose_ir::next_column_id()),
    ]);
    let fallible_or_right = Schema::new(vec![
        Field::new("x", DataType::Int64, true)
            .with_qualifier("r")
            .with_id(goose_ir::next_column_id()),
    ]);
    let fallible_ls = col_ref(fallible_or_left.field(0));
    let fallible_ly = col_ref(fallible_or_left.field(1));
    let fallible_rx = col_ref(fallible_or_right.field(0));
    let full_outer_l = LogicalPlan::TableScan(TableScanSpec::new("l", fallible_or_left));
    let full_outer_r = LogicalPlan::TableScan(TableScanSpec::new("r", fallible_or_right));
    let full_outer_pred = Expr::Cast {
        expr: Box::new(fallible_ls),
        data_type: DataType::Int64,
    }
    .gt(lit(0i64))
    .and(
        fallible_ly
            .clone()
            .eq(lit(2i64))
            .and(fallible_rx.clone().eq(lit(1i64)))
            .or(fallible_ly.eq(lit(4i64)).and(fallible_rx.eq(lit(3i64)))),
    );
    let full_outer_out = push(filter(
        join(full_outer_l, full_outer_r, JoinType::Left, vec![], None),
        full_outer_pred,
    ));
    let LogicalPlan::Filter {
        input: full_outer_in,
        predicate: remaining_pred,
    } = &full_outer_out
    else {
        panic!("{full_outer_out}")
    };
    assert!(
        remaining_pred.to_string().contains("CAST("),
        "fallible CAST prefix must remain above join: {remaining_pred}"
    );
    let LogicalPlan::Join {
        left: full_outer_left,
        ..
    } = full_outer_in.as_ref()
    else {
        panic!("{full_outer_out}")
    };
    assert!(
        matches!(full_outer_left.as_ref(), LogicalPlan::Filter { .. }),
        "infallible OR side predicate should push to left side past fallible CAST: {full_outer_out}"
    );

    // 6b. Deep identity-project chain pushes in O(N) without inverse re-derivation.
    let mut id_chain = scan("id_t", &["a", "b"]);
    for _ in 0..256 {
        id_chain = project(id_chain, vec![col("a"), col("b")]);
    }
    let (pushed_chain, changed) = PredicatePushdown
        .optimize(filter(id_chain, col("a").eq(lit(7i64))))
        .unwrap();
    assert!(changed);
    assert!(existing_filter_nodes(&pushed_chain) > 0);
    let mut cur = &pushed_chain;
    while let LogicalPlan::Project { input, .. } = cur {
        cur = input;
    }
    assert!(matches!(cur, LogicalPlan::Filter { .. }));

    // 6c. Wide cross join with 500 distinct equality conjuncts deduplicates in O(N).
    let wide_l_cols: Vec<String> = (0..500).map(|i| format!("l{i}")).collect();
    let wide_r_cols: Vec<String> = (0..500).map(|i| format!("r{i}")).collect();
    let wide_l_refs: Vec<&str> = wide_l_cols.iter().map(String::as_str).collect();
    let wide_r_refs: Vec<&str> = wide_r_cols.iter().map(String::as_str).collect();
    let wide_join = join(
        scan("wl", &wide_l_refs),
        scan("wr", &wide_r_refs),
        JoinType::Cross,
        vec![],
        None,
    );
    let wide_eqs = (0..500)
        .map(|i| col(format!("l{i}")).eq(col(format!("r{i}"))))
        .reduce(Expr::and)
        .unwrap();
    let (wide_out, wide_changed) = PredicatePushdown
        .optimize(filter(wide_join, wide_eqs))
        .unwrap();
    assert!(wide_changed);
    let LogicalPlan::Join {
        left,
        right,
        condition,
        ..
    } = &wide_out
    else {
        panic!("{wide_out}")
    };
    let (on, _) = goose_optimizer::test_utils::bindings::split_join_condition_infallible(
        condition.as_ref(),
        &left.schema_ref(),
        &right.schema_ref(),
    );
    assert_eq!(on.len(), 500);

    // 7. Window counts toward existing_filter_nodes for Project pushdown budget.
    let win_base = scan("t", &["a", "b"]);
    let win_a_field = win_base.schema().field(0).clone();
    let win_b_field = win_base.schema().field(1).clone();
    let win_big = filter(
        win_base,
        Expr::InList {
            expr: Box::new(col("a")),
            list: (0..84i64)
                .map(|i| scalar_fn(ScalarFunc::Coalesce, vec![col("a"), lit(i)]))
                .chain(std::iter::once(col("a")))
                .collect(),
            negated: false,
        },
    );
    let win = LogicalPlan::Window {
        input: Box::new(win_big),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(&win_b_field)],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        schema: Schema::new(vec![
            win_a_field,
            win_b_field,
            Field::new("rn", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };
    let win_proj = goose_optimizer::test_utils::project_named(win, vec![(col("b"), "y")]);
    let win_out = push(filter(win_proj, col("y").gt(lit(0i64))));
    assert!(matches!(win_out, LogicalPlan::Filter { .. }));

    // 8. Long left-associated OR starting with a fallible cast finishes in linear time.
    let deep_schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("k", DataType::Int64, true),
    ]);
    let mut deep_or = Expr::Cast {
        expr: Box::new(col("s")),
        data_type: DataType::Int64,
    }
    .gt(lit(0i64));
    for i in 0..800i64 {
        deep_or = deep_or.or(col("k").eq(lit(i)));
    }
    assert!(!expr_is_total_for_filter(&deep_or, &deep_schema));
}

#[test]
fn repeated_boolean_projections_share_a_conjunction_budget() {
    let schema = Schema::new(vec![Field::new("s", DataType::Boolean, true)]);
    let s = col_ref(schema.field(0));
    let non_dedup = s
        .clone()
        .and(scalar_fn(ScalarFunc::Coalesce, vec![s.clone(), lit(true)]));
    for step in [s.clone().and(s.clone()), non_dedup] {
        let mut plan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
        for _ in 0..20 {
            plan = goose_optimizer::test_utils::project_named(plan, vec![(step.clone(), "s")]);
        }
        let body = LogicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
        };
        let out = goose_optimizer::Optimizer::new()
            .optimize(goose_ir::test_support::bind_test_plan(
                LogicalPlan::WithCtes {
                    ctes: vec![goose_ir::CteDef {
                        id: 1,
                        materialized: true,
                        plan,
                    }],
                    body: Box::new(filter(body, s.clone())),
                },
            ))
            .unwrap();
        fn check(plan: &LogicalPlan) {
            if let LogicalPlan::Filter { predicate, .. } = plan {
                let mut nodes = 0;
                predicate.any_expr(&mut |_| {
                    nodes += 1;
                    false
                });
                assert!(nodes <= MAX_SUBSTITUTED_PREDICATE_NODES);
            }
            for child in plan.children() {
                check(child);
            }
        }
        check(&out);
    }
}

#[test]
fn malformed_grouping_sets_survive_for_validation() {
    let t = scan("t", &["k"]);
    for bad_schema in [
        Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("gid", DataType::Float64, false),
        ]),
        Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("gid", DataType::Int64, false),
        ]),
    ] {
        let agg = LogicalPlan::Aggregate {
            schema: bad_schema,
            input: Box::new(t.clone()),
            group_exprs: vec![col("k")],
            grouping_sets: vec![
                goose_ir::GroupingSet {
                    id: 0,
                    keys: vec![0],
                },
                goose_ir::GroupingSet {
                    id: 1,
                    keys: vec![],
                },
            ],
            aggr_exprs: vec![],
            default_groups: vec![],
        };
        let p = filter(agg, col("k").eq(lit(1i64)));
        assert_eq!(PredicatePushdown.optimize(p.clone()).unwrap(), (p, false));
    }
}

#[test]
fn nested_set_pushdown_reserves_all_literal_copies_before_distribution() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]).with_global_ids();
    let s = col_ref(schema.field(0));
    let mut tree = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
    for _ in 0..11 {
        tree = LogicalPlan::Union {
            inputs: vec![tree.clone(), tree],
            schema: schema.clone(),
        };
    }
    let set = LogicalPlan::Join {
        left: Box::new(tree.clone()),
        right: Box::new(tree),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: Some(goose_ir::binary(
            s.clone(),
            BinaryOp::IsNotDistinctFrom,
            s.clone(),
        )),
        schema,
    };
    let predicate = s.eq(lit("x".repeat(512 * 1024)));
    assert!(2 * predicate_bytes(&predicate) <= MAX_PROJECTED_PREDICATE_BYTES);
    let plan = filter(set, predicate);
    TEST_UNION_COPY_BYTES.set(0);
    let (out, changed) = PredicatePushdown.optimize(plan.clone()).unwrap();
    assert_eq!(TEST_UNION_COPY_BYTES.get(), 0);
    assert!(!changed && out == plan);
}

#[test]
fn set_filters_use_branch_slots_and_preserve_signed_zero() {
    let arm = |name: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            name,
            Schema::new(vec![
                Field::new(name, DataType::Int64, true).with_id(goose_ir::next_column_id()),
                Field::new("s", DataType::Utf8, true).with_id(goose_ir::next_column_id()),
                Field::new("f", DataType::Float64, true).with_id(goose_ir::next_column_id()),
            ]),
        ))
    };
    for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
        let left = arm("a");
        let right = arm("b");
        let ls = left.schema();
        let rs = right.schema();
        let key_filter = combine_conjunction(
            ls.fields
                .iter()
                .zip(&rs.fields)
                .map(|(l, r)| goose_ir::binary(col_ref(l), BinaryOp::IsNotDistinctFrom, col_ref(r)))
                .collect(),
        );
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(join_type),
            condition: key_filter,
            schema: ls.clone(),
        };
        let set = LogicalPlan::distinct(join);
        let out_s = set.schema();
        let zero = goose_ir::cast(col_ref(out_s.field(2)), DataType::Utf8).eq(lit("-0"));
        let p = filter(
            set,
            col_ref(out_s.field(0))
                .gt(lit(1i64))
                .and(col_ref(out_s.field(1)).eq(lit("foo")))
                .and(zero.clone()),
        );
        let res = push(p);
        let LogicalPlan::Filter { input, predicate } = &res else {
            panic!("expected residual signed-zero filter above aggregate: {res:?}")
        };
        assert_eq!(*predicate, zero);
        let LogicalPlan::Aggregate { input: joined, .. } = input.as_ref() else {
            panic!("expected aggregate: {res:?}")
        };
        let LogicalPlan::Join { left, right, .. } = joined.as_ref() else {
            panic!("expected join: {res:?}")
        };
        assert!(left.any_expr(&mut |e| e == &col_ref(ls.field(0)).gt(lit(1i64))));
        assert!(left.any_expr(&mut |e| e == &col_ref(ls.field(1)).eq(lit("foo"))));
        assert!(right.any_expr(&mut |e| e == &col_ref(rs.field(0)).gt(lit(1i64))));
        assert!(right.any_expr(&mut |e| e == &col_ref(rs.field(1)).eq(lit("foo"))));
        assert!(!right.any_expr(&mut |e| {
            e == &goose_ir::cast(col_ref(rs.field(2)), DataType::Utf8).eq(lit("-0"))
        }));
    }
}

#[test]
fn rollup_eliminates_only_rejected_defaults_and_alternatives() {
    let t = scan("t", &["k"]);
    let tk = col_ref(t.schema().field(0));
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("id", DataType::Int64, false),
    ])
    .with_global_ids();
    let null = ScalarValue::Null(DataType::Int64);
    let agg = LogicalPlan::Aggregate {
        input: Box::new(t),
        group_exprs: vec![tk],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![],
            },
            goose_ir::GroupingSet {
                id: 2,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![],
        schema,
        default_groups: vec![
            vec![null.clone(), ScalarValue::Int64(1)],
            vec![null.clone(), ScalarValue::Int64(2)],
        ],
    };
    let partial = push(filter(agg.clone(), col("id").lt(lit(2i64))));
    let LogicalPlan::Filter { input, .. } = &partial else {
        panic!()
    };
    assert!(matches!(
        input.as_ref(),
        LogicalPlan::Aggregate {
            default_groups,
            grouping_sets,
            ..
        } if *default_groups == vec![vec![null, ScalarValue::Int64(1)]]
            && grouping_sets.len() == 2
    ));
    let out = push(filter(agg, goose_ir::is_not_null(col("k"))));
    let LogicalPlan::Aggregate {
        input,
        grouping_sets,
        default_groups,
        ..
    } = &out
    else {
        panic!()
    };
    assert!(default_groups.is_empty());
    assert_eq!(grouping_sets.len(), 1);
    assert!(matches!(input.as_ref(), LogicalPlan::Filter { .. }));

    // Pruning all default groups beneath an identity Project must recompute child filter
    // budget instead of reusing the pre-prune 0 count and exceeding
    // MAX_SUBSTITUTED_PREDICATE_NODES.
    let big_in = Expr::InList {
        expr: Box::new(col("p")),
        list: (0..84i64)
            .map(|i| scalar_fn(ScalarFunc::Coalesce, vec![col("p"), lit(i)]))
            .chain(std::iter::once(col("p")))
            .collect(),
        negated: false,
    };
    let t_big = filter(scan("t_big", &["k", "p"]), big_in);
    let t_big_k = col_ref(t_big.schema().field(0));
    let roll_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("id", DataType::Int64, false),
    ])
    .with_global_ids();
    let null_i64 = ScalarValue::Null(DataType::Int64);
    let roll_agg = LogicalPlan::Aggregate {
        input: Box::new(t_big),
        group_exprs: vec![t_big_k],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![],
        schema: roll_schema,
        default_groups: vec![vec![null_i64, ScalarValue::Int64(1)]],
    };
    let roll_proj = project(roll_agg, vec![col("k"), col("id")]);
    let (roll_out, _) = PredicatePushdown
        .optimize(filter(roll_proj, goose_ir::is_not_null(col("k"))))
        .unwrap();
    fn exact_expr_nodes(expr: &Expr) -> usize {
        let mut n = 0usize;
        expr.any_expr(&mut |_| {
            n += 1;
            false
        });
        n
    }
    fn max_filter_nodes(plan: &LogicalPlan) -> usize {
        let mut max_n = 0usize;
        if let LogicalPlan::Filter { predicate, .. } = plan {
            max_n = exact_expr_nodes(predicate);
        }
        for child in plan.children() {
            max_n = max_n.max(max_filter_nodes(child));
        }
        max_n
    }
    assert!(
        max_filter_nodes(&roll_out) <= MAX_SUBSTITUTED_PREDICATE_NODES,
        "pruned ROLLUP filter must not exceed 256 actual nodes: {}",
        max_filter_nodes(&roll_out)
    );
    // `k IS NOT NULL` pushes through the identity Project, prunes default_groups, and stops
    // above Aggregate rather than merging into the 255-node IN filter below it.
    assert!(
        matches!(
            &roll_out,
            LogicalPlan::Project { input, .. }
                if matches!(
                    input.as_ref(),
                    LogicalPlan::Filter { predicate, input: agg, .. }
                        if predicate.to_string() == "(k IS NOT NULL)"
                            && matches!(
                                agg.as_ref(),
                                LogicalPlan::Aggregate {
                                    default_groups,
                                    grouping_sets,
                                    ..
                                } if default_groups.is_empty() && grouping_sets.len() == 1
                            )
                )
        ),
        "expected `k IS NOT NULL` to stay directly above pruned ROLLUP Aggregate: {roll_out}"
    );

    // Literal NaN in grouping-set key must NOT be pruned under `IS NOT NULL`.
    let nan_schema = Schema::new(vec![
        Field::new("f", DataType::Float64, true),
        Field::new("id", DataType::Int64, false),
    ])
    .with_global_ids();
    let nan_agg = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "tf",
            Schema::new(vec![Field::new("f", DataType::Float64, true)]).with_global_ids(),
        ))),
        group_exprs: vec![lit(ScalarValue::Float64(f64::NAN))],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: nan_schema,
    };
    let nan_out = push(filter(nan_agg, goose_ir::is_not_null(col("f"))));
    let LogicalPlan::Aggregate { grouping_sets, .. } = &nan_out else {
        panic!("expected grouping-set aggregate after NaN check: {nan_out}")
    };
    assert_eq!(
        grouping_sets,
        &vec![goose_ir::GroupingSet {
            id: 0,
            keys: vec![0]
        }]
    );
}

#[test]
fn only_comparisons_move_below_a_float_grouping_key() {
    let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]).with_global_ids();
    let f = col_ref(schema.field(0));
    let text = || Expr::Cast {
        expr: Box::new(f.clone()),
        data_type: DataType::Utf8,
    };
    let wide = Expr::Cast {
        expr: Box::new(f.clone()),
        data_type: DataType::Float64,
    };
    // -0.0 and 0.0 compare equal, so comparisons and numeric casts agree on both.
    for kept in [
        f.clone().eq(lit(0.0f64)),
        f.clone().gt(lit(1.0f64)).or(goose_ir::is_null(f.clone())),
        wide.gt(lit(0i64)),
    ] {
        assert!(respects_value_equality(&kept, &schema), "{kept:?}");
    }
    // Text renders the zeros apart and `1 / f` maps them to opposite infinities.
    for split in [
        text().eq(lit("-0")),
        binary(lit(1.0f64), BinaryOp::Div, f.clone()).lt(lit(0.0f64)),
    ] {
        assert!(!respects_value_equality(&split, &schema), "{split:?}");
    }
}

#[test]
fn deep_alternating_disjunctions_visit_linear_expression_nodes() {
    const DEPTH: usize = 4096;
    let schema = Schema::new(
        ["a", "b"]
            .map(|n| Field::new(n, DataType::Boolean, false))
            .to_vec(),
    )
    .with_global_ids();
    let mut chain = col_ref(schema.field(0));
    for i in 1..=DEPTH {
        chain = chain.or(col_ref(schema.field(i % 2)));
    }
    for bound in [true, false] {
        TEST_FACTOR_EXPR_NODES.set(0);
        let out = if bound {
            normalize_predicate(chain.clone(), &schema).unwrap()
        } else {
            factor_common_conjuncts(chain.clone()).unwrap()
        };
        assert!(!out.transformed && out.data == chain);
        let visits = TEST_FACTOR_EXPR_NODES.get();
        assert!(
            (2 * DEPTH..=12 * DEPTH).contains(&visits),
            "{visits} node visits"
        );
    }
}

#[test]
fn normalizing_nested_null_tests_visits_linear_expression_nodes() {
    const DEPTH: usize = 4096;
    let schema = Schema::new(
        ["a", "b"]
            .map(|name| Field::new(name, DataType::Boolean, true))
            .to_vec(),
    )
    .with_global_ids();
    let mut expr = col_ref(schema.field(1));
    for _ in 0..DEPTH {
        expr = col_ref(schema.field(0)).or(goose_ir::is_null(expr));
    }
    TEST_FACTOR_EXPR_NODES.set(0);
    let out = factor_common_conjuncts(expr.clone()).unwrap();
    assert!(!out.transformed && out.data == expr);
    assert!((3 * DEPTH..=12 * DEPTH).contains(&TEST_FACTOR_EXPR_NODES.get()));

    TEST_FOLD_EXPR_NODES.set(0);
    TEST_FACTOR_EXPR_NODES.set(0);
    let out = normalize_predicate(expr.clone(), &schema).unwrap();
    assert!(!out.transformed && out.data == expr);
    let folds = TEST_FOLD_EXPR_NODES.get();
    let visits = folds + TEST_FACTOR_EXPR_NODES.get();
    assert!(
        (3 * DEPTH..=7 * DEPTH).contains(&folds),
        "{folds} fold visits"
    );
    assert!(visits <= 20 * DEPTH, "{visits} node visits");

    // A fold at every level must reach a fixed point in a single walk.
    let a = col_ref(schema.field(0));
    let pair = a.clone().eq(lit(true)).or(a.eq(lit(false)));
    let mut nested = col_ref(schema.field(1));
    for _ in 0..DEPTH {
        nested = pair.clone().or(goose_ir::is_null(nested));
    }
    TEST_FOLD_EXPR_NODES.set(0);
    TEST_FACTOR_EXPR_NODES.set(0);
    let first = normalize_predicate(nested, &schema).unwrap();
    assert!(first.transformed);
    let mut lists = 0;
    first.data.any_expr(&mut |e| {
        lists += usize::from(matches!(e, Expr::InList { .. }));
        false
    });
    assert_eq!(lists, DEPTH);
    let second = normalize_predicate(first.data.clone(), &schema).unwrap();
    assert!(!second.transformed && second.data == first.data);
    let visits = TEST_FOLD_EXPR_NODES.get() + TEST_FACTOR_EXPR_NODES.get();
    assert!(visits <= 100 * DEPTH, "{visits} node visits");
}

#[test]
fn factoring_does_not_replace_a_missing_id_with_an_exact_key() {
    let schema = scan("t", &["k", "n"]).schema();
    let k = col_ref(schema.field(0));
    let n = col_ref(schema.field(1));
    let missing = goose_ir::col_with_id(goose_ir::ColumnId(17), None, "k", DataType::Int64);
    let left = missing.eq(lit(1i64)).and(n.clone().gt(lit(0i64)));
    let right = k.eq(lit(1i64)).and(n.lt(lit(0i64)));
    for predicate in [left.clone().or(right.clone()), right.or(left)] {
        TEST_FACTOR_KEYS.set(0);
        let out = normalize_predicate(predicate.clone(), &schema).unwrap();
        assert_eq!(out.data, predicate);
        assert_eq!(TEST_FACTOR_KEYS.get(), 4);
    }
}

#[test]
fn wide_factoring_indexes_each_conjunct_once_in_arm_order() {
    const WIDTH: usize = 256;
    let schema = Schema::new(
        (0..WIDTH)
            .map(|i| Field::new(format!("k{i}"), DataType::Int64, false))
            .collect(),
    )
    .with_global_ids();
    let left = schema
        .fields
        .iter()
        .map(|f| col_ref(f).eq(lit(0i64)))
        .reduce(Expr::and)
        .unwrap();
    for value in [0i64, 1] {
        let right = schema
            .fields
            .iter()
            .rev()
            .map(|f| col_ref(f).eq(lit(value)))
            .reduce(Expr::and)
            .unwrap();
        let predicate = left.clone().or(right);
        TEST_FACTOR_KEYS.set(0);
        let out = normalize_predicate(predicate.clone(), &schema).unwrap();
        assert_eq!(TEST_FACTOR_KEYS.get(), 2 * WIDTH);
        assert_eq!(out.transformed, value == 0);
        assert_eq!(out.data, if value == 0 { left.clone() } else { predicate });
    }
}

#[test]
fn factoring_keeps_fallible_conjuncts_behind_their_guards() {
    let a = goose_ir::col_with_id(goose_ir::next_column_id(), None, "a", DataType::Int64);
    let ratio = binary(lit(1i64), BinaryOp::Div, a.clone()).gt(lit(1.0f64));
    let positive = a.clone().gt(lit(0i64));
    let negative = a.clone().lt(lit(0i64));

    // `(a <> 0 AND 1 / a > 1) OR (a > 0 AND 1 / a > 1)` must not divide by zero.
    let guarded = a
        .clone()
        .neq(lit(0i64))
        .and(ratio.clone())
        .or(positive.clone().and(ratio.clone()));
    let out = factor_common_conjuncts(guarded.clone()).unwrap();
    assert!(!out.transformed);
    assert_eq!(out.data, guarded);

    // A shared conjunct that leads both arms already runs on every row.
    let leading = ratio
        .clone()
        .and(positive.clone())
        .or(ratio.clone().and(negative.clone()));
    let out = factor_common_conjuncts(leading).unwrap();
    assert!(out.transformed);
    assert_eq!(
        out.data,
        ratio.clone().and(positive.clone().or(negative.clone()))
    );

    // A shared total key must not suppress an earlier division in either arm.
    let key = a.clone().eq(lit(7i64));
    let fallible = ratio.and(key.clone());
    let safe = negative.clone().and(key.clone());
    for pred in [fallible.clone().or(safe.clone()), safe.or(fallible)] {
        assert!(!factor_common_conjuncts(pred).unwrap().transformed);
    }
    let trailing = positive
        .clone()
        .and(key.clone())
        .or(negative.clone().and(key.clone()));
    let out = factor_common_conjuncts(trailing).unwrap();
    assert!(out.transformed);
    assert_eq!(out.data, key.and(positive.or(negative)));
}

#[test]
fn window_pushdown_moves_only_infallible_partition_filters() {
    let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]).with_global_ids();
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
    let a = col_ref(schema.field(0));
    let window = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![a.clone()],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let mut aliased = window.clone();
    aliased.partition_by = vec![a.clone()];
    let by_alias = LogicalPlan::Window {
        schema: WindowExpr::stage_schema(std::slice::from_ref(&aliased), &["rn"], None, &schema)
            .unwrap(),
        input: Box::new(scan.clone()),
        window_exprs: vec![aliased],
        partition_limit: None,
    };
    let out = push(filter(by_alias, a.clone().eq(lit(1i64))));
    assert!(
        matches!(&out, LogicalPlan::Window { input, .. } if matches!(input.as_ref(), LogicalPlan::Filter { .. }))
    );
    let ts =
        Schema::new(vec![Field::new("ts", DataType::TimestampMicros, false)]).with_global_ids();
    let key = goose_ir::cast(col_ref(ts.field(0)), DataType::Date32);
    let mut by_date = window.clone();
    by_date.partition_by = vec![key.clone()];
    let by_day = LogicalPlan::Window {
        schema: WindowExpr::stage_schema(std::slice::from_ref(&by_date), &["rn"], None, &ts)
            .unwrap(),
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", ts))),
        window_exprs: vec![by_date],
        partition_limit: None,
    };
    let out = push(filter(by_day, key.gte(lit(ScalarValue::Date32(20089)))));
    assert!(
        matches!(&out, LogicalPlan::Window { input, .. } if matches!(input.as_ref(), LogicalPlan::Filter { .. }))
    );
    let window_schema =
        WindowExpr::stage_schema(std::slice::from_ref(&window), &["rn"], None, &schema).unwrap();
    let ratio = binary(lit(1i64), BinaryOp::Div, a.clone()).gt(lit(1.0f64));
    let plan = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Window {
            input: Box::new(scan),
            window_exprs: vec![window],
            partition_limit: Some(1),
            schema: window_schema,
        }),
        predicate: a.gt(lit(1i64)).and(ratio.clone()),
    };
    let (plan, changed) = PredicatePushdown.optimize(plan).unwrap();
    assert!(changed);
    let LogicalPlan::Filter { input, predicate } = &plan else {
        panic!("{}", plan.display_tree())
    };
    assert_eq!(*predicate, ratio);
    assert!(matches!(input.as_ref(), LogicalPlan::Window { .. }));
}

#[test]
fn project_pushdown_treats_try_as_recovering_its_inner_errors() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ])
    .with_global_ids();
    let a = col_ref(schema.field(0));
    let b = col_ref(schema.field(1));
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
    let ratio = Expr::Try(Box::new(Expr::BinaryExpr {
        left: Box::new(a),
        op: BinaryOp::IntDiv,
        right: Box::new(b),
        data_type: DataType::Int64,
    }));
    let proj_schema =
        Schema::new(vec![Field::new("ratio", DataType::Int64, true)]).with_global_ids();
    let ratio_col = col_ref(proj_schema.field(0));
    let project = LogicalPlan::Project {
        input: Box::new(scan),
        exprs: vec![ratio],
        schema: proj_schema,
    };
    let filter = LogicalPlan::Filter {
        input: Box::new(project),
        predicate: ratio_col.gt(lit(1i64)),
    };
    let (plan, changed) = PredicatePushdown.optimize(filter).unwrap();
    assert!(changed);
    assert!(matches!(plan, LogicalPlan::Project { .. }));
}

#[test]
fn project_pushdown_guards_duplicates_fallible_exprs_and_outer_columns() {
    let base_schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ])
    .with_global_ids();
    let a = col_ref(base_schema.field(0));
    let b = col_ref(base_schema.field(1));
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", base_schema));

    // 1. Duplicate output field IDs must not be pushed down.
    let dup_id = goose_ir::next_column_id();
    let dup_schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false).with_id(dup_id),
        Field::new("x", DataType::Int64, false).with_id(dup_id),
    ]);
    let dup_x = col_ref(dup_schema.field(0));
    let dup_proj = LogicalPlan::Project {
        input: Box::new(scan.clone()),
        exprs: vec![a.clone(), b.clone()],
        schema: dup_schema,
    };
    let dup_filter = LogicalPlan::Filter {
        input: Box::new(dup_proj),
        predicate: dup_x.gt(lit(5i64)),
    };
    let out = PredicatePushdown.optimize(dup_filter).unwrap().0;
    assert!(matches!(out, LogicalPlan::Filter { .. }));

    // 2. Fallible computed alias (a / b AS ratio) must not be pushed below Project.
    let div_schema = Schema::new(vec![
        Field::new("b", DataType::Int64, false),
        Field::new("ratio", DataType::Int64, false),
    ])
    .with_global_ids();
    let div_ratio = col_ref(div_schema.field(1));
    let div_proj = LogicalPlan::Project {
        input: Box::new(scan.clone()),
        exprs: vec![
            b.clone(),
            Expr::BinaryExpr {
                left: Box::new(a.clone()),
                op: BinaryOp::IntDiv,
                right: Box::new(b),
                data_type: DataType::Int64,
            },
        ],
        schema: div_schema,
    };
    let div_filter = LogicalPlan::Filter {
        input: Box::new(div_proj),
        predicate: div_ratio.gt(lit(1i64)),
    };
    let out = PredicatePushdown.optimize(div_filter).unwrap().0;
    assert!(matches!(out, LogicalPlan::Filter { .. }));

    // 3. Clean column rename IS pushed below Project.
    let clean_schema =
        Schema::new(vec![Field::new("renamed_a", DataType::Int64, false)]).with_global_ids();
    let renamed_a = col_ref(clean_schema.field(0));
    let clean_proj = LogicalPlan::Project {
        input: Box::new(scan),
        exprs: vec![a],
        schema: clean_schema,
    };
    let clean_filter = LogicalPlan::Filter {
        input: Box::new(clean_proj),
        predicate: renamed_a.gt(lit(10i64)),
    };
    let out = PredicatePushdown.optimize(clean_filter).unwrap().0;
    assert!(matches!(out, LogicalPlan::Project { .. }));
}

#[test]
fn nested_window_non_partition_filters_skip_eager_child_property_walk() {
    let mut plan = LogicalPlan::TableScan(TableScanSpec::new(
        "w",
        Schema::new(vec![Field::new("k", DataType::Int64, true)]),
    ));
    for i in 0..200 {
        let rn_name = format!("rn_{i}");
        let mut fields = plan.schema().fields;
        fields.push(Field::new(rn_name.clone(), DataType::Int64, false));
        let win = LogicalPlan::Window {
            input: Box::new(plan),
            window_exprs: vec![WindowExpr {
                func: WindowFunc::RowNumber,
                args: vec![],
                partition_by: vec![col("k")],
                order_by: vec![],
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            }],
            partition_limit: None,
            schema: Schema::new(fields.into_vec()),
        };
        plan = LogicalPlan::Filter {
            input: Box::new(win),
            predicate: col(&rn_name).eq(lit(1i64)),
        };
    }
    let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
    assert!(!changed);
    assert!(matches!(out, LogicalPlan::Filter { .. }));
}

#[test]
fn nested_window_expr_key_and_sort_chains_and_malformed_agg() {
    // 1. Nested constant-width projections over Window(PARTITION BY TRIM(s)) with WHERE TRIM(s) =
    //    '2' reuse precomputed O(1) child safety without quadratic walks.
    let mut wplan = LogicalPlan::TableScan(TableScanSpec::new(
        "ws",
        Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
    ));
    let trim_s = Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Trim,
        args: vec![col_typed(None, "s", DataType::Utf8)],
        data_type: DataType::Utf8,
    };
    for i in 0..200 {
        let rn_name = format!("rn_{i}");
        let win = LogicalPlan::Window {
            input: Box::new(wplan),
            window_exprs: vec![WindowExpr {
                func: WindowFunc::RowNumber,
                args: vec![],
                partition_by: vec![trim_s.clone()],
                order_by: vec![],
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            }],
            partition_limit: None,
            schema: Schema::new(vec![
                Field::new("s", DataType::Utf8, true),
                Field::new(rn_name, DataType::Int64, false),
            ]),
        };
        let proj = LogicalPlan::Project {
            input: Box::new(win),
            exprs: vec![col_typed(None, "s", DataType::Utf8)],
            schema: Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
        };
        wplan = LogicalPlan::Filter {
            input: Box::new(proj),
            predicate: trim_s.clone().eq(lit("2")),
        };
    }
    let (_, w_changed) = PredicatePushdown
        .optimize(goose_ir::test_support::bind_test_plan(wplan))
        .unwrap();
    assert!(w_changed);

    // 2. 500 stacked Sort nodes over one scan avoid quadratic `input.schema()` walks.
    let mut splan = LogicalPlan::TableScan(TableScanSpec::new(
        "sc",
        Schema::new(vec![Field::new("k", DataType::Int64, true)]),
    ));
    for _ in 0..500 {
        splan = LogicalPlan::Sort {
            input: Box::new(splan),
            exprs: vec![goose_ir::SortExpr {
                expr: col("k"),
                asc: true,
                nulls_first: false,
            }],
        };
    }
    let (_, s_changed) = PredicatePushdown.optimize(splan).unwrap();
    assert!(!s_changed);

    // 3. Malformed global COUNT(*) Aggregate with an empty output schema must not panic.
    let malformed_agg = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "ma",
            Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        ))),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::count_star()],
        default_groups: vec![],
        schema: Schema::empty(),
    };
    let _ = PredicatePushdown.optimize(malformed_agg).unwrap();

    // 4. Alternating identity Project + Sort chain forwards `known_child_nodes` without rescanning
    //    remaining levels on every Project.
    let mut alt_plan = LogicalPlan::TableScan(TableScanSpec::new(
        "alt",
        Schema::new(vec![Field::new("k", DataType::Int64, true)]),
    ));
    for _ in 0..200 {
        alt_plan = LogicalPlan::Sort {
            input: Box::new(alt_plan),
            exprs: vec![goose_ir::SortExpr {
                expr: col("k"),
                asc: true,
                nulls_first: false,
            }],
        };
        alt_plan = LogicalPlan::Project {
            input: Box::new(alt_plan),
            exprs: vec![col("k")],
            schema: Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        };
    }
    let alt_filter = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(alt_plan),
        predicate: col("k").gt(lit(0i64)),
    });
    let (_, alt_changed) = PredicatePushdown.optimize(alt_filter).unwrap();
    assert!(alt_changed);

    // 5. CrossJoin with `push_implied` on an Expand over fallible Project must invalidate replaced
    //    subtree addresses and preserve the fallible Expand (never collapse to Empty).
    let mut safe_left = LogicalPlan::TableScan(TableScanSpec::new(
        "sl",
        Schema::new(vec![Field::new("l", DataType::Int64, true)]),
    ));
    for _ in 0..8 {
        safe_left = LogicalPlan::Sort {
            input: Box::new(safe_left),
            exprs: vec![goose_ir::SortExpr {
                expr: col("l"),
                asc: true,
                nulls_first: false,
            }],
        };
    }
    let bad_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "bad",
        Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
    ));
    let bad_proj = LogicalPlan::Project {
        input: Box::new(bad_scan),
        exprs: vec![Expr::Cast {
            expr: Box::new(col_typed(None, "s", DataType::Utf8)),
            data_type: DataType::Int64,
        }],
        schema: Schema::new(vec![Field::new("r", DataType::Int64, true)]),
    };
    let expand_schema = Schema::new(vec![
        Field::new("r", DataType::Int64, true),
        Field::new("g", DataType::Int64, false),
    ]);
    let bad_expand = LogicalPlan::Aggregate {
        input: Box::new(bad_proj),
        group_exprs: vec![col_typed(None, "r", DataType::Int64)],
        grouping_sets: vec![goose_ir::GroupingSet {
            id: 0,
            keys: vec![0],
        }],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: expand_schema.clone(),
    };
    let bad_right = LogicalPlan::Filter {
        input: Box::new(bad_expand),
        predicate: col_typed(None, "g", DataType::Int64).eq(lit(1i64)),
    };
    let cj_schema = safe_left.schema().merge(&expand_schema);
    let cj = LogicalPlan::Join {
        left: Box::new(safe_left),
        right: Box::new(bad_right),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema: cj_schema,
    };
    let cj_filter = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(cj),
        predicate: col("l")
            .eq(lit(1i64))
            .and(col("r").eq(lit(1i64)))
            .or(col("l").eq(lit(2i64)).and(col("r").eq(lit(2i64)))),
    });
    let (cj_out, _) = PredicatePushdown.optimize(cj_filter).unwrap();
    let mut has_empty = false;
    cj_out
        .try_visit(&mut |p| {
            has_empty |= p.is_empty_values();
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(
        has_empty,
        "dead non-volatile Expand under CrossJoin collapses to empty Values under one-way refinement: {cj_out}"
    );

    // 5b. Dead non-volatile Expand on the left of a CrossJoin also collapses cleanly
    //     when its only grouping set is rejected by `g = 1`.
    let mut safe_sub: LogicalPlan = LogicalPlan::TableScan(TableScanSpec::new(
        "sub_t",
        Schema::new(vec![Field::new("s", DataType::Int64, true)]),
    ));
    for _ in 0..8 {
        safe_sub = LogicalPlan::Sort {
            input: Box::new(safe_sub),
            exprs: vec![goose_ir::SortExpr::new(
                col_typed(None, "s", DataType::Int64),
                true,
                false,
            )],
        };
    }
    let bad_proj_l = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fl_sub",
            Schema::new(vec![Field::new("l", DataType::Int64, true)]),
        ))),
        exprs: vec![goose_ir::binary(
            lit(1i64),
            BinaryOp::Div,
            col_typed(None, "l", DataType::Int64),
        )],
        schema: Schema::new(vec![Field::new("l", DataType::Int64, true)]),
    };
    let expand_l_schema = Schema::new(vec![
        Field::new("l", DataType::Int64, true),
        Field::new("g", DataType::Int64, false),
    ]);
    let bad_left_sub = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Aggregate {
            input: Box::new(bad_proj_l),
            group_exprs: vec![col_typed(None, "l", DataType::Int64)],
            grouping_sets: vec![goose_ir::GroupingSet {
                id: 0,
                keys: vec![0],
            }],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: expand_l_schema.clone(),
        }),
        predicate: col_typed(None, "g", DataType::Int64).eq(lit(1i64)),
    };
    let safe_right_sub = LogicalPlan::TableScan(TableScanSpec::new(
        "sr_sub",
        Schema::new(vec![Field::new("r", DataType::Int64, true)]),
    ));
    let cj_sub = LogicalPlan::Join {
        schema: expand_l_schema.merge(&safe_right_sub.schema()),
        left: Box::new(bad_left_sub),
        right: Box::new(safe_right_sub),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    let cj_sub_filter = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(cj_sub),
        predicate: lit(true)
            .or(Expr::Exists {
                subquery: Box::new(safe_sub),
                negated: false,
            })
            .and(
                col("l")
                    .eq(lit(1i64))
                    .and(col("r").eq(lit(1i64)))
                    .or(col("l").eq(lit(2i64)).and(col("r").eq(lit(2i64)))),
            ),
    });
    let (cj_sub_out, _) = PredicatePushdown.optimize(cj_sub_filter).unwrap();
    let mut has_empty_sub = false;
    cj_sub_out
        .try_visit(&mut |p| {
            has_empty_sub |= p.is_empty_values();
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(
        has_empty_sub,
        "dead non-volatile Expand collapses to empty Values under one-way refinement: {cj_sub_out}"
    );

    // 5c. Alternating Project + Distinct chain forwards `known_child_nodes` linearly.
    let mut alt_dist: LogicalPlan = LogicalPlan::TableScan(TableScanSpec::new(
        "ad",
        Schema::new(vec![Field::new("a", DataType::Int64, true)]),
    ));
    for _ in 0..200 {
        alt_dist = LogicalPlan::distinct(LogicalPlan::Project {
            input: Box::new(alt_dist),
            exprs: vec![col_typed(None, "a", DataType::Int64)],
            schema: Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        });
    }
    let alt_dist_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(alt_dist),
        predicate: col_typed(None, "a", DataType::Int64).gt(lit(0i64)),
    });
    let (_, alt_dist_changed) = PredicatePushdown.optimize(alt_dist_plan).unwrap();
    assert!(alt_dist_changed);

    // 6. Right-deep UNION ALL of 300 sparse (`k = i * 2`) references to one materialized CTE merges
    //    consumer lists in O(N log N) and accumulates domain bounds in O(N).
    let cte_def = LogicalPlan::TableScan(TableScanSpec::new(
        "ru",
        Schema::new(vec![Field::new("k", DataType::Int64, true)]).with_global_ids(),
    ));
    let ru_schema = cte_def.schema();
    let ru_k = col_ref(ru_schema.field(0));
    let mut union_body = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::CteRef {
            id: 77,
            schema: ru_schema.clone(),
        }),
        predicate: ru_k.clone().eq(lit(0i64)),
    };
    for i in 1..300i64 {
        let leaf = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::CteRef {
                id: 77,
                schema: ru_schema.clone(),
            }),
            predicate: ru_k.clone().eq(lit(i * 2)),
        };
        union_body = LogicalPlan::Union {
            inputs: vec![leaf, union_body],
            schema: ru_schema.clone(),
        };
    }
    let ru_plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 77,
            materialized: true,
            plan: cte_def,
        }],
        body: Box::new(union_body),
    };
    let (ru_out, ru_changed) = PredicatePushdown.optimize(ru_plan).unwrap();
    assert!(ru_changed);
    assert!(
        ru_out.any_expr(&mut |e| e == &ru_k.clone().gte(lit(0i64)))
            && ru_out.any_expr(&mut |e| e == &ru_k.clone().lte(lit(598i64))),
        "expected hull bounds k >= 0 AND k <= 598 on sparse 300-consumer CTE: {ru_out}"
    );

    // 7. One-sided offset::safe_equality must NOT push into a join input that contains a fallible
    //    projection (e.g. CAST(s AS BIGINT)), or it would drop failing rows.
    let bad_vals = LogicalPlan::Values {
        rows: vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(3),
                ScalarValue::Utf8("bad".into()),
            ],
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Int64(4),
                ScalarValue::Utf8("7".into()),
            ],
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]),
    };
    let fallible_left = LogicalPlan::Project {
        input: Box::new(bad_vals),
        exprs: vec![
            col_typed(None, "x", DataType::Int64),
            col_typed(None, "y", DataType::Int64),
            Expr::Cast {
                expr: Box::new(col_typed(None, "s", DataType::Utf8)),
                data_type: DataType::Int64,
            },
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, false).with_qualifier("l"),
            Field::new("y", DataType::Int64, false).with_qualifier("l"),
            Field::new("n", DataType::Int64, true).with_qualifier("l"),
        ]),
    };
    let right_vals = LogicalPlan::Values {
        rows: vec![vec![ScalarValue::Int64(5)], vec![ScalarValue::Int64(6)]],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_qualifier("r"),
        ]),
    };
    let cj_schema = fallible_left.schema().merge(&right_vals.schema());
    let cj_fallible = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(fallible_left),
            right: Box::new(right_vals),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema: cj_schema,
        }),
        predicate: goose_ir::binary(
            col_typed(Some("l".to_string()), "x", DataType::Int64),
            BinaryOp::Add,
            lit(1i64),
        )
        .eq(col_typed(Some("l".to_string()), "y", DataType::Int64)),
    });
    let (cj_fallible_out, cj_fallible_changed) = PredicatePushdown.optimize(cj_fallible).unwrap();
    assert!(
        cj_fallible_changed && matches!(cj_fallible_out, LogicalPlan::Join { .. }),
        "one-sided bounded offset equality pushes below non-volatile fallible join input: {cj_fallible_out}"
    );

    // 8. 25 stacked `Project(x + x AS x)` under CrossJoin (inside WithCtes so `definitions` is
    //    non-empty and the recursive catalog/bounds path runs) with offset::safe_equality must
    //    memoize column_bounds in O(depth) instead of O(2^depth).
    let mut stacked_x = LogicalPlan::Values {
        rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
        schema: Schema::new(vec![Field::new("x", DataType::Int64, false)]),
    };
    for _ in 0..25 {
        let x_col = col_typed(None, "x", DataType::Int64);
        stacked_x = LogicalPlan::Project {
            input: Box::new(stacked_x),
            exprs: vec![goose_ir::binary(x_col.clone(), BinaryOp::Add, x_col)],
            schema: Schema::new(vec![Field::new("x", DataType::Int64, false)]),
        };
    }
    let right_y = LogicalPlan::TableScan(TableScanSpec::new(
        "ry",
        Schema::new(vec![Field::new("y", DataType::Int64, false)]),
    ));
    let stacked_schema = stacked_x.schema().merge(&right_y.schema());
    let stacked_body = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(stacked_x),
            right: Box::new(right_y),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema: stacked_schema,
        }),
        predicate: goose_ir::binary(
            col_typed(None, "x", DataType::Int64),
            BinaryOp::Add,
            lit(1i64),
        )
        .eq(col_typed(None, "y", DataType::Int64)),
    };
    let stacked_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 901,
            materialized: true,
            plan: LogicalPlan::TableScan(TableScanSpec::new(
                "dummy_cte",
                Schema::new(vec![Field::new("d", DataType::Int64, false)]),
            )),
        }],
        body: Box::new(stacked_body),
    });
    offset::reset_test_counters();
    let (stacked_out, stacked_changed) = PredicatePushdown.optimize(stacked_plan).unwrap();
    let (stacked_bounds, _, _) = offset::test_counters();
    assert!(
        stacked_changed
            && stacked_bounds <= 60
            && matches!(
                &stacked_out,
                LogicalPlan::WithCtes { body, .. }
                    if matches!(
                        body.as_ref(),
                        LogicalPlan::Join {
                            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                            ..
                        }
                    )
            ),
        "expected memoized 25-deep Project(x + x) in O(N) ({stacked_bounds} computes): {stacked_out}"
    );

    // 9. 25 chained materialized CTEs (`x+y AS x, x-y AS y`) share BoundsCache across CteRef
    //    lookups (O(N) instead of O(2^N)), and mismatched ValueRange::all_discrete_points returns
    //    false without panicking.
    let xy_schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
    ]);
    let mut cte_chain = vec![goose_ir::CteDef {
        id: 1,
        materialized: true,
        plan: LogicalPlan::Values {
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Int64(2)],
                vec![ScalarValue::Int64(2), ScalarValue::Int64(3)],
            ],
            schema: xy_schema.clone(),
        },
    }];
    for id in 2..=26u64 {
        let prev = LogicalPlan::CteRef {
            id: id - 1,
            schema: xy_schema.clone(),
        };
        let xc = col_typed(None, "x", DataType::Int64);
        let yc = col_typed(None, "y", DataType::Int64);
        cte_chain.push(goose_ir::CteDef {
            id,
            materialized: true,
            plan: LogicalPlan::Project {
                input: Box::new(prev),
                exprs: vec![
                    goose_ir::binary(xc.clone(), BinaryOp::Add, yc.clone()),
                    goose_ir::binary(xc, BinaryOp::Sub, yc),
                ],
                schema: xy_schema.clone(),
            },
        });
    }
    let rk = LogicalPlan::TableScan(TableScanSpec::new(
        "rk",
        Schema::new(vec![Field::new("k", DataType::Int64, false)]),
    ));
    let c25_ref = LogicalPlan::CteRef {
        id: 26,
        schema: xy_schema,
    };
    let c25_schema = c25_ref.schema().merge(&rk.schema());
    let c25_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
        ctes: cte_chain,
        body: Box::new(LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(c25_ref),
                right: Box::new(rk),
                kind: goose_ir::JoinKind::Regular(JoinType::Cross),
                condition: None,
                schema: c25_schema,
            }),
            predicate: goose_ir::binary(
                col_typed(None, "x", DataType::Int64),
                BinaryOp::Add,
                lit(1i64),
            )
            .eq(col_typed(None, "k", DataType::Int64)),
        }),
    });
    offset::reset_test_counters();
    let (c25_out, c25_changed) = PredicatePushdown.optimize(c25_plan).unwrap();
    let (c25_bounds, _, _) = offset::test_counters();
    assert!(
        c25_changed && c25_bounds <= 120,
        "expected shared CTE BoundsCache to resolve 25-level CTE chain in O(N) ({c25_bounds} computes): {c25_out}"
    );
    let utf8_range = goose_ir::domain::ValueRange::closed(
        ScalarValue::Utf8("a".into()),
        ScalarValue::Utf8("b".into()),
    )
    .unwrap();
    assert!(!utf8_range.all_discrete_points(&DataType::Int32, 2, |_| true));

    // 10. 100 stacked Limit/TopN over Values(x=1, payload=<64 KiB string>) with 5 arithmetic
    //     equalities shares one BoundsCache across all 5 conjuncts without retaining properties.
    let mut deep_topn = LogicalPlan::Values {
        rows: vec![vec![
            ScalarValue::Int64(1),
            ScalarValue::Utf8("p".repeat(64 * 1024)),
        ]],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]),
    };
    for i in 0..100 {
        deep_topn = if i % 2 == 0 {
            LogicalPlan::Limit {
                input: Box::new(deep_topn),
                skip: 0,
                fetch: Some(10),
            }
        } else {
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(deep_topn),
                    exprs: vec![goose_ir::SortExpr {
                        expr: col_typed(None, "x", DataType::Int64),
                        asc: true,
                        nulls_first: false,
                    }],
                }),
                skip: 0,
                fetch: Some(10),
            }
        };
    }
    let ry5 = LogicalPlan::TableScan(TableScanSpec::new(
        "ry5",
        Schema::new(vec![Field::new("y", DataType::Int64, false)]),
    ));
    let deep_topn_schema = deep_topn.schema().merge(&ry5.schema());
    let five_eqs = combine_conjunction(
        (1..=5i64)
            .map(|k| {
                goose_ir::binary(col_typed(None, "x", DataType::Int64), BinaryOp::Add, lit(k))
                    .eq(col_typed(None, "y", DataType::Int64))
            })
            .collect(),
    )
    .unwrap();
    let deep_topn_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(deep_topn),
            right: Box::new(ry5),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema: deep_topn_schema,
        }),
        predicate: five_eqs,
    });
    offset::reset_test_counters();
    let (_, topn_changed) = PredicatePushdown.optimize(deep_topn_plan).unwrap();
    let (_, topn_props_nodes, topn_slots) = offset::test_counters();
    assert!(
        topn_changed && topn_props_nodes <= 165 && topn_slots <= 165,
        "5 conjuncts over 100 stacked Limit / Limit(Sort) layers must derive properties once ({topn_props_nodes} nodes)"
    );

    // 11. 50-deep left-deep chain of fallible cross joins with `t0.x0 + 1 = t1.x1` must cache
    //     cross_inside in O(N) instead of O(N^3).
    let mk_fallible_leaf = |i: usize| {
        let name = format!("x{i}");
        let vals = LogicalPlan::Values {
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Utf8("1".into())]],
            schema: Schema::new(vec![
                Field::new(&name, DataType::Int64, false),
                Field::new(format!("s{i}"), DataType::Utf8, false),
            ]),
        };
        LogicalPlan::Project {
            input: Box::new(vals),
            exprs: vec![
                col_typed(None, &name, DataType::Int64),
                Expr::Cast {
                    expr: Box::new(col_typed(None, format!("s{i}"), DataType::Utf8)),
                    data_type: DataType::Int64,
                },
            ],
            schema: Schema::new(vec![
                Field::new(&name, DataType::Int64, false),
                Field::new(format!("n{i}"), DataType::Int64, true),
            ]),
        }
    };
    let mut chain = mk_fallible_leaf(0);
    for i in 1..50 {
        let leaf = mk_fallible_leaf(i);
        let s = chain.schema().merge(&leaf.schema());
        chain = LogicalPlan::Join {
            left: Box::new(chain),
            right: Box::new(leaf),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema: s,
        };
    }
    let chain_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(chain),
        predicate: goose_ir::binary(
            col_typed(None, "x0", DataType::Int64),
            BinaryOp::Add,
            lit(1i64),
        )
        .eq(col_typed(None, "x1", DataType::Int64)),
    });
    TEST_CROSS_INSIDE_STEPS.with(|c| c.set(0));
    offset::reset_test_counters();
    let (_, chain_changed) = PredicatePushdown.optimize(chain_plan).unwrap();
    let (computes, nodes, slots) = offset::test_counters();
    assert!(
        (50..=250).contains(&nodes) && (50..=250).contains(&slots) && computes <= 250,
        "50 joins should follow one column path ({computes} computes, {nodes} nodes, {slots} slots)"
    );
    let chain_steps = TEST_CROSS_INSIDE_STEPS.with(std::cell::Cell::get);
    assert!(
        chain_changed && chain_steps <= 120,
        "50-deep fallible cross-join chain must resolve cross_inside in O(N) ({chain_steps} steps)"
    );
}

#[test]
fn duplicate_key_projection_chain_avoids_quadratic_property_walks() {
    let base_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("x", DataType::Int64, false).with_qualifier("l"),
        Field::new("x", DataType::Int64, false).with_qualifier("r"),
    ])
    .with_global_ids();
    let k = col_ref(base_schema.field(0));
    let lx = col_ref(base_schema.field(1));
    let rx = col_ref(base_schema.field(2));
    let build_stack = || {
        let mut plan = LogicalPlan::Values {
            schema: base_schema.clone(),
            rows: vec![vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(10),
                ScalarValue::Int64(20),
            ]],
        };
        for _ in 0..100 {
            plan = LogicalPlan::Project {
                input: Box::new(plan),
                exprs: vec![k.clone(), lx.clone(), rx.clone()],
                schema: base_schema.clone(),
            };
        }
        plan
    };

    // 1. Filtering an unrelated unique column `k = 1` over 100 duplicate-key projections must
    //    perform zero LogicalProperties subtree derivations.
    TEST_PROJECT_PROPERTY_WALKS.with(|c| c.set(0));
    let (_, changed_k) = PredicatePushdown
        .optimize(LogicalPlan::Filter {
            input: Box::new(build_stack()),
            predicate: k.clone().eq(lit(1i64)),
        })
        .unwrap();
    let walks_k = TEST_PROJECT_PROPERTY_WALKS.with(std::cell::Cell::get);
    assert!(
        changed_k && walks_k == 0,
        "expected 0 property walks for k=1, got {walks_k}"
    );

    // 2. Filtering a qualified duplicate column `l.x = 10` over 100 infallible projections must
    //    also resolve via local infallibility + memoized child safety with 0 property walks.
    TEST_PROJECT_PROPERTY_WALKS.with(|c| c.set(0));
    let (_, changed_lx) = PredicatePushdown
        .optimize(LogicalPlan::Filter {
            input: Box::new(build_stack()),
            predicate: lx.eq(lit(10i64)),
        })
        .unwrap();
    let walks_lx = TEST_PROJECT_PROPERTY_WALKS.with(std::cell::Cell::get);
    assert!(
        changed_lx && walks_lx == 0,
        "expected 0 property walks for l.x=10, got {walks_lx}"
    );
}

#[test]
fn or_replacement_join_chain_keeps_safety_checks_linear() {
    let k_schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let mut chain = LogicalPlan::Values {
        schema: k_schema.clone(),
        rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
    };
    for i in 0..50usize {
        let rhs_name = format!("y{i}");
        let rhs = LogicalPlan::Values {
            schema: Schema::new(vec![Field::new(&rhs_name, DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(i as i64)]],
        };
        let join = LogicalPlan::Join {
            schema: chain.schema().merge(&rhs.schema()),
            left: Box::new(chain),
            right: Box::new(rhs),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
        };
        chain = LogicalPlan::Project {
            input: Box::new(join),
            exprs: vec![col("k")],
            schema: k_schema.clone(),
        };
    }
    let limited = LogicalPlan::Limit {
        input: Box::new(chain),
        skip: 0,
        fetch: Some(10),
    };
    let b_rhs = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("b", DataType::Int64, false)]),
        rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
    };
    let outer = LogicalPlan::Join {
        schema: limited.schema().merge(&b_rhs.schema()),
        left: Box::new(limited),
        right: Box::new(b_rhs),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    let pred = col("k")
        .eq(lit(1i64))
        .and(col("b").eq(lit(1i64)))
        .or(col("k").eq(lit(2i64)).and(col("b").eq(lit(2i64))));
    goose_optimizer::test_utils::algebra::TEST_SAFETY_FALLBACK_NODES.with(|c| c.set(0));
    let (_, changed) = PredicatePushdown
        .optimize(goose_ir::test_support::bind_test_plan(
            LogicalPlan::Filter {
                input: Box::new(outer),
                predicate: pred,
            },
        ))
        .unwrap();
    let fallback_nodes =
        goose_optimizer::test_utils::algebra::TEST_SAFETY_FALLBACK_NODES.with(std::cell::Cell::get);
    assert!(
        changed && fallback_nodes <= 300,
        "OR-derived subtree replacement over 50-join chain must stay O(N), visited {fallback_nodes} nodes"
    );
}

#[test]
fn normalized_or_is_enforced_below_distinct_and_computed_projection() {
    let projection = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("c", DataType::Utf8, false),
            ]),
            rows: [0, 10]
                .map(|v| vec![ScalarValue::Int64(v), ScalarValue::Utf8(v.to_string())])
                .to_vec(),
        }),
        exprs: vec![
            col_typed(None, "a", DataType::Int64),
            goose_ir::try_cast(col_typed(None, "c", DataType::Utf8), DataType::Int64),
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, false)
                .with_qualifier("l")
                .with_id(goose_ir::ColumnId(17)),
            Field::new("x", DataType::Int64, true).with_qualifier("r"),
        ]),
    };
    let left = LogicalPlan::distinct(projection);
    let right = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("b", DataType::Int64, false)]),
        rows: vec![vec![ScalarValue::Int64(0)], vec![ScalarValue::Int64(10)]],
    };
    let arm = |v: i64| {
        col_typed(Some("r".into()), "x", DataType::Int64)
            .eq(lit(v))
            .and(col_typed(None, "b", DataType::Int64).eq(lit(v)))
    };
    let plan = goose_ir::test_support::bind_test_plan(filter(
        join(left, right, JoinType::Cross, vec![], None),
        arm(0).or(arm(10)),
    ));
    TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
    let (pass1, changed1) = PredicatePushdown.optimize(plan).unwrap();
    assert!(changed1);
    assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 2);
    assert!(
        pass1.any_expr(
            &mut |e| matches!(e, Expr::InList { expr, list, negated: false }
            if matches!(expr.as_ref(), Expr::TryCast { .. }) && list == &[lit(0i64), lit(10i64)])
        ),
        "expected TryCast IN (0, 10) pushed below Aggregate/Project:\n{}",
        pass1.display_tree()
    );
    TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
    let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
    assert_eq!(pass2, pass1);
    assert!(!changed2);
    assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 0);
}

#[test]
fn substituted_conjunction_is_enforced_across_both_join_inputs() {
    let boolean = |name: &str| col_typed(None, name, DataType::Boolean);
    let source = |table: &str, names: &[&str]| {
        LogicalPlan::TableScan(TableScanSpec::new(
            table,
            Schema::new(
                names
                    .iter()
                    .map(|n| Field::new(*n, DataType::Boolean, false))
                    .collect(),
            ),
        ))
    };
    let left = LogicalPlan::Project {
        input: Box::new(join(
            source("A", &["p"]),
            source("B", &["q", "r"]),
            JoinType::Cross,
            vec![],
            None,
        )),
        exprs: vec![
            boolean("p").and(boolean("q")),
            boolean("p").and(boolean("r")),
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Boolean, false)
                .with_qualifier("l")
                .with_id(goose_ir::ColumnId(17)),
            Field::new("x", DataType::Boolean, false).with_qualifier("r"),
        ]),
    };
    let l = col_ref(left.schema().field(0));
    let r = col_typed(Some("r".into()), "x", DataType::Boolean);
    let b = col_typed(None, "b", DataType::Int64);
    let predicate = l.and(b.clone().eq(lit(0i64))).or(r.and(b.eq(lit(10i64))));
    let plan = goose_ir::test_support::bind_test_plan(filter(
        join(left, scan("s", &["b"]), JoinType::Cross, vec![], None),
        predicate,
    ));
    TEST_IMPLIED_PUSHDOWNS.set(0);
    let (pass1, changed1) = PredicatePushdown.optimize(plan).unwrap();
    assert!(changed1);
    assert_eq!(TEST_IMPLIED_PUSHDOWNS.get(), 2);
    assert!(pass1.any_expr(&mut |e| e.to_string() == "(q OR r)"));
    TEST_IMPLIED_PUSHDOWNS.set(0);
    let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
    assert_eq!(pass2, pass1);
    assert!(!changed2);
    assert_eq!(TEST_IMPLIED_PUSHDOWNS.get(), 0);
}

#[test]
fn substituted_double_negation_is_enforced_on_the_second_pass() {
    let boolean = |name: &str| col_typed(None, name, DataType::Boolean);
    let not = |e| goose_ir::unary(goose_ir::UnaryOp::Not, e);
    let left = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(vec![
                Field::new("d", DataType::Boolean, false),
                Field::new("c", DataType::Boolean, false),
            ]),
        ))),
        exprs: vec![boolean("d"), not(boolean("c"))],
        schema: Schema::new(vec![
            Field::new("x", DataType::Boolean, false)
                .with_qualifier("l")
                .with_id(goose_ir::ColumnId(17)),
            Field::new("x", DataType::Boolean, false).with_qualifier("r"),
        ]),
    };
    let l = col_ref(left.schema().field(0));
    let r = col_typed(Some("r".into()), "x", DataType::Boolean);
    let b = col_typed(None, "b", DataType::Int64);
    let pred = not(r)
        .and(b.clone().eq(lit(0i64)))
        .or(l.and(b.eq(lit(10i64))));
    let plan = goose_ir::test_support::bind_test_plan(filter(
        join(left, scan("s", &["b"]), JoinType::Cross, vec![], None),
        pred,
    ));
    TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
    let (pass1, changed1) = PredicatePushdown.optimize(plan).unwrap();
    assert!(changed1);
    assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 2);
    assert!(pass1.any_expr(&mut |e| e.to_string() == "(c OR d)"));
    TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
    let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
    assert_eq!(pass2, pass1);
    assert!(!changed2);
    assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 0);
}

#[test]
fn mixed_identity_or_extraction_converges_on_second_pass() {
    let proj = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("c", DataType::Int64, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(0), ScalarValue::Int64(0)],
                vec![ScalarValue::Int64(10), ScalarValue::Int64(10)],
            ],
        }),
        exprs: vec![
            col_typed(None, "a", DataType::Int64),
            col_typed(None, "c", DataType::Int64),
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, false)
                .with_qualifier("l")
                .with_id(goose_ir::ColumnId(17)),
            Field::new("x", DataType::Int64, false).with_qualifier("r"),
        ]),
    };
    let rhs = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("b", DataType::Int64, false)]),
        rows: vec![vec![ScalarValue::Int64(0)], vec![ScalarValue::Int64(10)]],
    };
    let join = LogicalPlan::Join {
        schema: proj.schema().merge(&rhs.schema()),
        left: Box::new(proj),
        right: Box::new(rhs),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    let rx = col_typed(Some("r".into()), "x", DataType::Int64);
    let b = col_typed(None, "b", DataType::Int64);
    let pred = rx
        .clone()
        .lt(lit(1i64))
        .and(b.clone().lt(lit(1i64)))
        .or(rx.gt(lit(5i64)).and(b.gt(lit(5i64))));
    let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(join),
        predicate: pred,
    });
    let (pass1, changed1) = PredicatePushdown.optimize(plan).unwrap();
    assert!(
        changed1,
        "first pass should extract and push OR side predicate"
    );
    let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
    assert!(
        !changed2 && pass2 == pass1,
        "second pass must converge with changed=false"
    );
}

#[test]
fn outer_disjunctive_semi_derives_cte_shared_filter_below_group_by_and_guards_soundness() {
    let agg_arm = |tbl: &str, k: &str, v: &str, qty_alias: &str| {
        let s = scan(tbl, &[k, v]);
        let g = col(k);
        let sum_v = goose_ir::sum(col(v));
        LogicalPlan::Aggregate {
            input: Box::new(s),
            group_exprs: vec![g],
            aggr_exprs: vec![sum_v],
            grouping_sets: vec![],
            default_groups: vec![],
            schema: Schema::new(vec![
                Field::new(k, DataType::Int64, false),
                Field::new(qty_alias, DataType::Int64, true),
            ]),
        }
    };
    let build_chain = |pred_fn: &dyn Fn(Expr, Expr, Expr) -> Expr| {
        let l = agg_arm("ss", "sk", "sq", "ss_qty");
        let r1 = agg_arm("ws", "wk", "wq", "ws_qty");
        let r2 = agg_arm("cs", "ck", "cq", "cs_qty");
        let j1 = join(l, r1, JoinType::Left, vec![(col("sk"), col("wk"))], None);
        let j2 = join(j1, r2, JoinType::Left, vec![(col("sk"), col("ck"))], None);
        let pred = pred_fn(col("ss_qty"), col("ws_qty"), col("cs_qty"));
        goose_ir::test_support::bind_test_plan(filter(j2, pred))
    };
    let coalesce_gt_zero = |c: Expr| {
        Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args: vec![c, lit(0i64)],
            data_type: DataType::Int64,
        }
        .gt(lit(0i64))
    };

    // 1. Positive case: COALESCE(ws_qty, 0) > 0 OR COALESCE(cs_qty, 0) > 0 rejects all-right-NULL.
    let pos = build_chain(&|_, ws, cs| coalesce_gt_zero(ws).or(coalesce_gt_zero(cs)));
    let (pass1, changed1) = PredicatePushdown.optimize(pos).unwrap();
    assert!(changed1, "expected outer disjunctive semi rewrite");
    let tree = pass1.display_tree();
    assert!(
        matches!(pass1, LogicalPlan::WithCtes { ref ctes, .. } if ctes.len() == 2),
        "expected both right arms hoisted into WithCtes:\n{tree}"
    );
    assert!(
        tree.contains("Join (LeftSemi)"),
        "expected derived LeftSemi filter:\n{tree}"
    );
    // Must be pushed below the left Aggregate (not above it) and converge in one pass.
    assert!(
        tree.find("Aggregate:") < tree.find("Join (LeftSemi)"),
        "expected LeftSemi pushed below left Aggregate:\n{tree}"
    );
    let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
    assert!(!changed2 && pass2 == pass1, "second pass must be a no-op");

    // 2. Negative case: left-side disjunct can satisfy predicate when all right arms are NULL.
    let neg_left = build_chain(&|ss, ws, cs| {
        coalesce_gt_zero(ss)
            .or(coalesce_gt_zero(ws))
            .or(coalesce_gt_zero(cs))
    });
    let (_, changed_neg_left) = PredicatePushdown.optimize(neg_left).unwrap();
    assert!(
        !changed_neg_left,
        "left-side disjunct must prevent outer semi derivation"
    );

    // 3. Negative case: all-right-NULL evaluates to TRUE (ws_qty IS NULL OR cs_qty > 0).
    let neg_null = build_chain(&|_, ws, cs| Expr::IsNull(Box::new(ws)).or(cs.gt(lit(0i64))));
    let (_, changed_neg_null) = PredicatePushdown.optimize(neg_null).unwrap();
    assert!(
        !changed_neg_null,
        "non-null-rejecting disjunction must not derive outer semi"
    );
}

#[test]
fn outer_disjunctive_semi_handles_pruned_and_reordered_project_below_innermost_left_join() {
    let coalesce_gt_zero = |c: Expr| {
        Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args: vec![c, lit(0i64)],
            data_type: DataType::Int64,
        }
        .gt(lit(0i64))
    };
    let build_with_left = |left: LogicalPlan| {
        let r1 = scan("ws", &["wk", "ws_qty"]);
        let r2 = scan("cs", &["ck", "cs_qty"]);
        let j1 = join(left, r1, JoinType::Left, vec![(col("k"), col("wk"))], None);
        let j2 = join(j1, r2, JoinType::Left, vec![(col("k"), col("ck"))], None);
        let pred = coalesce_gt_zero(col("ws_qty")).or(coalesce_gt_zero(col("cs_qty")));
        goose_ir::test_support::bind_test_plan(filter(j2, pred))
    };

    // Case A: pruned Project(k) over Scan(x, y, k) -> must not panic on slot index 2.
    let pruned_left = LogicalPlan::Project {
        input: Box::new(scan("ss", &["x", "y", "k"])),
        exprs: vec![col("k")],
        schema: Schema::new(vec![Field::new("k", DataType::Int64, false)]),
    };
    let (opt_a, changed_a) = PredicatePushdown
        .optimize(build_with_left(pruned_left))
        .unwrap();
    assert!(changed_a);
    let tree_a = opt_a.display_tree();
    assert!(
        tree_a.contains("Join (LeftSemi): on=[k = __outer_semi_k0]"),
        "expected LeftSemi on pruned k:\n{tree_a}"
    );
    let (opt_a2, changed_a2) = PredicatePushdown.optimize(opt_a.clone()).unwrap();
    assert!(!changed_a2 && opt_a2 == opt_a);

    // Case B: reordered Project(k, a) over Scan(a, k) -> LeftSemi must bind `k`, never `a`.
    let reordered_left = LogicalPlan::Project {
        input: Box::new(scan("ss", &["a", "k"])),
        exprs: vec![col("k"), col("a")],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
        ]),
    };
    let (opt_b, changed_b) = PredicatePushdown
        .optimize(build_with_left(reordered_left))
        .unwrap();
    assert!(changed_b);
    let tree_b = opt_b.display_tree();
    assert!(
        tree_b.contains("Join (LeftSemi): on=[k = __outer_semi_k0]"),
        "expected LeftSemi on k (not swapped column a):\n{tree_b}"
    );
    assert!(!tree_b.contains("on=[a = __outer_semi_k0]"), "{tree_b}");

    // Case C: reordered Project(qty, k) over Aggregate(groupBy=[k], aggr=[SUM(v)]) -> single peel.
    let agg = LogicalPlan::Aggregate {
        input: Box::new(scan("ss", &["v", "k"])),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![goose_ir::sum(col("v"))],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("qty", DataType::Int64, true),
        ]),
    };
    let reordered_agg = LogicalPlan::Project {
        input: Box::new(agg),
        exprs: vec![col("qty"), col("k")],
        schema: Schema::new(vec![
            Field::new("qty", DataType::Int64, true),
            Field::new("k", DataType::Int64, false),
        ]),
    };
    let (opt_c, changed_c) = PredicatePushdown
        .optimize(build_with_left(reordered_agg))
        .unwrap();
    assert!(changed_c);
    let tree_c = opt_c.display_tree();
    assert!(
        tree_c.contains("Join (LeftSemi): on=[k = __outer_semi_k0]")
            && tree_c.find("Aggregate:") < tree_c.find("Join (LeftSemi)"),
        "expected LeftSemi pushed below Aggregate on k:\n{tree_c}"
    );
}

#[test]
fn volatile_projection_blocks_sibling_predicate_pushdown_and_allows_non_volatile() {
    let base = scan("t", &["id"]);
    let volatile_exprs = [
        ("random", scalar_fn(ScalarFunc::Random, vec![])),
        ("uuid", scalar_fn(ScalarFunc::Uuid, vec![])),
    ];
    for (label, vol_expr) in volatile_exprs {
        // Direct subquery projection:
        // SELECT v FROM (SELECT <volatile>() AS v, id FROM t) WHERE id > 0
        let proj = goose_optimizer::test_utils::project_named(
            base.clone(),
            vec![(vol_expr.clone(), "v"), (col("id"), "id")],
        );
        let filtered = filter(proj, col("id").gt(lit(0i64)));
        let outer = goose_optimizer::test_utils::project_named(filtered, vec![(col("v"), "v")]);
        let plan = goose_ir::test_support::bind_test_plan(outer);

        let (rule_out, rule_changed) = PredicatePushdown.optimize(plan.clone()).unwrap();
        assert!(
            !rule_changed,
            "{label}: PredicatePushdown must not cross volatile Project:\n{}",
            rule_out.display_tree()
        );

        let full_out = goose_optimizer::Optimizer::default()
            .optimize(plan)
            .unwrap();
        let tree = full_out.display_tree();
        let filter_pos = tree.find("Filter:").expect("Filter must remain");
        let random_pos = tree
            .find("RANDOM()")
            .or_else(|| tree.find("UUID()"))
            .expect("volatile expression must remain");
        assert!(
            filter_pos < random_pos,
            "{label}: Filter must stay above volatile Project under full Optimizer:\n{tree}"
        );
        assert!(
            !tree.contains("filters=["),
            "{label}: scan must not receive pushed filter across volatile Project:\n{tree}"
        );

        // Affine inverse sibling across volatile Project must also stay blocked:
        // SELECT v FROM (SELECT <volatile>() AS v, id + 1 AS y FROM (SELECT id FROM t WHERE id <=
        // 10)) WHERE y > 5
        let bounded = filter(base.clone(), col("id").lte(lit(10i64)));
        let affine_proj = goose_optimizer::test_utils::project_named(
            bounded,
            vec![(vol_expr, "v"), (col("id") + lit(1i64), "y")],
        );
        let affine_plan =
            goose_ir::test_support::bind_test_plan(filter(affine_proj, col("y").gt(lit(5i64))));
        let (affine_out, _) = PredicatePushdown.optimize(affine_plan).unwrap();
        assert!(
            matches!(affine_out, LogicalPlan::Filter { .. }),
            "{label}: affine inverse must not cross volatile Project:\n{}",
            affine_out.display_tree()
        );
        assert!(
            !affine_out.any_expr(&mut |e| e.to_string().contains("(id > 4)")),
            "{label}: affine inverse pushed across volatile Project:\n{}",
            affine_out.display_tree()
        );
    }

    // Positive control: non-volatile infallible sibling (XXHASH64) still allows pushdown.
    let pure_proj = goose_optimizer::test_utils::project_named(
        base,
        vec![
            (scalar_fn(ScalarFunc::Xxhash64, vec![col("id")]), "h"),
            (col("id"), "id"),
        ],
    );
    let pure_plan =
        goose_ir::test_support::bind_test_plan(filter(pure_proj, col("id").gt(lit(0i64))));
    let (pure_out, pure_changed) = PredicatePushdown.optimize(pure_plan).unwrap();
    assert!(
        pure_changed && matches!(pure_out, LogicalPlan::Project { .. }),
        "non-volatile infallible projection sibling must still allow pushdown:\n{}",
        pure_out.display_tree()
    );
}

#[test]
fn volatile_consumer_projection_blocks_materialized_cte_bound_derivation() {
    let build_cte_plan = |sibling_expr: Expr| {
        let cte_def_plan =
            goose_optimizer::test_utils::project_named(scan("t", &["id"]), vec![(col("id"), "id")]);
        let cte_schema = cte_def_plan.schema();
        let cte_ref = LogicalPlan::CteRef {
            id: 1,
            schema: cte_schema,
        };
        let consumer_proj = goose_optimizer::test_utils::project_named(
            cte_ref,
            vec![(col("id"), "id"), (sibling_expr, "r")],
        );
        let body = filter(consumer_proj, col("id").gt(lit(5i64)));
        goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                plan: cte_def_plan,
                materialized: true,
            }],
            body: Box::new(body),
        })
    };

    // Negative case: volatile consumer projection (RANDOM()) must block BOTH direct
    // pushdown and MATERIALIZED CTE bound derivation.
    let volatile_plan = build_cte_plan(scalar_fn(ScalarFunc::Random, vec![]));
    for (stage, out) in [
        (
            "PredicatePushdown",
            PredicatePushdown.optimize(volatile_plan.clone()).unwrap().0,
        ),
        (
            "Optimizer::default",
            goose_optimizer::Optimizer::default()
                .optimize(volatile_plan)
                .unwrap(),
        ),
    ] {
        let LogicalPlan::WithCtes { ctes, body } = &out else {
            panic!("{stage}: expected WithCtes, got:\n{}", out.display_tree());
        };
        let cte_tree = ctes[0].plan.display_tree();
        assert!(
            !cte_tree.contains("Filter:") && !cte_tree.contains("filters=["),
            "{stage}: volatile consumer projection leaked filter into MATERIALIZED CTE:\n{}",
            out.display_tree()
        );
        let body_tree = body.display_tree();
        let filter_pos = body_tree.find("Filter:").expect("Body Filter must remain");
        let random_pos = body_tree
            .find("RANDOM()")
            .expect("Body RANDOM() must remain");
        assert!(
            filter_pos < random_pos,
            "{stage}: Body Filter must stay above volatile Project:\n{}",
            out.display_tree()
        );
    }

    // Negative case: volatile filter below an outer filter must not leak outer bounds into CTE.
    let cte_def_plan =
        goose_optimizer::test_utils::project_named(scan("t", &["id"]), vec![(col("id"), "id")]);
    let cte_ref = LogicalPlan::CteRef {
        id: 1,
        schema: cte_def_plan.schema(),
    };
    let volatile_filter_body = filter(
        filter(
            cte_ref,
            scalar_fn(ScalarFunc::Random, vec![]).gt(lit(0.5f64)),
        ),
        col("id").gt(lit(5i64)),
    );
    let volatile_filter_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            plan: cte_def_plan,
            materialized: true,
        }],
        body: Box::new(volatile_filter_body),
    });
    let (vf_out, _) = PredicatePushdown.optimize(volatile_filter_plan).unwrap();
    let LogicalPlan::WithCtes { ctes, .. } = &vf_out else {
        panic!("expected WithCtes:\n{}", vf_out.display_tree());
    };
    assert!(
        !ctes[0].plan.display_tree().contains("Filter:")
            && !ctes[0].plan.display_tree().contains("filters=["),
        "volatile consumer filter must not leak outer filter into MATERIALIZED CTE:\n{}",
        vf_out.display_tree()
    );

    // Positive control: non-volatile infallible sibling (XXHASH64) still derives CTE bounds.
    let pure_plan = build_cte_plan(scalar_fn(ScalarFunc::Xxhash64, vec![col("id")]));
    let (pure_out, pure_changed) = PredicatePushdown.optimize(pure_plan).unwrap();
    assert!(pure_changed);
    let LogicalPlan::WithCtes { ctes, .. } = &pure_out else {
        panic!("expected WithCtes:\n{}", pure_out.display_tree());
    };
    assert!(
        ctes[0].plan.display_tree().contains("filters=["),
        "non-volatile infallible consumer projection should still derive CTE bounds:\n{}",
        pure_out.display_tree()
    );
}
