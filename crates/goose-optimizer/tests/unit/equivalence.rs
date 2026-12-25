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

use std::collections::HashMap;
use std::rc::Rc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::split_conjunction;
use goose_optimizer::OptimizerRule;
use goose_optimizer::test_utils::bindings::slot;
use goose_optimizer::test_utils::equivalence::*;
use goose_optimizer::test_utils::filter;
use goose_optimizer::test_utils::inner_join;
use goose_optimizer::test_utils::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
use goose_optimizer::test_utils::project;
use goose_optimizer::test_utils::project_named;
use goose_optimizer::test_utils::scan;

#[test]
fn union_pruning_checks_every_survivor_before_removing_inputs() {
    let safe = scan("t", &["n"]);
    let schema = safe.schema();
    let empty = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![],
    };
    let fallible = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "s",
            Schema::new(vec![Field::new("v", DataType::Utf8, true)]),
        ))),
        exprs: vec![goose_ir::cast(col("v"), DataType::Int64)],
        schema: schema.clone(),
    };
    for (last, can_prune) in [(fallible, false), (safe.clone(), true)] {
        let mut inputs = vec![empty.clone(); 256];
        inputs.extend([safe.clone(), last]);
        let count = inputs.len();
        let union = LogicalPlan::Union {
            inputs,
            schema: schema.clone(),
        };
        TEST_UNION_BRANCH_CHECKS.with(|c| c.set(0));
        let (out, transformed) = EquivalencePropagation.optimize(union).unwrap();
        assert_eq!(transformed, can_prune);
        assert_eq!(TEST_UNION_BRANCH_CHECKS.with(std::cell::Cell::get), count);
        let LogicalPlan::Union { inputs, .. } = &out else {
            panic!()
        };
        assert_eq!(inputs.len(), if can_prune { 2 } else { count });
    }
}

fn exclusions(n: usize) -> Expr {
    (1..=n as i64)
        .map(|i| col("k").neq(lit(2 * i)))
        .reduce(Expr::and)
        .unwrap()
}

#[test]
fn propagation_bounds_interval_visits_on_both_ends_of_an_equality() {
    const N: usize = 4096;
    let plan = filter(
        scan("t", &["k", "z"]),
        col("k").eq(col("z")).and(exclusions(N)),
    );
    TEST_KNOWN_INTERVALS.with(|c| c.set(0));
    let (out, changed) = EquivalencePropagation.optimize(plan).unwrap();
    assert!(changed);
    let work = TEST_KNOWN_INTERVALS.with(std::cell::Cell::get);
    assert!(
        (2 * (N - 1)..=2 * (MAX_PROP_DOMAIN_RANGES + 2) * N).contains(&work),
        "{work} input intervals"
    );
    let LogicalPlan::Filter { predicate, .. } = &out else {
        panic!()
    };
    let inferred = split_conjunction(predicate.clone());
    assert_eq!(inferred.len(), N);
    assert!(inferred.iter().all(|p| matches!(
        p,
        Expr::BinaryExpr {
            left,
            op: BinaryOp::NotEq,
            ..
        } if left.to_string() == "z"
    )));
}

#[test]
fn outer_join_batches_exclusions_and_indexes_the_scan_once() {
    use goose_optimizer::test_utils::predicate_pushdown::TEST_IMPLIED_PUSHDOWNS;
    use goose_optimizer::test_utils::predicate_pushdown::TEST_PUSH_IMPLIED_CALLS;
    use goose_optimizer::test_utils::predicate_pushdown::TEST_SCAN_FILTER_PROBES;
    const N: usize = 4096;
    let source = LogicalPlan::Project {
        input: Box::new(filter(scan("t", &["a", "k"]), exclusions(N))),
        exprs: vec![col("a"), col("k")],
        schema: Schema::new(
            ["u", "v"]
                .map(|q| Field::new("x", DataType::Int64, true).with_qualifier(q))
                .to_vec(),
        ),
    };
    let key = |q: &str, name: &str| goose_ir::col_typed(Some(q.into()), name, DataType::Int64);
    for existing in [0, N] {
        let mut target = TableScanSpec::new(
            "r",
            Schema::new(vec![
                Field::new("k", DataType::Int64, true).with_qualifier("r"),
            ]),
        );
        target.filters = (1..=existing as i64)
            .map(|v| col("k").neq(lit(-v)))
            .collect();
        let join = goose_ir::test_support::bind_test_plan(goose_optimizer::test_utils::join(
            source.clone(),
            LogicalPlan::TableScan(target),
            JoinType::Left,
            vec![(key("v", "x"), key("r", "k"))],
            None,
        ));
        TEST_KEY_INTERVALS.with(|c| c.set(0));
        TEST_PUSH_IMPLIED_CALLS.with(|c| c.set(0));
        TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
        TEST_SCAN_FILTER_PROBES.with(|c| c.set(0));
        let (out, changed) = EquivalencePropagation.optimize(join).unwrap();
        assert!(changed);
        let intervals = TEST_KEY_INTERVALS.with(std::cell::Cell::get);
        assert!(
            (N..=(MAX_PROP_DOMAIN_RANGES + 2) * N).contains(&intervals),
            "{intervals} input intervals"
        );
        assert_eq!(TEST_PUSH_IMPLIED_CALLS.with(std::cell::Cell::get), 1);
        assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 1);
        let LogicalPlan::Join { right, .. } = &out else {
            panic!()
        };
        let LogicalPlan::Filter { input, predicate } = right.as_ref() else {
            panic!()
        };
        let LogicalPlan::TableScan(scan) = input.as_ref() else {
            panic!()
        };
        let added = split_conjunction(predicate.clone());
        assert_eq!(added.len(), MAX_SUBSTITUTED_PREDICATE_NODES / 4);
        assert_eq!(&scan.filters[existing..], added);
        assert_eq!(
            TEST_SCAN_FILTER_PROBES.with(std::cell::Cell::get),
            existing + added.len()
        );
        TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
        TEST_PUSH_IMPLIED_CALLS.with(|c| c.set(0));
        let (again, changed) = EquivalencePropagation.optimize(out.clone()).unwrap();
        assert_eq!(TEST_PUSH_IMPLIED_CALLS.with(std::cell::Cell::get), 0);
        assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 0);
        assert!(!changed && again == out);
    }
}

#[test]
fn direct_constants_bound_interval_work_and_keep_late_equalities() {
    const N: usize = 4096;
    let exclusions = exclusions(N);
    for (predicate, expected) in [
        (exclusions.clone(), None),
        (
            exclusions.and(col("k").eq(lit(5i64))),
            Some(ScalarValue::Int64(5)),
        ),
    ] {
        let plan = filter(scan("t", &["k"]), predicate);
        TEST_DIRECT_CONST_INTERVALS.with(|c| c.set(0));
        let constants = derive_direct_consts(&plan, vec![DirectConsts::new()]);
        assert_eq!(constants.get(0), expected.as_ref());
        let work = TEST_DIRECT_CONST_INTERVALS.with(std::cell::Cell::get);
        assert!((N..=18 * N).contains(&work), "{work} input intervals");
    }
}

#[test]
fn domain_predicates_require_unique_slot_round_trips() {
    let field = |q: &str| {
        Field::new("x", DataType::Int64, false)
            .with_qualifier(q)
            .with_id(goose_ir::next_column_id())
    };
    let schema = Schema::new(vec![field("l"), field("r")]);
    let r = col_ref(schema.field(1));
    let pred = r.clone().eq(lit(1i64)).or(r.eq(lit(3i64)));
    let (index, domain) = ProvenDomain::from_predicate(&pred, &schema).unwrap();
    assert_eq!(index, 1);
    let emitted = domain_to_predicates(&schema, index, &domain);
    assert!(
        matches!(emitted.as_slice(), [Expr::InList { expr, .. }] if slot(expr, &schema) == Some(1))
    );
    let bounds = goose_ir::stats::scan_bounds(&emitted[0], &schema);
    assert_eq!(bounds.len(), 2);
    assert!(
        bounds
            .iter()
            .all(|p| constrained_column(p, &schema) == Some(index))
    );
    let ambiguous = Schema::new(vec![schema.field(1).clone(), schema.field(1).clone()]);
    assert!(goose_ir::stats::scan_bounds(&emitted[0], &ambiguous).is_empty());
    for i in 0..2 {
        assert!(domain_to_predicates(&ambiguous, i, &domain).is_empty());
    }
}

fn infer(input: LogicalPlan) -> LogicalPlan {
    crate::assert_converges(&input);
    EquivalencePropagation.optimize(input).unwrap().0
}

#[test]
fn projected_conjunction_enforcement_reuses_both_proofs_at_each_level() {
    const DEPTH: usize = 24;
    let schema = Schema::new(
        ["c", "d"]
            .map(|n| Field::new(n, DataType::Boolean, false))
            .to_vec(),
    )
    .with_global_ids();
    let c = col_ref(schema.field(0));
    let d = col_ref(schema.field(1));
    let both = c.clone().and(d.clone());
    let mut left = filter(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
        both.clone(),
    );
    for _ in 0..DEPTH {
        left = LogicalPlan::Project {
            input: Box::new(left),
            exprs: vec![both.clone(), both.clone()],
            schema: schema.clone(),
        };
    }
    TEST_ENFORCED_VISITS.set(0);
    assert_eq!(
        enforced(&left, &c.clone().or(d.clone()), &mut Scope::new()),
        Enforced::Yes
    );
    assert!((DEPTH..=2 * DEPTH + 1).contains(&TEST_ENFORCED_VISITS.get()));
    let right = scan("s", &["b"]);
    let b = col_ref(right.schema_ref().field(0));
    let plan = filter(
        goose_optimizer::test_utils::join(left, right, JoinType::Cross, vec![], None),
        c.and(b.clone().eq(lit(0i64))).or(d.and(b.eq(lit(10i64)))),
    );
    TEST_ENFORCED_VISITS.set(0);
    let (first, changed) = goose_optimizer::rules::PredicatePushdown
        .optimize(plan)
        .unwrap();
    assert!(changed);
    let (second, changed) = goose_optimizer::rules::PredicatePushdown
        .optimize(first.clone())
        .unwrap();
    assert!(!changed);
    assert_eq!(first, second);
    assert!((2 * DEPTH..=5 * DEPTH).contains(&TEST_ENFORCED_VISITS.get()));
}

#[test]
fn enforcement_reuses_large_predicates_and_cached_proofs_after_exhaustion() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let s = col_ref(schema.field(0));
    let pred = s.clone().eq(lit("a".repeat(1024 * 1024)));
    let mut plan = filter(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema)),
        pred.clone(),
    );
    for i in 0..500 {
        let input = Box::new(plan);
        plan = match i % 3 {
            0 => LogicalPlan::distinct(*input),
            1 => LogicalPlan::Limit {
                input,
                skip: 0,
                fetch: Some(5),
            },
            _ => LogicalPlan::Sort {
                input,
                exprs: vec![],
            },
        };
    }
    let mut state = EnforcedState::new();
    let mut scope = Scope::new();
    assert_eq!(state.prove_root(&plan, &pred, &mut scope), Enforced::Yes);
    assert_eq!(state.memo.len(), 501);
    assert_eq!(state.pred_interner.len(), 1);
    state.visits_remaining = 0;
    assert_eq!(state.prove_root(&plan, &pred, &mut scope), Enforced::Yes);
    assert_eq!(
        Enforced::all([Enforced::Exhausted, Enforced::No]),
        Enforced::No
    );

    // Remapping a second copy of the literal would exceed the byte limit.
    let projected = project_named(plan, vec![(s, "renamed")]);
    let renamed = col_ref(projected.schema_ref().field(0)).eq(lit("a".repeat(1024 * 1024)));
    let mut state = EnforcedState::new();
    assert_eq!(
        state.prove_root(&projected, &renamed, &mut scope),
        Enforced::Exhausted
    );
    assert_eq!(state.pred_interner.len(), 1);
}

#[test]
fn wide_union_enforcement_stops_before_copying_a_large_literal() {
    const BYTES: usize = 1024 * 1024;
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let pred = col_ref(schema.field(0)).eq(lit("a".repeat(BYTES)));
    for (name, expected, visits) in [("s", Enforced::No, 2), ("renamed", Enforced::Exhausted, 1)] {
        let branch = LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(vec![Field::new(name, DataType::Utf8, true)]),
        ));
        let plan = LogicalPlan::Union {
            inputs: vec![branch; 4096],
            schema: schema.clone(),
        };
        TEST_ENFORCED_BRANCHES.set(0);
        TEST_ENFORCED_VISITS.set(0);
        TEST_ENFORCED_COPY_BYTES.set(0);
        let mut state = EnforcedState::new();
        let mut scope = Scope::new();
        assert_eq!(state.prove_root(&plan, &pred, &mut scope), expected);
        state.visits_remaining = 0;
        assert_eq!(state.prove_root(&plan, &pred, &mut scope), expected);
        assert_eq!(TEST_ENFORCED_BRANCHES.get(), 1);
        assert_eq!(TEST_ENFORCED_VISITS.get(), visits);
        // The interner owns the only copy, including the one-byte column name.
        assert_eq!(
            TEST_ENFORCED_COPY_BYTES.get(),
            BYTES + 3 * size_of::<Expr>() + 1
        );
    }
}

#[test]
fn projected_inequality_reaches_a_fixed_point() {
    let t = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![
            Field::new("s", DataType::Utf8, true).with_id(goose_ir::next_column_id()),
        ]),
    ));
    let q = project_named(
        t,
        vec![(goose_ir::try_cast(col("s"), DataType::Int64), "x")],
    );
    let union = LogicalPlan::Union {
        inputs: vec![q.clone(), q.clone()],
        schema: q.schema(),
    };
    let wide = LogicalPlan::Union {
        inputs: vec![q.clone(); 256],
        schema: q.schema(),
    };
    let set = LogicalPlan::distinct(LogicalPlan::Join {
        left: Box::new(q.clone()),
        right: Box::new(q.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: Some(goose_ir::binary(
            col_ref(q.schema_ref().field(0)),
            BinaryOp::IsNotDistinctFrom,
            col_ref(q.schema_ref().field(0)),
        )),
        schema: q.schema(),
    });
    let distinct = LogicalPlan::distinct(q.clone());
    let sort = LogicalPlan::Sort {
        input: Box::new(q.clone()),
        exprs: vec![goose_ir::SortExpr::new(
            col_ref(q.schema_ref().field(0)),
            true,
            false,
        )],
    };
    let pred = col_ref(q.schema_ref().field(0)).lt(lit(5i64));
    for left in [q, union, set, distinct, sort, wide] {
        let (pushed, changed) = goose_optimizer::rules::PredicatePushdown
            .optimize(filter(left.clone(), pred.clone()))
            .unwrap();
        assert!(changed);
        let wide = matches!(&left, LogicalPlan::Union { inputs, .. } if inputs.len() == 256);
        assert_eq!(
            enforced(&pushed, &pred, &mut Scope::new()),
            if wide {
                Enforced::Exhausted
            } else {
                Enforced::Yes
            }
        );
        let join = goose_optimizer::test_utils::join(
            if wide { pushed } else { left },
            scan("u", &["b"]),
            JoinType::Inner,
            vec![],
            Some(col("x").lt(col("b"))),
        );
        crate::assert_converges(&filter(join, col("b").lte(lit(5i64))));
    }
}

#[test]
fn inverted_date_bound_reaches_a_fixed_point() {
    let schema = Schema::new(vec![
        Field::new("d", DataType::Date32, true),
        Field::new("b", DataType::Date32, true),
    ]);
    let d = col_ref(schema.field(0));
    let b = col_ref(schema.field(1));
    let t = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
    let date = |s| lit(ScalarValue::Date32(goose_ir::parse_date32(s).unwrap()));
    let bounded = filter(
        t,
        d.clone()
            .lte(date("2021-01-01"))
            .and(b.clone().lte(date("2020-06-01"))),
    );
    let x = goose_ir::scalar_fn(
        goose_ir::ScalarFunc::DateAdd,
        vec![lit("day"), lit(1i64), d],
    );
    let q = project_named(bounded, vec![(x, "x"), (b.clone(), "b")]);
    let plan = filter(q, col("x").lt(b));
    crate::assert_converges(&plan);
    let (inferred, changed) = EquivalencePropagation.optimize(plan).unwrap();
    assert!(changed);
    let (pushed, _) = goose_optimizer::rules::PredicatePushdown
        .optimize(inferred)
        .unwrap();
    assert!(!EquivalencePropagation.optimize(pushed).unwrap().1);
}

#[test]
fn contradictory_join_finishes_before_fallible_filter() {
    let join = goose_optimizer::test_utils::join(
        scan("t", &["a", "c"]),
        scan("u", &["b"]),
        JoinType::Inner,
        vec![],
        Some(col("a").lt(col("b")).and(col("b").lt(col("a")))),
    );
    let out = infer(filter(join, (lit(1i64) / col("c")).gt(lit(0.0))));
    assert!(out.children()[0].is_empty_values());
}

#[test]
fn deep_join_region() {
    let mut plan = scan("t0", &["k0"]);
    for i in 1..256 {
        let key = format!("k{i}");
        plan = inner_join(
            plan,
            scan(&format!("t{i}"), &[&key]),
            vec![(col(format!("k{}", i - 1)), col(key))],
        );
    }
    assert!(!EquivalencePropagation.optimize(plan).unwrap().1);
}

#[test]
fn advisory_scan_filters_are_not_facts() {
    let mut t = scan("t", &["a", "b"]);
    let LogicalPlan::TableScan(s) = &mut t else {
        unreachable!()
    };
    s.filters.push(col("b").lte(lit(3i64)));
    let plan = filter(t, col("a").lt(col("b")));
    assert_eq!(
        EquivalencePropagation.optimize(plan.clone()).unwrap(),
        (plan, false)
    );
}

#[test]
fn strict_cycles_stop_even_when_errors_prevent_pruning() {
    let cycle = col("a")
        .lte(lit(100i64))
        .and(col("b").lte(lit(100i64)))
        .and(col("a").lt(col("b")))
        .and(col("b").lt(col("a")));
    let t = scan("t", &["a", "b"]);
    assert!(infer(filter(t.clone(), cycle.clone())).is_empty_values());
    let plan = filter(t, (lit(1i64) / col("a")).gt(lit(0.0)).and(cycle));
    crate::assert_converges(&plan);
    assert_eq!(
        EquivalencePropagation.optimize(plan.clone()).unwrap(),
        (plan, false)
    );
}

#[test]
fn narrow_cte_reference_cannot_supply_a_missing_equivalent_slot() {
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: filter(scan("t", &["a", "b"]), col("a").eq(col("b"))),
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: scan("t", &["a"]).schema(),
            },
            col("a").gt(lit(1i64)),
        )),
    };
    assert_eq!(
        EquivalencePropagation.optimize(plan.clone()).unwrap(),
        (plan, false)
    );
}

#[test]
fn projected_group_and_union_bounds_reach_matching_keys() {
    let arm = |n: i64| {
        project_named(
            filter(scan("t", &["x"]), col("x").gte(lit(n))),
            vec![(col("x"), "a")],
        )
    };
    let schema = arm(1i64).schema();
    let grouped = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Union {
            inputs: vec![arm(1), arm(5)],
            schema: schema.clone(),
        }),
        group_exprs: vec![col("a")],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema,
    };
    let join = inner_join(grouped, scan("u", &["b", "c"]), vec![(col("a"), col("b"))]);
    let out = infer(filter(join, col("c").gt(col("b"))));
    assert!(out.any_expr(&mut |e| e.to_string() == "(b >= 1)"));
    assert!(out.any_expr(&mut |e| e.to_string() == "(c > 1)"));
}

#[test]
fn strictness_travels_in_both_directions_but_never_through_floats() {
    let chain = col("a")
        .lt(col("b"))
        .and(col("b").lte(lit(10i64)))
        .and(col("c").gte(col("d")))
        .and(col("d").gt(lit(5i64)));
    let out = infer(filter(scan("t", &["a", "b", "c", "d"]), chain));
    assert!(out.any_expr(&mut |e| e.to_string() == "(a < 10)"));
    assert!(out.any_expr(&mut |e| e.to_string() == "(c > 5)"));
    let floats = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(
            ["a", "b"]
                .map(|k| Field::new(k, DataType::Float64, true))
                .to_vec(),
        )
        .with_global_ids(),
    ));
    for pred in [
        col("a").eq(col("b")).and(col("b").eq(lit(-0.0f64))),
        col("a").lt(col("b")).and(col("b").lte(lit(f64::NAN))),
    ] {
        let p = filter(floats.clone(), pred);
        assert_eq!(infer(p.clone()), p);
    }
}

#[test]
fn widening_equality_checks_each_literal() {
    let narrow = LogicalPlan::TableScan(TableScanSpec::new(
        "s",
        Schema::new(vec![
            Field::new("x", DataType::Int32, true).with_id(goose_ir::next_column_id()),
        ]),
    ));
    let input = inner_join(
        narrow,
        scan("t", &["y"]),
        vec![(goose_ir::cast(col("x"), DataType::Int64), col("y"))],
    );
    let out = infer(filter(
        input.clone(),
        col("y").gte(lit(3i64)).and(col("y").lt(lit(8i64))),
    ));
    assert!(out.any_expr(&mut |e| e.to_string() == "(x >= 3)"));
    assert!(out.any_expr(&mut |e| e.to_string() == "(x < 8)"));
    let out = infer(filter(input.clone(), col("x").gt(lit(2i32))));
    assert!(out.any_expr(&mut |e| e.to_string() == "(y > 2)"));
    let p = filter(input, col("y").lt(lit(i64::MAX)));
    assert_eq!(infer(p.clone()), p);
}

#[test]
fn pruning_preserves_errors_and_distinctness() {
    let t = scan("t", &["a"]);
    let dead = filter(
        t.clone(),
        col("a").lt(lit(1i64)).and(col("a").gt(lit(2i64))),
    );
    let join = inner_join(
        filter(t.clone(), col("a").eq(lit(1i64))),
        filter(scan("u", &["b"]), col("b").eq(lit(2i64))),
        vec![(col("a"), col("b"))],
    );
    for p in [dead.clone(), join] {
        assert!(infer(p).is_empty_values());
    }
    let union = |inputs| {
        LogicalPlan::distinct(LogicalPlan::Union {
            inputs,
            schema: t.schema(),
        })
    };
    assert!(infer(union(vec![dead, t.clone()])).is_distinct_aggregate());
    let fail = filter(
        t.clone(),
        (lit(1i64) / col("a"))
            .gt(lit(0.0f64))
            .and(col("a").lt(lit(1i64)))
            .and(col("a").gt(lit(2i64))),
    );
    let p = union(vec![fail, t.clone()]);
    assert_eq!(
        EquivalencePropagation.optimize(p.clone()).unwrap(),
        (p, false)
    );
}

#[test]
fn propagates_preserved_keys_through_inner_joins_and_onto_the_optional_input() {
    let scan = |name: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            name,
            Schema::new(vec![Field::new(name, DataType::Int64, true)]),
        ))
    };
    let join = |a: LogicalPlan, b: LogicalPlan, key: &str, to: &str, ty| LogicalPlan::Join {
        schema: a.schema().merge(&b.schema()),
        left: Box::new(a),
        right: Box::new(b),
        condition: Some(col(key).eq(col(to))),
        kind: goose_ir::JoinKind::Regular(ty),
    };
    let input = join(
        join(
            join(scan("a"), scan("b"), "a", "b", JoinType::Inner),
            scan("c"),
            "b",
            "c",
            JoinType::Inner,
        ),
        scan("d"),
        "c",
        "d",
        JoinType::Left,
    );
    let pred = col("a").gt(lit(5i64)).and(Expr::InList {
        expr: Box::new(col("a")),
        list: vec![lit(6i64), lit(9i64)],
        negated: false,
    });
    let plan = goose_optimizer::Optimizer::new()
        .optimize(goose_ir::test_support::bind_test_plan(
            LogicalPlan::Filter {
                input: Box::new(input),
                predicate: pred,
            },
        ))
        .unwrap();
    fn verify(plan: &LogicalPlan) {
        if let LogicalPlan::TableScan(spec) = plan {
            let expected = format!("({} >= 6)", spec.table_name);
            assert!(spec.filters.iter().any(|e| e.to_string() == expected));
            assert!(
                spec.filters
                    .iter()
                    .any(|e| matches!(e, Expr::InList { .. }))
            );
        }
        for child in plan.children() {
            verify(child);
        }
    }
    verify(&plan);
}

#[test]
fn substitutes_constant_dimension_column_and_drops_constant_group_and_join_keys() {
    let fact = LogicalPlan::TableScan(TableScanSpec::new(
        "sales",
        Schema::new(vec![
            Field::new("s_date_sk", DataType::Int32, false),
            Field::new("s_item_sk", DataType::Int32, false),
            Field::new("s_amt", DataType::Int64, false),
        ]),
    ));
    let dim = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "date_dim",
            Schema::new(vec![
                Field::new("d_date_sk", DataType::Int32, false),
                Field::new("d_year", DataType::Int32, false),
            ]),
        ))),
        predicate: col("d_year").eq(lit(2000i32)),
    };
    let joined = LogicalPlan::Join {
        schema: fact.schema().merge(&dim.schema()),
        left: Box::new(fact),
        right: Box::new(dim),
        condition: Some(col("s_date_sk").eq(col("d_date_sk"))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
    };
    let agg = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
        input: Box::new(joined),
        group_exprs: vec![col("d_year"), col("s_item_sk")],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::sum(col("s_amt"))],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("d_year", DataType::Int32, false),
            Field::new("s_item_sk", DataType::Int32, false),
            Field::new("SUM(s_amt)", DataType::Int64, true),
        ]),
    });
    let optimized = goose_optimizer::Optimizer::new().optimize(agg).unwrap();
    let mut saw_agg = false;
    let mut saw_const_year = false;
    fn walk(p: &LogicalPlan, saw_agg: &mut bool, saw_const_year: &mut bool) {
        match p {
            LogicalPlan::Aggregate { group_exprs, .. } => {
                *saw_agg = true;
                assert_eq!(
                    group_exprs.len(),
                    1,
                    "constant d_year group key must be dropped"
                );
            }
            LogicalPlan::Project { exprs, .. }
                if exprs
                    .iter()
                    .any(|e| matches!(e, Expr::Literal(ScalarValue::Int32(2000)))) =>
            {
                *saw_const_year = true;
            }
            _ => {}
        }
        for c in p.children() {
            walk(c, saw_agg, saw_const_year);
        }
    }
    walk(&optimized, &mut saw_agg, &mut saw_const_year);
    assert!(saw_agg);
    assert!(saw_const_year);
}

#[test]
fn right_deep_left_semi_chain_stays_linear() {
    let mut plan = scan("t256", &["k"]);
    for i in (0..256).rev() {
        let left = scan(&format!("t{i}"), &["k"]);
        let schema = left.schema();
        plan = LogicalPlan::Join {
            condition: Some(
                col_ref(left.schema_ref().field(0)).eq(col_ref(plan.schema_ref().field(0))),
            ),
            left: Box::new(left),
            right: Box::new(plan),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
            schema,
        };
    }
    let (_, changed) = EquivalencePropagation.optimize(plan).unwrap();
    assert!(!changed);

    // Alternating Filter / Distinct chains reuse bottom-up boundary properties in O(N)
    // without retaining intermediate Filter copies.
    let mut alt = scan("t", &["k"]);
    for _ in 0..256 {
        let distinct = LogicalPlan::distinct(alt);
        alt = filter(distinct, col("k").gt(lit(0i64)));
    }
    let (_, changed) = EquivalencePropagation.optimize(alt).unwrap();
    assert!(!changed);

    // Deep uninterrupted Filter chain over a large constant retains only boundary properties.
    let mut deep_const = project_named(
        scan("big", &["k"]),
        vec![
            (col("k"), "k"),
            (lit(ScalarValue::Utf8("x".repeat(64 << 10))), "blob"),
        ],
    );
    for i in 0..256_i64 {
        deep_const = filter(deep_const, col("k").gt(lit(i)));
    }
    let (_, changed) = EquivalencePropagation.optimize(deep_const).unwrap();
    assert!(!changed);

    // Joining a WithCtes subtree with 64 chained CTE definitions against constrained keys
    // reuses the propagated scope without quadratic/cubic scope rebuilding in `enforced`.
    let base_cte = scan("c_base", &["k0", "k1"]);
    let base_cte_schema = base_cte.schema();
    let mut chain_ctes = vec![goose_ir::CteDef {
        id: 1,
        materialized: true,
        plan: base_cte,
    }];
    for id in 2..=64_u64 {
        chain_ctes.push(goose_ir::CteDef {
            id,
            materialized: true,
            plan: LogicalPlan::CteRef {
                id: id - 1,
                schema: base_cte_schema.clone(),
            },
        });
    }
    let chain_with = LogicalPlan::WithCtes {
        ctes: chain_ctes,
        body: Box::new(LogicalPlan::CteRef {
            id: 64,
            schema: base_cte_schema,
        }),
    };
    let chain_rhs = filter(
        scan("c_rhs", &["r0", "r1"]),
        col("r0").lte(lit(10i64)).and(col("r1").lte(lit(20i64))),
    );
    let chain_join = inner_join(
        chain_with,
        chain_rhs.clone(),
        vec![(col("k0"), col("r0")), (col("k1"), col("r1"))],
    );
    crate::assert_converges(&chain_join);

    // Chained WithCtes + identity Project still preserves cached CTE scopes and rejects
    // non-affine projections before scope materialization.
    let base_cte2 = scan("c_base2", &["k0", "k1"]);
    let base_cte2_schema = base_cte2.schema();
    let mut chain_ctes2 = vec![goose_ir::CteDef {
        id: 1,
        materialized: true,
        plan: base_cte2,
    }];
    for id in 2..=64_u64 {
        chain_ctes2.push(goose_ir::CteDef {
            id,
            materialized: true,
            plan: LogicalPlan::CteRef {
                id: id - 1,
                schema: base_cte2_schema.clone(),
            },
        });
    }
    let wrapped_with = LogicalPlan::WithCtes {
        ctes: chain_ctes2,
        body: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::CteRef {
                id: 64,
                schema: base_cte2_schema.clone(),
            }),
            exprs: vec![col("k0"), col("k1")],
            schema: base_cte2_schema.with_qualifier("cw"),
        }),
    };
    let wrapped_join = inner_join(
        wrapped_with,
        chain_rhs,
        vec![
            (goose_ir::qualified_col("cw", "k0"), col("r0")),
            (goose_ir::qualified_col("cw", "k1"), col("r1")),
        ],
    );
    crate::assert_converges(&wrapped_join);

    // Variant equality filter still propagates `a = lit AND a = b -> b = lit` without
    // substituting the Variant column itself.
    let v_a = LogicalPlan::TableScan(TableScanSpec::new(
        "va",
        Schema::new(vec![
            Field::new("a", DataType::Variant, false)
                .with_qualifier("qa")
                .with_id(goose_ir::next_column_id()),
        ]),
    ));
    let v_b = LogicalPlan::TableScan(TableScanSpec::new(
        "vb",
        Schema::new(vec![
            Field::new("b", DataType::Variant, false).with_id(goose_ir::next_column_id()),
        ]),
    ));
    let v_lit = lit(ScalarValue::Variant(
        goose_ir::variant::VariantValue::decimal128(10, 1),
    ));
    let v_filtered = filter(v_a, goose_ir::qualified_col("qa", "a").eq(v_lit.clone()));
    let v_join = inner_join(
        v_filtered,
        v_b,
        vec![(goose_ir::qualified_col("qa", "a"), col("b"))],
    );
    let (v_out, v_changed) = EquivalencePropagation
        .optimize(project(
            v_join,
            vec![goose_ir::qualified_col("qa", "a"), col("b")],
        ))
        .unwrap();
    assert!(v_changed);
    let LogicalPlan::Project {
        input: v_in,
        exprs: v_exprs,
        ..
    } = &v_out
    else {
        panic!("expected project: {v_out}")
    };
    assert!(v_exprs.iter().all(|e| matches!(e, Expr::Column { .. })));
    assert!(v_in.any_expr(&mut |e| {
        matches!(
            e,
            Expr::BinaryExpr {
                left,
                op: BinaryOp::Eq,
                right,
                ..
            } if matches!(&**left, Expr::Column { name, .. } if name == "b") && **right == v_lit
        )
    }));

    // Grouping-set Aggregate inference (`x AS k` invariant across sets with
    // `k < v AND v <= 5` -> `x < 5` pushed below Aggregate) must both push the bound
    // to the child and converge without alias oscillation.
    let exp_input = scan("e", &["x", "v"]);
    let exp_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
    ]);
    let expand = LogicalPlan::Aggregate {
        input: Box::new(exp_input),
        group_exprs: vec![col("x"), col("v")],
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
        schema: exp_schema,
    };
    let exp_plan = goose_ir::test_support::bind_test_plan(filter(
        expand,
        col("k").lt(col("v")).and(col("v").lte(lit(5i64))),
    ));
    crate::assert_converges(&exp_plan);
    let opt_exp = goose_optimizer::Optimizer::new()
        .optimize(exp_plan)
        .unwrap();
    let mut pushed_to_child = false;
    let mut cur = &opt_exp;
    while let LogicalPlan::Filter { input, .. } = cur {
        cur = input;
    }
    if let LogicalPlan::Aggregate { input, .. } = cur
        && let LogicalPlan::Filter { predicate, .. } = input.as_ref()
    {
        pushed_to_child = split_conjunction(predicate.clone())
            .iter()
            .any(|p| p.to_string() == "(x < 5)");
    }
    assert!(
        pushed_to_child,
        "expected inferred bound `x < 5` to reach grouping-set Aggregate child, got {opt_exp:?}"
    );

    // Materialized WithCtes joined on `x < v` with `v <= 5` converges without oscillation.
    let cte_src = scan("wc", &["x"]);
    let cte_schema = cte_src.schema();
    let cte_left = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: cte_src,
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: cte_schema.clone(),
        }),
    };
    let cte_right = filter(scan("wr", &["v"]), col("v").lte(lit(5i64)));
    let cte_join_schema = cte_schema.merge(&cte_right.schema());
    let cte_join = LogicalPlan::Join {
        left: Box::new(cte_left),
        right: Box::new(cte_right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("x").lt(col("v"))),
        schema: cte_join_schema,
    };
    crate::assert_converges(&cte_join);

    // Filter -> Limit -> Filter preserves proven domain across Limit.
    let lim_inner = filter(
        LogicalPlan::Limit {
            input: Box::new(filter(scan("al", &["k", "s"]), col("k").lte(lit(5i64)))),
            skip: 0,
            fetch: Some(10),
        },
        col("s").gt(lit(0i64)),
    );
    let lim_rhs = scan("ar", &["j"]);
    let lim_join_schema = lim_inner.schema().merge(&lim_rhs.schema());
    let lim_join = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        left: Box::new(lim_inner),
        right: Box::new(lim_rhs),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("k").eq(col("j"))),
        schema: lim_join_schema,
    });
    let (lim_out, lim_changed) = EquivalencePropagation.optimize(lim_join).unwrap();
    assert!(lim_changed);
    let LogicalPlan::Filter { predicate, .. } = &lim_out else {
        panic!("expected inferred j <= 5 filter above join");
    };
    assert!(
        split_conjunction(predicate.clone())
            .iter()
            .any(|p| p.to_string() == "(j <= 5)")
    );

    // Malformed grouping-set Aggregate (missing Int64 gid field) must not collapse on
    // contradiction in EquivalencePropagation.
    let bad_expand = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::one_row()),
        group_exprs: vec![lit(ScalarValue::Float64(f64::NAN))],
        grouping_sets: vec![goose_ir::GroupingSet {
            id: 0,
            keys: vec![0],
        }],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![Field::new("k", DataType::Int64, true)]),
    };
    let (bad_out, bad_changed) = EquivalencePropagation
        .optimize(filter(
            bad_expand,
            col("k").eq(lit(1i64)).and(col("k").eq(lit(2i64))),
        ))
        .unwrap();
    assert!(!bad_changed);
    assert!(!bad_out.is_empty_values());

    // Cached Variant facts must NOT replay when `allow_ineq` is false (fallible outer join
    // right side): extending `v_join` with a fallible LEFT JOIN must not push `c = lit`.
    let vr = LogicalPlan::TableScan(TableScanSpec::new(
        "vr",
        Schema::new(vec![
            Field::new("c", DataType::Variant, false),
            Field::new("s", DataType::Utf8, false),
        ]),
    ));
    let vr_proj = project_named(
        vr,
        vec![
            (col("c"), "c"),
            (
                Expr::Cast {
                    expr: Box::new(col("s")),
                    data_type: DataType::Int64,
                },
                "n",
            ),
        ],
    );
    let v_a2 = LogicalPlan::TableScan(TableScanSpec::new(
        "va2",
        Schema::new(vec![
            Field::new("a", DataType::Variant, false).with_qualifier("qa2"),
        ]),
    ));
    let v_b2 = LogicalPlan::TableScan(TableScanSpec::new(
        "vb2",
        Schema::new(vec![Field::new("b", DataType::Variant, false)]),
    ));
    let v_f2 = filter(v_a2, goose_ir::qualified_col("qa2", "a").eq(v_lit.clone()));
    let v_inner2 = inner_join(
        v_f2,
        v_b2,
        vec![(goose_ir::qualified_col("qa2", "a"), col("b"))],
    );
    let lj_schema = v_inner2.schema().merge(&vr_proj.schema());
    let v_left_fallible = LogicalPlan::Join {
        left: Box::new(v_inner2),
        right: Box::new(vr_proj),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(col("b").eq(col("c"))),
        schema: lj_schema,
    };
    let opt_v_left = goose_optimizer::Optimizer::new()
        .optimize(v_left_fallible)
        .unwrap();
    let LogicalPlan::Join { right: opt_vr, .. } = &opt_v_left else {
        panic!("expected left join: {opt_v_left}")
    };
    assert!(
        !opt_vr.any_expr(&mut |e| *e == v_lit),
        "Variant equality must not push into fallible LEFT JOIN right side: {opt_v_left}"
    );

    // Cached CTE scope must forward through Union branches so DATE_ADD inversion converges.
    let date_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "dt_src",
        Schema::new(vec![Field::new("d", DataType::Date32, false)]),
    ));
    let dt_cte = filter(date_scan, col("d").lte(lit(ScalarValue::Date32(18628))));
    let dt_cte_schema = dt_cte.schema();
    let make_dt_branch = || {
        let cte_ref = LogicalPlan::CteRef {
            id: 77,
            schema: dt_cte_schema.clone(),
        };
        let plus_one = Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::DateAdd,
            args: vec![lit("day"), lit(1i64), col("d")],
            data_type: DataType::Date32,
        };
        project_named(cte_ref, vec![(plus_one, "d1")])
    };
    let dt_b1 = make_dt_branch();
    let dt_union_schema = dt_b1.schema();
    let dt_union = LogicalPlan::Union {
        inputs: vec![dt_b1, make_dt_branch()],
        schema: dt_union_schema,
    };
    let dt_with = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 77,
            materialized: true,
            plan: dt_cte,
        }],
        body: Box::new(dt_union),
    };
    let dt_rhs = LogicalPlan::TableScan(TableScanSpec::new(
        "dt_rhs",
        Schema::new(vec![Field::new("d2", DataType::Date32, false)]),
    ));
    let dt_join = filter(
        inner_join(dt_with, dt_rhs, vec![(col("d1"), col("d2"))]),
        col("d2").gte(lit(ScalarValue::Date32(18000))),
    );
    crate::assert_converges(&dt_join);

    // Right-deep chain of 400 cross joins with Variant equalities merges without cubic blowup.
    let make_v_leaf = |i: usize| {
        let name = format!("v{i}");
        let sc = LogicalPlan::TableScan(TableScanSpec::new(
            format!("vt{i}"),
            Schema::new(vec![Field::new(&name, DataType::Variant, false)]),
        ));
        filter(sc, col(&name).eq(v_lit.clone()))
    };
    let mut deep_v = make_v_leaf(399);
    for i in (0..399).rev() {
        let l = make_v_leaf(i);
        let s = l.schema().merge(&deep_v.schema());
        deep_v = LogicalPlan::Join {
            left: Box::new(l),
            right: Box::new(deep_v),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema: s,
        };
    }
    let _ = EquivalencePropagation.optimize(deep_v).unwrap();

    // Flat WithCtes with 500 definitions constructs ScopeLayer in linear time.
    let mut flat_ctes = Vec::with_capacity(500);
    let base_cte = scan("flat_base", &["x"]);
    let base_s = base_cte.schema();
    for id in 1..=500u64 {
        flat_ctes.push(goose_ir::CteDef {
            id,
            materialized: true,
            plan: base_cte.clone(),
        });
    }
    let flat_with = LogicalPlan::WithCtes {
        ctes: flat_ctes,
        body: Box::new(LogicalPlan::CteRef {
            id: 500,
            schema: base_s,
        }),
    };
    let _ = EquivalencePropagation.optimize(flat_with).unwrap();

    // Chain `x0 < x1 < ... < x499` with `xi > i` skips subsumed weaker predicates without
    // quadratic queue/seen blowup.
    let chain_cols: Vec<String> = (0..500).map(|i| format!("x{i}")).collect();
    let chain_refs: Vec<&str> = chain_cols.iter().map(String::as_str).collect();
    let mut chain_preds = Vec::with_capacity(999);
    for i in 0..499 {
        chain_preds.push(col(&chain_cols[i]).lt(col(&chain_cols[i + 1])));
    }
    for (i, name) in chain_cols.iter().enumerate() {
        chain_preds.push(col(name).gt(lit(i as i64)));
    }
    let chain_plan = filter(
        scan("ineq_chain", &chain_refs),
        combine_conjunction(chain_preds).unwrap(),
    );
    let (_, chain_changed) = EquivalencePropagation.optimize(chain_plan).unwrap();
    assert!(!chain_changed);

    // Reverse chain `x0 < x1 < ... < x499` with `xi > 500 - i` propagates strongest endpoint
    // first and emits only the final 499 bounds (not 124,750 intermediate bounds).
    let mut rev_preds = Vec::with_capacity(999);
    for i in 0..499 {
        rev_preds.push(col(&chain_cols[i]).lt(col(&chain_cols[i + 1])));
    }
    for (i, name) in chain_cols.iter().enumerate() {
        rev_preds.push(col(name).gt(lit((500 - i) as i64)));
    }
    let rev_plan = filter(
        scan("rev_ineq_chain", &chain_refs),
        combine_conjunction(rev_preds).unwrap(),
    );
    let (rev_out, rev_changed) = EquivalencePropagation.optimize(rev_plan).unwrap();
    assert!(rev_changed);
    let LogicalPlan::Filter { predicate, .. } = &rev_out else {
        panic!("expected outer inferred filter");
    };
    assert_eq!(split_conjunction(predicate.clone()).len(), 499);

    // Reverse BETWEEN chain `x0 < x1 < ... < x499` with `xi BETWEEN (500 - i) AND 2000`
    // splits endpoints into heap priorities so both lower and upper transfer in O(N).
    let mut bet_preds = Vec::with_capacity(999);
    for i in 0..499 {
        bet_preds.push(col(&chain_cols[i]).lt(col(&chain_cols[i + 1])));
    }
    for (i, name) in chain_cols.iter().enumerate() {
        bet_preds.push(Expr::Between {
            expr: Box::new(col(name)),
            low: Box::new(lit((500 - i) as i64)),
            high: Box::new(lit(2000i64)),
            negated: false,
        });
    }
    let bet_plan = filter(
        scan("bet_chain", &chain_refs),
        combine_conjunction(bet_preds).unwrap(),
    );
    let (bet_out, bet_changed) = EquivalencePropagation.optimize(bet_plan).unwrap();
    assert!(bet_changed);
    let LogicalPlan::Filter { predicate, .. } = &bet_out else {
        panic!("expected outer inferred filter for BETWEEN chain");
    };
    // 499 lower bounds (`x1 > 500` .. `x499 > 500`) + 499 upper bounds (`x0 < 2000` .. `x498 <
    // 2000`).
    assert_eq!(split_conjunction(predicate.clone()).len(), 998);

    // 400-leaf right-deep inner join with independent singletons merges DirectConsts in
    // O(N log N) via lazy shift + small-to-large merging.
    let mut rd_plan = filter(scan("rd0", &["k0", "j0"]), col("k0").eq(lit(0i64)));
    for i in 1..400 {
        let tbl = format!("rd{i}");
        let kname = format!("k{i}");
        let jname = format!("j{i}");
        let leaf = filter(scan(&tbl, &[&kname, &jname]), col(&kname).eq(lit(i as i64)));
        let ls = rd_plan.schema();
        let rs = leaf.schema();
        rd_plan = LogicalPlan::Join {
            left: Box::new(leaf),
            right: Box::new(rd_plan),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col(&jname).eq(col("j0"))),
            schema: rs.merge(&ls),
        };
    }
    let _ = EquivalencePropagation.optimize(rd_plan).unwrap();

    // Reversed mixed-type BETWEEN chain (`xi BETWEEN (500 - i) AND 2000.5f64` in
    // reverse order) still prioritizes the matching Int64 lower bound in O(N).
    let mut mixed_bet_preds = Vec::with_capacity(999);
    for i in 0..499 {
        mixed_bet_preds.push(col(&chain_cols[i]).lt(col(&chain_cols[i + 1])));
    }
    for i in (0..500).rev() {
        mixed_bet_preds.push(Expr::Between {
            expr: Box::new(col(&chain_cols[i])),
            low: Box::new(lit((500 - i) as i64)),
            high: Box::new(lit(2000.5f64)),
            negated: false,
        });
    }
    let mixed_bet_plan = filter(
        scan("mixed_bet_chain", &chain_refs),
        combine_conjunction(mixed_bet_preds).unwrap(),
    );
    let (mixed_bet_out, mixed_bet_changed) =
        EquivalencePropagation.optimize(mixed_bet_plan).unwrap();
    assert!(mixed_bet_changed);
    let LogicalPlan::Filter { predicate, .. } = &mixed_bet_out else {
        panic!("expected outer inferred filter for mixed BETWEEN chain");
    };
    assert_eq!(split_conjunction(predicate.clone()).len(), 499);

    // 200 nested Filter(Distinct(prev), x < y AND x > i) ABOVE a Project with an
    // unrelated computed column `TRIM(s) AS z` over Filter(s IS NOT NULL, Scan):
    // per-slot opacity keeps `x`/`y` non-opaque so each level skips enforcement walk in O(1).
    let base_s = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
        "nested_dist",
        Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]),
    ));
    let mut nested_dist = LogicalPlan::Project {
        input: Box::new(filter(base_s, Expr::IsNotNull(Box::new(col("s"))))),
        exprs: vec![
            col("x"),
            col("y"),
            Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::Trim,
                args: vec![col("s")],
                data_type: DataType::Utf8,
            },
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Int64, true),
            Field::new("z", DataType::Utf8, true),
        ]),
    };
    for i in 1..=200i64 {
        nested_dist = filter(
            LogicalPlan::distinct(nested_dist),
            col("x").lt(col("y")).and(col("x").gt(lit(i))),
        );
    }
    let (_, nested_dist_changed) = EquivalencePropagation
        .optimize(goose_ir::test_support::bind_test_plan(nested_dist))
        .unwrap();
    assert!(nested_dist_changed);

    // 200 nested Filter(Distinct(prev), x = y AND x <> i) rooted at Filter(x IS NOT NULL, Scan)
    // preserves ExactDomainMap so checks stay O(1).
    let neq_scan = scan("nested_neq", &["x", "y"]);
    let neq_x = neq_scan.schema_ref().field(0).clone();
    let neq_y = neq_scan.schema_ref().field(1).clone();
    let mut nested_neq: LogicalPlan = filter(neq_scan, goose_ir::is_not_null(col_ref(&neq_x)));
    for i in 1..=200i64 {
        nested_neq = filter(
            LogicalPlan::distinct(nested_neq),
            col_ref(&neq_x)
                .eq(col_ref(&neq_y))
                .and(col_ref(&neq_x).neq(lit(i))),
        );
    }
    let (_, nested_neq_changed) = EquivalencePropagation.optimize(nested_neq).unwrap();
    assert!(nested_neq_changed);

    // Deferred Filter inside CrossJoin under Project(x, ...) for 200 levels must not
    // deep-clone ExactDomainMap while PropArena still holds its boundary Rc.
    let mut proj_cj: LogicalPlan = scan("pcj_0", &["x"]);
    let pcj_x = proj_cj.schema_ref().field(0).clone();
    for i in 1..=200i64 {
        let right_scan = scan(&format!("pcj_y_{i}"), &[&format!("y_{i}")]);
        let flt = filter(proj_cj, col_ref(&pcj_x).neq(lit(i)));
        let cj = LogicalPlan::Join {
            schema: flt.schema().merge(&right_scan.schema()),
            left: Box::new(flt),
            right: Box::new(right_scan),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
        };
        proj_cj = LogicalPlan::Project {
            input: Box::new(cj),
            exprs: vec![col_ref(&pcj_x)],
            schema: Schema::new(vec![pcj_x.clone()]),
        };
    }
    let _ = EquivalencePropagation.optimize(proj_cj).unwrap();

    // Discarded projection slots must NOT leak into subsequent join slots:
    // Join(Filter(a <> 1, L(a)), Distinct(CrossJoin(Project(x, Filter(y <> 1, A(x, y))),
    // B(y))), a = y) must still infer `y <> 1` for B(y).
    let leak_l = scan("leak_l", &["a"]);
    let leak_a_field = Field::new("a", DataType::Int64, true);
    let leak_x_field = Field::new("x", DataType::Int64, true);
    let leak_y_field = Field::new("y", DataType::Int64, true);
    let leak_a_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "leak_a",
        Schema::new(vec![leak_x_field.clone(), leak_y_field.clone()]),
    ));
    let leak_b_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "leak_b",
        Schema::new(vec![leak_y_field.clone()]),
    ));
    let leak_proj = LogicalPlan::Project {
        input: Box::new(filter(leak_a_scan, col_ref(&leak_y_field).neq(lit(1i64)))),
        exprs: vec![col_ref(&leak_x_field)],
        schema: Schema::new(vec![leak_x_field.clone()]),
    };
    let leak_rhs = LogicalPlan::distinct(LogicalPlan::Join {
        schema: Schema::new(vec![leak_x_field, leak_y_field.clone()]),
        left: Box::new(leak_proj),
        right: Box::new(leak_b_scan),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
    });
    let leak_join = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        schema: leak_l.schema().merge(&leak_rhs.schema()),
        left: Box::new(filter(leak_l, col_ref(&leak_a_field).neq(lit(1i64)))),
        right: Box::new(leak_rhs),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_ref(&leak_a_field).eq(col_ref(&leak_y_field))),
    });
    let (leak_out, leak_changed) = EquivalencePropagation.optimize(leak_join).unwrap();
    assert!(
        leak_changed
            && matches!(&leak_out, LogicalPlan::Filter { predicate, .. } if predicate.any_expr(&mut |e| e.to_string() == "(y != 1)")),
        "dropped slot A.y <> 1 must not suppress inferring B.y <> 1: {leak_out}"
    );

    // Stronger existing date bound below DATE_ADD('day', 1, d) must suppress weaker
    // inferred bound and reach a fixed point across EquivalencePropagation + FilterMerge.
    let dt_l = LogicalPlan::TableScan(TableScanSpec::new(
        "dt_l",
        Schema::new(vec![Field::new("d", DataType::Date32, true)]),
    ));
    let dt_d = dt_l.schema_ref().field(0).clone();
    let dt_x = Field::new("x", DataType::Date32, true);
    let dt_l_proj = LogicalPlan::Project {
        input: Box::new(filter(
            dt_l,
            col_ref(&dt_d)
                .gte(lit(ScalarValue::Date32(0)))
                .and(col_ref(&dt_d).lt(lit(ScalarValue::Date32(3)))),
        )),
        exprs: vec![Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::DateAdd,
            args: vec![lit("day"), lit(1i64), col_ref(&dt_d)],
            data_type: DataType::Date32,
        }],
        schema: Schema::new(vec![dt_x.clone()]),
    };
    let dt_r = LogicalPlan::TableScan(TableScanSpec::new(
        "dt_r",
        Schema::new(vec![Field::new("b", DataType::Date32, true)]),
    ));
    let dt_b = dt_r.schema_ref().field(0).clone();
    let dt_r_flt = filter(dt_r, col_ref(&dt_b).lte(lit(ScalarValue::Date32(5))));
    let dt_join = LogicalPlan::Join {
        schema: dt_l_proj.schema().merge(&dt_r_flt.schema()),
        left: Box::new(dt_l_proj),
        right: Box::new(dt_r_flt),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_ref(&dt_x).lt(col_ref(&dt_b))),
    };
    crate::assert_converges(&dt_join);

    // Widened >64-element IN list on both sides of a Join reaches a fixed point even when
    // the left list is strictly weaker (0,1,2,4,...,128 vs 0,2,4,...,128) or crosses a
    // widening integer cast (Int32 -> Int64).
    let l_scan = scan("li", &["a"]);
    let r_scan = scan("ri", &["b"]);
    let big_in = |field: &Field| Expr::InList {
        expr: Box::new(col_ref(field)),
        list: (0..=64i64).map(|v| lit(v * 2)).collect(),
        negated: false,
    };
    let weaker_in = |field: &Field| {
        let mut list: Vec<Expr> = (0..=64i64).map(|v| lit(v * 2)).collect();
        list.insert(1, lit(1i64));
        Expr::InList {
            expr: Box::new(col_ref(field)),
            list,
            negated: false,
        }
    };
    let l_in = filter(l_scan.clone(), weaker_in(l_scan.schema_ref().field(0)));
    let r_in = LogicalPlan::distinct(filter(r_scan.clone(), big_in(r_scan.schema_ref().field(0))));
    let join_in = LogicalPlan::Join {
        schema: l_in.schema().merge(&r_in.schema()),
        left: Box::new(l_in),
        right: Box::new(r_in),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(
            col_ref(l_scan.schema_ref().field(0)).eq(col_ref(r_scan.schema_ref().field(0))),
        ),
    };
    crate::assert_converges(&join_in);
    let (_, in_changed) = EquivalencePropagation.optimize(join_in).unwrap();
    assert!(
        !in_changed,
        "weaker >64-element IN list implied by stronger right IN list must not be re-emitted"
    );
    // Same convergence check across a widening Int32 -> Int64 cast.
    let r_i32 = LogicalPlan::TableScan(TableScanSpec::new(
        "ri32",
        Schema::new(vec![Field::new("b32", DataType::Int32, true)]),
    ));
    let b32_field = r_i32.schema_ref().field(0).clone();
    let b64_field = Field::new("b64", DataType::Int64, true);
    let r_cast = LogicalPlan::Project {
        input: Box::new(filter(
            r_i32,
            Expr::InList {
                expr: Box::new(col_ref(&b32_field)),
                list: (0..=64i32).map(|v| lit(v * 2)).collect(),
                negated: false,
            },
        )),
        exprs: vec![Expr::Cast {
            expr: Box::new(col_ref(&b32_field)),
            data_type: DataType::Int64,
        }],
        schema: Schema::new(vec![b64_field.clone()]),
    };
    let l_in2 = filter(l_scan.clone(), weaker_in(l_scan.schema_ref().field(0)));
    let cast_join = LogicalPlan::Join {
        schema: l_in2.schema().merge(&r_cast.schema()),
        left: Box::new(l_in2),
        right: Box::new(r_cast),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_ref(l_scan.schema_ref().field(0)).eq(col_ref(&b64_field))),
    };
    crate::assert_converges(&cast_join);
    let (_, cast_in_changed) = EquivalencePropagation.optimize(cast_join).unwrap();
    assert!(
        !cast_in_changed,
        "weaker >64-element IN list implied across widening Int32->Int64 cast must not be re-emitted"
    );

    // 50-level nested WithCtes prepass runs in O(N) across EquivalencePropagation,
    // PredicatePushdown, and InlineCte via CteBlockAnalysis.
    let mut nested_cte = scan("nc", &["k"]);
    for id in 1..=50u64 {
        let s = nested_cte.schema();
        nested_cte = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id,
                materialized: true,
                plan: nested_cte,
            }],
            body: Box::new(LogicalPlan::CteRef { id, schema: s }),
        };
    }
    let (nc1, _) = EquivalencePropagation.optimize(nested_cte).unwrap();
    let (nc2, _) = goose_optimizer::test_utils::predicate_pushdown::PredicatePushdown
        .optimize(nc1)
        .unwrap();
    let (nc3, _) = goose_optimizer::test_utils::cte::SharedCteFilters
        .optimize(nc2)
        .unwrap();
    let _ = goose_optimizer::test_utils::cte::InlineCte
        .optimize(nc3)
        .unwrap();

    // 250-outer-CTE WithCtes where EACH outer definition wraps a nested WithCtes
    // containing Filter(k < Date32(6), CteRef) beneath negative DateAdd
    // (`DATE_ADD('day', -1, k) AS x`) and outer Filter(x < b AND b <= Date32(5)):
    // negative `-1` overflows `i32::MIN`, so `offset::inverse` MUST get `k >= Date32(0)`
    // from `inner_id` via `ScopeLayer::apply_to` (stopping at `active_layer` without
    // copying the 250 ancestor defs) to suppress `x < Date32(5)`.
    let mut nested_outer_ctes = Vec::with_capacity(250);
    let kb_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "fb",
        Schema::new(vec![
            Field::new("k", DataType::Date32, true),
            Field::new("b", DataType::Date32, true),
        ]),
    ));
    let k_field = kb_scan.schema_ref().field(0).clone();
    let b_field = kb_scan.schema_ref().field(1).clone();
    let base_kb = filter(
        kb_scan,
        col_ref(&k_field)
            .gte(lit(ScalarValue::Date32(0)))
            .and(col_ref(&k_field).lte(lit(ScalarValue::Date32(100)))),
    );
    let kb_schema = base_kb.schema();
    let x_field = Field::new("x", DataType::Date32, true);
    for id in 1..=250u64 {
        let inner_id = 10_000 + id;
        let filtered_ref = filter(
            LogicalPlan::CteRef {
                id: inner_id,
                schema: kb_schema.clone(),
            },
            col_ref(&k_field).lt(lit(ScalarValue::Date32(6))),
        );
        let date_add_expr = Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::DateAdd,
            args: vec![lit("day"), lit(-1i64), col_ref(&k_field)],
            data_type: DataType::Date32,
        };
        let proj_x = LogicalPlan::Project {
            input: Box::new(filtered_ref),
            exprs: vec![date_add_expr, col_ref(&b_field)],
            schema: Schema::new(vec![x_field.clone(), b_field.clone()]),
        };
        let inner_with = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: inner_id,
                materialized: true,
                plan: base_kb.clone(),
            }],
            body: Box::new(proj_x),
        };
        nested_outer_ctes.push(goose_ir::CteDef {
            id,
            materialized: true,
            plan: filter(
                inner_with,
                col_ref(&x_field)
                    .lt(col_ref(&b_field))
                    .and(col_ref(&b_field).lte(lit(ScalarValue::Date32(5)))),
            ),
        });
    }
    let nested_outer_schema = nested_outer_ctes[0].plan.schema();
    let flat_plan = LogicalPlan::WithCtes {
        ctes: nested_outer_ctes,
        body: Box::new(LogicalPlan::CteRef {
            id: 250,
            schema: nested_outer_schema,
        }),
    };
    let (flat_out, flat_changed) = EquivalencePropagation.optimize(flat_plan).unwrap();
    assert!(
        !flat_changed
            && !flat_out.any_expr(&mut |e| e == &col_ref(&x_field).lt(lit(ScalarValue::Date32(5)))),
        "ScopeLayer::apply_to + offset::inverse must resolve inner CTE lower bound for negative DateAdd"
    );
    // Directly assert ScopeLayer::apply_to stops at `active` (O(1) overlay, not 250 copies).
    let outer_map = Rc::new(std::cell::RefCell::new(HashMap::new()));
    for id in 1..=250u64 {
        outer_map.borrow_mut().insert(
            id,
            vec![(id as usize, Some(Rc::new(LogicalProperties::default())))],
        );
    }
    let outer_layer = Rc::new(ScopeLayer {
        parent: None,
        map: outer_map,
        limit: 251,
        def_count: 250,
    });
    let inner_map = Rc::new(std::cell::RefCell::new(HashMap::from([(
        10_001u64,
        vec![(0usize, Some(Rc::new(LogicalProperties::default())))],
    )])));
    let inner_layer = ScopeLayer {
        parent: Some(Rc::clone(&outer_layer)),
        map: inner_map,
        limit: 1,
        def_count: 1,
    };
    let mut overlay_scope = Scope::new();
    let mut overlay_undo = Vec::new();
    inner_layer.apply_to(Some(&outer_layer), &mut overlay_scope, &mut overlay_undo);
    assert_eq!(
        overlay_undo.len(),
        1,
        "ScopeLayer::apply_to must only overlay the inner layer when parent is active"
    );

    // Mixed-width literal `y <= 4i32` on Int64 column must NOT suppress transferable
    // `z <= 5i64` -> `y <= 5i64` -> `x < 5i64`.
    let mix_plan = filter(
        scan("mix_w", &["x", "y", "z"]),
        col("x")
            .lt(col("y"))
            .and(col("y").eq(col("z")))
            .and(col("y").lte(lit(4i32)))
            .and(col("z").lte(lit(5i64))),
    );
    let (mix_out, mix_changed) = EquivalencePropagation.optimize(mix_plan).unwrap();
    assert!(mix_changed);
    assert!(
        mix_out.any_expr(&mut |e| e.to_string() == "(x < 5)"),
        "expected `x < 5i64` despite non-transferable Int32 literal: {mix_out}"
    );
}

#[test]
fn round24_exact_domain_convergence_and_complexity_regressions() {
    use goose_ir::TableScanSpec;
    use goose_ir::col_typed;

    // 1. Widening integer Cast under Project with a cast-level filter (`CAST(b32 AS BIGINT) > 5`)
    //    must keep `opaque = true` so `enforced_in_scope` converges in 1 round.
    let l_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "wl",
        Schema::new(vec![Field::new("a", DataType::Int64, true)]),
    ));
    let r_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "wr",
        Schema::new(vec![Field::new("b32", DataType::Int32, true)]),
    ));
    let cast_b32 = Expr::Cast {
        expr: Box::new(col_typed(None, "b32", DataType::Int32)),
        data_type: DataType::Int64,
    };
    let r_proj = LogicalPlan::Project {
        input: Box::new(filter(r_scan, cast_b32.clone().gt(lit(5i64)))),
        exprs: vec![cast_b32],
        schema: Schema::new(vec![Field::new("v", DataType::Int64, true)]),
    };
    let l_filt = filter(l_scan, col_typed(None, "a", DataType::Int64).gt(lit(5i64)));
    let wj_schema = l_filt.schema().merge(&r_proj.schema());
    let wj = LogicalPlan::Join {
        left: Box::new(l_filt),
        right: Box::new(r_proj),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_typed(None, "a", DataType::Int64).lt(col_typed(
            None,
            "v",
            DataType::Int64,
        ))),
        schema: wj_schema,
    };
    let (_, wj_changed) = EquivalencePropagation.optimize(wj).unwrap();
    assert!(
        !wj_changed,
        "widening cast with already-enforced CAST(b32 AS BIGINT) > 5 must converge immediately"
    );

    // 2. UNION ALL whose branches each enforce stronger sparse IN lists (whose union exceeds the
    //    64-range LogicalProperties cap and widens to a hull) must converge immediately.
    let u_schema = Schema::new(vec![Field::new("u", DataType::Int64, true)]);
    let mk_in = |c: Expr, vals: Vec<i64>| Expr::InList {
        expr: Box::new(c),
        list: vals.into_iter().map(lit).collect(),
        negated: false,
    };
    let b1_vals: Vec<i64> = (0..65).map(|i| i * 2 + 1).collect();
    let b2_vals: Vec<i64> = (65..130).map(|i| i * 2 + 1).collect();
    let all_vals: Vec<i64> = (0..130).map(|i| i * 2 + 1).collect();
    let b1 = filter(
        LogicalPlan::TableScan(TableScanSpec::new("u1", u_schema.clone())),
        mk_in(col_typed(None, "u", DataType::Int64), b1_vals),
    );
    let b2 = filter(
        LogicalPlan::TableScan(TableScanSpec::new("u2", u_schema.clone())),
        mk_in(col_typed(None, "u", DataType::Int64), b2_vals),
    );
    let union_side = LogicalPlan::Union {
        inputs: vec![b1, b2],
        schema: u_schema,
    };
    let left_u = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "ul",
            Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        )),
        mk_in(col_typed(None, "a", DataType::Int64), all_vals),
    );
    let uj_schema = left_u.schema().merge(&union_side.schema());
    let uj = LogicalPlan::Join {
        left: Box::new(left_u),
        right: Box::new(union_side),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_typed(None, "a", DataType::Int64).eq(col_typed(
            None,
            "u",
            DataType::Int64,
        ))),
        schema: uj_schema,
    };
    let (_, uj_changed) = EquivalencePropagation.optimize(uj).unwrap();
    assert!(
        !uj_changed,
        "UNION ALL branches with stronger sparse IN subsets must converge immediately"
    );

    // 3. Discrete gap [1, 2] covered by excluded_points {1, 2, 4, ..., 128} must converge.
    let left_gap = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "gl",
            Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        )),
        Expr::InList {
            expr: Box::new(col_typed(None, "a", DataType::Int64)),
            list: vec![lit(1i64), lit(2i64)],
            negated: true,
        },
    );
    let even_list: Vec<Expr> = (1..=64i64).map(|i| lit(i * 2)).collect();
    let right_gap = LogicalPlan::distinct(filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "gr",
            Schema::new(vec![Field::new("b", DataType::Int64, true)]),
        )),
        col_typed(None, "b", DataType::Int64)
            .neq(lit(1i64))
            .and(Expr::InList {
                expr: Box::new(col_typed(None, "b", DataType::Int64)),
                list: even_list,
                negated: true,
            }),
    ));
    let gj_schema = left_gap.schema().merge(&right_gap.schema());
    let gj = LogicalPlan::Join {
        left: Box::new(left_gap),
        right: Box::new(right_gap),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_typed(None, "a", DataType::Int64).eq(col_typed(
            None,
            "b",
            DataType::Int64,
        ))),
        schema: gj_schema,
    };
    let (_, gj_changed) = EquivalencePropagation.optimize(gj).unwrap();
    assert!(
        !gj_changed,
        "a NOT IN (1, 2) must be implied by b <> 1 AND b NOT IN (2, 4, ..., 128)"
    );

    // 4. 1,000 projected aliases of x over large NOT IN share Rc<ExactSlotDomain> in O(1).
    let big_not_in = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "dup",
            Schema::new(vec![Field::new("x", DataType::Int64, true)]),
        )),
        Expr::InList {
            expr: Box::new(col_typed(None, "x", DataType::Int64)),
            list: (1..=2000i64).map(|i| lit(i * 2)).collect(),
            negated: true,
        },
    );
    let dup_exprs: Vec<Expr> = (0..1000)
        .map(|_| col_typed(None, "x", DataType::Int64))
        .collect();
    let dup_fields: Vec<Field> = (0..1000)
        .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
        .collect();
    let dup_proj = LogicalPlan::Project {
        input: Box::new(big_not_in),
        exprs: dup_exprs,
        schema: Schema::new(dup_fields),
    };
    let (_, dup_changed) = EquivalencePropagation.optimize(dup_proj).unwrap();
    assert!(!dup_changed);

    // 5. 200-deep right-deep deferred joins merge pending/bases in O(N log N).
    let mk_leaf = |i: usize| {
        let name = format!("k{i}");
        filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                format!("rd{i}"),
                Schema::new(vec![Field::new(&name, DataType::Int64, true)]),
            )),
            col_typed(None, &name, DataType::Int64).neq(lit(1i64)),
        )
    };
    let mut rd = mk_leaf(0);
    for i in 1..200 {
        let l = mk_leaf(i);
        let s = l.schema().merge(&rd.schema());
        rd = LogicalPlan::Join {
            left: Box::new(l),
            right: Box::new(rd),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema: s,
        };
    }
    let (_, rd_changed) = EquivalencePropagation.optimize(rd).unwrap();
    assert!(!rd_changed);

    // 6. Redundant `ExactSlotDomain::record_domain` with large UTF-8 IN + 1,000 alternating
    //    Distinct / Filter(NOT BETWEEN 'y' AND 'z') short-circuits via `is_subset_of`.
    let str_list: Vec<Expr> = (0..65)
        .map(|i| lit(format!("a{i:03}_{}", "p".repeat(1024))))
        .collect();
    let mut s_plan = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "str_t",
            Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
        )),
        Expr::InList {
            expr: Box::new(col_typed(None, "s", DataType::Utf8)),
            list: str_list,
            negated: false,
        },
    );
    for _ in 0..500 {
        s_plan = LogicalPlan::distinct(filter(
            s_plan,
            Expr::Between {
                expr: Box::new(col_typed(None, "s", DataType::Utf8)),
                low: Box::new(lit("y")),
                high: Box::new(lit("z")),
                negated: true,
            },
        ));
    }
    let (_, s_changed) = EquivalencePropagation.optimize(s_plan).unwrap();
    assert!(!s_changed);

    // 7. Single-interval inference `x >= 3` on `Distinct(Filter(x IN (1,3,...,129) AND x > 1))`
    //    must consult `ExactDomainMap` so widened `[2, 129]` does not re-emit `x >= 3`.
    let odd65: Vec<i64> = (0..65).map(|i| i * 2 + 1).collect();
    let right_odd = LogicalPlan::distinct(filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "odd_r",
            Schema::new(vec![Field::new("x", DataType::Int64, true)]),
        )),
        mk_in(col_typed(None, "x", DataType::Int64), odd65.clone())
            .and(col_typed(None, "x", DataType::Int64).gt(lit(1i64))),
    ));
    let left_y = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "odd_l",
            Schema::new(vec![Field::new("y", DataType::Int64, true)]),
        )),
        col_typed(None, "y", DataType::Int64)
            .gte(lit(3i64))
            .and(col_typed(None, "y", DataType::Int64).lte(lit(129i64))),
    );
    let odd_schema = left_y.schema().merge(&right_odd.schema());
    let odd_join = LogicalPlan::Join {
        left: Box::new(left_y),
        right: Box::new(right_odd),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_typed(None, "y", DataType::Int64).lte(col_typed(
            None,
            "x",
            DataType::Int64,
        ))),
        schema: odd_schema,
    };
    let (_, odd_changed) = EquivalencePropagation.optimize(odd_join).unwrap();
    assert!(
        !odd_changed,
        "single-interval x >= 3 must be recognized via ExactDomainMap"
    );

    // 8. Chained projection over widened cast (`Project(b64 AS v, Project(CAST(b32 AS BIGINT) AS
    //    b64))`) must preserve exact multi-range facts independently of `opaque`.
    let odd_i32: Vec<Expr> = (0..65i32).map(|i| lit(i * 2 + 1)).collect();
    let r_cast_src = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "rc_src",
            Schema::new(vec![Field::new("b32", DataType::Int32, true)]),
        )),
        Expr::InList {
            expr: Box::new(col_typed(None, "b32", DataType::Int32)),
            list: odd_i32,
            negated: false,
        },
    );
    let r_cast = LogicalPlan::Project {
        input: Box::new(r_cast_src),
        exprs: vec![Expr::Cast {
            expr: Box::new(col_typed(None, "b32", DataType::Int32)),
            data_type: DataType::Int64,
        }],
        schema: Schema::new(vec![Field::new("b64", DataType::Int64, true)]),
    };
    let r_reproj = LogicalPlan::Project {
        input: Box::new(r_cast),
        exprs: vec![col_typed(None, "b64", DataType::Int64)],
        schema: Schema::new(vec![Field::new("v", DataType::Int64, true)]),
    };
    let l_odd64 = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "lc_src",
            Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        )),
        mk_in(col_typed(None, "a", DataType::Int64), odd65),
    );
    let reproj_schema = l_odd64.schema().merge(&r_reproj.schema());
    let reproj_join = LogicalPlan::Join {
        left: Box::new(l_odd64),
        right: Box::new(r_reproj),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_typed(None, "a", DataType::Int64).eq(col_typed(
            None,
            "v",
            DataType::Int64,
        ))),
        schema: reproj_schema,
    };
    let (_, reproj_changed) = EquivalencePropagation.optimize(reproj_join).unwrap();
    assert!(
        !reproj_changed,
        "Project(b64 AS v) over widened cast must forward exact domain"
    );

    // 9. Second projection widening 1,000 Int32 aliases to Int64 deduplicates by Rc pointer.
    let i32_not_in = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "wdup",
            Schema::new(vec![Field::new("x32", DataType::Int32, true)]),
        )),
        Expr::InList {
            expr: Box::new(col_typed(None, "x32", DataType::Int32)),
            list: (1..=2000i32).map(|i| lit(i * 2)).collect(),
            negated: true,
        },
    );
    let alias_proj = LogicalPlan::Project {
        input: Box::new(i32_not_in),
        exprs: (0..1000)
            .map(|_| col_typed(None, "x32", DataType::Int32))
            .collect(),
        schema: Schema::new(
            (0..1000)
                .map(|i| Field::new(format!("a{i}"), DataType::Int32, true))
                .collect(),
        ),
    };
    let widen_proj = LogicalPlan::Project {
        input: Box::new(alias_proj),
        exprs: (0..1000)
            .map(|i| Expr::Cast {
                expr: Box::new(col_typed(None, format!("a{i}"), DataType::Int32)),
                data_type: DataType::Int64,
            })
            .collect(),
        schema: Schema::new(
            (0..1000)
                .map(|i| Field::new(format!("w{i}"), DataType::Int64, true))
                .collect(),
        ),
    };
    let widen_filter = filter(
        widen_proj,
        col_typed(None, "w0", DataType::Int64).gt(lit(0i64)),
    );
    TEST_WIDEN_CALLS.with(|c| c.set(0));
    let (_, widen_dup_changed) = EquivalencePropagation.optimize(widen_filter).unwrap();
    assert!(!widen_dup_changed);
    assert_eq!(
        TEST_WIDEN_CALLS.with(std::cell::Cell::get),
        1,
        "widening 1,000 shared Int32 aliases must invoke widen_integer exactly once"
    );

    // 10. Bounded filter enforcement work: 500 `b NOT BETWEEN 4*i AND 4*i+1` conjuncts must stay
    //     bounded in `enforced_in_scope`.
    let many_not_between = combine_conjunction(
        (0..500i64)
            .map(|i| Expr::Between {
                expr: Box::new(col_typed(None, "b", DataType::Int64)),
                low: Box::new(lit(i * 4)),
                high: Box::new(lit(i * 4 + 1)),
                negated: true,
            })
            .collect(),
    )
    .unwrap();
    let nb_right = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "nbr",
            Schema::new(vec![Field::new("b", DataType::Int64, true)]),
        )),
        many_not_between,
    );
    let nb_left = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "nbl",
            Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        )),
        col_typed(None, "a", DataType::Int64).lt(lit(0i64)),
    );
    let nb_schema = nb_left.schema().merge(&nb_right.schema());
    let nb_join = LogicalPlan::Join {
        left: Box::new(nb_left),
        right: Box::new(nb_right),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(col_typed(None, "a", DataType::Int64).eq(col_typed(
            None,
            "b",
            DataType::Int64,
        ))),
        schema: nb_schema,
    };
    TEST_FILTER_ACC_WORK.with(|w| w.set(0));
    let _ = EquivalencePropagation.optimize(nb_join).unwrap();
    assert!(
        TEST_FILTER_ACC_WORK.with(std::cell::Cell::get) <= 8192,
        "filter accumulator work must stay bounded"
    );

    // 11. UNION ALL with two branches each enforcing `x IN (1,3,...,4095) AND x > 1` joined on `y
    //     <= x` with `y >= 3` must converge without oscillating (even when work budget hits).
    let odd_4095: Vec<i64> = (0..2048).map(|i| i * 2 + 1).collect();
    let ux_schema = Schema::new(vec![Field::new("x", DataType::Int64, true)]);
    let mk_ux_branch = |name: &str| {
        filter(
            LogicalPlan::TableScan(TableScanSpec::new(name, ux_schema.clone())),
            mk_in(col_typed(None, "x", DataType::Int64), odd_4095.clone())
                .and(col_typed(None, "x", DataType::Int64).gt(lit(1i64))),
        )
    };
    let ux_union = LogicalPlan::Union {
        inputs: vec![mk_ux_branch("ux1"), mk_ux_branch("ux2")],
        schema: ux_schema,
    };
    let uy_left = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "uy",
            Schema::new(vec![Field::new("y", DataType::Int64, true)]),
        )),
        col_typed(None, "y", DataType::Int64)
            .gte(lit(3i64))
            .and(col_typed(None, "y", DataType::Int64).lte(lit(4095i64))),
    );
    let uy_schema = uy_left.schema().merge(&ux_union.schema());
    let uy_join = LogicalPlan::Join {
        left: Box::new(uy_left),
        right: Box::new(ux_union),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_typed(None, "y", DataType::Int64).lte(col_typed(
            None,
            "x",
            DataType::Int64,
        ))),
        schema: uy_schema,
    };
    let (_, uy_changed) = EquivalencePropagation.optimize(uy_join).unwrap();
    assert!(
        !uy_changed,
        "UNION ALL branches with x IN (1,3,...,4095) AND x > 1 must converge immediately"
    );

    // 12. Per-alias `c_i <> val_i` filters above 1,000 aliases share the immutable parent
    //     excluded_layers[0] by Rc pointer identity without cloning 2,000 strings 1,000 times.
    let mut parent_dom = ExactSlotDomain::default();
    let big_str_schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let big_str_pred = Expr::InList {
        expr: Box::new(col_typed(None, "s", DataType::Utf8)),
        list: (0..2000)
            .map(|i| lit(format!("p{i:04}_{}", "z".repeat(128))))
            .collect(),
        negated: true,
    };
    let (_, d_big) = ProvenDomain::from_predicate(&big_str_pred, &big_str_schema).unwrap();
    parent_dom.record_domain(d_big);
    let shared_parent = Rc::new(parent_dom);
    let mut alias_map = ExactDomainMap {
        shift: 0,
        total_cost: 0,
        slots: (0..1000isize)
            .map(|i| (i, Rc::clone(&shared_parent)))
            .collect(),
    };
    let one_col = Schema::new(vec![Field::new("c", DataType::Utf8, true)]);
    for i in 0..1000usize {
        let p = col_typed(None, "c", DataType::Utf8).neq(lit(format!("extra_{i}")));
        let (_, d) = ProvenDomain::from_predicate(&p, &one_col).unwrap();
        alias_map.record(i, d);
    }
    assert!(
        Rc::ptr_eq(
            &alias_map.slot_entry(0).unwrap().excluded_layers[0],
            &alias_map.slot_entry(999).unwrap().excluded_layers[0],
        ),
        "per-alias updates must preserve shared immutable excluded_layers[0] by Rc identity"
    );
    assert_eq!(alias_map.slot_entry(0).unwrap().excluded_layers.len(), 2);

    // 13. Repeated implication checks across 100 aliases sharing a large exclusion set memoize
    //     `ExactSlotDomain::implies` so the discrete scan runs only once.
    let n_alt = 1000i64;
    let alt_evens: Vec<Expr> = (1..=n_alt).map(|i| lit(i * 2)).collect();
    let alt_odds: Vec<Expr> = (0..n_alt).map(|i| lit(i * 2 + 1)).collect();
    let alt_src = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "alt_r",
            Schema::new(vec![Field::new("x", DataType::Int64, true)]),
        )),
        Expr::InList {
            expr: Box::new(col_typed(None, "x", DataType::Int64)),
            list: alt_evens,
            negated: true,
        }
        .and(Expr::InList {
            expr: Box::new(col_typed(None, "x", DataType::Int64)),
            list: alt_odds,
            negated: true,
        })
        .and(col_typed(None, "x", DataType::Int64).gte(lit(1i64))),
    );
    let alt_aliases = LogicalPlan::Project {
        input: Box::new(alt_src),
        exprs: (0..100)
            .map(|_| col_typed(None, "x", DataType::Int64))
            .collect(),
        schema: Schema::new(
            (0..100)
                .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
                .collect(),
        ),
    };
    let alt_left = filter(
        LogicalPlan::TableScan(TableScanSpec::new(
            "alt_l",
            Schema::new(vec![Field::new("y", DataType::Int64, true)]),
        )),
        col_typed(None, "y", DataType::Int64).gte(lit(n_alt * 2 + 1)),
    );
    let alt_eqs = combine_conjunction(
        (0..100)
            .map(|i| {
                col_typed(None, "y", DataType::Int64).lte(col_typed(
                    None,
                    format!("c{i}"),
                    DataType::Int64,
                ))
            })
            .collect(),
    )
    .unwrap();
    let alt_join_schema = alt_left.schema().merge(&alt_aliases.schema());
    let alt_join = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        left: Box::new(alt_left),
        right: Box::new(alt_aliases),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(alt_eqs),
        schema: alt_join_schema,
    });
    TEST_IMPLIES_CALLS.with(|c| c.set(0));
    let (_, alt_changed) = EquivalencePropagation.optimize(alt_join).unwrap();
    assert!(!alt_changed);
    assert_eq!(
        TEST_IMPLIES_CALLS.with(std::cell::Cell::get),
        1,
        "implies must run once across 100 shared aliases via implies_memo"
    );
}
