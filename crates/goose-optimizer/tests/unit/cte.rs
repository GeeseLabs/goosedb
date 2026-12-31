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

use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::PredicatePushdown;
use goose_optimizer::test_utils::MockStats;
use goose_optimizer::test_utils::bindings::TEST_SLOT_FIELDS;
use goose_optimizer::test_utils::cte::*;
use goose_optimizer::test_utils::filter;
use goose_optimizer::test_utils::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
use goose_optimizer::test_utils::scan;

#[test]
fn site_domains_bound_interval_work_and_keep_late_equalities() {
    const N: usize = 4096;
    let base = scan("t", &["k"]);
    let schema = base.schema();
    let site = |p| {
        filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
            },
            p,
        )
    };
    let exclusions = (1..=N as i64)
        .map(|i| col("k").neq(lit(2 * i)))
        .reduce(Expr::and)
        .unwrap();
    let five = col("k").eq(lit(5i64));
    for (predicate, expected) in [
        (exclusions.clone(), goose_ir::is_not_null(col("k"))),
        (exclusions.and(five.clone()), five.clone()),
    ] {
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: base.clone(),
            }],
            body: Box::new(LogicalPlan::Union {
                inputs: vec![site(predicate), site(five.clone())],
                schema: schema.clone(),
            }),
        };
        TEST_CTE_SITE_INTERVALS.with(|c| c.set(0));
        let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
        assert!(changed);
        let work = TEST_CTE_SITE_INTERVALS.with(std::cell::Cell::get);
        assert!((N..=10 * N).contains(&work), "{work} input intervals");
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!()
        };
        let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
            panic!()
        };
        assert_eq!(predicate.to_string(), expected.to_string());
    }
}

#[test]
fn fallible_producers_require_direct_key_and_slot_agreement() {
    // The sum can overflow, so the producer is fallible.
    let producer = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
        input: Box::new(scan("t", &["k", "s"])),
        group_exprs: vec![col("k")],
        grouping_sets: vec![],
        aggr_exprs: vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Sum,
            args: vec![col("s")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("n", DataType::Int64, true),
        ]),
    });
    let original = producer.schema();
    let mut renamed = original.clone();
    renamed.fields[0].name = "q".into();
    renamed.fields[0].id = goose_ir::next_column_id();
    let mut swapped = original.clone();
    swapped.fields.swap(0, 1);
    for (schema, key, eligible) in [
        (renamed, col("q"), false),
        (swapped, col("k"), false),
        (
            original.clone(),
            goose_ir::col_with_id(goose_ir::ColumnId(17), None, "k", DataType::Int64),
            false,
        ),
        (original, col("k"), true),
    ] {
        let consumer = filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
            },
            key.eq(lit(1i64)),
        );
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: false,
                plan: producer.clone(),
            }],
            body: Box::new(LogicalPlan::Union {
                inputs: vec![consumer.clone(), consumer],
                schema,
            }),
        };
        TEST_CTE_REBOUND_COLUMNS.with(|c| c.set(0));
        let (out, changed) = PredicatePushdown.optimize(plan.clone()).unwrap();
        assert_eq!(changed, eligible);
        if eligible {
            assert_eq!(TEST_CTE_REBOUND_COLUMNS.with(std::cell::Cell::get), 2);
        } else {
            assert!(TEST_CTE_REBOUND_COLUMNS.with(std::cell::Cell::get) <= 1);
            assert_eq!(out, plan);
        }
    }
}

#[test]
fn non_volatile_fallible_producers_accept_consumer_filters_while_volatile_stays_guarded() {
    let shared = |producer: LogicalPlan| {
        let schema = producer.schema();
        let site = |k: i64| {
            filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: schema.clone(),
                },
                goose_ir::col_ref(schema.field(0)).eq(lit(k)),
            )
        };
        LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: false,
                plan: producer,
            }],
            body: Box::new(LogicalPlan::Union {
                inputs: vec![site(1), site(2)],
                schema: schema.clone(),
            }),
        }
    };
    let produce = |value: Expr| {
        shared(goose_optimizer::test_utils::project_named(
            scan("t", &["k", "s"]),
            vec![(col("k"), "k"), (value, "n")],
        ))
    };
    // Under one-way algebraic refinement, non-volatile sibling expressions inside a CTE
    // producer (including fallible casts and division) no longer block pushing infallible
    // consumer bounds into the producer.
    for non_volatile in [
        goose_ir::cast(col("s"), DataType::Int8),
        goose_ir::binary(lit(1i64), goose_ir::BinaryOp::IntDiv, col("s")),
        goose_ir::binary(
            lit(1i64),
            goose_ir::BinaryOp::Add,
            goose_ir::cast(col("s"), DataType::Int8),
        ),
        goose_ir::try_cast(col("s"), DataType::Int8),
        goose_ir::binary(col("s"), goose_ir::BinaryOp::Mul, lit(2i64)),
    ] {
        let (out, changed) = PredicatePushdown.optimize(produce(non_volatile)).unwrap();
        assert!(changed);
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!("{out}")
        };
        assert!(
            ctes[0].plan.display_tree().contains("filters=["),
            "expected consumer bounds pushed to scan below non-volatile CTE projection:\n{}",
            ctes[0].plan.display_tree()
        );
    }
    // Volatile sibling expressions inside the producer stay a pushdown barrier so the scan
    // never receives consumer bounds across RANDOM().
    let volatile_plan = produce(scalar_fn(ScalarFunc::Random, vec![]));
    let (vol_out, _) = PredicatePushdown.optimize(volatile_plan).unwrap();
    let LogicalPlan::WithCtes { ctes, .. } = &vol_out else {
        panic!("{vol_out}")
    };
    assert!(
        !ctes[0].plan.display_tree().contains("filters=["),
        "volatile producer projection must block pushing consumer bounds to scan:\n{}",
        ctes[0].plan.display_tree()
    );
}

#[test]
fn infallible_consumer_conjuncts_restrict_a_producer_while_fallible_and_volatile_stay_out() {
    let producer = scan("t", &["k"]);
    let schema = producer.schema();
    let k = || goose_ir::col_ref(schema.field(0));
    let plan = |predicate: Expr| LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: producer.clone(),
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
            },
            predicate,
        )),
    };
    let fallible = goose_ir::binary(lit(10i64), goose_ir::BinaryOp::IntDiv, k()).gt(lit(0i64));
    // Infallible non-volatile `k > 0` restricts the producer regardless of order relative to
    // fallible `10 DIV k > 0`, while the fallible conjunct itself never moves into the producer.
    for predicate in [
        fallible.clone().and(k().gt(lit(0i64))),
        k().gt(lit(0i64)).and(fallible.clone()),
    ] {
        let (out, changed) = PredicatePushdown.optimize(plan(predicate)).unwrap();
        assert!(changed);
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!()
        };
        let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
            panic!()
        };
        assert_eq!(predicate, &k().gt(lit(0i64)));
    }
    // A fallible conjunct alone must never restrict the producer.
    let only_fallible = plan(fallible);
    assert_eq!(
        PredicatePushdown.optimize(only_fallible.clone()).unwrap(),
        (only_fallible, false)
    );
    // A leading volatile conjunct blocks trailing predicates from restricting the producer.
    let volatile_prefix = plan(
        scalar_fn(ScalarFunc::Random, vec![])
            .gt(lit(0.5_f64))
            .and(k().gt(lit(0i64))),
    );
    assert_eq!(
        PredicatePushdown.optimize(volatile_prefix.clone()).unwrap(),
        (volatile_prefix, false)
    );
}

#[test]
fn swapped_consumer_keys_block_restriction_at_the_first_disagreement() {
    let producer = scan("t", &["k", "n"]);
    let schema = producer.schema().project(&[1, 0]).unwrap();
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: producer,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef { id: 1, schema },
            col("n").eq(lit(1i64)).and(col("k").eq(lit(2i64))),
        )),
    };
    TEST_CTE_REBOUND_COLUMNS.set(0);
    assert_eq!(
        PredicatePushdown.optimize(plan.clone()).unwrap(),
        (plan, false)
    );
    assert_eq!(TEST_CTE_REBOUND_COLUMNS.get(), 1);
}

#[test]
fn consumer_restrictions_follow_replay_positions() {
    let field = |q: &str| {
        Field::new("x", DataType::Int64, false)
            .with_qualifier(q)
            .with_id(goose_ir::next_column_id())
    };
    let source = Schema::new(vec![field("l"), field("r")]);
    let renamed = Schema::new(vec![field("r"), field("l")]);
    let site = |schema: Schema| {
        let r_col = goose_ir::col_ref(
            schema
                .fields
                .iter()
                .find(|f| f.qualifier.as_deref() == Some("r"))
                .unwrap(),
        );
        filter(LogicalPlan::CteRef { id: 1, schema }, r_col.eq(lit(1i64)))
    };
    let plan = |body| LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::Values {
                schema: source.clone(),
                rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(99)]],
            },
        }],
        body: Box::new(body),
    };
    // The first producer column already satisfies the renamed consumer.
    let single = plan(site(renamed.clone()));
    assert_eq!(
        PredicatePushdown.optimize(single.clone()).unwrap(),
        (single, false)
    );
    // Equal spellings at two sites constrain different producer columns.
    let body = LogicalPlan::Union {
        inputs: vec![site(renamed.clone()), site(source.clone())],
        schema: source.clone(),
    };
    TEST_CTE_REBOUND_COLUMNS.with(|c| c.set(0));
    let (out, changed) = PredicatePushdown.optimize(plan(body)).unwrap();
    assert!(changed);
    assert_eq!(TEST_CTE_REBOUND_COLUMNS.with(std::cell::Cell::get), 2);
    let LogicalPlan::WithCtes { ctes, .. } = &out else {
        panic!()
    };
    let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
        panic!()
    };
    assert_eq!(
        predicate,
        &goose_ir::col_ref(source.field(0))
            .eq(lit(1i64))
            .or(goose_ir::col_ref(source.field(1)).eq(lit(1i64)))
    );

    let mut incompatible = renamed.clone();
    incompatible.fields[0].data_type = DataType::Int32;
    for invalid in [incompatible, Schema::new(vec![field("r")])] {
        let body = LogicalPlan::Union {
            inputs: vec![site(renamed.clone()), site(invalid)],
            schema: source.clone(),
        };
        let original = plan(body);
        assert_eq!(
            PredicatePushdown.optimize(original.clone()).unwrap(),
            (original, false)
        );
    }
}

#[test]
fn recollects_each_node_of_a_deep_restricted_producer_once() {
    const DEPTH: usize = 4096;
    let base = scan("t", &["k"]);
    let schema = base.schema();
    let leaf = LogicalPlan::CteRef {
        id: 0,
        schema: schema.clone(),
    };
    let mut producer = leaf.clone();
    for _ in 0..DEPTH {
        producer = LogicalPlan::Union {
            inputs: vec![producer, leaf.clone()],
            schema: schema.clone(),
        };
    }
    let plan = LogicalPlan::WithCtes {
        ctes: vec![
            CteDef {
                id: 0,
                materialized: true,
                plan: base,
            },
            CteDef {
                id: 1,
                materialized: true,
                plan: producer,
            },
        ],
        body: Box::new(filter(
            LogicalPlan::CteRef { id: 1, schema },
            col("k").eq(lit(5i64)),
        )),
    };
    TEST_CTE_COLLECT_NODES.with(|c| c.set(0));
    let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
    assert!(changed);
    let LogicalPlan::WithCtes { ctes, .. } = &out else {
        panic!()
    };
    // Each union has one new leaf. Each leaf receives a filter. The body adds one more
    // filtered reference, and the scan below the first definition is never visited.
    assert_eq!(
        TEST_CTE_COLLECT_NODES.with(std::cell::Cell::get),
        DEPTH + 2 * (DEPTH + 1) + 2
    );
    let mut current = &ctes[1].plan;
    while let LogicalPlan::Union { inputs, .. } = current {
        current = &inputs[0];
    }
    assert!(
        matches!(current, LogicalPlan::Filter { predicate, .. } if predicate.to_string() == "(k = 5)")
    );
}

#[test]
fn hundreds_of_consumers_keep_common_bounds_with_bounded_deduplication() {
    let base = scan("t", &["x"]);
    let schema = base.schema();
    let inputs = (0..512i64)
        .map(|i| {
            filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: schema.clone(),
                },
                col("x").eq(lit(i)),
            )
        })
        .collect();
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: base,
        }],
        body: Box::new(LogicalPlan::Union { inputs, schema }),
    };
    TEST_CTE_DEDUP_COMPARISONS.with(|c| c.set(0));
    let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
    let comparisons = TEST_CTE_DEDUP_COMPARISONS.with(std::cell::Cell::get);
    assert!(
        changed && (1..=512 * 9).contains(&comparisons),
        "{comparisons} comparisons"
    );
    let LogicalPlan::WithCtes { ctes, .. } = &out else {
        panic!()
    };
    let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
        panic!()
    };
    assert_eq!(predicate.to_string(), "((x >= 0) AND (x <= 511))");
}

#[test]
fn ambiguous_consumer_columns_do_not_restrict_a_producer() {
    let field = goose_ir::Field::new("x", DataType::Int64, false).with_qualifier("q");
    let schema = goose_ir::Schema::new(vec![field.clone(), field]);
    let producer = LogicalPlan::TableScan(goose_ir::TableScanSpec::new("t", schema.clone()));
    let inputs = [1i64, 3]
        .into_iter()
        .map(|n| {
            filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: schema.clone(),
                },
                goose_ir::qualified_col("q", "x").eq(lit(n)),
            )
        })
        .collect();
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: producer,
        }],
        body: Box::new(LogicalPlan::Union { inputs, schema }),
    };
    assert_eq!(
        PredicatePushdown.optimize(plan.clone()).unwrap(),
        (plan, false)
    );
}

#[test]
fn materialized_diamonds_push_ranges_to_the_scan_in_one_pass() {
    let base = scan("t", &["id"]);
    let schema = base.schema();
    let reference = |id| LogicalPlan::CteRef {
        id,
        schema: schema.clone(),
    };
    let union = |inputs| LogicalPlan::Union {
        inputs,
        schema: schema.clone(),
    };
    let mut ctes = vec![CteDef {
        id: 0,
        plan: base,
        materialized: true,
    }];
    for id in 1..=4 {
        let prev = reference(id - 1);
        ctes.push(CteDef {
            id,
            materialized: true,
            plan: union(vec![prev.clone(), prev]),
        });
    }
    let site = |lo: i64, hi: i64| {
        filter(
            reference(4),
            Expr::Between {
                expr: Box::new(col("id")),
                low: Box::new(lit(lo)),
                high: Box::new(lit(hi)),
                negated: false,
            },
        )
    };
    for body in [site(1, 10), union(vec![site(1, 10), site(5, 20)])] {
        let shared = matches!(body, LogicalPlan::Union { .. });
        let plan = LogicalPlan::WithCtes {
            ctes: ctes.clone(),
            body: Box::new(body),
        };
        crate::assert_converges(&plan);
        let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
        assert!(changed);
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!()
        };
        let LogicalPlan::Filter { input, .. } = &ctes[0].plan else {
            panic!()
        };
        let LogicalPlan::TableScan(s) = &**input else {
            panic!()
        };
        assert!(s.filters.iter().any(|e| matches!(e, Expr::Between { .. })));
        if shared {
            assert!(s.filters.iter().any(|e| e.to_string() == "(id >= 1)"));
            assert!(s.filters.iter().any(|e| e.to_string() == "(id <= 20)"));
        }
        assert_eq!(
            PredicatePushdown.optimize(out.clone()).unwrap(),
            (out, false)
        );
    }
}

#[test]
fn asymmetric_diamonds_bound_consumer_predicates() {
    let base =
        goose_optimizer::test_utils::project_named(scan("t", &["k"]), vec![(lit(" keep "), "s")]);
    let schema = base.schema();
    let reference = |id| LogicalPlan::CteRef {
        id,
        schema: schema.clone(),
    };
    let mut ctes = vec![CteDef {
        id: 0,
        materialized: true,
        plan: base,
    }];
    for id in 1..=20 {
        let inputs = [ScalarFunc::Ltrim, ScalarFunc::Rtrim]
            .into_iter()
            .map(|func| {
                goose_optimizer::test_utils::project_named(
                    reference(id - 1),
                    vec![(
                        scalar_fn(func, vec![goose_ir::col_ref(schema.field(0))]),
                        "s",
                    )],
                )
            })
            .collect();
        ctes.push(CteDef {
            id,
            materialized: true,
            plan: LogicalPlan::Union {
                inputs,
                schema: schema.clone(),
            },
        });
    }
    let plan = LogicalPlan::WithCtes {
        ctes,
        body: Box::new(filter(reference(20), col("s").eq(lit("keep")))),
    };
    let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
    assert!(changed);
    fn check(plan: &LogicalPlan) {
        if let LogicalPlan::Filter { predicate, .. } = plan {
            assert!(expr_node_count(predicate) <= MAX_CTE_PREDICATE_NODES);
        }
        for child in plan.children() {
            check(child);
        }
    }
    check(&out);
}

#[test]
fn total_scan_expressions_allow_repeated_inlining() {
    let text =
        goose_optimizer::test_utils::project_named(scan("t", &["id"]), vec![(lit(" abc "), "s")]);
    let trimmed = scalar_fn(ScalarFunc::Trim, vec![col("s")]);
    let expr = scalar_fn(ScalarFunc::Coalesce, vec![trimmed, lit("")]);
    let plan = goose_optimizer::test_utils::project_named(text, vec![(expr, "v")]);
    let schema = plan.schema();
    let r = LogicalPlan::CteRef {
        id: 1,
        schema: schema.clone(),
    };
    let p = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: false,
            plan,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![r.clone(), r],
            schema,
        }),
    };
    assert!(!contains_cte(&InlineCte.optimize(p).unwrap().0));
}

#[test]
fn repeated_computed_filter_scan_cte_stays_shared_while_single_use_inlines() {
    let base = scan("codes", &["code", "n"]);
    let computed_filter = filter(
        base,
        scalar_fn(
            ScalarFunc::Substring,
            vec![col("code"), lit(1i64), lit(1i64)],
        )
        .eq(lit("a")),
    );
    let schema = computed_filter.schema();
    let r = LogicalPlan::CteRef {
        id: 1,
        schema: schema.clone(),
    };
    let shared = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: false,
            plan: computed_filter.clone(),
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![r.clone(), filter(r.clone(), col("n").gt(lit(1i64)))],
            schema: schema.clone(),
        }),
    };
    let (kept, changed) = InlineCte.optimize(shared.clone()).unwrap();
    assert!(!changed);
    assert!(contains_cte(&kept));

    let single = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: false,
            plan: computed_filter,
        }],
        body: Box::new(r),
    };
    let (inlined, changed) = InlineCte.optimize(single).unwrap();
    assert!(changed);
    assert!(!contains_cte(&inlined));
}

#[test]
fn repeated_filtered_scan_inlines_only_when_consumers_narrow_it() {
    let base = scan("facts", &["k", "n", "payload"]);
    let definition = filter(base.clone(), col("n").gt(lit(1i64)));
    let schema = definition.schema();
    let inlines = |definition: &LogicalPlan, consumers: &[Option<Expr>], rows: Option<u64>| {
        let stats = rows.map(|n| MockStats::rows([("facts", n)]));
        let inputs = consumers
            .iter()
            .map(|predicate| {
                let reference = LogicalPlan::CteRef {
                    id: 1,
                    schema: schema.clone(),
                };
                match predicate {
                    Some(predicate) => filter(reference, predicate.clone()),
                    None => reference,
                }
            })
            .collect();
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: false,
                plan: definition.clone(),
            }],
            body: Box::new(LogicalPlan::Union {
                inputs,
                schema: schema.clone(),
            }),
        };
        let stats = stats.as_ref().map(|s| s as &dyn StatisticsProvider);
        !contains_cte(&InlineCte.optimize_with_stats(plan, stats).unwrap().0)
    };
    const LARGE: Option<u64> = Some(10_000_000);
    let point = |k: i64| Some(col("k").eq(lit(k)));

    assert!(!inlines(&definition, &[None, None], LARGE));
    assert!(inlines(&definition, &[point(1), point(2)], LARGE));
    // One selective consumer does not pay for repeating the others' whole reads.
    assert!(!inlines(&definition, &[point(1), None, None], LARGE));
    // Single uses, small or unmeasured tables and plain projections always inline.
    assert!(inlines(&definition, &[None], LARGE));
    assert!(inlines(&definition, &[None, None], Some(10_000)));
    assert!(inlines(&definition, &[None, None], None));
    assert!(inlines(&base, &[None, None], LARGE));
    // Joins and aggregates are never repeated, whatever their consumers select.
    let distinct = LogicalPlan::distinct(definition);
    assert!(!inlines(&distinct, &[point(1), point(2)], LARGE));
}

#[test]
fn inline_reaches_nested_expression_subqueries() {
    let scan = goose_optimizer::test_utils::scan("items", &["k"]);
    let body = |input: LogicalPlan| LogicalPlan::Filter {
        input: Box::new(input.clone()),
        predicate: Expr::Exists {
            negated: false,
            subquery: Box::new(LogicalPlan::Filter {
                input: Box::new(input.clone()),
                predicate: Expr::InSubquery {
                    comparison: goose_ir::BinaryOp::Eq,
                    negated: false,
                    expr: Box::new(Expr::ScalarSubquery(Box::new(input.clone()))),
                    subquery: Box::new(input),
                },
            }),
        },
    };
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: false,
            plan: scan.clone(),
        }],
        body: Box::new(body(LogicalPlan::CteRef {
            id: 1,
            schema: scan.schema(),
        })),
    };
    assert_eq!(
        InlineCte.optimize(plan).unwrap(),
        (body(scan.clone()), true)
    );

    // Verify distinct CTE IDs are visited in every relational and expression-subquery slot.
    let cte_ref = |id| LogicalPlan::CteRef {
        id,
        schema: scan.schema(),
    };
    let distinct_plan = LogicalPlan::Filter {
        input: Box::new(cte_ref(10)),
        predicate: Expr::Exists {
            negated: false,
            subquery: Box::new(LogicalPlan::Filter {
                input: Box::new(cte_ref(11)),
                predicate: Expr::InSubquery {
                    comparison: goose_ir::BinaryOp::Eq,
                    negated: false,
                    expr: Box::new(Expr::ScalarSubquery(Box::new(cte_ref(12)))),
                    subquery: Box::new(cte_ref(13)),
                },
            }),
        },
    };
    let mut counts = HashMap::new();
    visit_reachable(&distinct_plan, &mut counts, &mut |_| {});
    for id in [10, 11, 12, 13] {
        assert_eq!(counts.get(&id).copied(), Some(1), "missing CTE id {id}");
    }
}

#[test]
fn statistics_follow_live_cte_dependencies_and_expression_subqueries() {
    let scan = |table| goose_optimizer::test_utils::scan(table, &["key"]);
    let reference = |id| LogicalPlan::CteRef {
        id,
        schema: scan("used").schema(),
    };
    let plan = LogicalPlan::WithCtes {
        ctes: vec![
            CteDef {
                materialized: false,
                id: 1,
                plan: scan("used"),
            },
            CteDef {
                materialized: false,
                id: 2,
                plan: scan("unused"),
            },
            CteDef {
                materialized: false,
                id: 3,
                plan: reference(1),
            },
        ],
        body: Box::new(LogicalPlan::Filter {
            input: Box::new(scan("body")),
            predicate: Expr::Exists {
                subquery: Box::new(reference(3)),
                negated: false,
            },
        }),
    };
    assert_eq!(
        statistics_tables(&plan).into_iter().collect::<Vec<_>>(),
        ["body", "used"]
    );
}

#[test]
fn unnest_join_condition_contributes_cte_dependencies() {
    let schema = goose_ir::Schema::empty();
    let dependency = LogicalPlan::CteRef { id: 1, schema };
    let unnest = LogicalPlan::Unnest {
        mode: goose_ir::UnnestMode::Unnest,
        input: Box::default(),
        exprs: vec![],
        fields: vec![],
        outer_on: Some(Expr::Exists {
            subquery: Box::new(dependency),
            negated: false,
        }),
    };
    let mut uses = HashMap::new();
    visit_reachable(&unnest, &mut uses, &mut |_| {});
    assert_eq!(uses, HashMap::from([(1, 1)]));
    let sorted = topo_sort_ctes(vec![
        CteDef {
            materialized: false,
            id: 2,
            plan: unnest,
        },
        CteDef {
            materialized: false,
            id: 1,
            plan: LogicalPlan::default(),
        },
    ]);
    assert_eq!(sorted.iter().map(|cte| cte.id).collect::<Vec<_>>(), [1, 2]);
}

#[test]
fn wide_union_bounds_cumulative_predicate_copies() {
    use goose_optimizer::test_utils::predicate_pushdown::TEST_UNION_COPY_BYTES;
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let branch = LogicalPlan::TableScan(goose_ir::TableScanSpec::new("t", schema.clone()));
    let union = LogicalPlan::Union {
        inputs: vec![branch; 4096],
        schema: schema.clone(),
    };
    let predicate = col("s").eq(lit("a".repeat(1024 * 1024)));
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: union.clone(),
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef { id: 1, schema },
            predicate.clone(),
        )),
    };
    TEST_UNION_COPY_BYTES.set(0);
    let (shared, changed) = PredicatePushdown.optimize(plan).unwrap();
    assert!(!changed);
    let (pushed, _) = goose_optimizer::rules::PredicatePushdown
        .optimize(shared)
        .unwrap();
    let LogicalPlan::WithCtes { ctes, .. } = &pushed else {
        panic!()
    };
    assert_eq!(ctes[0].plan, union);
    // Direct pushdown must also retain an executable filter at the union.
    let direct = filter(union, predicate);
    let (pushed, changed) = goose_optimizer::rules::PredicatePushdown
        .optimize(direct.clone())
        .unwrap();
    assert!(!changed);
    assert_eq!(pushed, direct);
    assert!(TEST_UNION_COPY_BYTES.get() <= MAX_PROJECTED_PREDICATE_BYTES);
}

#[test]
fn projected_payload_is_charged_for_each_reference_before_substitution() {
    use goose_optimizer::test_utils::equivalence::Enforced;
    use goose_optimizer::test_utils::predicate_pushdown::TEST_SUBSTITUTED_BYTES;
    let producer = goose_optimizer::test_utils::project_named(
        scan("t", &["k"]),
        vec![(lit("x".repeat(1024 * 1024)), "s")],
    );
    let schema = producer.schema();
    let s = goose_ir::col_ref(schema.field(0));
    let predicate = Expr::InList {
        expr: Box::new(s.clone()),
        list: vec![s; 126],
        negated: false,
    };
    assert_eq!(expr_node_count(&predicate), MAX_CTE_PREDICATE_NODES);
    TEST_SUBSTITUTED_BYTES.set(0);
    assert_eq!(
        goose_optimizer::test_utils::equivalence::enforced(
            &producer,
            &predicate,
            &mut HashMap::new()
        ),
        Enforced::Exhausted
    );
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: producer.clone(),
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef { id: 1, schema },
            predicate.clone(),
        )),
    };
    let (_, changed) = PredicatePushdown.optimize(plan).unwrap();
    assert!(!changed);
    let direct = filter(producer, predicate);
    let (pushed, changed) = goose_optimizer::rules::PredicatePushdown
        .optimize(direct.clone())
        .unwrap();
    assert!(!changed);
    assert_eq!(pushed, direct);
    assert_eq!(TEST_SUBSTITUTED_BYTES.get(), 0);
}

#[test]
fn wide_cte_consumer_restrictions_stay_within_work_and_node_budgets() {
    const WIDTH: usize = 4096;
    let measure = |plan: LogicalPlan| {
        TEST_SLOT_FIELDS.set(0);
        #[cfg(debug_assertions)]
        goose_ir::properties::TEST_SLOT_FIELDS.set(0);
        let result = PredicatePushdown.optimize(plan).unwrap();
        let fields = TEST_SLOT_FIELDS.get();
        #[cfg(debug_assertions)]
        let fields = fields + goose_ir::properties::TEST_SLOT_FIELDS.get();
        (result, fields)
    };
    let optimize = |plan: LogicalPlan| {
        let LogicalPlan::WithCtes { body, .. } = &plan else {
            panic!("expected WithCtes")
        };
        // Exclude the pushdown inside the consumers, which happens without a definition too.
        let (_, consumers) = measure((**body).clone());
        let (result, total) = measure(plan);
        let fields = total - consumers;
        // Rebinding is indexed. Remaining scans are limited by the installed filter size.
        assert!(
            (WIDTH..=4 * MAX_CTE_PREDICATE_NODES * WIDTH).contains(&fields),
            "{fields} slot fields"
        );
        result
    };
    let cols: Vec<String> = (0..WIDTH).map(|i| format!("c{i}")).collect();
    let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
    let base = goose_optimizer::test_utils::scan("wide", &col_refs);
    let schema = base.schema();
    let c1_pred = cols
        .iter()
        .map(|c| col(c).eq(lit(1i64)))
        .reduce(Expr::and)
        .unwrap();
    let c2_pred = cols
        .iter()
        .map(|c| col(c).eq(lit(2i64)))
        .reduce(Expr::and)
        .unwrap();
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: base,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![
                filter(
                    LogicalPlan::CteRef {
                        id: 1,
                        schema: schema.clone(),
                    },
                    c1_pred,
                ),
                filter(
                    LogicalPlan::CteRef {
                        id: 1,
                        schema: schema.clone(),
                    },
                    c2_pred,
                ),
            ],
            schema,
        }),
    };
    let (out, changed) = optimize(plan);
    assert!(changed);
    let LogicalPlan::WithCtes { ctes, .. } = &out else {
        panic!("expected WithCtes")
    };
    let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
        panic!("expected pushed filter on wide CTE")
    };
    assert!(expr_node_count(predicate) <= MAX_CTE_PREDICATE_NODES);
    let mut current = out;
    let mut converged = false;
    for _ in 0..8 {
        let (next, changed) = optimize(current);
        let LogicalPlan::WithCtes {
            ctes: next_ctes, ..
        } = &next
        else {
            panic!("expected WithCtes")
        };
        let LogicalPlan::Filter {
            predicate: next_pred,
            ..
        } = &next_ctes[0].plan
        else {
            panic!("expected pushed filter on wide CTE")
        };
        assert!(expr_node_count(next_pred) <= MAX_CTE_PREDICATE_NODES);
        current = next;
        if !changed {
            converged = true;
            break;
        }
    }
    assert!(
        converged,
        "wide CTE filter pushdown did not reach a bounded fixed point"
    );

    // Projected wide CTE producer also respects the cumulative 128-node budget.
    let base = goose_optimizer::test_utils::scan("wide", &col_refs);
    let base_proj = LogicalPlan::Project {
        schema: base.schema(),
        input: Box::new(base),
        exprs: cols.iter().map(col).collect(),
    };
    let proj_schema = base_proj.schema();
    let proj_c1 = cols
        .iter()
        .map(|c| col(c).eq(lit(1i64)))
        .reduce(Expr::and)
        .unwrap();
    let proj_c2 = cols
        .iter()
        .map(|c| col(c).eq(lit(2i64)))
        .reduce(Expr::and)
        .unwrap();
    let consumer = || LogicalPlan::Project {
        input: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: proj_schema.clone(),
        }),
        exprs: cols.iter().map(col).collect(),
        schema: proj_schema.clone(),
    };
    let mut proj_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: base_proj,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![filter(consumer(), proj_c1), filter(consumer(), proj_c2)],
            schema: proj_schema,
        }),
    };
    let mut proj_converged = false;
    for _ in 0..8 {
        let (next, changed) = optimize(proj_plan);
        let LogicalPlan::WithCtes {
            ctes: next_ctes, ..
        } = &next
        else {
            panic!("expected WithCtes")
        };
        assert!(
            goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(
                &next_ctes[0].plan
            ) <= MAX_CTE_PREDICATE_NODES
        );
        proj_plan = next;
        if !changed {
            proj_converged = true;
            break;
        }
    }
    assert!(proj_converged);

    // Computed projections expanding node count stay within the 128-node post-substitution
    // budget.
    let comp_cols: Vec<String> = (0..30).map(|i| format!("c{i}")).collect();
    let comp_refs: Vec<&str> = comp_cols.iter().map(String::as_str).collect();
    let comp_proj = goose_optimizer::test_utils::project_named(
        goose_optimizer::test_utils::scan("comp", &comp_refs),
        comp_cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                (
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]),
                    format!("x{i}"),
                )
            })
            .collect(),
    );
    let comp_schema = comp_proj.schema();
    let comp_pred = (0..30)
        .map(|i| col(format!("x{i}")).eq(lit(1i64)))
        .reduce(Expr::and)
        .unwrap();
    let mut comp_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: comp_proj,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: comp_schema,
            },
            comp_pred,
        )),
    };
    let mut comp_converged = false;
    for _ in 0..8 {
        let (next, changed) = PredicatePushdown.optimize(comp_plan).unwrap();
        let LogicalPlan::WithCtes {
            ctes: next_ctes, ..
        } = &next
        else {
            panic!("expected WithCtes")
        };
        assert!(
            goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(
                &next_ctes[0].plan
            ) <= MAX_CTE_PREDICATE_NODES
        );
        comp_plan = next;
        if !changed {
            comp_converged = true;
            break;
        }
    }
    assert!(comp_converged);

    // Single oversized OR predicate expanding past 128 nodes (119 -> 179) must not bypass the
    // 128-node CTE cap under PredicatePushdown's 256-node substitution limit.
    let comp_or_proj = goose_optimizer::test_utils::project_named(
        goose_optimizer::test_utils::scan("comp_or", &comp_refs),
        comp_cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                (
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]),
                    format!("x{i}"),
                )
            })
            .collect(),
    );
    let comp_or_schema = comp_or_proj.schema();
    let comp_or_pred = (0..30)
        .map(|i| col(format!("x{i}")).eq(lit(1i64)))
        .reduce(Expr::or)
        .unwrap();
    let comp_or_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: comp_or_proj,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: comp_or_schema,
            },
            comp_or_pred,
        )),
    };
    let comp_or_opt = goose_optimizer::Optimizer::new()
        .optimize(comp_or_plan)
        .unwrap();
    let LogicalPlan::WithCtes { ctes: or_ctes, .. } = &comp_or_opt else {
        panic!("expected WithCtes")
    };
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(&or_ctes[0].plan)
            <= MAX_CTE_PREDICATE_NODES
    );

    // Grouped Aggregate wrapping the 30-column COALESCE projection also respects the 128-node
    // post-substitution CTE budget.
    let agg_proj = goose_optimizer::test_utils::project_named(
        goose_optimizer::test_utils::scan("comp_agg", &comp_refs),
        comp_cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                (
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]),
                    format!("x{i}"),
                )
            })
            .collect(),
    );
    let agg_schema = agg_proj.schema();
    let agg_cte = LogicalPlan::Aggregate {
        input: Box::new(agg_proj),
        group_exprs: (0..30).map(|i| col(format!("x{i}"))).collect(),
        grouping_sets: vec![],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: agg_schema.clone(),
    };
    let agg_or_pred = (0..30)
        .map(|i| col(format!("x{i}")).eq(lit(1i64)))
        .reduce(Expr::or)
        .unwrap();
    let agg_or_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: agg_cte,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: agg_schema,
            },
            agg_or_pred,
        )),
    };
    let agg_or_opt = goose_optimizer::Optimizer::new()
        .optimize(agg_or_plan)
        .unwrap();
    let LogicalPlan::WithCtes { ctes: agg_ctes, .. } = &agg_or_opt else {
        panic!("expected WithCtes")
    };
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(&agg_ctes[0].plan)
            <= MAX_CTE_PREDICATE_NODES
    );

    // Invariant grouping-set Aggregate over COALESCE Project must not bypass the
    // post-substitution CTE budget.
    let exp_proj = goose_optimizer::test_utils::project_named(
        goose_optimizer::test_utils::scan("comp_exp", &comp_refs),
        comp_cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                (
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]),
                    format!("x{i}"),
                )
            })
            .collect(),
    );
    let mut exp_fields = exp_proj.schema().fields;
    exp_fields.push(goose_ir::Field::new(
        "gid",
        goose_ir::DataType::Int64,
        false,
    ));
    let exp_schema = goose_ir::Schema::new(exp_fields.into_vec());
    let all_keys: Vec<usize> = (0..30).collect();
    let exp_cte = LogicalPlan::Aggregate {
        input: Box::new(exp_proj),
        group_exprs: (0..30).map(|i| col(format!("x{i}"))).collect(),
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: all_keys.clone(),
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: all_keys,
            },
        ],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: exp_schema.clone(),
    };
    let exp_or_pred = (0..30)
        .map(|i| col(format!("x{i}")).eq(lit(1i64)))
        .reduce(Expr::or)
        .unwrap();
    let exp_or_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: exp_cte,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: exp_schema,
            },
            exp_or_pred,
        )),
    };
    let exp_or_opt = goose_optimizer::Optimizer::new()
        .optimize(exp_or_plan)
        .unwrap();
    let LogicalPlan::WithCtes { ctes: exp_ctes, .. } = &exp_or_opt else {
        panic!("expected WithCtes")
    };
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(&exp_ctes[0].plan)
            <= MAX_CTE_PREDICATE_NODES
    );

    // Join over COALESCE Project also enforces the post-substitution CTE budget.
    let join_proj = goose_optimizer::test_utils::project_named(
        goose_optimizer::test_utils::scan("comp_jl", &comp_refs),
        comp_cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                (
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]),
                    format!("x{i}"),
                )
            })
            .collect(),
    );
    let join_rhs = goose_optimizer::test_utils::scan("comp_jr", &["rk"]);
    let join_schema = join_proj.schema().merge(&join_rhs.schema());
    let join_cte = LogicalPlan::Join {
        left: Box::new(join_proj),
        right: Box::new(join_rhs),
        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
        condition: Some(col("x0").eq(col("rk"))),
        schema: join_schema.clone(),
    };
    let join_or_pred = (0..30)
        .map(|i| col(format!("x{i}")).eq(lit(1i64)))
        .reduce(Expr::or)
        .unwrap();
    let join_or_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: join_cte,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: join_schema,
            },
            join_or_pred,
        )),
    };
    let join_or_opt = goose_optimizer::Optimizer::new()
        .optimize(join_or_plan)
        .unwrap();
    let LogicalPlan::WithCtes {
        ctes: join_ctes, ..
    } = &join_or_opt
    else {
        panic!("expected WithCtes")
    };
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(&join_ctes[0].plan)
            <= MAX_CTE_PREDICATE_NODES
    );

    // Mixed-side OR over Join charges both the retained OR above the join and the pushed
    // side predicates, and oversized multi-thousand-arm ORs short-circuit immediately.
    let mixed_l_cols: Vec<String> = (0..12).map(|i| format!("l{i}")).collect();
    let mixed_r_cols: Vec<String> = (0..12).map(|i| format!("r{i}")).collect();
    let mixed_l_refs: Vec<&str> = mixed_l_cols.iter().map(String::as_str).collect();
    let mixed_r_refs: Vec<&str> = mixed_r_cols.iter().map(String::as_str).collect();
    let mixed_l = goose_optimizer::test_utils::scan("ml", &mixed_l_refs);
    let mixed_r = goose_optimizer::test_utils::scan("mr", &mixed_r_refs);
    let mixed_schema = mixed_l.schema().merge(&mixed_r.schema());
    let mixed_cte = LogicalPlan::Join {
        left: Box::new(mixed_l),
        right: Box::new(mixed_r),
        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
        condition: Some(col("l0").eq(col("r0"))),
        schema: mixed_schema.clone(),
    };
    let mixed_or = (0..12)
        .map(|i| {
            col(format!("l{i}"))
                .eq(lit(1i64))
                .and(col(format!("r{i}")).eq(lit(1i64)))
        })
        .reduce(Expr::or)
        .unwrap();
    let mixed_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: mixed_cte.clone(),
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: mixed_schema.clone(),
            },
            mixed_or,
        )),
    };
    let mixed_opt = goose_optimizer::Optimizer::new()
        .optimize(mixed_plan)
        .unwrap();
    let LogicalPlan::WithCtes {
        ctes: mixed_ctes, ..
    } = &mixed_opt
    else {
        panic!("expected WithCtes")
    };
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(&mixed_ctes[0].plan)
            <= MAX_CTE_PREDICATE_NODES
    );

    // Oversized 2,000-arm mixed-side OR short-circuits immediately in O(1) without quadratic
    // side-predicate deduplication.
    let huge_or = (0..2000_i64)
        .map(|i| col("l0").eq(lit(i)).and(col("r0").eq(lit(i))))
        .reduce(Expr::or)
        .unwrap();
    let huge_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: mixed_cte,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: mixed_schema,
            },
            huge_or,
        )),
    };
    let (huge_out, _) = PredicatePushdown.optimize(huge_plan).unwrap();
    let LogicalPlan::WithCtes {
        ctes: huge_ctes, ..
    } = &huge_out
    else {
        panic!("expected WithCtes")
    };
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(&huge_ctes[0].plan)
            <= MAX_CTE_PREDICATE_NODES
    );

    // Prunable grouping sets `[0: [0..30], 1: []]` over COALESCE Project enforces the
    // 128-node cap even after `gid = 0` prunes the second grouping set.
    let prune_proj = goose_optimizer::test_utils::project_named(
        goose_optimizer::test_utils::scan("comp_prune", &comp_refs),
        comp_cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                (
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]),
                    format!("x{i}"),
                )
            })
            .collect(),
    );
    let mut prune_fields: Vec<_> = prune_proj
        .schema()
        .fields
        .iter()
        .map(|f| goose_ir::Field::new(f.name.clone(), f.data_type.clone(), true))
        .collect();
    prune_fields.push(goose_ir::Field::new(
        "gid",
        goose_ir::DataType::Int64,
        false,
    ));
    let prune_schema = goose_ir::Schema::new(prune_fields);
    let prune_group_exprs: Vec<Expr> = (0..30).map(|i| col(format!("x{i}"))).collect();
    let prune_sets = vec![
        goose_ir::GroupingSet {
            id: 0,
            keys: (0..30).collect(),
        },
        goose_ir::GroupingSet {
            id: 1,
            keys: vec![],
        },
    ];
    assert!(
        goose_ir::plan::validate_default_groups_with_sets(
            &[],
            &prune_group_exprs,
            &prune_sets,
            &prune_proj.schema(),
            &prune_schema,
        )
        .is_ok()
    );
    let prune_cte = LogicalPlan::Aggregate {
        input: Box::new(prune_proj.clone()),
        group_exprs: prune_group_exprs.clone(),
        grouping_sets: prune_sets.clone(),
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: prune_schema.clone(),
    };
    let prune_or = (0..30)
        .map(|i| col(format!("x{i}")).eq(lit(1i64)))
        .reduce(Expr::or)
        .unwrap();
    let prune_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: prune_cte,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: prune_schema.clone(),
            },
            col("gid").eq(lit(0i64)).and(prune_or),
        )),
    };
    let prune_opt = goose_optimizer::Optimizer::new()
        .optimize(prune_plan)
        .unwrap();
    let LogicalPlan::WithCtes {
        ctes: prune_ctes, ..
    } = &prune_opt
    else {
        panic!("expected WithCtes")
    };
    let prune_nodes =
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(&prune_ctes[0].plan);
    assert!(
        prune_nodes <= MAX_CTE_PREDICATE_NODES,
        "prune_nodes={prune_nodes} > {MAX_CTE_PREDICATE_NODES}, plan:\n{}",
        prune_ctes[0].plan.display_tree()
    );

    // Positive check: small predicate (`gid = 0 AND x0 = 1`) genuinely prunes the
    // dead grouping set (2 -> 1) and pushes the surviving filter into Aggregate's child.
    let small_prune_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::Aggregate {
                input: Box::new(prune_proj),
                group_exprs: prune_group_exprs,
                grouping_sets: prune_sets,
                aggr_exprs: vec![],
                default_groups: vec![],
                schema: prune_schema.clone(),
            },
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: prune_schema,
            },
            col("gid").eq(lit(0i64)).and(col("x0").eq(lit(1i64))),
        )),
    });
    let small_prune_opt = goose_optimizer::Optimizer::new()
        .optimize(small_prune_plan)
        .unwrap();
    let LogicalPlan::WithCtes {
        ctes: small_ctes, ..
    } = &small_prune_opt
    else {
        panic!("expected WithCtes")
    };
    let small_str = format!("{}", small_ctes[0].plan);
    assert!(
        !small_str.contains("(1: [])") && small_str.contains("groupingSets=[(0: ["),
        "pruning should drop dead grouping set (2 -> 1): {small_str}"
    );
    assert!(
        small_str.contains("filters=[(COALESCE(c0, 0) = 1)]"),
        "surviving predicate should push below grouping-set Aggregate into scan: {small_str}"
    );

    // Nested WithCtes inside a materialized CTE enforces the 128-node budget through body.
    let nested_scan = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
        "nested_t",
        goose_ir::Schema::new(
            (0..30)
                .map(|i| goose_ir::Field::new(format!("s{i}"), goose_ir::DataType::Utf8, true))
                .collect(),
        ),
    ));
    let nested_scan_schema = nested_scan.schema();
    let nested_proj = goose_optimizer::test_utils::project_named(
        LogicalPlan::CteRef {
            id: 2,
            schema: nested_scan_schema,
        },
        (0..30)
            .map(|i| {
                (
                    goose_ir::try_cast(col(format!("s{i}")), goose_ir::DataType::Int64),
                    format!("x{i}"),
                )
            })
            .collect(),
    );
    let nested_schema = nested_proj.schema();
    let nested_or = (0..30)
        .map(|i| col(format!("x{i}")).eq(lit(1i64)))
        .reduce(Expr::or)
        .unwrap();
    let nested_cte_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::WithCtes {
                ctes: vec![CteDef {
                    id: 2,
                    materialized: true,
                    plan: nested_scan,
                }],
                body: Box::new(nested_proj),
            },
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: nested_schema,
            },
            nested_or,
        )),
    };
    let (nested_shared, _) = PredicatePushdown.optimize(nested_cte_plan.clone()).unwrap();
    let LogicalPlan::WithCtes {
        ctes: shared_ctes, ..
    } = &nested_shared
    else {
        panic!("expected WithCtes")
    };
    let LogicalPlan::WithCtes {
        body: shared_body, ..
    } = &shared_ctes[0].plan
    else {
        panic!("expected nested WithCtes: {}", shared_ctes[0].plan)
    };
    assert_eq!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(shared_body),
        0,
        "119->149 node expansion through nested WithCtes.body must be rejected"
    );
    let nested_opt = goose_optimizer::Optimizer::new()
        .optimize(nested_cte_plan)
        .unwrap();
    let LogicalPlan::WithCtes {
        ctes: nested_ctes, ..
    } = &nested_opt
    else {
        panic!("expected WithCtes")
    };
    let LogicalPlan::WithCtes {
        body: inner_body, ..
    } = &nested_ctes[0].plan
    else {
        panic!("expected nested WithCtes: {}", nested_ctes[0].plan)
    };
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(inner_body)
            <= MAX_CTE_PREDICATE_NODES
    );
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(
            &nested_ctes[0].plan
        ) <= MAX_CTE_PREDICATE_NODES
    );

    // Shared CTE over an inner join converges without duplicating ON/residual predicates.
    let jl = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
        "jl",
        goose_ir::Schema::new(vec![
            goose_ir::Field::new("a", goose_ir::DataType::Int64, true).with_qualifier("jl"),
            goose_ir::Field::new("x", goose_ir::DataType::Int64, true).with_qualifier("jl"),
        ]),
    ));
    let jr = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
        "jr",
        goose_ir::Schema::new(vec![
            goose_ir::Field::new("b", goose_ir::DataType::Int64, true).with_qualifier("jr"),
            goose_ir::Field::new("y", goose_ir::DataType::Int64, true).with_qualifier("jr"),
        ]),
    ));
    let j_plan = goose_optimizer::test_utils::inner_join(
        jl,
        jr,
        vec![(
            goose_ir::qualified_col("jl", "a"),
            goose_ir::qualified_col("jr", "b"),
        )],
    );
    let j_schema = j_plan.schema();
    let j_cte_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: j_plan,
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: j_schema,
            },
            col("x").lt(col("y")).and(col("a").eq(col("b"))),
        )),
    });
    crate::assert_converges(&j_cte_plan);
    let j_opt = goose_optimizer::Optimizer::new()
        .optimize(j_cte_plan)
        .unwrap();
    let LogicalPlan::WithCtes { ctes: j_ctes, .. } = &j_opt else {
        panic!("expected WithCtes")
    };
    let LogicalPlan::Join {
        left: j_left,
        right: j_right,
        condition: join_condition,
        ..
    } = &j_ctes[0].plan
    else {
        panic!("expected Join: {}", j_ctes[0].plan)
    };
    let (on, join_filter) = goose_optimizer::test_utils::bindings::split_join_condition_infallible(
        join_condition.as_ref(),
        &j_left.schema_ref(),
        &j_right.schema_ref(),
    );
    assert_eq!(on.len(), 1, "must not duplicate existing equijoin key");
    let filt_conj = join_filter
        .as_ref()
        .map(|f| goose_ir::split_conjunction_ref(f).len())
        .unwrap_or(0);
    assert_eq!(filt_conj, 1, "must not duplicate promoted join residual");
    assert!(
        goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(&j_ctes[0].plan)
            <= MAX_CTE_PREDICATE_NODES
    );

    // UNION ALL CTE producer enforces the cumulative 128-node cap independently per branch.
    let u_left = goose_optimizer::test_utils::scan("u_left", &col_refs);
    let u_right = goose_optimizer::test_utils::scan("u_right", &col_refs);
    let u_schema = u_left.schema();
    let u_pred = cols
        .iter()
        .map(|c| col(c).eq(lit(1i64)))
        .reduce(Expr::and)
        .unwrap();
    let mut union_plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::Union {
                inputs: vec![u_left, u_right],
                schema: u_schema.clone(),
            },
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: u_schema,
            },
            u_pred,
        )),
    };
    let mut union_converged = false;
    for _ in 0..8 {
        let (next, changed) = PredicatePushdown.optimize(union_plan).unwrap();
        let LogicalPlan::WithCtes {
            ctes: next_ctes, ..
        } = &next
        else {
            panic!("expected WithCtes")
        };
        assert!(
            goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes(
                &next_ctes[0].plan
            ) <= MAX_CTE_PREDICATE_NODES
        );
        union_plan = next;
        if !changed {
            union_converged = true;
            break;
        }
    }
    assert!(union_converged);
}

#[test]
fn inline_cte_keeps_multi_use_volatile_projection_shared() {
    use goose_ir::col_ref;
    use goose_ir::next_column_id;
    use goose_optimizer::rules::InlineCte;
    use goose_optimizer::verify::Phase;
    use goose_optimizer::verify::verify_plan;

    for (func, dt) in [
        (ScalarFunc::Uuid, DataType::Utf8),
        (ScalarFunc::UuidV7, DataType::Utf8),
        (ScalarFunc::Random, DataType::Float64),
    ] {
        let base = scan("t", &["id"]);
        let id_field = base.schema().field(0).clone();
        let vol_field = Field::new("v", dt.clone(), false).with_id(next_column_id());
        let cte_schema = Schema::new(vec![id_field.clone(), vol_field.clone()]);
        let cte_plan = LogicalPlan::Project {
            input: Box::new(base),
            exprs: vec![
                col_ref(&id_field),
                Expr::ScalarFunction {
                    func,
                    args: vec![],
                    data_type: dt.clone(),
                },
            ],
            schema: cte_schema.clone(),
        };

        let a_id = Field::new("id", DataType::Int64, true)
            .with_qualifier("a")
            .with_id(next_column_id());
        let a_v = Field::new("v", dt.clone(), false)
            .with_qualifier("a")
            .with_id(next_column_id());
        let a_schema = Schema::new(vec![a_id.clone(), a_v.clone()]);

        let b_id = Field::new("id", DataType::Int64, true)
            .with_qualifier("b")
            .with_id(next_column_id());
        let b_v = Field::new("v", dt, false)
            .with_qualifier("b")
            .with_id(next_column_id());
        let b_schema = Schema::new(vec![b_id.clone(), b_v.clone()]);

        let self_join = goose_optimizer::test_utils::inner_join(
            LogicalPlan::CteRef {
                id: 1,
                schema: a_schema,
            },
            LogicalPlan::CteRef {
                id: 1,
                schema: b_schema,
            },
            vec![
                (col_ref(&a_id), col_ref(&b_id)),
                (col_ref(&a_v), col_ref(&b_v)),
            ],
        );
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: false,
                plan: cte_plan,
            }],
            body: Box::new(self_join),
        };
        verify_plan(&plan, Phase::Bound).unwrap();

        let (out, changed) = InlineCte.optimize(plan.clone()).unwrap();
        assert!(
            !changed,
            "multi-use CTE with volatile {func:?} projection must stay shared"
        );
        assert_eq!(out, plan);
    }
}
