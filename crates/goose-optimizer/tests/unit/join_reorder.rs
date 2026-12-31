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

use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::properties::NumericBound;
use goose_ir::properties::expr_numeric_bound;
use goose_ir::properties::expr_supports_numeric_bound;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::cardinality::price_join_uncertainty;
use goose_ir::stats::cardinality::uncertain_join;
use goose_ir::stats::estimate_predicate_selectivity;
use goose_optimizer::test_utils::join_reorder::*;

fn assert_join_reorder_snapshot(name: &str, value: impl AsRef<str>) {
    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
    }, {
        insta::assert_snapshot!(format!("join_reorder__{name}"), value.as_ref());
    });
}

#[test]
fn extreme_fanout_requires_two_observed_nonempty_domains_and_range_overlap() {
    use goose_ir::stats::Provenance;
    let rel = CardinalityEstimate {
        est_rows: 100_000.,
        base_rows: 100_000.,
    };
    let exact = Estimate::Exact {
        value: 25,
        source: Provenance::NativeCatalog,
    };
    let sketch = Estimate::Sketch {
        point: 25,
        interval: None,
        source: Provenance::IcebergTheta { snapshot: 7 },
    };
    let model = Estimate::Point {
        value: 25,
        source: Provenance::Unspecified,
    };
    let factor = |a, b, overlap| single_key_factor(rel, rel, a, b, || overlap).unwrap().0;
    assert_eq!(factor(exact, sketch, true), 4_000.);
    assert_eq!(factor(exact, sketch, false), 1_000.);
    assert_eq!(factor(model, sketch, true), 1_000.);
    let empty = Estimate::Exact {
        value: 0,
        source: Provenance::NativeCatalog,
    };
    assert_eq!(factor(empty, sketch, true), 1_000.);
}

fn chain(count: usize) -> Vec<EquiEdge> {
    (1..count)
        .map(|i| EquiEdge {
            left_leaf: i - 1,
            right_leaf: i,
            left_expr: col(format!("k{}", i - 1)),
            right_expr: col(format!("k{i}")),
        })
        .collect()
}

#[test]
fn uncertain_pair_fanout_needs_a_second_key_at_both_ends_of_a_cycle() {
    let leaf = CardinalityEstimate {
        base_rows: 1000.,
        est_rows: 1000.,
    };
    let domain = Some(Estimate::Upper {
        limit: 10,
        source: Provenance::NativeCatalog,
    });
    let estimate = uncertain_join(leaf, leaf, 10., [domain; 2], [None; 2]).unwrap();
    let bound = |name: &str| {
        goose_ir::col_with_id(
            goose_ir::next_column_id(),
            None,
            name,
            goose_ir::DataType::Int64,
        )
    };
    let sold_item = bound("sold_item");
    let stock_item = bound("stock_item");
    let sold_day = bound("sold_day");
    let stock_day = bound("stock_day");
    let d1 = bound("d1");
    let d2 = bound("d2");
    let pair = EquiEdge {
        left_leaf: 0,
        right_leaf: 1,
        left_expr: sold_item.clone(),
        right_expr: stock_item.clone(),
    };
    for (from_sales, from_stock, independent) in [
        (sold_day.clone(), stock_day.clone(), true),
        (
            Expr::IsNotNull(Box::new(sold_day.clone())),
            stock_day.clone(),
            true,
        ),
        (sold_item.clone(), stock_item.clone(), false),
        (sold_item.clone(), stock_day.clone(), false),
        (
            Expr::IsNotNull(Box::new(sold_item.clone())),
            stock_day.clone(),
            false,
        ),
        (
            sold_day.clone(),
            Expr::IsNull(Box::new(stock_item.clone())),
            false,
        ),
    ] {
        let edges = [
            pair.clone(),
            EquiEdge {
                left_leaf: 0,
                right_leaf: 2,
                left_expr: from_sales,
                right_expr: d1.clone(),
            },
            EquiEdge {
                left_leaf: 2,
                right_leaf: 1,
                left_expr: d2.clone(),
                right_expr: from_stock,
            },
        ];
        let pricing = PairPricing {
            factors: vec![],
            risks: vec![PairRisk {
                pair: 3,
                input_base: leaf.base_rows,
                estimate,
                cycle_edge: Some(FanoutEdge {
                    left_leaf: 0,
                    right_leaf: 1,
                    fanout_key_cols: bare_column_id(&pair.left_expr)
                        .zip(bare_column_id(&pair.right_expr)),
                }),
            }],
            ..PairPricing::default()
        };
        let (_, rows, _) = price_subsets(&[leaf; 3], &edges, &pricing, None);
        assert_eq!(rows[3], estimate.risk);
        let point = 1000. * goose_optimizer::test_utils::cardinality::extra_key_selectivity(1);
        let expected = if independent {
            point
        } else {
            price_join_uncertainty(point, std::iter::once(estimate))
        };
        assert_eq!(rows[7], expected);
    }
}

#[test]
fn an_independent_cycle_anchors_an_adjacent_risk_to_its_own_inputs() {
    let leaf = |rows| CardinalityEstimate {
        base_rows: rows,
        est_rows: rows,
    };
    let estimates = [leaf(1000.), leaf(2000.), leaf(100.)];
    let domain = Some(Estimate::Upper {
        limit: 10,
        source: Provenance::NativeCatalog,
    });
    let stock_sales =
        uncertain_join(estimates[0], estimates[1], 10., [domain; 2], [None; 2]).unwrap();
    let sales_date =
        uncertain_join(estimates[0], estimates[2], 100., [None; 2], [None; 2]).unwrap();
    let edge = |i, j, a, b| EquiEdge {
        left_leaf: i,
        right_leaf: j,
        left_expr: col(a),
        right_expr: col(b),
    };
    let edges = [
        edge(0, 1, "sold_item", "stock_item"),
        edge(0, 2, "sold_day", "date1"),
        edge(1, 2, "stock_day", "date2"),
    ];
    let pricing = PairPricing {
        factors: vec![],
        risks: vec![
            PairRisk {
                pair: 3,
                input_base: 2000.,
                estimate: stock_sales,
                cycle_edge: Some(FanoutEdge {
                    left_leaf: 0,
                    right_leaf: 1,
                    fanout_key_cols: bare_column_id(&edges[0].left_expr)
                        .zip(bare_column_id(&edges[0].right_expr)),
                }),
            },
            PairRisk {
                pair: 5,
                input_base: 1000.,
                estimate: sales_date,
                cycle_edge: None,
            },
        ],
        ..PairPricing::default()
    };
    let (_, closed, _) = price_subsets(&estimates, &edges, &pricing, None);
    let (_, open, _) = price_subsets(&estimates, &edges[..2], &pricing, None);
    assert_eq!(closed[5], sales_date.risk);
    assert_eq!(closed[3], stock_sales.risk);
    let extra = goose_optimizer::test_utils::cardinality::extra_key_selectivity(1);
    assert_eq!(
        closed[7],
        (1000. * extra * (sales_date.risk / 1000.)).max(2000. * extra)
    );
    assert_eq!(
        open[7],
        price_join_uncertainty(2000., [stock_sales, sales_date].into_iter())
    );

    // A separate small dimension pair connected to the triangle by one
    // edge retains its usual uncertainty. Neither endpoint is constrained.
    let mut graph = edges.to_vec();
    graph.extend([edge(2, 3, "d3", "k3"), edge(3, 4, "k4", "k5")]);
    let extra_risk = uncertain_join(leaf(100.), leaf(100.), 2., [None; 2], [None; 2]).unwrap();
    let mut pricing = pricing;
    pricing.risks.push(PairRisk {
        pair: 24,
        input_base: 100.,
        estimate: extra_risk,
        cycle_edge: None,
    });
    let (_, rows, _) = price_subsets(
        &[
            estimates[0],
            estimates[1],
            estimates[2],
            leaf(100.),
            leaf(100.),
        ],
        &graph,
        &pricing,
        None,
    );
    assert_eq!(
        rows[31],
        price_join_uncertainty(2000. * extra, std::iter::once(extra_risk))
    );
}

#[test]
fn binary_joins_choose_the_smaller_build_without_join_output_statistics() {
    use goose_ir::stats::TableStatistics;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;

    struct InputsOnly(MockStats);
    impl StatisticsProvider for InputsOnly {
        fn table_stats(&self, name: &str) -> Option<TableStatistics> {
            self.0.table_stats(name)
        }
        fn column_distinct_count(&self, _: &str, _: &str) -> Option<u64> {
            panic!("join output size is common to both orientations");
        }
    }
    for (a, b, probe) in [(20, 3, "a"), (3, 20, "b"), (5, 5, "a")] {
        let stats = InputsOnly(MockStats::rows([("a", a), ("b", b)]));
        let plan = inner_join(
            scan("a", &["k1"]),
            scan("b", &["k2"]),
            vec![(goose_ir::col("k1"), goose_ir::col("k2"))],
        );
        let expected = plan.schema();
        let (plan, _) = JoinReorder::LOCAL.search(plan, Some(&stats), None).unwrap();
        assert_eq!(plan.schema(), expected);
        let join = match &plan {
            LogicalPlan::Project { input, .. } => input.as_ref(),
            plan => plan,
        };
        assert!(
            matches!(join, LogicalPlan::Join {left, ..} if matches!(left.as_ref(), LogicalPlan::TableScan(s) if s.table_name == probe))
        );
    }
}

#[test]
fn missing_key_multiplicity_plans() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;
    let rows = [
        ("people", 1500000),
        ("purchases", 15000000),
        ("items", 60000000),
        ("vendors", 100000),
        ("zones", 25),
    ];
    let base = MockStats::rows(rows);
    let measured = MockStats::rows(rows)
        .with_ndvs([("people", "p_zone", 100000), ("vendors", "v_zone", 100000)]);
    for (label, stats, cycle) in [
        ("unknown", &base, true),
        ("measured", &measured, true),
        ("acyclic", &base, false),
    ] {
        let pair = |l, r| (col(l), col(r));
        let people = scan("people", &["person", "p_zone"]);
        let purchases = scan("purchases", &["buyer", "purchase"]);
        let items = scan("items", &["item_order", "item_vendor"]);
        let vendors = scan("vendors", &["vendor", "v_zone"]);
        let zones = scan("zones", &["zone"]);
        let lhs = inner_join(people, purchases, vec![pair("person", "buyer")]);
        let lhs = inner_join(lhs, items, vec![pair("purchase", "item_order")]);
        let mut on = vec![pair("p_zone", "v_zone")];
        if cycle {
            on.push(pair("item_vendor", "vendor"));
        }
        let lhs = inner_join(lhs, vendors, on);
        let plan = inner_join(lhs, zones, vec![pair("v_zone", "zone")]);
        let trace = std::cell::RefCell::new(JoinTrace::default());
        let plan = reorder(
            plan,
            Context {
                stats: Some(stats),
                pool: JoinReorder::LOCAL,
                admission: false,
                trace: Some(&trace),
                memo: None,
                scope: goose_ir::memo::ScopeId::EMPTY,
            },
            &HashMap::new(),
            &HashMap::new(),
            &[],
        )
        .unwrap()
        .data;
        // Mask 9 joins the people and vendors leaves on their shared zone.
        let trace = &trace.borrow().text;
        let risk = trace
            .lines()
            .any(|line| line.starts_with("join estimate ") && line.contains(" mask=9 "));
        assert_eq!(risk, label != "measured", "{trace}");
        assert_join_reorder_snapshot(&format!("shared_key_{label}"), plan.display_tree());
    }
}

#[test]
fn binary_unmeasured_join_reports_point_risk_and_an_independent_bound() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;
    let stats = MockStats::rows([("people", 25), ("vendors", 100)]);
    let plan = inner_join(
        scan("people", &["p_zone"]),
        scan("vendors", &["v_zone"]),
        vec![(col("p_zone"), col("v_zone"))],
    );
    let trace = std::cell::RefCell::new(JoinTrace::default());
    let plan = reorder(
        plan,
        Context {
            stats: Some(&stats),
            pool: JoinReorder::LOCAL,
            admission: false,
            trace: Some(&trace),
            memo: None,
            scope: goose_ir::memo::ScopeId::EMPTY,
        },
        &HashMap::new(),
        &HashMap::new(),
        &[],
    )
    .unwrap()
    .data;
    assert_join_reorder_snapshot(
        "binary_unmeasured",
        format!("{}\n{}", plan.display_tree(), trace.into_inner().text),
    );
}

#[test]
fn cte_literal_count_and_limit_bound_an_unmeasured_composite_join() {
    use goose_ir::CteDef;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;

    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
    ]);
    let values = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]; 3],
    };
    let right = LogicalPlan::Limit {
        input: Box::new(scan("events", &["a", "b"])),
        skip: 0,
        fetch: Some(7),
    };
    let body = inner_join(
        LogicalPlan::CteRef { id: 1, schema },
        right,
        vec![(col("x"), col("a")), (col("y"), col("b"))],
    );
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 1,
            plan: values,
        }],
        body: Box::new(body),
    };
    let plan = goose_ir::test_support::bind_test_plan(plan);
    let trace = std::cell::RefCell::new(JoinTrace::default());
    reorder(
        plan,
        Context {
            stats: None,
            pool: JoinReorder::LOCAL,
            admission: false,
            trace: Some(&trace),
            memo: None,
            scope: goose_ir::memo::ScopeId::EMPTY,
        },
        &HashMap::new(),
        &HashMap::new(),
        &[],
    )
    .unwrap();
    let text = trace.into_inner().text;
    let price = text
        .lines()
        .find(|line| line.starts_with("join estimate "))
        .unwrap();
    assert!(
        price.ends_with("upper=21 upper_source=bound:input-row-product"),
        "{text}"
    );
}

#[test]
fn snowflake_optimizes_both_build_and_probe_subtrees() {
    let fact = CardinalityEstimate {
        base_rows: 1_000_000.,
        est_rows: 1_000_000.,
    };
    let dim = CardinalityEstimate {
        base_rows: 10_000.,
        est_rows: 100.,
    };
    let est = [dim, fact, fact, dim];
    let (n, rows) = subset_estimates(&est, &chain(4));
    let JoinTree::Join(l, r) = best_connected_tree(&n, &rows).unwrap() else {
        panic!()
    };
    assert!(matches!((*l, *r), (JoinTree::Join(..), JoinTree::Join(..))));
    let (n, rows) = subset_estimates(&est, &chain(3));
    assert!(best_connected_tree(&n, &rows).is_none());
}

#[test]
fn connected_greedy_fallback_handles_more_than_one_machine_word() {
    let est = vec![
        CardinalityEstimate {
            base_rows: 10.,
            est_rows: 10.
        };
        70
    ];
    let tree = greedy_tree(&est, &chain(est.len()), None).unwrap();
    fn walk(tree: JoinTree, seen: &mut HashSet<usize>) {
        match tree {
            JoinTree::Leaf(i) => assert!(seen.insert(i)),
            JoinTree::Join(l, r) => {
                walk(*l, seen);
                walk(*r, seen);
            }
        }
    }
    let mut seen = HashSet::new();
    walk(tree, &mut seen);
    assert_eq!(seen.len(), est.len());
}

#[test]
fn reorders_three_way_join_through_trivial_using_projects_with_fk_ndv() {
    use goose_ir::DataType;
    use goose_ir::col_ref;
    use goose_ir::lit;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::inner_join;

    let stats = MockStats::rows([("fact", 1_000_000), ("dim_a", 50_000), ("dim_b", 50_000)])
        .with_ndvs([
            ("fact", "k", 1_000),
            ("dim_a", "k", 50_000),
            ("dim_b", "k", 50_000),
        ]);
    let key = || bound_field("k", DataType::Int64);
    let (fact_key, a_key, b_key, using_key) = (key(), key(), key(), key());
    let value = bound_field("v", DataType::Int64);
    let fact = bound_scan("fact", &[&fact_key], vec![]);
    let dim_a = bound_scan("dim_a", &[&a_key], vec![]);
    let dim_b = bound_scan(
        "dim_b",
        &[&b_key, &value],
        vec![col_ref(&value).eq(lit(42_i64))],
    );

    let j1 = inner_join(fact, dim_a, vec![(col_ref(&fact_key), col_ref(&a_key))]);
    let using_proj = LogicalPlan::Project {
        input: Box::new(j1),
        exprs: vec![col_ref(&fact_key)],
        schema: Schema::new(vec![using_key.clone()]),
    };
    let j2 = inner_join(
        using_proj,
        dim_b,
        vec![(col_ref(&using_key), col_ref(&b_key))],
    );
    let (reordered, changed) = JoinReorder::LOCAL.search(j2, Some(&stats), None).unwrap();
    assert!(
        changed,
        "Expected 3-way JOIN through trivial USING Project to reorder"
    );
    // The lower join must consume the selective dimension. With equivalent
    // keys it may first reduce dim_a, before either dimension probes the fact.
    let mut nodes = vec![&reordered];
    let mut lower = None;
    while let Some(node) = nodes.pop() {
        if matches!(node, LogicalPlan::Join { .. }) {
            let tables = node.referenced_tables();
            if tables.len() == 2 {
                lower = Some(tables);
            }
        }
        nodes.extend(node.children());
    }
    assert!(
        lower.unwrap().iter().any(|name| name == "dim_b"),
        "Expected the selective dimension in the lower join:\n{}",
        reordered.display_tree()
    );
}

#[test]
fn cyclic_mn_join_keeps_cycle_closing_dimension_before_large_fact() {
    use goose_ir::DataType;
    use goose_ir::col_ref;
    use goose_ir::lit;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::inner_join;

    // Models a cyclic 4-way join:
    //   inv(399M) --(item_sk, M:N)--> sales(144M) --(sold_date_sk)--> d1(filtered 365/73k)
    //      \--(date_sk)---------------- d2(73k) --(week_seq, 7x fanout)--/
    // Distinct-value estimates keep both item and date in the inventory probe.
    let stats = MockStats::rows([
        ("inv", 399_330_000),
        ("sales", 144_000_000),
        ("d1", 73_049),
        ("d2", 73_049),
    ])
    .with_ndvs([
        ("inv", "inv_item_sk", 204_000),
        ("sales", "cs_item_sk", 204_000),
        ("inv", "inv_date_sk", 261),
        ("sales", "cs_sold_date_sk", 1_826),
        ("d1", "d_date_sk", 73_049),
        ("d2", "d_date_sk", 73_049),
        ("d1", "d_week_seq", 10_436),
        ("d2", "d_week_seq", 10_436),
    ]);
    let key = |name| bound_field(name, DataType::Int32);
    let [inv_item, inv_date, cs_item, cs_date] = [
        "inv_item_sk",
        "inv_date_sk",
        "cs_item_sk",
        "cs_sold_date_sk",
    ]
    .map(key);
    let [d1_sk, d1_wk, d1_yr] = ["d_date_sk", "d_week_seq", "d_year"].map(key);
    let [d2_sk, d2_wk] = ["d_date_sk", "d_week_seq"].map(key);

    let inv = bound_scan("inv", &[&inv_item, &inv_date], vec![]);
    let sales = bound_scan(
        "sales",
        &[&cs_item, &cs_date],
        vec![col_ref(&cs_item).gt(lit(0_i32))],
    );
    let d1 = bound_scan(
        "d1",
        &[&d1_sk, &d1_wk, &d1_yr],
        vec![col_ref(&d1_yr).eq(lit(1999_i32))],
    );
    let d2 = bound_scan("d2", &[&d2_sk, &d2_wk], vec![]);
    let j1 = inner_join(sales, d1, vec![(col_ref(&cs_date), col_ref(&d1_sk))]);
    let j2 = inner_join(j1, inv, vec![(col_ref(&cs_item), col_ref(&inv_item))]);
    let j3 = inner_join(
        j2,
        d2,
        vec![
            (col_ref(&d1_wk), col_ref(&d2_wk)),
            (col_ref(&inv_date), col_ref(&d2_sk)),
        ],
    );
    let (reordered, _) = JoinReorder::LOCAL.search(j3, Some(&stats), None).unwrap();
    let tree = reordered.display_tree();
    // Neither fact table may be joined on single-key M:N `inv_item_sk = cs_item_sk` alone:
    // the cycle-closing date dimension (`d2`) must join before `inv` and `sales` meet so the
    // outer join carries BOTH the item key and the date key.
    let root_join_line = tree
        .lines()
        .find(|l| l.contains("Join (Inner):"))
        .expect("root inner join");
    assert!(
        root_join_line.contains("inv_item_sk")
            && root_join_line.contains("cs_item_sk")
            && root_join_line.contains("d_date_sk"),
        "Expected outer join to combine BOTH the item key and the cycle-closing date key, got:\n{tree}"
    );
    assert!(
        !tree
            .lines()
            .any(|l| l.contains("on=[inv_item_sk = cs_item_sk]")
                || l.contains("on=[cs_item_sk = inv_item_sk]")),
        "Must never produce an unconstrained single-key M:N inv_item_sk = cs_item_sk join:\n{tree}"
    );
    assert_join_reorder_snapshot("cycle_closing_join", tree);
}

#[test]
fn reorders_inner_joins_across_intermediate_residual_filter() {
    use goose_ir::DataType;
    use goose_ir::lit;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::inner_join;

    let stats = MockStats::rows([
        ("store_sales", 14_400_000),
        ("customer_demographics", 1_920_800),
        ("date_dim", 73_049),
    ])
    .with_ndvs(vec![
        ("store_sales", "ss_sold_date_sk", 1_823),
        ("store_sales", "ss_cdemo_sk", 1_920_800),
        ("customer_demographics", "cd_demo_sk", 1_920_800),
        ("customer_demographics", "cd_marital_status", 5),
        ("date_dim", "d_date_sk", 73_049),
        ("date_dim", "d_year", 200),
    ]);
    let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
        .map(|n| bound_field(n, DataType::Int32));
    let [cd_sk, cd_status] =
        ["cd_demo_sk", "cd_marital_status"].map(|n| bound_field(n, DataType::Int32));
    let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

    let ss = bound_scan(
        "store_sales",
        &[&ss_date, &ss_cdemo, &ss_price],
        vec![col_ref(&ss_price).gt(lit(50_i32))],
    );
    let cd = bound_scan(
        "customer_demographics",
        &[&cd_sk, &cd_status],
        vec![col_ref(&cd_status).eq(lit(1_i32))],
    );
    let dd = bound_scan(
        "date_dim",
        &[&d_sk, &d_year],
        vec![col_ref(&d_year).eq(lit(2001_i32))],
    );

    let residual = col_ref(&cd_status)
        .eq(lit(1_i32))
        .and(col_ref(&ss_price).lt(lit(150_i32)))
        .or(col_ref(&cd_status)
            .eq(lit(2_i32))
            .and(col_ref(&ss_price).gt(lit(100_i32))));
    let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
    let filtered_cd_ss = LogicalPlan::Filter {
        input: Box::new(cd_ss),
        predicate: residual.clone(),
    };
    let root = inner_join(
        dd,
        filtered_cd_ss,
        vec![(col_ref(&d_sk), col_ref(&ss_date))],
    );
    let orig_schema = root.schema();

    let (reordered, changed) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
    assert!(changed);
    assert_eq!(reordered.schema(), orig_schema);

    // `date_dim` (tiny selective dimension) must move directly onto `store_sales` at the
    // bottom, and the residual filter must sit as a `Filter` node (not `Join.filter`).
    let tree = reordered.display_tree();
    assert!(
        tree.contains("d_date_sk = ss_sold_date_sk")
            || tree.contains("ss_sold_date_sk = d_date_sk"),
        "missing date join:\n{tree}"
    );
    let mut saw_filter_above_join = false;
    let mut saw_join_filter = false;
    let mut inner_date_join_found = false;
    fn walk(
        p: &LogicalPlan,
        saw_filter_above_join: &mut bool,
        saw_join_filter: &mut bool,
        inner_date_join_found: &mut bool,
    ) {
        match p {
            LogicalPlan::Filter { input, .. } => {
                if matches!(input.as_ref(), LogicalPlan::Join { .. }) {
                    *saw_filter_above_join = true;
                }
                walk(
                    input,
                    saw_filter_above_join,
                    saw_join_filter,
                    inner_date_join_found,
                );
            }
            LogicalPlan::Join {
                left,
                right,
                condition,
                ..
            } => {
                let (_, filter) =
                    goose_optimizer::test_utils::join_reorder::split_reorder_condition(
                        condition.as_ref(),
                        &left.schema_ref(),
                        &right.schema_ref(),
                    );
                if filter.is_some() {
                    *saw_join_filter = true;
                }
                let l_tables = left.referenced_tables();
                let r_tables = right.referenced_tables();
                let has = |tables: &[String], name: &str| tables.iter().any(|t| t == name);
                if l_tables.len() == 1
                    && r_tables.len() == 1
                    && ((has(&l_tables, "store_sales") && has(&r_tables, "date_dim"))
                        || (has(&r_tables, "store_sales") && has(&l_tables, "date_dim")))
                {
                    *inner_date_join_found = true;
                }
                walk(
                    left,
                    saw_filter_above_join,
                    saw_join_filter,
                    inner_date_join_found,
                );
                walk(
                    right,
                    saw_filter_above_join,
                    saw_join_filter,
                    inner_date_join_found,
                );
            }
            LogicalPlan::Project { input, .. } => walk(
                input,
                saw_filter_above_join,
                saw_join_filter,
                inner_date_join_found,
            ),
            _ => {}
        }
    }
    walk(
        &reordered,
        &mut saw_filter_above_join,
        &mut saw_join_filter,
        &mut inner_date_join_found,
    );
    assert!(
        inner_date_join_found,
        "date_dim must join store_sales directly at the bottom:\n{tree}"
    );
    assert!(
        saw_filter_above_join && !saw_join_filter,
        "residual must stay in Filter above Inner Join (Join.filter = None):\n{tree}"
    );
}

#[test]
fn fallible_intermediate_filter_blocks_reordering_across_join() {
    use goose_ir::DataType;
    use goose_ir::lit;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::inner_join;

    let stats = MockStats::rows([
        ("store_sales", 14_400_000),
        ("customer_demographics", 1_920_800),
        ("date_dim", 73_049),
    ]);
    let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
        .map(|n| bound_field(n, DataType::Int32));
    let [cd_sk, cd_div] = ["cd_demo_sk", "cd_div"].map(|n| bound_field(n, DataType::Int32));
    let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

    let ss = bound_scan("store_sales", &[&ss_date, &ss_cdemo, &ss_price], vec![]);
    let cd = bound_scan("customer_demographics", &[&cd_sk, &cd_div], vec![]);
    let dd = bound_scan(
        "date_dim",
        &[&d_sk, &d_year],
        vec![col_ref(&d_year).eq(lit(2001_i32))],
    );
    let fallible_pred = Expr::BinaryExpr {
        left: Box::new(col_ref(&ss_price)),
        op: goose_ir::BinaryOp::IntDiv,
        right: Box::new(col_ref(&cd_div)),
        data_type: DataType::Int32,
    }
    .gt(lit(1_i32));
    let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
    let filtered = LogicalPlan::Filter {
        input: Box::new(cd_ss),
        predicate: fallible_pred,
    };
    let root = inner_join(dd, filtered, vec![(col_ref(&d_sk), col_ref(&ss_date))]);

    let (out, _) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
    // The fallible division filter must prevent `date_dim` from moving below `cd_ss`.
    let LogicalPlan::Join { left, right, .. } = &out else {
        panic!("expected top-level join, got:\n{}", out.display_tree());
    };
    let top_tables = (left.referenced_tables(), right.referenced_tables());
    assert!(
        (top_tables.0.len() == 1 && top_tables.0[0] == "date_dim")
            || (top_tables.1.len() == 1 && top_tables.1[0] == "date_dim"),
        "date_dim must remain at the top join when intermediate Filter is fallible:\n{}",
        out.display_tree()
    );
}

#[test]
fn reorders_through_stacked_project_and_filter_preserving_output_schema() {
    use goose_ir::DataType;
    use goose_ir::lit;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::inner_join;

    let stats = MockStats::rows([
        ("store_sales", 10_000_000),
        ("customer_demographics", 1_000_000),
        ("date_dim", 73_049),
    ])
    .with_ndvs(vec![
        ("store_sales", "ss_sold_date_sk", 1_823),
        ("store_sales", "ss_cdemo_sk", 1_000_000),
        ("customer_demographics", "cd_demo_sk", 1_000_000),
        ("date_dim", "d_date_sk", 73_049),
        ("date_dim", "d_year", 200),
    ]);
    let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
        .map(|n| bound_field(n, DataType::Int32));
    let [cd_sk, cd_status] =
        ["cd_demo_sk", "cd_marital_status"].map(|n| bound_field(n, DataType::Int32));
    let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

    let ss = bound_scan("store_sales", &[&ss_date, &ss_cdemo, &ss_price], vec![]);
    let cd = bound_scan("customer_demographics", &[&cd_sk, &cd_status], vec![]);
    let dd = bound_scan(
        "date_dim",
        &[&d_sk, &d_year],
        vec![col_ref(&d_year).eq(lit(2001_i32))],
    );
    let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
    let filtered = LogicalPlan::Filter {
        input: Box::new(cd_ss),
        predicate: col_ref(&cd_status)
            .eq(lit(1_i32))
            .and(col_ref(&ss_price).lt(lit(150_i32))),
    };
    // Project drops `cd_status` and `ss_price` (both used by the inner Filter) and reorders.
    let projected = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![col_ref(&ss_date)],
        schema: Schema::new(vec![ss_date.clone()]),
    };
    let root = inner_join(dd, projected, vec![(col_ref(&d_sk), col_ref(&ss_date))]);
    let orig_schema = root.schema();

    let (reordered, changed) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
    assert!(changed);
    assert_eq!(reordered.schema(), orig_schema);
}

#[test]
fn disconnected_search_has_local_masks_and_preserves_admission_boundary() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let a = scan("a", &["ak"]);
    let b = scan("b", &["bk"]);
    let c = scan("c", &["ck"]);
    let d = scan("d", &["dk"]);
    let e = scan("e", &["ek"]);
    let root = inner_join(
        inner_join(
            inner_join(cross(a, b), c, vec![(col("ak"), col("ck"))]),
            d,
            vec![(col("bk"), col("dk"))],
        ),
        e,
        vec![(col("ck"), col("ek"))],
    );
    let original = root.schema();
    assert!(JoinReorder::admission_shape(&root, &MockStats::default()).is_none());
    let trace = std::cell::RefCell::new(JoinTrace::default());
    let (plan, changed) = JoinReorder::LOCAL.search(root, None, Some(&trace)).unwrap();
    assert!(changed);
    assert_eq!(plan.schema(), original);
    let trace = trace.into_inner();
    assert_eq!(scan_components(&trace).len(), 2);
    assert_eq!(trace.subsets.len(), 7);
    assert!(trace.subsets.iter().all(|p| p.component == 0 && p.mask < 8));
    let tree = plan.display_tree();
    assert_eq!(tree.matches("Join (Cross)").count(), 1, "{tree}");
    assert_eq!(tree.matches("Join (Inner)").count(), 3, "{tree}");
}

#[test]
fn residual_bounds_use_only_leaf_domains() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::lit;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;

    let [a, b, c] = ["a", "b", "c"]
        .map(|name| Field::new(name, DataType::Int64, false).with_id(goose_ir::next_column_id()));
    let values = |field: &Field, n: i64| LogicalPlan::Values {
        schema: Schema::new(vec![field.clone()]),
        rows: vec![vec![n.into()]],
    };
    for n in [1, i64::MAX] {
        let ab = join(
            values(&a, n),
            values(&b, n),
            JoinType::Inner,
            vec![(col_ref(&a), col_ref(&b))],
            Some((col_ref(&a) * lit(2_i64)).lt(col_ref(&b))),
        );
        // The sibling equality would discard MAX. It cannot justify moving the comparison.
        let root = inner_join(
            ab,
            values(&c, 1),
            vec![(col_ref(&a), col_ref(&c)), (col_ref(&b), col_ref(&c))],
        );
        let trace = std::cell::RefCell::new(JoinTrace::default());
        JoinReorder::LOCAL.search(root, None, Some(&trace)).unwrap();
        assert_eq!(
            trace
                .into_inner()
                .text
                .contains("path=dynamic-programming leaves=3"),
            n != i64::MAX
        );
    }
}

struct CountingStats {
    interval: Option<(i128, i128)>,
    calls: AtomicUsize,
}

impl StatisticsProvider for CountingStats {
    fn table_stats(&self, _: &str) -> Option<TableStatistics> {
        None
    }
    fn integer_bounds(&self, _: &str, _: &str) -> Option<(i128, i128)> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.interval
    }
}

#[test]
fn repeated_projected_operands_visit_each_slot_once() {
    use goose_ir::DataType;
    use goose_ir::lit;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;

    let x = bound_field("x", DataType::Int8);
    let mut plan = bound_scan("t", &[&x], vec![]);
    const DEPTH: usize = 30;
    for level in 1..=DEPTH {
        let input = col_ref(plan.schema_ref().field(0));
        let name = format!("x{level}");
        plan = goose_optimizer::test_utils::project_named(
            plan,
            vec![(input.clone() * input, name.as_str())],
        );
    }
    let ctes = HashMap::new();
    for interval in [
        Some((0, 1)),
        None,
        Some((-129, 0)),
        Some((128, 129)),
        Some((1, 0)),
    ] {
        let stats = CountingStats {
            interval,
            calls: AtomicUsize::new(0),
        };
        let bounds = goose_optimizer::test_utils::algebra::BoundLookup::new(Some(&stats), &ctes);
        let schema = plan.schema();
        let key = col_ref(schema.field(0)) * lit(2_i8);
        for _ in 0..2 {
            let result =
                expr_numeric_bound(&key, &schema, false, &|slot| bounds.column(&plan, slot));
            assert_eq!(
                result,
                (interval == Some((0, 1))).then_some(NumericBound::Integer(0, 2))
            );
        }
        assert_eq!(stats.calls.load(Ordering::Relaxed), 1);
        assert_eq!(bounds.cached_slot_count(), DEPTH + 1);
    }
}

fn assert_subtree(plan: &LogicalPlan, expected: &LogicalPlan) {
    let mut found = false;
    plan.try_visit(&mut |node| {
        found |= node == expected;
        Ok::<_, ()>(())
    })
    .unwrap();
    assert!(
        found,
        "missing {} in {}",
        expected.display_tree(),
        plan.display_tree()
    );
}

#[test]
fn composite_fanout_on_base_scans() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;

    let stats = MockStats::rows([("a", 1000), ("b", 1000), ("c", 1000)]).with_ndvs([
        ("a", "x", 10),
        ("a", "y", 10),
        ("b", "u", 10),
        ("b", "v", 10),
    ]);
    let pair = inner_join(
        scan("a", &["x", "y", "z"]),
        scan("b", &["u", "v"]),
        vec![(col("x"), col("u")), (col("y"), col("v"))],
    );
    let root = inner_join(pair, scan("c", &["k"]), vec![(col("z"), col("k"))]);
    let trace = RefCell::new(JoinTrace::default());
    JoinReorder::LOCAL
        .search(root, Some(&stats), Some(&trace))
        .unwrap();
    let trace = trace.into_inner();
    let pair = trace.subsets.iter().find(|s| s.mask == 3).unwrap();
    let (domain, _, _) =
        goose_ir::stats::composite_join_domain(&[(10., 10.), (10., 10.)], 1000., 1000.);
    let expected_ir = goose_ir::stats::estimate_join_cardinality_with_ndvs(
        CardinalityEstimate {
            est_rows: 1000.,
            base_rows: 1000.,
        },
        CardinalityEstimate {
            est_rows: 1000.,
            base_rows: 1000.,
        },
        JoinType::Inner,
        2,
        &[(Some(10), Some(10)), (Some(10), Some(10))],
        None,
    )
    .est_rows;
    assert_eq!(pair.cost_rows, Some(1000. * (1000. / domain)));
    assert_eq!(pair.cost_rows.unwrap().round(), expected_ir.round());
}

#[test]
fn selective_bridge_precedes_many_to_many_join() {
    use goose_ir::DataType;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    let stats = MockStats::rows([("a", 10000), ("b", 10000), ("c", 1)]).with_ndvs(vec![
        ("a", "k", 1),
        ("b", "k", 1),
        ("a", "x", 10000),
        ("c", "x", 1),
    ]);
    let [ak, ax, bk, cx] = ["k", "x", "k", "x"].map(|name| bound_field(name, DataType::Int64));
    let ac = join(
        bound_scan("a", &[&ak, &ax], vec![]),
        bound_scan("c", &[&cx], vec![]),
        JoinType::Cross,
        vec![],
        Some(col_ref(&ax).lt(col_ref(&cx))),
    );
    let root = inner_join(
        ac.clone(),
        bound_scan("b", &[&bk], vec![]),
        vec![(col_ref(&ak), col_ref(&bk))],
    );
    let (out, _) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
    assert_subtree(&out, &ac);
}

#[test]
fn deferred_root_filter_requires_every_referenced_key() {
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::lit;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;
    let ab = join(
        scan("a", &["a"]),
        scan("b", &["b"]),
        JoinType::Cross,
        vec![],
        None,
    );
    let missing = binary(lit(1_i64), BinaryOp::IntDiv, col("missing")).eq(lit(1_i64));
    let root = join(
        ab,
        scan("c", &["c"]),
        JoinType::Inner,
        vec![(col("a"), col("c"))],
        Some(missing),
    );
    let (out, changed) = JoinReorder::LOCAL.search(root.clone(), None, None).unwrap();
    assert!(!changed);
    assert_eq!(out, root);
}

#[test]
fn only_the_root_join_can_defer_a_fallible_residual() {
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::binary;
    use goose_ir::lit;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::join;
    let [a, b, c, x, y] = ["a", "b", "c", "x", "y"].map(|name| bound_field(name, DataType::Int64));
    let reciprocal = |expr| binary(lit(1_i64), BinaryOp::IntDiv, expr).eq(lit(1_i64));
    for lower in [true, false] {
        let ab = join(
            bound_scan("a", &[&a], vec![]),
            bound_scan("b", &[&b], vec![]),
            JoinType::Cross,
            vec![],
            lower.then(|| reciprocal(col_ref(&a) - col_ref(&a))),
        );
        let projected = LogicalPlan::Project {
            input: Box::new(ab.clone()),
            exprs: vec![col_ref(&b), col_ref(&a)],
            schema: Schema::new(vec![y.clone(), x.clone()]),
        };
        let predicate = if lower {
            col_ref(&y).lt(col_ref(&c))
        } else {
            reciprocal(col_ref(&x) - col_ref(&y))
        };
        let root = join(
            projected,
            bound_scan("c", &[&c], vec![]),
            JoinType::Inner,
            vec![(col_ref(&x), col_ref(&c))],
            Some(predicate),
        );
        let (out, changed) = JoinReorder::LOCAL.search(root.clone(), None, None).unwrap();
        if lower {
            assert_eq!(out.schema(), root.schema());
            assert_subtree(&out, &ab);
            continue;
        }
        assert!(changed);
        assert_eq!(out.schema(), root.schema());
        let LogicalPlan::Project { input, .. } = &out else {
            panic!("{}", out.display_tree())
        };
        let LogicalPlan::Filter { predicate, input } = input.as_ref() else {
            panic!("{}", out.display_tree())
        };
        assert_eq!(*predicate, reciprocal(col_ref(&a) - col_ref(&b)));
        assert!(matches!(
            input.as_ref(),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Cross),
                ..
            }
        ));
    }
}

#[test]
fn later_equalities_cannot_delay_a_selective_product() {
    use goose_ir::DataType;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;

    let stats = MockStats::rows([("a", 10_000), ("b", 10_000), ("c", 2), ("d", 2)]).with_ndvs([
        ("a", "k", 1),
        ("a", "x", 10_000),
        ("b", "ka", 1),
        ("b", "kc", 1),
        ("c", "k", 1),
        ("c", "t", 2),
    ]);
    let [ak, x, ka, kc, ck, t, d] =
        ["k", "x", "ka", "kc", "k", "t", "d"].map(|n| bound_field(n, DataType::Int64));
    for (kind, attached) in [
        (JoinType::Cross, true),
        (JoinType::Inner, true),
        (JoinType::Cross, false),
    ] {
        let predicate = col_ref(&x).lt(col_ref(&t));
        let ac = join(
            bound_scan("a", &[&ak, &x], vec![]),
            bound_scan("c", &[&ck, &t], vec![]),
            kind,
            vec![],
            attached.then(|| predicate.clone()),
        );
        let ac = if attached { ac } else { filter(ac, predicate) };
        let bd = join(
            bound_scan("b", &[&ka, &kc], vec![]),
            bound_scan("d", &[&d], vec![]),
            JoinType::Cross,
            vec![],
            None,
        );
        let root = inner_join(
            ac.clone(),
            bd,
            vec![(col_ref(&ak), col_ref(&ka)), (col_ref(&ck), col_ref(&kc))],
        );
        let (out, _) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
        assert_subtree(&out, &ac);
    }
}

#[test]
fn floating_division_never_requests_integer_statistics() {
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::binary;
    use goose_ir::cast;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::join;

    let [ak, x, y, bk, threshold] =
        ["k", "x", "y", "k", "threshold"].map(|name| bound_field(name, DataType::Int64));
    let a = bound_scan("a", &[&ak, &x, &y], vec![]);
    let b = bound_scan("b", &[&bk, &threshold], vec![]);
    let stats = CountingStats {
        interval: Some((1, 10)),
        calls: AtomicUsize::new(0),
    };
    let div = binary(col_ref(&x), BinaryOp::Div, col_ref(&y));
    assert_eq!(div.get_type(), DataType::Float64);
    let ctes = HashMap::new();
    let bounds = goose_optimizer::test_utils::algebra::BoundLookup::new(Some(&stats), &ctes);
    let casted = cast(div.clone(), DataType::Int64);
    let nested = col_ref(&x) + casted.clone();
    for expr in [&div, &casted, &nested] {
        assert!(!expr_supports_numeric_bound(expr, &a.schema_ref(), false));
        assert_eq!(
            expr_numeric_bound(expr, &a.schema_ref(), false, &|i| bounds.column(&a, i)),
            None
        );
        assert_eq!(stats.calls.load(Ordering::Relaxed), 0);
    }
    let bad = casted.clone().lt(col_ref(&threshold));
    let good = (col_ref(&x) + col_ref(&y)).lt(col_ref(&threshold));
    for filter in [
        bad.clone(),
        col_ref(&threshold).lt(casted.clone()),
        nested.lt(col_ref(&threshold)),
        good.clone().and(bad.clone()),
        good.or(bad),
    ] {
        let root = join(
            a.clone(),
            b.clone(),
            JoinType::Inner,
            vec![(col_ref(&ak), col_ref(&bk))],
            Some(filter),
        );
        let (out, changed) = JoinReorder::LOCAL
            .search(root.clone(), Some(&stats), None)
            .unwrap();
        assert!(!changed);
        assert_eq!(out, root);
        assert_eq!(stats.calls.load(Ordering::Relaxed), 0);
    }
    let supported = (col_ref(&x) + col_ref(&y), col_ref(&bk));
    let unsupported = cast(
        binary(col_ref(&bk), BinaryOp::Div, col_ref(&threshold)),
        DataType::Int64,
    );
    for (on, filter) in [
        (vec![(supported.0.clone(), unsupported.clone())], None),
        (
            vec![supported.clone(), (col_ref(&ak), unsupported.clone())],
            None,
        ),
        (vec![supported], Some(col_ref(&ak).lt(unsupported))),
    ] {
        let root = join(a.clone(), b.clone(), JoinType::Inner, on, filter);
        let (out, changed) = JoinReorder::LOCAL
            .search(root.clone(), Some(&stats), None)
            .unwrap();
        assert!(!changed);
        assert_eq!(out, root);
        assert_eq!(stats.calls.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn selective_product_can_move_through_measured_one_to_one_edges() {
    use goose_ir::DataType;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;

    let [ak, x, ck, t, ka, kc] =
        ["k", "x", "k", "t", "ka", "kc"].map(|n| bound_field(n, DataType::Int64));
    let rows = [("a", 10_000), ("b", 10_000), ("c", 10_000)];
    let ndvs = [
        ("a", "k", 10_000),
        ("b", "ka", 10_000),
        ("c", "k", 10_000),
        ("b", "kc", 10_000),
    ];
    for attached in [true, false] {
        let p = col_ref(&x).lt(col_ref(&t));
        let ac = join(
            bound_scan("a", &[&ak, &x], vec![]),
            bound_scan("c", &[&ck, &t], vec![]),
            JoinType::Cross,
            vec![],
            attached.then(|| p.clone()),
        );
        let ac = if attached { ac } else { filter(ac, p) };
        let root = inner_join(
            ac,
            bound_scan("b", &[&ka, &kc], vec![]),
            vec![(col_ref(&ak), col_ref(&ka)), (col_ref(&ck), col_ref(&kc))],
        );
        // With only the first two domains the C-B step is blind.
        // Knowing C.k suffices even without B.kc.
        for (domains, accept) in [
            (&ndvs[..0], false),
            (&ndvs[..2], false),
            (&ndvs[..3], true),
            (&ndvs[..4], true),
            (&[ndvs[0], ndvs[2]], true),
            (&[ndvs[1], ndvs[3]], true),
        ] {
            let stats = MockStats::rows(rows).with_ndvs(domains.to_vec());
            let trace = RefCell::new(JoinTrace::default());
            let (out, changed) = JoinReorder::LOCAL
                .search(root.clone(), Some(&stats), Some(&trace))
                .unwrap();
            let report = trace.into_inner().text;
            assert_eq!(out.schema(), root.schema());
            if accept {
                assert!(changed, "{report}");
                let tree = out.display_tree();
                assert!(!tree.contains("Join (Cross)"), "{tree}");
                assert_eq!(tree.matches("Join (Inner)").count(), 2);
                assert!(tree.contains("filter=(x < t)"), "{tree}");
                assert!(report.contains("accepted=true"), "{report}");
            } else {
                assert_eq!(out, root);
                assert!(report.contains("unknown bridge multiplicity"), "{report}");
            }
        }
    }
}

#[test]
fn unrelated_equality_does_not_connect_an_early_residual() {
    use goose_ir::DataType;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::bound_field;
    use goose_optimizer::test_utils::bound_scan;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;

    let stats = MockStats::rows([("a", 10_000), ("b", 10_000), ("c", 2), ("d", 2), ("e", 1)])
        .with_ndvs([
            ("a", "k", 1),
            ("a", "y", 1),
            ("a", "x", 10_000),
            ("b", "ka", 1),
            ("b", "kc", 1),
            ("c", "k", 1),
            ("c", "t", 2),
            ("e", "y", 1),
        ]);
    let [ak, ay, x, ck, t, ey, ka, kc, d] =
        ["k", "y", "x", "k", "t", "y", "ka", "kc", "d"].map(|n| bound_field(n, DataType::Int64));
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let ce = cross(
        bound_scan("c", &[&ck, &t], vec![]),
        bound_scan("e", &[&ey], vec![]),
    );
    let left = join(
        bound_scan("a", &[&ak, &ay, &x], vec![]),
        ce,
        JoinType::Inner,
        vec![(col_ref(&ay), col_ref(&ey))],
        Some(col_ref(&x).lt(col_ref(&t))),
    );
    // Also check the connected variant: only the original boundary can
    // identify the bridge when the final graph has no singleton.
    for disconnected in [false, true] {
        let b = bound_scan("b", &[&ka, &kc], vec![]);
        let right = if disconnected {
            cross(b, bound_scan("d", &[&d], vec![]))
        } else {
            b
        };
        let root = inner_join(
            left.clone(),
            right,
            vec![(col_ref(&ak), col_ref(&ka)), (col_ref(&ck), col_ref(&kc))],
        );
        let trace = RefCell::new(JoinTrace::default());
        let (out, _) = JoinReorder::LOCAL
            .search(root.clone(), Some(&stats), Some(&trace))
            .unwrap();
        let report = trace.into_inner().text;
        // The opaque alternative may reverse build and probe or defer D.
        assert_eq!(out.schema(), root.schema());
        assert_subtree(&out, &left);
        assert_eq!(
            report.matches("opaque bridge baseline").count(),
            1,
            "{report}"
        );
    }
}

#[test]
fn disconnected_rewrite_must_be_strictly_cheaper() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;
    let stats = MockStats::rows([("a", 1), ("b", 1), ("c", 1)]);
    let ab = join(
        scan("a", &["a"]),
        scan("b", &["b"]),
        JoinType::Cross,
        vec![],
        None,
    );
    let root = inner_join(ab, scan("c", &["c"]), vec![(col("a"), col("c"))]);
    let trace = RefCell::new(JoinTrace::default());
    let (out, changed) = JoinReorder::LOCAL
        .search(root.clone(), Some(&stats), Some(&trace))
        .unwrap();
    assert!(!changed);
    assert_eq!(out, root);
    assert!(trace.into_inner().text.contains("accepted=false"));
}

#[test]
fn directional_cost_uses_the_strongest_measured_endpoint() {
    let input = || JoinCost {
        work: 0.,
        rows: CardinalityEstimate {
            base_rows: 10_000.,
            est_rows: 10_000.,
        },
    };
    let pairs = |keys: &[(Option<u64>, Option<u64>)]| {
        input().join(input(), JoinType::Inner, keys).rows.est_rows
    };
    assert_eq!(pairs(&[(Some(1), None)]), 100_000_000.);
    assert_eq!(pairs(&[(None, Some(1))]), 100_000_000.);
    assert_eq!(pairs(&[(None, None), (None, Some(10_000))]), 10_000.);
    assert_eq!(pairs(&[(Some(10_000), None), (Some(1), Some(1))]), 10_000.);
}

#[test]
fn redundant_equality_cannot_subsidize_delaying_a_bridge() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let n = 10_000;
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let ac = filter(
        cross(scan("a", &["ak", "ax"]), scan("c", &["ck", "ct"])),
        col("ax").lt(col("ct")),
    );
    let be = inner_join(
        scan("b", &["ka", "bid"]),
        scan("e", &["ec", "eid"]),
        vec![(col("bid"), col("eid"))],
    );
    for d_rows in [10 * n, 100 * n] {
        let stats = MockStats::rows([("a", n), ("b", n), ("c", 1), ("d", d_rows), ("e", n)])
            .with_ndvs([
                ("a", "ak", 1),
                ("c", "ck", 1),
                ("b", "ka", 1),
                ("e", "ec", 1),
                ("b", "bid", n),
                ("e", "eid", n),
                ("d", "did", d_rows),
            ]);
        for redundant in [false, true] {
            let mut on = vec![
                (col("ak"), col("ka")),
                (col("ck"), col("ec")),
                (col("did"), col("eid")),
            ];
            if redundant {
                on.push((col("did"), col("bid")));
            }
            let root = inner_join(cross(ac.clone(), scan("d", &["did"])), be.clone(), on);
            let trace = RefCell::new(JoinTrace::default());
            let (out, changed) = JoinReorder::LOCAL
                .search(root.clone(), Some(&stats), Some(&trace))
                .unwrap();
            let report = trace.into_inner().text;
            assert!(changed, "{report}");
            assert_eq!(out.schema(), root.schema());
            assert!(report.contains("preferred=opaque"), "{report}");
            assert_eq!(
                report.matches("opaque bridge baseline").count(),
                1,
                "{report}"
            );
            assert_eq!(
                out.display_tree().matches("Join (Cross)").count(),
                1,
                "{report}"
            );
            assert_subtree(&out, &ac);
        }
    }
}

#[test]
fn selective_side_join_reduces_a_filtered_product() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let n = 10_000;
    let stats =
        MockStats::rows([("a", n), ("c", n), ("b", 1)]).with_ndvs([("a", "ak", n), ("b", "bk", 1)]);
    let a = scan("a", &["ak", "ax"]);
    let b = scan("b", &["bk"]);
    let c = scan("c", &["ct"]);
    let ak = col_ref(a.schema().field(0));
    let ax = col_ref(a.schema().field(1));
    let bk = col_ref(b.schema().field(0));
    let ct = col_ref(c.schema().field(0));
    let predicate = ax.lt(ct);
    let ac = filter(
        join(a.clone(), c.clone(), JoinType::Cross, vec![], None),
        predicate.clone(),
    );
    let ctes = HashMap::new();
    let estimates = HashMap::new();
    let cost = |p: &LogicalPlan| join_plan_cost(p, Some(&stats), &ctes, &estimates);
    assert_eq!(
        cost(&ac).work,
        join_step_work(10_000., 10_000., 100_000_000.)
    );
    assert_eq!(
        cost(&ac).rows.est_rows,
        100_000_000. * estimate_predicate_selectivity(&predicate)
    );
    assert_eq!(join_domain(&ac, &ak, Some(&stats), &ctes), Some(n));
    let on = vec![(ak, bk)];
    let root = inner_join(ac, b.clone(), on.clone());
    let trace = RefCell::new(JoinTrace::default());
    let (out, changed) = JoinReorder::LOCAL
        .search(root.clone(), Some(&stats), Some(&trace))
        .unwrap();
    let report = trace.into_inner().text;
    assert!(changed, "{report}");
    assert_eq!(out.schema(), root.schema());
    assert!(report.contains("preferred=flattened"), "{report}");
    assert!(cost(&out).work * 1000. < cost(&root).work);
    assert_eq!(
        report.matches("opaque bridge baseline").count(),
        1,
        "{report}"
    );
    let ab = inner_join(a, b, on);
    let expected = filter(join(ab, c, JoinType::Cross, vec![], None), predicate);
    assert_subtree(&out, &expected);
}

#[test]
fn unrelated_product_savings_cannot_pay_for_a_delayed_bridge() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let predicate = col("ax").lt(col("ct"));
    let n = 10_000;
    let d_rows = (10. * n as f64 / estimate_predicate_selectivity(&predicate)).ceil() as u64;
    let stats = MockStats::rows([("a", n), ("b", n), ("c", 1), ("d", d_rows)]).with_ndvs([
        ("a", "ak", 1),
        ("b", "ka", 1),
        ("b", "kc", 1),
        ("c", "ck", 1),
        ("b", "bid", n),
        ("d", "d", d_rows),
        ("d", "ak", d_rows),
    ]);
    let ac = join(
        scan("a", &["ak", "ax"]),
        scan("c", &["ck", "ct"]),
        JoinType::Cross,
        vec![],
        Some(predicate),
    );
    for connected in [false, true] {
        // D is either disconnected or attached to B by a unique key.
        // Its projection can also hide the same unbound key as A.ak.
        let mut baseline = None;
        for d in [
            scan("d", &["d"]),
            goose_optimizer::test_utils::project_named(scan("d", &["ak"]), vec![(col("ak"), "d")]),
        ] {
            let mut on = vec![(col("ak"), col("ka")), (col("ck"), col("kc"))];
            if connected {
                on.push((col("d"), col("bid")));
            }
            let root = inner_join(
                join(ac.clone(), d, JoinType::Cross, vec![], None),
                scan("b", &["ka", "kc", "bid"]),
                on,
            );
            let trace = RefCell::new(JoinTrace::default());
            let (out, _) = JoinReorder::LOCAL
                .search(root, Some(&stats), Some(&trace))
                .unwrap();
            let report = trace.into_inner().text;
            assert_eq!(
                report.matches("opaque bridge baseline").count(),
                1,
                "{report}"
            );
            assert_eq!(
                out.display_tree().matches("Join (Cross)").count(),
                if connected { 1 } else { 2 },
                "{report}"
            );
            assert_subtree(&out, &ac);
            let work = report
                .lines()
                .find(|l| l.starts_with("bridge work "))
                .unwrap();
            assert_eq!(
                baseline.get_or_insert_with(|| work.to_owned()),
                work,
                "{report}"
            );
        }
    }
}

#[test]
fn rejected_bridge_still_optimizes_the_independent_child() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let n = 10_000;
    let stats = MockStats::rows([("a", n), ("c", n), ("x", n), ("y", n), ("z", n)]).with_ndvs([
        ("x", "xk", n),
        ("y", "yk", n),
        ("z", "zx", n),
        ("z", "zy", n),
    ]);
    let ac = join(
        scan("a", &["ak", "ax"]),
        scan("c", &["ck", "ct"]),
        JoinType::Cross,
        vec![],
        Some(col("ax").lt(col("ct"))),
    );
    let xy = join(
        scan("x", &["xk", "xa", "xc"]),
        scan("y", &["yk"]),
        JoinType::Cross,
        vec![],
        None,
    );
    let right = inner_join(
        xy,
        scan("z", &["zx", "zy"]),
        vec![(col("xk"), col("zx")), (col("yk"), col("zy"))],
    );
    let root = inner_join(
        ac.clone(),
        right,
        vec![(col("ak"), col("xa")), (col("ck"), col("xc"))],
    );
    let schema = root.schema();
    let trace = RefCell::new(JoinTrace::default());
    let (out, changed) = JoinReorder::LOCAL
        .search(root, Some(&stats), Some(&trace))
        .unwrap();
    let report = trace.into_inner().text;
    assert!(report.contains("unknown bridge multiplicity"), "{report}");
    assert!(changed, "{report}");
    assert_eq!(out.schema(), schema);
    assert_subtree(&out, &ac);
    let tree = out.display_tree();
    assert_eq!(tree.matches("Join (Cross)").count(), 1, "{tree}");
    assert_eq!(tree.matches("Join (Inner)").count(), 3, "{tree}");
}

#[test]
fn opaque_retry_can_hide_the_only_equality() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let stats = MockStats::rows([
        ("a", 100),
        ("b", 100),
        ("c", 100),
        ("d", 10),
        ("e", 1_000_000),
    ])
    .with_ndvs([("a", "aid", 100), ("b", "bid", 100)]);
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let t = inner_join(
        scan("a", &["aid", "ax"]),
        scan("b", &["bid"]),
        vec![(col("aid"), col("bid"))],
    );
    let h = filter(cross(t, scan("c", &["ct"])), col("ax").lt(col("ct")));
    let d = scan("d", &["dk"]);
    let e = scan("e", &["ek"]);
    let root = cross(h.clone(), cross(d.clone(), e.clone()));
    let trace = RefCell::new(JoinTrace::default());
    let (out, changed) = JoinReorder::LOCAL
        .search(root.clone(), Some(&stats), Some(&trace))
        .unwrap();
    let report = trace.into_inner().text;
    assert!(changed && report.contains("preferred=opaque"), "{report}");
    assert_eq!(out.schema(), root.schema());
    assert_subtree(&out, &cross(cross(d, h), e));
}

#[test]
fn nested_bridges_are_priced_independently() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let stats = MockStats::rows([
        ("a", 100_000),
        ("c", 1),
        ("d", 1_000_000),
        ("b", 1_000),
        ("u", 2),
    ])
    .with_ndvs([("d", "did", 1_000_000), ("b", "bid", 1_000)]);
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let h = filter(
        cross(scan("a", &["ax", "ay", "ak"]), scan("c", &["ct"])),
        col("ax").lt(col("ct")),
    );
    let d = scan("d", &["did", "dt"]);
    let b = scan("b", &["bid"]);
    let predicate = col("ay").lt(col("dt"));
    let on = vec![(col("did"), col("bid"))];
    let db = inner_join(d.clone(), b.clone(), on.clone());
    // The extra equality has no measured endpoint. Only the inner
    // bridge crosses it, so the outer bridge can still benefit from D-B.
    for unknown in [false, true] {
        let left = if unknown {
            inner_join(h.clone(), scan("u", &["uk"]), vec![(col("ak"), col("uk"))])
        } else {
            h.clone()
        };
        let y = filter(cross(left.clone(), d.clone()), predicate.clone());
        let root = inner_join(y, b.clone(), on.clone());
        let trace = RefCell::new(JoinTrace::default());
        let (out, changed) = JoinReorder::LOCAL
            .search(root.clone(), Some(&stats), Some(&trace))
            .unwrap();
        let report = trace.into_inner().text;
        assert!(changed, "{report}");
        assert_eq!(out.schema(), root.schema());
        assert_eq!(
            report.contains("unknown bridge multiplicity"),
            unknown,
            "{report}"
        );
        assert_eq!(
            report.matches("opaque bridge baseline").count(),
            3,
            "{report}"
        );
        assert_subtree(&out, &filter(cross(db.clone(), left), predicate.clone()));
    }
}

#[test]
fn opaque_bridge_keeps_the_optimized_projected_input() {
    use goose_ir::lit;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let stats = MockStats::rows([
        ("p", 100_000),
        ("q", 10_000),
        ("r", 1),
        ("c", 1),
        ("b", 1_000),
    ])
    .with_ndvs([
        ("p", "pid", 100_000),
        ("r", "rid", 1),
        ("q", "qk", 1),
        ("b", "bk", 1),
    ]);
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let p = scan("p", &["pid"]);
    let q = scan("q", &["qk", "qx"]);
    let r = scan("r", &["rid"]);
    let on = vec![(col("pid"), col("rid"))];
    let x = goose_optimizer::test_utils::project_named(
        inner_join(cross(p.clone(), q), r.clone(), on.clone()),
        vec![(col("qk"), "qk"), (col("qx"), "qx"), (lit(1_i64), "dummy")],
    );
    let c = scan("c", &["ct"]);
    let h = |input| filter(cross(input, c.clone()), col("qx").lt(col("ct")));
    let root = inner_join(
        h(x.clone()),
        scan("b", &["bk"]),
        vec![(col("qk"), col("bk"))],
    );
    let trace = RefCell::new(JoinTrace::default());
    let (out, changed) = JoinReorder::LOCAL
        .search(root.clone(), Some(&stats), Some(&trace))
        .unwrap();
    let report = trace.into_inner().text;
    assert!(changed, "{report}");
    assert_eq!(out.schema(), root.schema());
    assert_subtree(&out, &inner_join(p, r, on));
    let (optimized_x, _) = JoinReorder::LOCAL.search(x, Some(&stats), None).unwrap();
    assert_subtree(&out, &h(optimized_x));
    assert!(report.contains("preferred=opaque"), "{report}");
}

#[test]
fn admission_cannot_use_a_delay_without_a_baseline() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let n = 10_000;
    let stats =
        MockStats::rows([("a", n), ("b", n), ("c", n)]).with_ndvs([("a", "ak", n), ("c", "ck", n)]);
    let ac = join(
        scan("a", &["ak", "ax"]),
        scan("c", &["ck", "ct"]),
        JoinType::Cross,
        vec![],
        Some(col("ax").lt(col("ct"))),
    );
    let root = inner_join(
        ac,
        scan("b", &["ka", "kc"]),
        vec![(col("ak"), col("ka")), (col("ck"), col("kc"))],
    );
    let trace = RefCell::new(JoinTrace::default());
    // The flattened tree qualifies for admission, but the protected two-input
    // tree cannot supply the required three base-table inputs.
    let out = JoinReorder::admission_shape_with_trace(&root, &stats, Some(&trace));
    let report = trace.into_inner().text;
    assert!(out.is_none(), "{report}");
    assert!(report.contains("missing bridge baseline"), "{report}");
}

#[test]
fn protected_trial_cannot_win_with_unmeasured_delay() {
    let nodes = std::array::from_fn::<_, 3, _>(|_| goose_optimizer::test_utils::scan("t", &["k"]));
    let candidate = |mask: u8| Candidate {
        plan: nodes[0].clone(),
        guard_cost: true,
        delayed: nodes
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, node)| std::ptr::from_ref(node))
            .collect(),
        unknown: PlanNodes::new(),
    };
    let result = select_bridges(candidate(0b111), 100.0, |protected| {
        let mut mask = 0u8;
        for (i, node) in nodes.iter().enumerate() {
            if protected.contains(&std::ptr::from_ref(node)) {
                mask |= 1 << i;
            }
        }
        Ok(match mask {
            // Protecting bridge 0 still delays bridge 2, whose {0, 2} baseline was not measured.
            0b001 => Some((candidate(0b100), 90.0)),
            _ => None,
        })
    })
    .unwrap();
    assert!(result.is_none());
}

#[test]
fn sibling_bridges_keep_both_selective_products() {
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;
    let n = 10_000;
    let stats = MockStats::rows([("a", n), ("b", n), ("c", 1), ("d", 1)])
        .with_ndvs([("a", "ak", 1), ("b", "bk", 1)]);
    let ac = filter(
        join(
            scan("a", &["ak", "ax"]),
            scan("c", &["ct"]),
            JoinType::Cross,
            vec![],
            None,
        ),
        col("ax").lt(col("ct")),
    );
    let bd = filter(
        join(
            scan("b", &["bk", "bx"]),
            scan("d", &["dt"]),
            JoinType::Cross,
            vec![],
            None,
        ),
        col("bx").lt(col("dt")),
    );
    let root = inner_join(ac.clone(), bd.clone(), vec![(col("ak"), col("bk"))]);
    let trace = RefCell::new(JoinTrace::default());
    let (out, _) = JoinReorder::LOCAL
        .search(root.clone(), Some(&stats), Some(&trace))
        .unwrap();
    let report = trace.into_inner().text;
    assert_eq!(out.schema(), root.schema());
    assert_subtree(&out, &ac);
    assert_subtree(&out, &bd);
    assert_eq!(
        report.matches("opaque bridge baseline nodes=2").count(),
        1,
        "{report}"
    );
}

#[test]
fn rejected_products_visit_each_projected_input_once() {
    use goose_ir::lit;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    struct Visits(AtomicUsize);
    impl StatisticsProvider for Visits {
        fn table_stats(&self, table: &str) -> Option<TableStatistics> {
            assert!(self.0.fetch_add(1, Ordering::Relaxed) < 5000);
            Some(TableStatistics {
                num_rows: Some(Estimate::Exact {
                    value: if table == "x" { 100 } else { 1 },
                    source: Provenance::Catalog,
                }),
                ..Default::default()
            })
        }

        fn column_distinct_count(&self, _: &str, _: &str) -> Option<u64> {
            self.0.fetch_add(1, Ordering::Relaxed);
            None
        }
    }
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let optimize = |depth: usize, change: bool| {
        let mut plan = scan("x", &["x"]);
        let p = scan("p", &["p"]);
        let r = scan("r", &["r"]);
        let pr = inner_join(p.clone(), r.clone(), vec![(col("p"), col("r"))]);
        if change {
            plan = inner_join(cross(p, plan), r, vec![(col("p"), col("r"))]);
        }
        for i in 0..depth {
            let ab = inner_join(
                scan(&format!("a{i}"), &["ak"]),
                scan(&format!("b{i}"), &["bk"]),
                vec![(col("ak"), col("bk"))],
            );
            plan = cross(
                ab,
                goose_optimizer::test_utils::project_named(plan, vec![(lit(1_i64), "dummy")]),
            );
        }
        let stats = Visits(AtomicUsize::new(0));
        let trace = RefCell::new(JoinTrace::default());
        let (out, changed) = JoinReorder::LOCAL
            .search(plan.clone(), Some(&stats), Some(&trace))
            .unwrap();
        assert_eq!(out.schema(), plan.schema());
        assert_eq!(changed, change);
        if change {
            assert_subtree(&out, &pr);
        }
        let report = trace.into_inner().text;
        assert_eq!(report.matches("accepted=false").count(), depth, "{report}");
        stats.0.load(Ordering::Relaxed)
    };
    for change in [false, true] {
        let short = optimize(10, change);
        let long = optimize(20, change);
        assert!(long <= 2 * short, "{short} -> {long} statistics lookups");
    }
}

#[test]
fn proven_unique_aggregate_leaf_suppresses_unknown_key_multiplicity_risk() {
    use goose_ir::AggFunc;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::lit;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;

    struct RowOnlyStats;
    impl StatisticsProvider for RowOnlyStats {
        fn table_stats(&self, table: &str) -> Option<TableStatistics> {
            let rows = match table {
                "customer" => 750_000,
                "orders" => 7_500_000,
                "lineitem" => 30_000_000,
                _ => return None,
            };
            Some(TableStatistics {
                num_rows: Some(Estimate::Exact {
                    value: rows,
                    source: Provenance::Catalog,
                }),
                ..Default::default()
            })
        }
    }

    let customer = scan("customer", &["c_custkey"]);
    let orders = scan("orders", &["o_orderkey", "o_custkey"]);
    let lineitem = scan("lineitem", &["l_orderkey", "l_quantity"]);
    let agg_expr = Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![col("l_quantity")],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
    };
    let agg_schema = Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, true),
        Field::new("sum_qty", DataType::Int64, true),
    ]);
    let lineitem_agg = filter(
        LogicalPlan::Aggregate {
            input: Box::new(lineitem),
            group_exprs: vec![col("l_orderkey")],
            aggr_exprs: vec![agg_expr],
            grouping_sets: vec![],
            default_groups: vec![],
            schema: agg_schema,
        },
        col("sum_qty").gt(lit(300_i64)),
    );

    // Initial order joins (customer, orders) before lineitem_agg. Without proven uniqueness
    // on `l_orderkey`, `orders JOIN lineitem_agg` gets a higher unknown-multiplicity risk
    // than `orders JOIN customer`, trapping the join in `((orders, customer), lineitem_agg)`.
    let co = inner_join(
        customer,
        orders.clone(),
        vec![(col("c_custkey"), col("o_custkey"))],
    );
    let root = goose_ir::test_support::bind_test_plan(inner_join(
        co,
        lineitem_agg.clone(),
        vec![(col("o_orderkey"), col("l_orderkey"))],
    ));

    let trace = RefCell::new(JoinTrace::default());
    let (out, changed) = JoinReorder::LOCAL
        .search(root, Some(&RowOnlyStats), Some(&trace))
        .unwrap();
    let report = trace.into_inner().text;
    assert!(
        changed,
        "expected JoinReorder to join orders with unique aggregate leaf first:\n{report}"
    );
    assert!(
        !report.contains("join estimate basis=0 mask=6 "),
        "unique aggregate pair (mask=6) must not carry unknown-key-multiplicity risk:\n{report}"
    );
    assert!(
        report.contains("chosen tree=((1,2),0)") || report.contains("chosen tree=((2,1),0)"),
        "expected orders and lineitem_agg to join before customer:\n{report}\n{out:?}"
    );
}
