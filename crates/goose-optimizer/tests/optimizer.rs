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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::col;
use goose_ir::lit;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerStage;

#[derive(Default)]
struct MockStats {
    rows: Vec<(&'static str, u64)>,
    ndvs: Vec<(&'static str, &'static str, u64)>,
}

impl MockStats {
    fn rows(rows: impl Into<Vec<(&'static str, u64)>>) -> Self {
        Self {
            rows: rows.into(),
            ..Self::default()
        }
    }

    fn with_ndvs(mut self, ndvs: impl Into<Vec<(&'static str, &'static str, u64)>>) -> Self {
        self.ndvs = ndvs.into();
        self
    }
}

impl StatisticsProvider for MockStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let (_, rows) = self.rows.iter().find(|(name, _)| *name == table)?;
        Some(TableStatistics {
            num_rows: Some(goose_ir::stats::Estimate::Exact {
                value: *rows,
                source: goose_ir::stats::Provenance::Catalog,
            }),
            ..TableStatistics::default()
        })
    }

    fn column_distinct_count(&self, table: &str, column: &str) -> Option<u64> {
        self.ndvs
            .iter()
            .find(|(t, c, _)| *t == table && *c == column)
            .map(|(_, _, ndv)| *ndv)
    }
}

fn inner_join(left: LogicalPlan, right: LogicalPlan, on: Vec<(Expr, Expr)>) -> LogicalPlan {
    let schema = left.schema().merge(&right.schema());
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        schema,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: goose_ir::join_condition(on, None),
    }
}

fn orders_schema() -> Schema {
    Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_custkey", DataType::Int64, false),
        Field::new("o_totalprice", DataType::Float64, false),
        Field::new("o_comment", DataType::Utf8, true),
    ])
}

fn customer_schema() -> Schema {
    Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_mktsegment", DataType::Utf8, false),
        Field::new("c_acctbal", DataType::Float64, false),
    ])
}

#[test]
fn expand_prunes_uniformly_and_pushes_only_invariant_keys() {
    let source = LogicalPlan::TableScan(TableScanSpec::new("orders", orders_schema()));
    let schema = Schema::new(vec![
        Field::new("fixed", DataType::Int64, false),
        Field::new("rolled", DataType::Int64, true),
        Field::new("set_id", DataType::Int64, false),
        Field::new("price", DataType::Float64, true),
    ]);
    let agg = LogicalPlan::Aggregate {
        input: Box::new(source),
        group_exprs: vec![col("o_custkey"), col("o_orderkey")],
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
        aggr_exprs: vec![goose_ir::sum(col("o_totalprice"))],
        default_groups: vec![],
        schema,
    };
    let pred = col("fixed")
        .eq(lit(1_i64))
        .and(col("rolled").gt(lit(1_i64)))
        .and(col("set_id").eq(lit(0_i64)));
    let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(agg),
            predicate: pred,
        }),
        exprs: vec![col("rolled")],
        schema: Schema::new(vec![Field::new("rolled", DataType::Int64, true)]),
    });
    let optimized = Optimizer::new().optimize(plan).unwrap();
    fn find(p: &LogicalPlan) -> Option<&LogicalPlan> {
        if matches!(p, LogicalPlan::Aggregate { .. }) {
            Some(p)
        } else {
            p.children().into_iter().find_map(find)
        }
    }
    let Some(LogicalPlan::Aggregate {
        grouping_sets,
        schema,
        input,
        ..
    }) = find(&optimized)
    else {
        panic!("Aggregate missing")
    };
    assert!(schema.index_of("price").is_none());
    assert!(input.any_expr(&mut |e| e.to_string() == "(o_custkey = 1)"));
    // `set_id = 0` and `rolled > 1` eliminate the NULL grouping set, leaving only the
    // `(o_custkey, o_orderkey)` set so `o_orderkey > 1` safely pushes down to the scan.
    assert_eq!(grouping_sets.len(), 1);
    assert!(input.any_expr(&mut |e| e.to_string() == "(o_orderkey > 1)"));

    // When both grouping sets survive, a predicate referencing a non-invariant key stays above.
    let surviving_pred = col("fixed").eq(lit(1_i64)).and(
        col("rolled")
            .gt(lit(1_i64))
            .or(col("set_id").eq(lit(1_i64))),
    );
    let surviving_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Aggregate {
                input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "orders",
                    Schema::new(vec![
                        Field::new("o_custkey", DataType::Int64, false),
                        Field::new("o_orderkey", DataType::Int64, false),
                        Field::new("o_totalprice", DataType::Float64, false),
                    ]),
                ))),
                group_exprs: vec![col("o_custkey"), col("o_orderkey")],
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
                aggr_exprs: vec![goose_ir::sum(col("o_totalprice"))],
                default_groups: vec![],
                schema: Schema::new(vec![
                    Field::new("fixed", DataType::Int64, false),
                    Field::new("rolled", DataType::Int64, true),
                    Field::new("set_id", DataType::Int64, false),
                    Field::new("price", DataType::Float64, true),
                ]),
            }),
            predicate: surviving_pred,
        }),
        exprs: vec![col("rolled")],
        schema: Schema::new(vec![Field::new("rolled", DataType::Int64, true)]),
    });
    let surviving_opt = Optimizer::new().optimize(surviving_plan).unwrap();
    let Some(LogicalPlan::Aggregate {
        grouping_sets: surviving_sets,
        input: surviving_input,
        ..
    }) = find(&surviving_opt)
    else {
        panic!("Aggregate missing")
    };
    assert_eq!(surviving_sets.len(), 2);
    assert!(
        surviving_input.any_expr(&mut |e| e.to_string() == "(o_custkey = 1)"),
        "surviving_opt:\n{}",
        surviving_opt.display_tree()
    );
    assert!(!surviving_input.any_expr(&mut |e| e.to_string() == "(o_orderkey > 1)"));
}

#[test]
fn test_cost_based_join_reorder_star_schema_and_outer_safety() {
    let stats = MockStats::rows([
        ("lineorder", 6_000_000),
        ("ddate", 2_557),
        ("part", 200_000),
        ("supplier", 2_000),
    ])
    .with_ndvs([
        // Only the filtered supplier qualifies for the FK overlap adjustment.
        ("lineorder", "lo_suppkey", 1_800),
        ("supplier", "s_suppkey", 2_000),
        ("lineorder", "lo_orderdate", 2_557),
        ("ddate", "d_datekey", 2_557),
    ]);

    let lo_s = Schema::new(vec![
        Field::new("lo_orderdate", DataType::Int32, false),
        Field::new("lo_partkey", DataType::Int64, false),
        Field::new("lo_suppkey", DataType::Int64, false),
        Field::new("lo_revenue", DataType::Int64, false),
    ]);
    let dd_s = Schema::new(vec![
        Field::new("d_datekey", DataType::Int32, false),
        Field::new("d_year", DataType::Int32, false),
    ]);
    let p_s = Schema::new(vec![
        Field::new("p_partkey", DataType::Int64, false),
        Field::new("p_brand1", DataType::Utf8, false),
    ]);
    let s_s = Schema::new(vec![
        Field::new("s_suppkey", DataType::Int64, false),
        Field::new("s_region", DataType::Utf8, false),
    ]);

    let lo = LogicalPlan::TableScan(TableScanSpec::new("lineorder", lo_s.clone()));
    let dd = LogicalPlan::TableScan(TableScanSpec::new("ddate", dd_s.clone()));
    let part = LogicalPlan::TableScan(TableScanSpec::new("part", p_s.clone()));
    let supp = LogicalPlan::TableScan(TableScanSpec::new("supplier", s_s.clone()));

    // Original bad order: ((lineorder JOIN unfiltered_ddate) JOIN filtered_part) JOIN
    // filtered_supplier
    let j1 = inner_join(lo, dd, vec![(col("lo_orderdate"), col("d_datekey"))]);
    let j2 = inner_join(j1, part, vec![(col("lo_partkey"), col("p_partkey"))]);
    let j3 = inner_join(j2, supp, vec![(col("lo_suppkey"), col("s_suppkey"))]);
    let top_filter = LogicalPlan::Filter {
        input: Box::new(j3.clone()),
        predicate: col("p_brand1")
            .eq(lit("MFGR#2239"))
            .and(col("s_region").eq(lit("EUROPE"))),
    };
    let proj_schema = Schema::new(vec![
        Field::new("d_year", DataType::Int32, false),
        Field::new("lo_revenue", DataType::Int64, false),
    ]);
    let root = goose_ir::test_support::bind_test_plan(LogicalPlan::Project {
        input: Box::new(top_filter),
        exprs: vec![col("d_year"), col("lo_revenue")],
        schema: proj_schema,
    });
    let proj_schema = root.schema();

    let optimizer = Optimizer::new();
    let no_catalog = optimizer
        .optimize_with_trace_and_stats(root.clone(), None)
        .unwrap();
    let risk_edges = no_catalog
        .join_trace
        .lines()
        .filter(|line| line.starts_with("join estimate "))
        .collect::<Vec<_>>()
        .join("\n");
    insta::assert_snapshot!(
        "star_join_without_statistics",
        format!("{}\n{risk_edges}", no_catalog.plan.display_tree())
    );
    let plain = optimizer
        .optimize_pre_routing(root.clone(), Some(&stats), false)
        .unwrap();
    let plain = optimizer
        .finalize_for_topology(plain, 1, 0, Some(&stats))
        .unwrap();
    assert!(plain.join_trace.is_empty());
    let res = optimizer
        .optimize_with_trace_and_stats(root, Some(&stats))
        .unwrap();
    assert_eq!(
        res.join_trace,
        include_str!("star_join.trace").replace("\r\n", "\n")
    );
    assert!(
        res.join_subsets
            .iter()
            .any(|s| s.cost_rows.is_none() && s.point.is_none())
    );
    assert!(
        res.join_subsets
            .iter()
            .any(|s| s.point.is_some() && s.mask.is_power_of_two())
    );
    assert!(
        res.trace.iter().any(|step| {
            step.stage == OptimizerStage::PostLayout
                && step.rule_name == "ProjectionPruning"
                && step.iteration < optimizer.max_iterations()
        }),
        "join reordering and projection pruning must converge"
    );
    let tree = res.plan.display_tree();
    // Selective supplier and part joins MUST run before unfiltered ddate!
    let pos_supp = tree.find("supplier").unwrap();
    let pos_part = tree.find("part").unwrap();
    let pos_ddate = tree.find("ddate").unwrap();
    assert!(
        pos_supp < pos_ddate && pos_part < pos_ddate,
        "tree:\n{tree}"
    );
    insta::assert_snapshot!("star_join", tree);
    assert_eq!(res.plan.schema(), proj_schema);
}

#[test]
fn test_optimizer_rules_through_sink_preserve_output_and_prune_deep() {
    use goose_ir::ParquetEncoderProfile;
    use goose_ir::SinkFormat;
    use goose_ir::SinkOptions;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let orders = LogicalPlan::TableScan(TableScanSpec::new("orders", orders_schema()));
    let customer = LogicalPlan::TableScan(TableScanSpec::new("customer", customer_schema()));
    let join = inner_join(orders, customer, vec![(col("o_custkey"), col("c_custkey"))]);
    let filtered = LogicalPlan::Filter {
        input: Box::new(join),
        predicate: col("o_totalprice")
            .gt(lit(100.0) + lit(50.0))
            .and(col("c_mktsegment").eq(lit("BUILDING"))),
    };
    let proj_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("c_mktsegment", DataType::Utf8, false),
    ]);
    let proj = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![col("o_orderkey"), col("c_mktsegment")],
        schema: proj_schema.clone(),
    };
    let mut spec = SinkSpec::new(
        "/tmp/sink_out",
        SinkFormat::Parquet,
        SinkWriteMode::Overwrite,
    );
    spec.partition_by = vec!["c_mktsegment".into()];
    spec.options = SinkOptions::new().with_profile(ParquetEncoderProfile::FastQuery);
    let proj = goose_ir::test_support::bind_test_plan(proj);
    let proj_schema = proj.schema();

    let opt = Optimizer::new()
        .optimize_with_trace_and_stats(proj, None)
        .unwrap();
    let tree = spec.display_tree(&opt.plan);
    assert!(
        tree.contains("filters=[(o_totalprice > 150)]"),
        "constant filter must reach orders: {tree}"
    );
    assert!(
        tree.contains("filters=[(c_mktsegment = 'BUILDING')]"),
        "customer filter must reach its scan: {tree}"
    );
    assert!(
        !tree.contains("o_comment") && !tree.contains("c_acctbal"),
        "unused scan columns: {tree}"
    );
    insta::assert_snapshot!("sink_filter_projection", tree);
    assert_eq!(SinkSpec::output_schema().len(), 4);
    // Sink input keeps both projected columns (o_orderkey, c_mktsegment)
    assert_eq!(opt.plan.schema(), proj_schema);
}

#[test]
fn test_join_reorder_seeds_by_estimated_rows_not_raw_base_rows() {
    // `huge` has 10M base rows, but a very selective filter reduces est_rows dramatically below
    // `mid` (500K unfiltered).
    let stats = MockStats::rows([("huge", 10_000_000), ("mid", 500_000), ("tiny", 1_000)]);

    let h_s = Schema::new(vec![
        Field::new("h_k", DataType::Int64, false),
        Field::new("h_a", DataType::Int64, false),
        Field::new("h_b", DataType::Int64, false),
        Field::new("h_c", DataType::Int64, false),
    ]);
    let m_s = Schema::new(vec![
        Field::new("m_k", DataType::Int64, false),
        Field::new("m_t", DataType::Int64, false),
    ]);
    let t_s = Schema::new(vec![Field::new("t_k", DataType::Int64, false)]);

    // Three equality predicates on `huge`: 10_000_000 * 0.05^3 = 1_250 est_rows << 500_000
    // (`mid`)!
    let huge = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "huge",
            h_s.clone(),
        ))),
        predicate: col("h_a")
            .eq(lit(1_i64))
            .and(col("h_b").eq(lit(2_i64)))
            .and(col("h_c").eq(lit(3_i64))),
    };
    let mid = LogicalPlan::TableScan(TableScanSpec::new("mid", m_s.clone()));
    let tiny = LogicalPlan::TableScan(TableScanSpec::new("tiny", t_s.clone()));

    let j1 = inner_join(huge, mid, vec![(col("h_k"), col("m_k"))]);
    let j2 = inner_join(j1, tiny, vec![(col("m_t"), col("t_k"))]);

    let window = goose_ir::WindowExpr {
        func: goose_ir::WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let windowed = LogicalPlan::Window {
        schema: goose_ir::WindowExpr::stage_schema(
            std::slice::from_ref(&window),
            &["rownum"],
            None,
            &j2.schema(),
        )
        .unwrap(),
        window_exprs: vec![window],
        partition_limit: None,
        input: Box::new(j2.clone()),
    };
    let expanded = LogicalPlan::Aggregate {
        group_exprs: vec![col("h_k")],
        grouping_sets: vec![goose_ir::GroupingSet {
            id: 0,
            keys: vec![0],
        }],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("h_k", DataType::Int64, false),
            Field::new("gid", DataType::Int64, false),
        ]),
        input: Box::new(j2.clone()),
    };
    for (name, plan) in [
        ("selective_join_expand", expanded),
        ("selective_join_window", windowed),
        ("selective_join", j2),
    ] {
        let plan = goose_ir::test_support::bind_test_plan(plan);
        let tree = Optimizer::new()
            .optimize_with_stats(plan, Some(&stats))
            .unwrap()
            .display_tree();
        assert!(
            tree.find("TableScan: mid").unwrap() < tree.find("TableScan: huge").unwrap(),
            "join the filtered relation before the unfiltered mid input in execution order: {tree}"
        );
        insta::assert_snapshot!(name, tree);
    }
}

#[test]
fn common_subplans_defers_inner_joins_until_after_join_reorder() {
    use goose_ir::JoinType;

    let stats = MockStats::rows([
        ("fact", 10_000_000),
        ("store", 100),
        ("promo", 1_000),
        ("date_dim", 73_000),
        ("item", 200_000),
    ])
    .with_ndvs([
        ("fact", "f_store_sk", 100),
        ("store", "s_store_sk", 100),
        ("fact", "f_promo_sk", 1_000),
        ("promo", "p_promo_sk", 1_000),
        ("fact", "f_date_sk", 73_000),
        ("date_dim", "d_date_sk", 73_000),
        ("fact", "f_item_sk", 200_000),
        ("item", "i_item_sk", 200_000),
    ]);

    let fact_schema = Schema::new(vec![
        Field::new("f_store_sk", DataType::Int64, false),
        Field::new("f_promo_sk", DataType::Int64, false),
        Field::new("f_date_sk", DataType::Int64, false),
        Field::new("f_item_sk", DataType::Int64, false),
        Field::new("f_price", DataType::Float64, false),
    ]);
    let store_schema = Schema::new(vec![
        Field::new("s_store_sk", DataType::Int64, false),
        Field::new("s_gmt", DataType::Int64, false),
    ]);
    let promo_schema = Schema::new(vec![
        Field::new("p_promo_sk", DataType::Int64, false),
        Field::new("p_flag", DataType::Int64, false),
    ]);
    let date_schema = Schema::new(vec![
        Field::new("d_date_sk", DataType::Int64, false),
        Field::new("d_year", DataType::Int64, false),
        Field::new("d_moy", DataType::Int64, false),
    ]);
    let item_schema = Schema::new(vec![
        Field::new("i_item_sk", DataType::Int64, false),
        Field::new("i_cat", DataType::Int64, false),
    ]);

    let scan = |name: &str, schema: &Schema| {
        LogicalPlan::TableScan(TableScanSpec::new(name, schema.clone()))
    };
    let filtered_store = || scan("store", &store_schema);
    let filtered_promo = || LogicalPlan::Filter {
        input: Box::new(scan("promo", &promo_schema)),
        predicate: col("p_flag").eq(lit(1_i64)),
    };
    let filtered_date = || LogicalPlan::Filter {
        input: Box::new(scan("date_dim", &date_schema)),
        predicate: col("d_year")
            .eq(lit(1998_i64))
            .and(col("d_moy").eq(lit(11_i64))),
    };
    let filtered_item = || LogicalPlan::Filter {
        input: Box::new(scan("item", &item_schema)),
        predicate: col("i_cat").eq(lit(7_i64)),
    };

    // Both branches start with `fact ⋈ store` (unselective), matching DS61's SQL FROM order,
    // before joining selective `date_dim` and `item` (and `promo` on the left branch).
    let promo_join = {
        let j1 = inner_join(
            scan("fact", &fact_schema),
            filtered_store(),
            vec![(col("f_store_sk"), col("s_store_sk"))],
        );
        let j2 = inner_join(
            j1,
            filtered_promo(),
            vec![(col("f_promo_sk"), col("p_promo_sk"))],
        );
        let j3 = inner_join(
            j2,
            filtered_date(),
            vec![(col("f_date_sk"), col("d_date_sk"))],
        );
        inner_join(
            j3,
            filtered_item(),
            vec![(col("f_item_sk"), col("i_item_sk"))],
        )
    };
    let all_join = {
        let j1 = inner_join(
            scan("fact", &fact_schema),
            filtered_store(),
            vec![(col("f_store_sk"), col("s_store_sk"))],
        );
        let j2 = inner_join(
            j1,
            filtered_date(),
            vec![(col("f_date_sk"), col("d_date_sk"))],
        );
        inner_join(
            j2,
            filtered_item(),
            vec![(col("f_item_sk"), col("i_item_sk"))],
        )
    };

    let agg = |input: LogicalPlan, alias: &str| LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::sum(col("f_price"))],
        default_groups: vec![],
        schema: Schema::new(vec![Field::new(alias, DataType::Float64, true)]),
    };

    let left = agg(promo_join, "promotions");
    let right = agg(all_join, "total");
    let schema = Schema::new(vec![
        Field::new("promotions", DataType::Float64, true),
        Field::new("total", DataType::Float64, true),
    ]);
    let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema,
    });

    let opt = Optimizer::new();
    let pre = opt.optimize_pre_routing(plan, Some(&stats), false).unwrap();
    let pre_tree = pre.plan.display_tree();
    assert!(
        !pre_tree.contains("CteScan:"),
        "pre-routing must not freeze shared inner-join prefixes before JoinReorder:\n{pre_tree}"
    );

    let finalized = opt
        .finalize_for_topology(pre, 1, 8 * 1024 * 1024, Some(&stats))
        .unwrap();
    let final_tree = finalized.plan.display_tree();
    assert!(
        final_tree.contains("WithCtes"),
        "post-reorder CommonSubplans should still share the reordered join subtree:\n{final_tree}"
    );
    // The lifted CTE must already include selective `date_dim` and `item` filters
    // rather than materializing the raw 10M-row `fact ⋈ store` prefix.
    let LogicalPlan::WithCtes { ctes, .. } = &finalized.plan else {
        panic!("expected top-level WithCtes:\n{final_tree}");
    };
    let cte_trees: String = ctes
        .iter()
        .map(|c| c.plan.display_tree())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        cte_trees.contains("TableScan: date_dim") && !cte_trees.contains("TableScan: store"),
        "shared CTE should lift the selective post-reorder fact ⋈ date_dim subtree instead of freezing unselective store:\n{cte_trees}"
    );

    // Non-join common subplans (e.g. repeated Aggregates) must still lift pre-routing.
    let dup_agg = LogicalPlan::Aggregate {
        input: Box::new(scan("fact", &fact_schema)),
        group_exprs: vec![col("f_store_sk")],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::sum(col("f_price"))],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("f_store_sk", DataType::Int64, false),
            Field::new("s", DataType::Float64, true),
        ]),
    };
    let union_schema = dup_agg.schema();
    let dup_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Union {
        inputs: vec![dup_agg.clone(), dup_agg],
        schema: union_schema,
    });
    let pre_non_join = opt
        .optimize_pre_routing(dup_plan, Some(&stats), false)
        .unwrap();
    assert!(
        pre_non_join.plan.display_tree().contains("WithCtes"),
        "non-join common subplans must still lift before routing:\n{}",
        pre_non_join.plan.display_tree()
    );
}
