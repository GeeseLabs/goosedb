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

//! Unit and execution-parity tests for the `PHY-6b` `PlanMemo`-backed physical
//! search engine (`search.rs`), `OrderReq` elision, `Union` branch coordination,
//! zero-stacking enforcers, and structured `PhysicalPlannerTrace`.

use std::collections::HashMap;
use std::sync::Arc;

use goose_distributed::Coordinator;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::planner::PhysicalCteDef;
use goose_exec::test_utils::planner::PhysicalSearchEngine;
use goose_exec::test_utils::planner::RequiredProps;
use goose_exec::test_utils::planner::properties::DeliveredDist;
use goose_exec::test_utils::planner::properties::PhysicalLayout;
use goose_exec::test_utils::planner::properties::derive_delivered;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::memo::PlanMemo;
use goose_ir::next_column_id;
use goose_ir::test_support::bind_test_plan;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::size::PlanSizer;

fn bound_field(name: &str, dt: DataType) -> (Field, ColumnId) {
    let id = next_column_id();
    (Field::new(name, dt, true).with_id(id), id)
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
        .collect()
}

fn mem_table(
    name: &str,
    col_names: &[&str],
    cols: Vec<Vec<i64>>,
) -> (Schema, Arc<dyn TableSource>) {
    let fields: Vec<Field> = col_names
        .iter()
        .map(|n| Field::new(*n, DataType::Int64, false).with_id(next_column_id()))
        .collect();
    let schema = Schema::new(fields);
    let vectors: Vec<Vector> = cols
        .into_iter()
        .map(|vals| {
            let scalars: Vec<ScalarValue> = vals.into_iter().map(ScalarValue::Int64).collect();
            Vector::from_scalars(&DataType::Int64, &scalars).unwrap()
        })
        .collect();
    let batch = RowVector::new(Arc::new(schema.clone()), vectors).unwrap();
    let src = Arc::new(MemoryTableSource::new(name, schema.clone(), vec![batch]));
    (schema, src)
}

#[test]
fn memo_caches_large_inline_values_and_deep_trees_without_cloning() {
    let cfg = ExecutionConfig::default();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // 1. Large inline Values (> 64 KiB payload) are cached by O(1) PlanId without copying.
    let (f_v, _) = bound_field("v", DataType::Utf8);
    let big_schema = Schema::new(vec![f_v]);
    let big_values = LogicalPlan::Values {
        schema: big_schema.clone(),
        rows: vec![vec![ScalarValue::Utf8("x".repeat(70_000))]],
    };
    let dup_union = LogicalPlan::Union {
        inputs: vec![big_values.clone(), big_values],
        schema: big_schema,
    };
    let mut memo = PlanMemo::new();
    let (_, trace) = planner
        .plan_with_memo_and_trace(&dup_union, &mut memo, 1)
        .unwrap();
    assert!(
        trace.cache_hits >= 1,
        "expected O(1) PlanId cache hit on duplicate 70 KiB Values branch:\n{trace}"
    );

    // 2. Large > 128-node subtree is also cached by PlanId (no 128-node cloning cutoff).
    let (f_k, _) = bound_field("k", DataType::Int64);
    let k_schema = Schema::new(vec![f_k.clone()]);
    let make_leaf = |n: i64| LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Values {
            schema: k_schema.clone(),
            rows: vec![vec![ScalarValue::Int64(n)]],
        }),
        predicate: binary(col_ref(&f_k), BinaryOp::GtEq, lit(0i64)),
    };
    let large_subtree = LogicalPlan::Union {
        inputs: (0..70).map(make_leaf).collect(), // 141 nodes (> 128-node legacy cutoff)
        schema: k_schema.clone(),
    };
    let dup_large = LogicalPlan::Union {
        inputs: vec![large_subtree.clone(), large_subtree],
        schema: k_schema,
    };
    let (_, large_trace) = planner.plan_with_trace(&dup_large, 1).unwrap();
    assert!(
        large_trace.cache_hits >= 1,
        "expected PlanId cache hit on duplicate 141-node subtree:\n{large_trace}"
    );
}

#[test]
fn search_budget_falls_back_deterministically_and_records_trace() {
    let cfg = ExecutionConfig::default();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let (f_k, _) = bound_field("k", DataType::Int64);
    let schema = Schema::new(vec![f_k.clone()]);
    let branch = |n: usize| LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(LogicalPlan::Values {
                schema: schema.clone(),
                rows: vec![
                    vec![ScalarValue::Int64(30)],
                    vec![ScalarValue::Int64(10)],
                    vec![ScalarValue::Int64(20)],
                ],
            }),
            exprs: vec![SortExpr::new(col_ref(&f_k), true, false)],
        }),
        skip: 0,
        fetch: Some(n),
    };
    let query = LogicalPlan::Union {
        inputs: vec![branch(1), branch(2), branch(3), branch(2)],
        schema,
    };

    let run_budgeted = |budget: usize| {
        let mut memo = PlanMemo::new();
        let mut sizes = PlanSizer::new(&catalog);
        let mut engine = PhysicalSearchEngine::new(&planner, &mut memo, &mut sizes, 1, true)
            .with_max_states(budget);
        let winner = engine
            .optimize_root(&query, &RequiredProps::any(1))
            .unwrap();
        let stats = engine.stats();
        let trace = engine.into_trace().unwrap();
        ((*winner.plan).clone(), stats, trace)
    };

    let (plan1, stats1, trace1) = run_budgeted(2);
    let (plan2, stats2, trace2) = run_budgeted(2);
    assert_eq!(plan1.display_tree(), plan2.display_tree());
    assert_eq!(trace1.to_string(), trace2.to_string());
    assert_eq!(stats1, stats2);
    assert!(
        stats1.budget_fallbacks >= 1,
        "expected budget fallback when max_states=2"
    );
    assert!(
        trace1.to_string().contains("GreedyFallback"),
        "expected GreedyFallback in trace:\n{trace1}"
    );
    let (batches, _) = Coordinator::execute(&plan1, &cfg, &catalog).unwrap();
    let rows = collect_rows(&batches);
    assert_eq!(rows.len(), 1 + 2 + 3 + 2);
}

#[test]
fn order_req_elides_redundant_sort_over_unpartitioned_window_and_project_filter() {
    let (t_schema, t_src) = mem_table(
        "t",
        &["a", "b"],
        vec![vec![30, 10, 20, 10], vec![1, 2, 3, 4]],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("t".into(), t_src)]);
    let f_a = t_schema.field(0).clone();
    let f_b = t_schema.field(1).clone();
    let (f_rn, _) = bound_field("rn", DataType::Int64);
    let win_schema = Schema::new(vec![f_a.clone(), f_b.clone(), f_rn.clone()]);
    let window_expr = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![],
        order_by: vec![SortExpr::new(col_ref(&f_a), true, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };

    // Window(ORDER BY a ASC) -> Filter(b > 1) -> Project(a AS x, rn) -> Sort(x ASC)
    let (f_x, _) = bound_field("x", DataType::Int64);
    let (f_out_rn, _) = bound_field("out_rn", DataType::Int64);
    let proj_schema = Schema::new(vec![f_x.clone(), f_out_rn.clone()]);
    let logical = LogicalPlan::Sort {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Window {
                    input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", t_schema))),
                    window_exprs: vec![window_expr],
                    partition_limit: None,
                    schema: win_schema,
                }),
                predicate: binary(col_ref(&f_b), BinaryOp::Gt, lit(1i64)),
            }),
            exprs: vec![col_ref(&f_a), col_ref(&f_rn)],
            schema: proj_schema,
        }),
        exprs: vec![SortExpr::new(col_ref(&f_x), true, false)],
    };

    for workers in [1usize, 4] {
        let cfg = if workers == 1 {
            ExecutionConfig::default()
        } else {
            ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedInProcess {
                num_workers: workers,
            })
        };
        let planner = PhysicalPlanner::new(&cfg, &catalog);
        let (plan, trace) = planner.plan_with_trace(&logical, workers).unwrap();
        let tree = plan.display_tree();
        assert!(
            !tree.contains("SortExec"),
            "workers={workers} should elide redundant SortExec above unpartitioned Window:\n{tree}\n{trace}"
        );
        assert!(
            trace.to_string().contains("Sort(Elided)"),
            "expected Sort(Elided) in trace:\n{trace}"
        );
        plan.verify_for_workers(workers).unwrap();

        let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        let rows = collect_rows(&batches);
        assert_eq!(rows.len(), 3);
        let a_vals: Vec<i64> = rows
            .iter()
            .map(|r| match r[0] {
                ScalarValue::Int64(v) => v,
                _ => panic!("expected Int64"),
            })
            .collect();
        assert_eq!(a_vals, vec![10, 10, 20]);
    }
}

#[test]
fn order_req_elides_sort_for_single_row_infallible_but_preserves_fallible_error() {
    let cfg = ExecutionConfig::default();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let (f_x, _) = bound_field("x", DataType::Int64);
    let schema = Schema::new(vec![f_x.clone()]);
    let one_zero = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![ScalarValue::Int64(0)]],
    };

    // Infallible sort key over 1-row Values -> SortExec is elided.
    let infallible_sort = LogicalPlan::Sort {
        input: Box::new(one_zero.clone()),
        exprs: vec![SortExpr::new(col_ref(&f_x), true, false)],
    };
    let plan_ok = planner.plan(&infallible_sort).unwrap();
    assert!(
        !plan_ok.display_tree().contains("SortExec"),
        "expected SortExec elided on 1-row Values:\n{}",
        plan_ok.display_tree()
    );

    // Fallible sort key `1 / x` over 1-row Values with x=0 -> MUST keep SortExec so
    // division by zero is still raised at runtime.
    let fallible_sort = LogicalPlan::Sort {
        input: Box::new(one_zero),
        exprs: vec![SortExpr::new(
            binary(lit(1i64), BinaryOp::IntDiv, col_ref(&f_x)),
            true,
            false,
        )],
    };
    let plan_err = planner.plan(&fallible_sort).unwrap();
    assert!(
        plan_err.display_tree().contains("SortExec"),
        "expected SortExec retained for fallible key on 1-row Values:\n{}",
        plan_err.display_tree()
    );
    assert!(Coordinator::execute(&plan_err, &cfg, &catalog).is_err());
}

#[test]
fn union_branch_coordination_compares_aligned_branches_vs_post_union_exchange() {
    // Branch 1: large grouped table (1000 rows) naturally hash-partitioned on k1 when
    // requested; Branch 2: tiny table (2 rows). Under Window(PARTITION BY k),
    // AlignedBranches aligns only the tiny branch (avoiding shuffling the large branch),
    // whereas two plain scans pick LocalOptimal (1 post-union exchange instead of 2).
    let big_k: Vec<i64> = (0..1000).collect();
    let big_v: Vec<i64> = (0..1000).map(|i| i * 2).collect();
    let (big_schema, big_src) = mem_table("big", &["k", "v"], vec![big_k, big_v]);
    let (tiny_schema, tiny_src) = mem_table("tiny", &["k", "v"], vec![vec![1, 2], vec![10, 20]]);
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("big".into(), big_src), ("tiny".into(), tiny_src)]);

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // Case A: Union of two plain scans under Window(PARTITION BY k) -> LocalOptimal wins
    // (1 single ShuffleExchangeExec above Union instead of 2 below Union).
    let (u_k, _) = bound_field("k", DataType::Int64);
    let (u_v, _) = bound_field("v", DataType::Int64);
    let u_schema = Schema::new(vec![u_k.clone(), u_v.clone()]);
    let (f_rn, _) = bound_field("rn", DataType::Int64);
    let win_schema = Schema::new(vec![u_k.clone(), u_v.clone(), f_rn]);
    let scan_union_win = bind_test_plan(LogicalPlan::Window {
        input: Box::new(LogicalPlan::Union {
            inputs: vec![
                LogicalPlan::TableScan(TableScanSpec::new("big", big_schema.clone())),
                LogicalPlan::TableScan(TableScanSpec::new("tiny", tiny_schema.clone())),
            ],
            schema: u_schema.clone(),
        }),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(&u_k)],
            order_by: vec![SortExpr::new(col_ref(&u_v), true, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        schema: win_schema.clone(),
    });
    let (scan_plan, scan_trace) = planner.plan_with_trace(&scan_union_win, 4).unwrap();
    let scan_tree = scan_plan.display_tree();
    assert_eq!(
        scan_tree.matches("ShuffleExchangeExec: Hash").count(),
        1,
        "two plain scans under Union should emit 1 post-union shuffle:\n{scan_tree}\n{scan_trace}"
    );
    scan_plan.verify_for_workers(4).unwrap();

    // Case B: Branch 1 is already Hash-partitioned by Aggregate(GROUP BY k, v) (which
    // naturally aligns on k when requested) and Branch 2 is a tiny scan.
    let big_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "big",
            big_schema.clone(),
        ))),
        group_exprs: vec![col_ref(big_schema.field(0)), col_ref(big_schema.field(1))],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: big_schema.clone(),
    };
    let asym_union_win = bind_test_plan(LogicalPlan::Window {
        input: Box::new(LogicalPlan::Union {
            inputs: vec![
                big_agg,
                LogicalPlan::TableScan(TableScanSpec::new("tiny", tiny_schema)),
            ],
            schema: u_schema,
        }),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(&u_k)],
            order_by: vec![SortExpr::new(col_ref(&u_v), true, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        schema: win_schema,
    });
    let (asym_plan, asym_trace) = planner.plan_with_trace(&asym_union_win, 4).unwrap();
    asym_plan.verify_for_workers(4).unwrap();
    assert!(
        asym_trace.to_string().contains("Union(AlignedBranches)"),
        "expected Union(AlignedBranches) evaluated in trace:\n{asym_trace}"
    );

    // Execute both local (1w) and distributed (4w) and verify exact row parity.
    let local_cfg = ExecutionConfig::default();
    let local_plan = PhysicalPlanner::new(&local_cfg, &catalog)
        .plan(&asym_union_win)
        .unwrap();
    let mut local_rows = collect_rows(
        &Coordinator::execute(&local_plan, &local_cfg, &catalog)
            .unwrap()
            .0,
    );
    let mut dist_rows = collect_rows(&Coordinator::execute(&asym_plan, &cfg, &catalog).unwrap().0);
    local_rows.sort();
    dist_rows.sort();
    assert_eq!(local_rows, dist_rows);
    assert_eq!(dist_rows.len(), 1002);
}

#[test]
fn plan_with_memo_reuses_caller_memo_and_never_stacks_hash_exchanges() {
    let (schema, src) = mem_table(
        "t",
        &["a", "b"],
        vec![vec![1, 2, 3, 4], vec![10, 20, 30, 40]],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("t".into(), src)]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let (f_rn, _) = bound_field("rn", DataType::Int64);
    let win_schema = Schema::new(vec![schema.field(0).clone(), schema.field(1).clone(), f_rn]);
    let logical = LogicalPlan::Window {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            schema.clone(),
        ))),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(schema.field(0))],
            order_by: vec![SortExpr::new(col_ref(schema.field(1)), true, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        schema: win_schema,
    };

    let mut memo = PlanMemo::new();
    let pre_id = memo.intern(&logical);
    let (plan, trace) = planner
        .plan_with_memo_and_trace(&logical, &mut memo, 4)
        .unwrap();
    assert_eq!(memo.intern(&logical), pre_id);
    let rendered = trace.to_string();
    assert!(
        rendered.contains(&format!("plan#{}", pre_id.as_u32())) && rendered.contains("* [WINNER]"),
        "expected caller PlanId and winner marker in structured trace:\n{rendered}"
    );
    let delivered = derive_delivered(&plan, 4, &Default::default(), None);
    assert!(matches!(
        delivered.dist,
        DeliveredDist::Hash { workers: 4, .. }
    ));

    // Assert zero stacked Exchange nodes anywhere in the planned tree.
    let mut stacked = false;
    plan.visit(&mut |node| {
        if let PhysicalPlan::Exchange { input, .. } = node {
            let mut cur = input.as_ref();
            while let PhysicalPlan::Project { input: inner, .. } = cur {
                cur = inner.as_ref();
            }
            if matches!(cur, PhysicalPlan::Exchange { .. }) {
                stacked = true;
            }
        }
    });
    assert!(!stacked, "found stacked Exchange:\n{}", plan.display_tree());
}

#[test]
fn distributed_values_and_broadcast_join_require_single_gather_before_sort() {
    let (f_x, _) = bound_field("x", DataType::Int64);
    let (f_v, _) = bound_field("v", DataType::Int64);
    let outer_schema = Schema::new(vec![f_x.clone()]);
    let inner_schema = Schema::new(vec![f_v.clone()]);

    // Bare Values / EmptyRelation in a multi-worker plan must deliver Any (not Single),
    // matching StageDag and properties::delivered_distribution.
    let phys_values = PhysicalPlan::Values {
        schema: outer_schema.clone(),
        rows: vec![vec![ScalarValue::Int64(9)], vec![ScalarValue::Int64(1)]],
    };
    assert_eq!(
        derive_delivered(&phys_values, 4, &Default::default(), None).dist,
        DeliveredDist::Any
    );
    let phys_empty = PhysicalPlan::EmptyRelation {
        produce_one_row: true,
        schema: Schema::empty(),
    };
    assert_eq!(
        derive_delivered(&phys_empty, 4, &Default::default(), None).dist,
        DeliveredDist::Any
    );

    // Rollup HashAgg over a hash-exchanged input must not claim preserved Hash distribution.
    let hashed_vals = PhysicalPlan::Exchange {
        input: Box::new(phys_values.clone()),
        partitioning: goose_ir::Partitioning::Hash(vec![col_ref(&f_x)], 4),
    };
    let rollup_agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(hashed_vals),
        group_exprs: vec![col_ref(&f_x)],
        aggr_exprs: vec![],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: goose_exec::HashAggMode::Rollup,
        schema: outer_schema.clone(),
    };
    assert_eq!(
        derive_delivered(&rollup_agg, 4, &Default::default(), None).dist,
        DeliveredDist::Any
    );

    let cfg_1w = ExecutionConfig::default();
    let cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let planner_1w = PhysicalPlanner::new(&cfg_1w, &catalog);
    let planner_4w = PhysicalPlanner::new(&cfg_4w, &catalog);

    // Correlated subquery shape (aggregates.slt:200):
    // Values(9, 1) LEFT JOIN Aggregate(GROUP BY v, COUNT(v) FROM Values(1, 1, 2)) ORDER BY x ASC.
    let (f_cnt, _) = bound_field("cnt", DataType::Int64);
    let agg_schema = Schema::new(vec![f_v.clone(), f_cnt]);
    let inner_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(LogicalPlan::Values {
            schema: inner_schema.clone(),
            rows: vec![
                vec![ScalarValue::Int64(1)],
                vec![ScalarValue::Int64(1)],
                vec![ScalarValue::Int64(2)],
            ],
        }),
        group_exprs: vec![col_ref(&f_v)],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::count(col_ref(&f_v))],
        schema: agg_schema.clone(),
    };
    let join_schema = outer_schema.merge(&agg_schema);
    for asc in [true, false] {
        let logical = bind_test_plan(LogicalPlan::Sort {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(LogicalPlan::Values {
                    schema: outer_schema.clone(),
                    rows: vec![
                        vec![ScalarValue::Int64(9)],
                        vec![ScalarValue::Int64(1)],
                        vec![ScalarValue::Int64(2)],
                    ],
                }),
                right: Box::new(inner_agg.clone()),
                kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Left),
                condition: Some(binary(col_ref(&f_x), BinaryOp::Eq, col_ref(&f_v))),
                schema: join_schema.clone(),
            }),
            exprs: vec![SortExpr::new(col_ref(&f_x), asc, false)],
        });
        let plan_1w = planner_1w.plan_for_workers(&logical, 1).unwrap();
        let plan_4w = planner_4w.plan_for_workers(&logical, 4).unwrap();
        let tree = plan_4w.display_tree();
        assert!(
            tree.contains("SortExec") && tree.contains("ShuffleExchangeExec: Single"),
            "distributed Sort over Values LeftJoin must gather to Single before SortExec:\n{tree}"
        );
        plan_4w.verify_for_workers(4).unwrap();
        let (b1, _) = Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap();
        let (b4, _) = Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap();
        // Exact row-order parity (un-resorted!).
        assert_eq!(collect_rows(&b4), collect_rows(&b1));
    }
}

#[test]
fn distributed_ordering_parity_across_union_partitioned_window_agg_and_cte() {
    let (t_schema, t_src) = mem_table(
        "t",
        &["k", "v"],
        vec![vec![2, 1, 2, 1, 3, 3], vec![30, 20, 10, 40, 5, 15]],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("t".into(), t_src)]);
    let cfg_1w = ExecutionConfig::default();
    let cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let planner_1w = PhysicalPlanner::new(&cfg_1w, &catalog);
    let planner_4w = PhysicalPlanner::new(&cfg_4w, &catalog);

    let f_k = t_schema.field(0).clone();
    let f_v = t_schema.field(1).clone();

    let assert_exact_order_parity =
        |label: &str, logical: LogicalPlan, expect_sort: bool, expect_single: bool| {
            let p1 = planner_1w.plan_for_workers(&logical, 1).unwrap();
            let p4 = planner_4w.plan_for_workers(&logical, 4).unwrap();
            let tree = p4.display_tree();
            assert_eq!(
                tree.contains("SortExec"),
                expect_sort,
                "{label}: unexpected SortExec presence:\n{tree}"
            );
            if expect_single {
                assert!(
                    tree.contains("ShuffleExchangeExec: Single"),
                    "{label}: expected Single gather in 4w plan:\n{tree}"
                );
            }
            p4.verify_for_workers(4).unwrap();
            let (b1, _) = Coordinator::execute(&p1, &cfg_1w, &catalog).unwrap();
            let (b4, _) = Coordinator::execute(&p4, &cfg_4w, &catalog).unwrap();
            assert_eq!(
                collect_rows(&b4),
                collect_rows(&b1),
                "{label}: 1w vs 4w exact row-order mismatch"
            );
        };

    // 1. Partitioned Window (PARTITION BY k ORDER BY v) does NOT deliver global order on v: outer
    //    Sort(v ASC, k ASC) MUST keep Single gather + SortExec.
    let (f_rn, _) = bound_field("rn", DataType::Int64);
    let win_schema = Schema::new(vec![f_k.clone(), f_v.clone(), f_rn.clone()]);
    let partitioned_win_sort = bind_test_plan(LogicalPlan::Sort {
        input: Box::new(LogicalPlan::Window {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t",
                t_schema.clone(),
            ))),
            window_exprs: vec![WindowExpr {
                func: WindowFunc::RowNumber,
                args: vec![],
                partition_by: vec![col_ref(&f_k)],
                order_by: vec![SortExpr::new(col_ref(&f_v), true, false)],
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            }],
            partition_limit: None,
            schema: win_schema,
        }),
        exprs: vec![
            SortExpr::new(col_ref(&f_v), true, false),
            SortExpr::new(col_ref(&f_k), true, false),
        ],
    });
    assert_exact_order_parity("partitioned_window_sort", partitioned_win_sort, true, true);

    // 2. Union(Scan, Values) -> Sort(v ASC, k ASC): must gather Single + SortExec.
    let (u_k, _) = bound_field("k", DataType::Int64);
    let (u_v, _) = bound_field("v", DataType::Int64);
    let u_schema = Schema::new(vec![u_k.clone(), u_v.clone()]);
    let union_vals_sort = bind_test_plan(LogicalPlan::Sort {
        input: Box::new(LogicalPlan::Union {
            inputs: vec![
                LogicalPlan::TableScan(TableScanSpec::new("t", t_schema.clone())),
                LogicalPlan::Values {
                    schema: u_schema.clone(),
                    rows: vec![
                        vec![ScalarValue::Int64(99), ScalarValue::Int64(1)],
                        vec![ScalarValue::Int64(0), ScalarValue::Int64(100)],
                    ],
                },
            ],
            schema: u_schema,
        }),
        exprs: vec![
            SortExpr::new(col_ref(&u_v), true, false),
            SortExpr::new(col_ref(&u_k), true, false),
        ],
    });
    assert_exact_order_parity("union_scan_values_sort", union_vals_sort, true, true);

    // 3. HashAgg(GROUP BY k, SUM(v)) -> Sort(k DESC): hash-partitioned agg must gather Single +
    //    SortExec.
    let (f_sum, _) = bound_field("s", DataType::Int64);
    let agg_schema = Schema::new(vec![f_k.clone(), f_sum]);
    let agg_sort = bind_test_plan(LogicalPlan::Sort {
        input: Box::new(LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t",
                t_schema.clone(),
            ))),
            group_exprs: vec![col_ref(&f_k)],
            grouping_sets: vec![],
            aggr_exprs: vec![goose_ir::sum(col_ref(&f_v))],
            schema: agg_schema,
        }),
        exprs: vec![SortExpr::new(col_ref(&f_k), false, false)],
    });
    assert_exact_order_parity("hash_agg_sort", agg_sort, true, true);

    // 4. WithCtes: unordered Scan CTE -> CteRef -> Sort(v ASC, k ASC) keeps Single + SortExec;
    //    ordered CTE (Sort(v ASC, k ASC)) -> CteRef -> outer Sort(v ASC) elides redundant outer
    //    SortExec.
    let unordered_cte_sort = bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 101,
            plan: LogicalPlan::TableScan(TableScanSpec::new("t", t_schema.clone())),
            materialized: true,
        }],
        body: Box::new(LogicalPlan::Sort {
            input: Box::new(LogicalPlan::CteRef {
                id: 101,
                schema: t_schema.clone(),
            }),
            exprs: vec![
                SortExpr::new(col_ref(&f_v), true, false),
                SortExpr::new(col_ref(&f_k), true, false),
            ],
        }),
    });
    assert_exact_order_parity("unordered_cte_sort", unordered_cte_sort, true, true);

    let ordered_cte_sort = bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 102,
            plan: LogicalPlan::Sort {
                input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "t",
                    t_schema.clone(),
                ))),
                exprs: vec![
                    SortExpr::new(col_ref(&f_v), true, false),
                    SortExpr::new(col_ref(&f_k), true, false),
                ],
            },
            materialized: true,
        }],
        body: Box::new(LogicalPlan::Sort {
            input: Box::new(LogicalPlan::CteRef {
                id: 102,
                schema: t_schema,
            }),
            exprs: vec![SortExpr::new(col_ref(&f_v), true, false)],
        }),
    });
    // Materialized CteRefExec can scan batches across parallel drivers/workers, so outer Sort
    // MUST NOT elide SortExec across a materialized CteRef boundary (2 SortExecs total).
    let p1 = planner_1w.plan_for_workers(&ordered_cte_sort, 1).unwrap();
    let p4 = planner_4w.plan_for_workers(&ordered_cte_sort, 4).unwrap();
    assert_eq!(
        p4.display_tree().matches("SortExec").count(),
        2,
        "materialized CteRef must not elide outer SortExec:\n{}",
        p4.display_tree()
    );
    assert_eq!(
        p4.display_tree()
            .matches("ShuffleExchangeExec: Single")
            .count(),
        2,
        "materialized CteRef must re-gather to Single before outer SortExec:\n{}",
        p4.display_tree()
    );
    p4.verify_for_workers(4).unwrap();
    let (b1, _) = Coordinator::execute(&p1, &cfg_1w, &catalog).unwrap();
    let (b4, _) = Coordinator::execute(&p4, &cfg_4w, &catalog).unwrap();
    assert_eq!(collect_rows(&b4), collect_rows(&b1));
}

#[test]
fn column_demand_prunes_wide_join_widths_and_merges_multi_ref_ctes() {
    let (l_k, _) = bound_field("lk", DataType::Int64);
    let (l_pad1, _) = bound_field("l_pad1", DataType::Utf8);
    let (l_pad2, _) = bound_field("l_pad2", DataType::Utf8);
    let (r_k, _) = bound_field("rk", DataType::Int64);
    let (r_v, _) = bound_field("rv", DataType::Int64);
    let (r_pad, _) = bound_field("r_pad", DataType::Utf8);
    let l_schema = Schema::new(vec![l_k.clone(), l_pad1, l_pad2]);
    let r_schema = Schema::new(vec![r_k.clone(), r_v.clone(), r_pad]);
    let j_schema = l_schema.merge(&r_schema);

    // Project keeps only (lk, rv) out of 6 wide join columns.
    let join_node = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new("l", l_schema))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("r", r_schema))),
        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
        condition: Some(binary(col_ref(&l_k), BinaryOp::Eq, col_ref(&r_k))),
        schema: j_schema.clone(),
    };
    let (out_k, _) = bound_field("ok", DataType::Int64);
    let (out_v, _) = bound_field("ov", DataType::Int64);
    let proj = LogicalPlan::Project {
        input: Box::new(join_node.clone()),
        exprs: vec![col_ref(&l_k), col_ref(&r_v)],
        schema: Schema::new(vec![out_k, out_v]),
    };

    let mut memo = PlanMemo::new();
    let demand = goose_exec::test_utils::planner::ColumnDemand::analyze(&proj, &mut memo);
    let join_id = memo.intern(&join_node);
    let full_bytes = j_schema.nominal_row_bytes();
    let demanded_bytes = demand
        .demanded_row_bytes(join_id, goose_ir::memo::ScopeId::EMPTY, &j_schema)
        .unwrap();
    assert!(
        demanded_bytes < full_bytes,
        "expected pruned join width ({demanded_bytes}B) < full width ({full_bytes}B)"
    );
    assert_eq!(demanded_bytes, 16);
    assert_eq!(
        demand.join_output_projection(&join_node, join_id, goose_ir::memo::ScopeId::EMPTY),
        Some((vec![0], vec![1]))
    );

    // Multi-consumer CTE: ref1 demands slot 0, ref2 demands slot 2 -> CTE def keeps {0, 2}, drops
    // 1.
    let (c0, _) = bound_field("c0", DataType::Int64);
    let (c1, _) = bound_field("c1", DataType::Utf8);
    let (c2, _) = bound_field("c2", DataType::Int64);
    let cte_schema = Schema::new(vec![c0.clone(), c1.clone(), c2.clone()]);
    let cte_scan = LogicalPlan::TableScan(TableScanSpec::new("base", cte_schema.clone()));
    let (u0, _) = bound_field("u0", DataType::Int64);
    let u_schema = Schema::new(vec![u0]);
    let ref1 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::CteRef {
            id: 42,
            schema: cte_schema.clone(),
        }),
        exprs: vec![col_ref(&c0)],
        schema: u_schema.clone(),
    };
    let ref2 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::CteRef {
            id: 42,
            schema: cte_schema.clone(),
        }),
        exprs: vec![col_ref(&c2)],
        schema: u_schema.clone(),
    };
    let with_ctes = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 42,
            plan: cte_scan.clone(),
            materialized: true,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![ref1, ref2],
            schema: u_schema,
        }),
    };
    let mut cte_memo = PlanMemo::new();
    let cte_demand =
        goose_exec::test_utils::planner::ColumnDemand::analyze(&with_ctes, &mut cte_memo);
    let cte_def_id = cte_memo.intern(&cte_scan);
    assert_eq!(
        cte_demand.demanded_slots(cte_def_id, goose_ir::memo::ScopeId::EMPTY),
        Some(&[true, false, true][..])
    );
}

#[test]
fn joint_join_search_traces_candidates_and_elides_post_join_agg_shuffle() {
    let n = 500i64;
    let (f_schema, f_src) = mem_table(
        "fact",
        &["k", "v"],
        vec![(0..n).map(|i| i % 200).collect(), (0..n).collect()],
    );
    let (d_schema, d_src) = mem_table(
        "dim",
        &["dk", "dv"],
        vec![(0..200).collect(), (0..200).map(|i| i * 3).collect()],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("fact".into(), f_src), ("dim".into(), d_src)]);

    let f_k = f_schema.field(0).clone();
    let f_v = f_schema.field(1).clone();
    let d_k = d_schema.field(0).clone();
    let j_schema = f_schema.merge(&d_schema);
    let (f_sum, _) = bound_field("sum_v", DataType::Int64);
    let agg_schema = Schema::new(vec![f_k.clone(), f_sum]);

    let logical = bind_test_plan(LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan(TableScanSpec::new("fact", f_schema))),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("dim", d_schema))),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: Some(binary(col_ref(&f_k), BinaryOp::Eq, col_ref(&d_k))),
            schema: j_schema,
        }),
        group_exprs: vec![col_ref(&f_k)],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::sum(col_ref(&f_v))],
        schema: agg_schema,
    });

    let cfg_1w = ExecutionConfig::default();
    let mut cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w.broadcast_threshold_bytes = 64 * 1024;

    let planner_1w = PhysicalPlanner::new(&cfg_1w, &catalog);
    let planner_4w = PhysicalPlanner::new(&cfg_4w, &catalog);
    let plan_1w = planner_1w.plan_for_workers(&logical, 1).unwrap();
    let (plan_4w, trace_4w) = planner_4w.plan_with_trace(&logical, 4).unwrap();
    let trace_text = trace_4w.to_string();
    assert!(
        trace_text.contains("HashJoin(BroadcastRight)")
            || trace_text.contains("HashJoin(Repartition)"),
        "expected joint join candidates in PhysicalPlannerTrace:\n{trace_text}"
    );
    assert!(
        trace_text.contains("HashAgg("),
        "expected Aggregate strategy label in PhysicalPlannerTrace:\n{trace_text}"
    );
    plan_4w.verify_for_workers(4).unwrap();

    let mut rows_1w = collect_rows(&Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap().0);
    let mut rows_4w = collect_rows(&Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap().0);
    rows_1w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows_4w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(rows_4w, rows_1w);
}

#[test]
fn aggregate_recognizes_equivalence_colocation_for_single_phase_zero_shuffle() {
    // Fact table grouped by (a, b) after Filter(a = b): join partitions by `a`, then
    // Aggregate(GROUP BY b, SUM(v)) recognizes `a = b` via LogicalProperties equivalences
    // and executes single-phase with zero post-join shuffle.
    let n = 400i64;
    let (t_schema, t_src) = mem_table(
        "t",
        &["a", "b", "v"],
        vec![
            (0..n).map(|i| i % 80).collect(),
            (0..n).map(|i| i % 80).collect(),
            (0..n).collect(),
        ],
    );
    let (r_schema, r_src) = mem_table("r", &["rk"], vec![(0..400).map(|i| i % 80).collect()]);
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("t".into(), t_src), ("r".into(), r_src)]);

    let f_a = t_schema.field(0).clone();
    let f_b = t_schema.field(1).clone();
    let f_v = t_schema.field(2).clone();
    let f_rk = r_schema.field(0).clone();
    let j_schema = t_schema.merge(&r_schema);
    let (f_sum, _) = bound_field("sum_v", DataType::Int64);
    let agg_schema = Schema::new(vec![f_b.clone(), f_sum]);

    let logical = bind_test_plan(LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", t_schema))),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("r", r_schema))),
                kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
                condition: Some(binary(col_ref(&f_a), BinaryOp::Eq, col_ref(&f_rk))),
                schema: j_schema,
            }),
            predicate: binary(col_ref(&f_a), BinaryOp::Eq, col_ref(&f_b)),
        }),
        group_exprs: vec![col_ref(&f_b)],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::sum(col_ref(&f_v))],
        schema: agg_schema,
    });

    let cfg_1w = ExecutionConfig::default();
    let mut cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    // Force hash repartition so join delivers Hash([a], 4), not Broadcast.
    cfg_4w.broadcast_threshold_bytes = 0;

    let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&logical, 1)
        .unwrap();
    let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&logical, 4)
        .unwrap();
    let tree = plan_4w.display_tree();
    assert!(
        tree.contains("HashAggExec (Single)"),
        "expected HashAggExec (Single) via `a = b` equivalence colocation:\n{tree}"
    );
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash").count(),
        2,
        "only the 2 join inputs should shuffle (0 post-join agg shuffle):\n{tree}"
    );
    plan_4w.verify_for_workers(4).unwrap();

    let mut rows_1w = collect_rows(&Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap().0);
    let mut rows_4w = collect_rows(&Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap().0);
    rows_1w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows_4w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(rows_4w, rows_1w);
}

#[test]
fn layout_property_cte_hash_keys_require_unambiguous_typed_replay() {
    let catalog = HashMap::new();
    let mut sizes = PlanSizer::new(&catalog);
    let (a, _) = bound_field("a", DataType::Int64);
    let (b, b_id) = bound_field("b", DataType::Int64);
    let hash = |a: &Field, b: &Field| {
        goose_ir::Partitioning::Hash(
            vec![goose_ir::cast(col_ref(b), DataType::Float64), col_ref(a)],
            4,
        )
    };
    let producer = Schema::new(vec![a.clone(), b.clone()]);
    let part = hash(&a, &b);
    for fields in [vec![a.clone()], vec![a.clone(), b.clone(), b.clone()]] {
        // The only missing or ambiguous column is nested inside the cast.
        assert_eq!(
            PhysicalLayout::from_partition(&part, &Schema::new(fields)),
            PhysicalLayout::Any
        );
    }
    sizes.record_cte_partitioning(7, producer.clone(), Some(part.clone()));
    let definition = PhysicalCteDef {
        id: 7,
        plan: PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Values {
                schema: producer,
                rows: vec![],
            }),
            partitioning: part,
        },
    };
    let check = |schema: &Schema, expected: Option<goose_ir::Partitioning>| {
        let partitioning = sizes.cte_partitioning(7, schema);
        assert_eq!(partitioning, expected);
        let plan = PhysicalPlan::WithCtes {
            ctes: vec![definition.clone()],
            body: Box::new(PhysicalPlan::CteRef {
                id: 7,
                schema: schema.clone(),
                partitioning,
            }),
        };
        let delivered = derive_delivered(&plan, 4, &HashMap::new(), None);
        let expected_dist = expected.as_ref().map_or(DeliveredDist::Any, |part| {
            DeliveredDist::from_partitioning(part, schema, None)
        });
        assert_eq!(delivered.dist, expected_dist, "{schema:?}");
        if let Some(part) = expected {
            assert!(PhysicalLayout::from_partition(&part, schema).satisfies(schema, &part, false));
            plan.verify_for_workers(4).unwrap();
        }
    };

    // Reordering retained IDs and fresh CTE aliases both preserve the key.
    let renamed = b.clone().with_qualifier("alias");
    let fresh = Schema::new(vec![
        bound_field("a", DataType::Int64).0,
        bound_field("b", DataType::Int64).0,
    ]);
    check(&fresh, Some(hash(fresh.field(0), fresh.field(1))));
    check(
        &Schema::new(vec![renamed.clone(), a.clone()]),
        Some(hash(&a, &renamed)),
    );
    for fields in [
        vec![a.clone()],
        vec![a.clone(), b, renamed],
        vec![
            fresh.field(0).clone(),
            fresh.field(1).clone().with_id(fresh.field(0).column_id()),
        ],
        vec![a, Field::nullable("b", DataType::Int32).with_id(b_id)],
    ] {
        check(&Schema::new(fields), None);
    }
}

#[test]
fn cte_coordinate_search_pre_partitions_unfiltered_shared_hash_consumers_and_traces() {
    let n = 600i64;
    let (base_schema, base_src) = mem_table(
        "base",
        &["k", "v"],
        vec![(0..n).map(|i| i % 150).collect(), (0..n).collect()],
    );
    let (a_schema, a_src) = mem_table(
        "a",
        &["ak", "av"],
        vec![(0..150).collect(), (0..150).collect()],
    );
    let (b_schema, b_src) = mem_table(
        "b",
        &["bk", "bv"],
        vec![(0..150).collect(), (0..150).collect()],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("base".into(), base_src),
        ("a".into(), a_src),
        ("b".into(), b_src),
    ]);

    let c_schema1 = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(next_column_id()),
        Field::new("v", DataType::Int64, false).with_id(next_column_id()),
    ]);
    let c_schema2 = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(next_column_id()),
        Field::new("v", DataType::Int64, false).with_id(next_column_id()),
    ]);
    let a_k = a_schema.field(0).clone();
    let b_k = b_schema.field(0).clone();
    let j1_schema = c_schema1.merge(&a_schema);
    let j2_schema = c_schema2.merge(&b_schema);
    let out_schema = Schema::new(vec![
        bound_field("k", DataType::Int64).0,
        bound_field("v", DataType::Int64).0,
    ]);

    let j1 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: c_schema1.clone(),
            }),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("a", a_schema))),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: Some(binary(
                col_ref(c_schema1.field(0)),
                BinaryOp::Eq,
                col_ref(&a_k),
            )),
            schema: j1_schema,
        }),
        exprs: vec![col_ref(c_schema1.field(0)), col_ref(c_schema1.field(1))],
        schema: out_schema.clone(),
    };
    let j2 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: c_schema2.clone(),
            }),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("b", b_schema))),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: Some(binary(
                col_ref(c_schema2.field(0)),
                BinaryOp::Eq,
                col_ref(&b_k),
            )),
            schema: j2_schema,
        }),
        exprs: vec![col_ref(c_schema2.field(0)), col_ref(c_schema2.field(1))],
        schema: out_schema.clone(),
    };

    let logical = bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            plan: LogicalPlan::TableScan(TableScanSpec::new("base", base_schema)),
            materialized: true,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![j1, j2],
            schema: out_schema,
        }),
    });

    let cfg_1w = ExecutionConfig::default();
    let mut cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w.broadcast_threshold_bytes = 0;

    let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&logical, 1)
        .unwrap();
    let (plan_4w, trace_4w) = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_with_trace(&logical, 4)
        .unwrap();
    let tree = plan_4w.display_tree();
    let trace_text = trace_4w.to_string();
    assert!(
        trace_text.contains("Cte#1(Natural)") && trace_text.contains("Cte#1(Hash(k))"),
        "expected both Natural and Hash(k) CTE candidates in trace:\n{trace_text}"
    );
    let PhysicalPlan::WithCtes { ctes, .. } = &plan_4w else {
        panic!("expected WithCtes:\n{tree}");
    };
    assert!(
        matches!(
            ctes[0].plan,
            PhysicalPlan::Exchange {
                partitioning: goose_ir::Partitioning::Hash(_, 4),
                ..
            }
        ),
        "expected CTE 1 pre-partitioned by Hash(k, 4):\n{tree}"
    );
    plan_4w.verify_for_workers(4).unwrap();

    let mut rows_1w = collect_rows(&Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap().0);
    let mut rows_4w = collect_rows(&Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap().0);
    rows_1w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows_4w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(rows_4w, rows_1w);
}

#[test]
fn cte_coordinate_search_prefers_materialize_then_shuffle_for_selective_consumers() {
    let n = 800i64;
    let (base_schema, base_src) = mem_table(
        "base",
        &["k", "flag", "v"],
        vec![
            (0..n).map(|i| i % 200).collect(),
            (0..n).map(|i| i % 40).collect(),
            (0..n).collect(),
        ],
    );
    let (a_schema, a_src) = mem_table("a", &["ak"], vec![(0..200).collect()]);
    let (b_schema, b_src) = mem_table("b", &["bk"], vec![(0..200).collect()]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("base".into(), base_src),
        ("a".into(), a_src),
        ("b".into(), b_src),
    ]);

    let c_schema1 = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(next_column_id()),
        Field::new("flag", DataType::Int64, false).with_id(next_column_id()),
        Field::new("v", DataType::Int64, false).with_id(next_column_id()),
    ]);
    let c_schema2 = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(next_column_id()),
        Field::new("flag", DataType::Int64, false).with_id(next_column_id()),
        Field::new("v", DataType::Int64, false).with_id(next_column_id()),
    ]);
    let a_k = a_schema.field(0).clone();
    let b_k = b_schema.field(0).clone();
    let j1_schema = c_schema1.merge(&a_schema);
    let j2_schema = c_schema2.merge(&b_schema);
    let out_schema = Schema::new(vec![
        bound_field("k", DataType::Int64).0,
        bound_field("v", DataType::Int64).0,
    ]);

    let j1 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::CteRef {
                    id: 1,
                    schema: c_schema1.clone(),
                }),
                predicate: binary(
                    col_ref(c_schema1.field(1)),
                    BinaryOp::Eq,
                    goose_ir::lit(goose_ir::ScalarValue::Int64(1)),
                ),
            }),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("a", a_schema))),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: Some(binary(
                col_ref(c_schema1.field(0)),
                BinaryOp::Eq,
                col_ref(&a_k),
            )),
            schema: j1_schema,
        }),
        exprs: vec![col_ref(c_schema1.field(0)), col_ref(c_schema1.field(2))],
        schema: out_schema.clone(),
    };
    let j2 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::CteRef {
                    id: 1,
                    schema: c_schema2.clone(),
                }),
                predicate: binary(
                    col_ref(c_schema2.field(1)),
                    BinaryOp::Eq,
                    goose_ir::lit(goose_ir::ScalarValue::Int64(2)),
                ),
            }),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("b", b_schema))),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: Some(binary(
                col_ref(c_schema2.field(0)),
                BinaryOp::Eq,
                col_ref(&b_k),
            )),
            schema: j2_schema,
        }),
        exprs: vec![col_ref(c_schema2.field(0)), col_ref(c_schema2.field(2))],
        schema: out_schema.clone(),
    };

    let logical = bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            plan: LogicalPlan::TableScan(TableScanSpec::new("base", base_schema)),
            materialized: true,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![j1, j2],
            schema: out_schema,
        }),
    });

    let cfg_1w = ExecutionConfig::default();
    let mut cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w.broadcast_threshold_bytes = 0;

    let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&logical, 1)
        .unwrap();
    let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&logical, 4)
        .unwrap();
    let tree = plan_4w.display_tree();
    let PhysicalPlan::WithCtes { ctes, .. } = &plan_4w else {
        panic!("expected WithCtes:\n{tree}");
    };
    assert!(
        !matches!(ctes[0].plan, PhysicalPlan::Exchange { .. }),
        "selective consumers should prefer materialize-then-filter-then-shuffle (Natural) over pre-partitioning full CTE:\n{tree}"
    );
    plan_4w.verify_for_workers(4).unwrap();

    let mut rows_1w = collect_rows(&Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap().0);
    let mut rows_4w = collect_rows(&Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap().0);
    rows_1w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows_4w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(rows_4w, rows_1w);
}

#[test]
fn cte_coordinate_search_shares_broadcast_through_project_and_guards_non_broadcast_consumer() {
    let (dim_schema, dim_src) = mem_table(
        "dim",
        &["dk", "dv"],
        vec![(0..20).collect(), (0..20).collect()],
    );
    let (f1_schema, f1_src) = mem_table(
        "f1",
        &["k1", "v1"],
        vec![(0..400).map(|i| i % 20).collect(), (0..400).collect()],
    );
    let (f2_schema, f2_src) = mem_table(
        "f2",
        &["k2", "v2"],
        vec![(0..400).map(|i| i % 20).collect(), (0..400).collect()],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("dim".into(), dim_src),
        ("f1".into(), f1_src),
        ("f2".into(), f2_src),
    ]);

    // Case 1: Three consumers are Project(CteRef 1) on join right builds -> shared Broadcast CTE
    // strictly beats 3 individual post-Project broadcasts (even when Project drops 1 of 2 cols).
    let c1_schema = Schema::new(vec![
        bound_field("dk", DataType::Int64).0,
        bound_field("dv", DataType::Int64).0,
    ]);
    let c2_schema = Schema::new(vec![
        bound_field("dk", DataType::Int64).0,
        bound_field("dv", DataType::Int64).0,
    ]);
    let c3_schema = Schema::new(vec![
        bound_field("dk", DataType::Int64).0,
        bound_field("dv", DataType::Int64).0,
    ]);
    let p1_schema = Schema::new(vec![bound_field("pk1", DataType::Int64).0]);
    let p2_schema = Schema::new(vec![bound_field("pk2", DataType::Int64).0]);
    let p3_schema = Schema::new(vec![bound_field("pk3", DataType::Int64).0]);
    let p1 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: c1_schema.clone(),
        }),
        exprs: vec![col_ref(c1_schema.field(0))],
        schema: p1_schema.clone(),
    };
    let p2 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: c2_schema.clone(),
        }),
        exprs: vec![col_ref(c2_schema.field(0))],
        schema: p2_schema.clone(),
    };
    let p3 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: c3_schema.clone(),
        }),
        exprs: vec![col_ref(c3_schema.field(0))],
        schema: p3_schema.clone(),
    };
    let out_schema = Schema::new(vec![
        bound_field("k", DataType::Int64).0,
        bound_field("v", DataType::Int64).0,
    ]);
    let j1_schema = f1_schema.merge(&p1_schema);
    let j2_schema = f2_schema.merge(&p2_schema);
    let j3_schema = f1_schema.merge(&p3_schema);

    let bcast_logical = bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            plan: LogicalPlan::TableScan(TableScanSpec::new("dim", dim_schema.clone())),
            materialized: true,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![
                LogicalPlan::Project {
                    input: Box::new(LogicalPlan::Join {
                        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                            "f1",
                            f1_schema.clone(),
                        ))),
                        right: Box::new(p1),
                        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
                        condition: Some(binary(
                            col_ref(f1_schema.field(0)),
                            BinaryOp::Eq,
                            col_ref(p1_schema.field(0)),
                        )),
                        schema: j1_schema,
                    }),
                    exprs: vec![col_ref(f1_schema.field(0)), col_ref(f1_schema.field(1))],
                    schema: out_schema.clone(),
                },
                LogicalPlan::Project {
                    input: Box::new(LogicalPlan::Join {
                        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                            "f2",
                            f2_schema.clone(),
                        ))),
                        right: Box::new(p2),
                        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
                        condition: Some(binary(
                            col_ref(f2_schema.field(0)),
                            BinaryOp::Eq,
                            col_ref(p2_schema.field(0)),
                        )),
                        schema: j2_schema,
                    }),
                    exprs: vec![col_ref(f2_schema.field(0)), col_ref(f2_schema.field(1))],
                    schema: out_schema.clone(),
                },
                LogicalPlan::Project {
                    input: Box::new(LogicalPlan::Join {
                        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                            "f1",
                            f1_schema.clone(),
                        ))),
                        right: Box::new(p3),
                        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
                        condition: Some(binary(
                            col_ref(f1_schema.field(0)),
                            BinaryOp::Eq,
                            col_ref(p3_schema.field(0)),
                        )),
                        schema: j3_schema,
                    }),
                    exprs: vec![col_ref(f1_schema.field(0)), col_ref(f1_schema.field(1))],
                    schema: out_schema.clone(),
                },
            ],
            schema: out_schema.clone(),
        }),
    });

    let cfg_1w = ExecutionConfig::default();
    let cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&bcast_logical, 1)
        .unwrap();
    let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&bcast_logical, 4)
        .unwrap();
    let tree = plan_4w.display_tree();
    let PhysicalPlan::WithCtes { ctes, body } = &plan_4w else {
        panic!("expected WithCtes:\n{tree}");
    };
    assert!(
        matches!(
            ctes[0].plan,
            PhysicalPlan::Exchange {
                partitioning: goose_ir::Partitioning::Broadcast,
                ..
            }
        ),
        "expected shared Broadcast CTE reused through ProjectExec:\n{tree}"
    );
    assert_eq!(
        body.display_tree().matches("Broadcast").count(),
        0,
        "consumers should reuse pre-broadcast CTE with zero extra Broadcast exchanges:\n{tree}"
    );
    plan_4w.verify_for_workers(4).unwrap();

    let mut rows_1w = collect_rows(&Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap().0);
    let mut rows_4w = collect_rows(&Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap().0);
    rows_1w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows_4w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(rows_4w, rows_1w);

    // Case 2: Self-join (one probe ref, one build ref) MUST NOT pre-broadcast the CTE.
    let s1 = Schema::new(vec![
        bound_field("sk1", DataType::Int64).0,
        bound_field("sv1", DataType::Int64).0,
    ]);
    let s2 = Schema::new(vec![
        bound_field("sk2", DataType::Int64).0,
        bound_field("sv2", DataType::Int64).0,
    ]);
    let sj_schema = s1.merge(&s2);
    let mixed_logical = bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            plan: LogicalPlan::TableScan(TableScanSpec::new("dim", dim_schema)),
            materialized: true,
        }],
        body: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: s1.clone(),
            }),
            right: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: s2.clone(),
            }),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: Some(binary(
                col_ref(s1.field(0)),
                BinaryOp::Eq,
                col_ref(s2.field(0)),
            )),
            schema: sj_schema,
        }),
    });
    let m1 = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&mixed_logical, 1)
        .unwrap();
    let m4 = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&mixed_logical, 4)
        .unwrap();
    let m4_tree = m4.display_tree();
    let PhysicalPlan::WithCtes { ctes, .. } = &m4 else {
        panic!("expected WithCtes:\n{m4_tree}");
    };
    assert!(
        !matches!(
            ctes[0].plan,
            PhysicalPlan::Exchange {
                partitioning: goose_ir::Partitioning::Broadcast,
                ..
            }
        ),
        "mixed probe+build CTE must never be pre-broadcast:\n{m4_tree}"
    );
    m4.verify_for_workers(4).unwrap();

    let mut mr1 = collect_rows(&Coordinator::execute(&m1, &cfg_1w, &catalog).unwrap().0);
    let mut mr4 = collect_rows(&Coordinator::execute(&m4, &cfg_4w, &catalog).unwrap().0);
    mr1.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    mr4.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(mr4, mr1);
}

#[test]
fn asof_mixed_numeric_keys_preserve_total_order_without_incompatible_exchanges() {
    use goose_ir::AsofMatchOp::GtEq;
    use goose_ir::AsofMatchOp::LtEq;
    use goose_ir::ScalarValue::Decimal128;
    use goose_ir::ScalarValue::Float32;
    use goose_ir::ScalarValue::Float64;

    let catalog = HashMap::new();
    let side = |name, key: ScalarValue, times: Vec<ScalarValue>| LogicalPlan::Values {
        schema: Schema::new(vec![
            bound_field(name, key.data_type()).0,
            bound_field(&format!("{name}_time"), times[0].data_type()).0,
        ]),
        rows: times.into_iter().map(|t| vec![key.clone(), t]).collect(),
    };
    for float in [Float32(1.0), Float64(1.0)] {
        let time = |f: f64| {
            if matches!(float, Float32(_)) {
                Float32(f as f32)
            } else {
                Float64(f)
            }
        };
        let left = side(
            "l",
            Decimal128(10, 4, 1),
            vec![time(1.0), time(2.0), time(f64::NAN)],
        );
        let right = side("r", float.clone(), vec![time(1.0), time(f64::NAN)]);
        let (ls, rs) = (left.schema(), right.schema());
        for op in [GtEq, LtEq] {
            let logical = LogicalPlan::Join {
                left: Box::new(left.clone()),
                right: Box::new(right.clone()),
                kind: goose_ir::JoinKind::asof(
                    goose_ir::AsofJoinType::Left,
                    col_ref(ls.field(1)),
                    col_ref(rs.field(1)),
                    op,
                ),
                condition: Some(binary(
                    col_ref(ls.field(0)),
                    BinaryOp::Eq,
                    col_ref(rs.field(0)),
                )),
                schema: ls.merge(&rs),
            };
            for workers in [1, 4] {
                let mut cfg = ExecutionConfig {
                    broadcast_threshold_bytes: 0,
                    ..ExecutionConfig::default()
                };
                if workers > 1 {
                    cfg = cfg.with_execution_mode(ExecutionMode::DistributedInProcess {
                        num_workers: workers,
                    });
                }
                let plan = PhysicalPlanner::new(&cfg, &catalog)
                    .plan_for_workers(&logical, workers)
                    .unwrap();
                plan.verify_for_workers(workers).unwrap();
                let rows = collect_rows(&Coordinator::execute(&plan, &cfg, &catalog).unwrap().0);
                assert_eq!(rows.len(), 3);
                for row in rows {
                    let is_nan = matches!(row[1], Float32(f) if f.is_nan())
                        || matches!(row[1], Float64(f) if f.is_nan());
                    if is_nan {
                        assert!(
                            matches!(row[3], Float32(f) if f.is_nan())
                                || matches!(row[3], Float64(f) if f.is_nan()),
                            "op={op:?} workers={workers} row={row:?}"
                        );
                    } else if row[1] == time(1.0) || (op == GtEq && row[1] == time(2.0)) {
                        assert_eq!(row[3], time(1.0), "op={op:?} workers={workers} row={row:?}");
                    } else {
                        // Under SQL total order (`2.0 <= NaN`), `LtEq` matches `NaN`.
                        assert!(
                            matches!(row[3], Float32(f) if f.is_nan())
                                || matches!(row[3], Float64(f) if f.is_nan()),
                            "op={op:?} workers={workers} row={row:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn asof_cte_isolation_keeps_sibling_cte_and_outer_query_distributed() {
    // `quotes` has duplicate (sym, ts) ties so ASOF build is non-unique and requires
    // `OrderedProducer`. `trades` is a sibling CTE used in a regular distributed join.
    // Fine-grained isolation must keep the outer `WithCtes` and sibling CTE distributed.
    let (quotes_schema, quotes_src) = mem_table(
        "quotes",
        &["q_sym", "q_ts", "px"],
        vec![
            vec![1, 1, 1, 2, 2],
            vec![10, 10, 20, 10, 15],
            vec![100, 105, 110, 200, 210],
        ],
    );
    let (trades_schema, trades_src) = mem_table(
        "trades",
        &["t_sym", "t_ts", "qty"],
        vec![vec![1, 1, 2, 2], vec![12, 25, 11, 20], vec![5, 10, 3, 7]],
    );
    let (extra_schema, extra_src) = mem_table(
        "extra",
        &["e_sym", "tag"],
        vec![vec![1, 2], vec![1000, 2000]],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("quotes".into(), quotes_src),
        ("trades".into(), trades_src),
        ("extra".into(), extra_src),
    ]);

    let q_ref_schema = Schema::new(vec![
        bound_field("rq_sym", DataType::Int64).0,
        bound_field("rq_ts", DataType::Int64).0,
        bound_field("rpx", DataType::Int64).0,
    ]);
    let t_ref_schema = Schema::new(vec![
        bound_field("rt_sym", DataType::Int64).0,
        bound_field("rt_ts", DataType::Int64).0,
        bound_field("rqty", DataType::Int64).0,
    ]);
    let left_join_schema = t_ref_schema.merge(&extra_schema);
    let asof_schema = left_join_schema.merge(&q_ref_schema);

    let probe = LogicalPlan::Join {
        left: Box::new(LogicalPlan::CteRef {
            id: 2,
            schema: t_ref_schema.clone(),
        }),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "extra",
            extra_schema.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
        condition: Some(binary(
            col_ref(t_ref_schema.field(0)),
            BinaryOp::Eq,
            col_ref(extra_schema.field(0)),
        )),
        schema: left_join_schema,
    };

    let logical = bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![
            goose_ir::CteDef {
                id: 1,
                plan: LogicalPlan::TableScan(TableScanSpec::new("quotes", quotes_schema)),
                materialized: true,
            },
            goose_ir::CteDef {
                id: 2,
                plan: LogicalPlan::TableScan(TableScanSpec::new("trades", trades_schema)),
                materialized: true,
            },
        ],
        body: Box::new(LogicalPlan::Join {
            left: Box::new(probe),
            right: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: q_ref_schema.clone(),
            }),
            kind: goose_ir::JoinKind::Asof(Box::new(goose_ir::AsofJoinSpec {
                join_type: goose_ir::AsofJoinType::Inner,
                left_time: col_ref(t_ref_schema.field(1)),
                right_time: col_ref(q_ref_schema.field(1)),
                match_op: goose_ir::AsofMatchOp::GtEq,
            })),
            condition: Some(binary(
                col_ref(t_ref_schema.field(0)),
                BinaryOp::Eq,
                col_ref(q_ref_schema.field(0)),
            )),
            schema: asof_schema,
        }),
    });

    let cfg_1w = ExecutionConfig::default();
    let cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&logical, 1)
        .unwrap();
    let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&logical, 4)
        .unwrap();
    let tree = plan_4w.display_tree();
    assert!(
        matches!(plan_4w, PhysicalPlan::WithCtes { .. }),
        "outer WithCtes must remain distributed instead of whole-block OrderedProducer:\n{tree}"
    );
    assert!(
        tree.contains("OrderedProducerExec") && tree.contains("AsofJoinExec"),
        "expected fine-grained OrderedProducer on ASOF right build:\n{tree}"
    );
    plan_4w.verify_for_workers(4).unwrap();

    let mut rows_1w = collect_rows(&Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap().0);
    let mut rows_4w = collect_rows(&Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap().0);
    rows_1w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows_4w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(rows_4w, rows_1w);
}

#[test]
fn synthetic_rollup_cte_id_does_not_collide_with_outer_cte_zero() {
    let n = 300i64;
    let (t_schema, t_src) = mem_table(
        "sales",
        &["k1", "k2", "k3", "v"],
        vec![
            (0..n).map(|i| i % 50).collect(),
            (0..n).map(|i| i % 10).collect(),
            (0..n).map(|i| i % 5).collect(),
            (0..n).collect(),
        ],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("sales".into(), t_src)]);

    let c_schema = Schema::new(vec![
        bound_field("k1", DataType::Int64).0,
        bound_field("k2", DataType::Int64).0,
        bound_field("k3", DataType::Int64).0,
        bound_field("v", DataType::Int64).0,
    ]);
    let (f_sum, _) = bound_field("sum_v", DataType::Int64);
    let mut f_gid = bound_field("__grouping_id", DataType::Int64).0;
    f_gid.nullable = false;
    let agg_schema = Schema::new(vec![
        c_schema.field(0).clone(),
        c_schema.field(1).clone(),
        c_schema.field(2).clone(),
        f_gid,
        f_sum,
    ]);

    let logical = bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 0,
            plan: LogicalPlan::TableScan(TableScanSpec::new("sales", t_schema)),
            materialized: true,
        }],
        body: Box::new(LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(LogicalPlan::CteRef {
                id: 0,
                schema: c_schema.clone(),
            }),
            group_exprs: vec![
                col_ref(c_schema.field(0)),
                col_ref(c_schema.field(1)),
                col_ref(c_schema.field(2)),
            ],
            grouping_sets: vec![
                goose_ir::GroupingSet {
                    id: 0,
                    keys: vec![0, 1, 2],
                },
                goose_ir::GroupingSet {
                    id: 1,
                    keys: vec![0, 1],
                },
                goose_ir::GroupingSet {
                    id: 2,
                    keys: vec![0],
                },
                goose_ir::GroupingSet {
                    id: 3,
                    keys: vec![],
                },
            ],
            aggr_exprs: vec![goose_ir::sum(col_ref(c_schema.field(3)))],
            schema: agg_schema,
        }),
    });

    let cfg_1w = ExecutionConfig::default();
    let cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&logical, 1)
        .unwrap();
    let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&logical, 4)
        .unwrap();
    plan_4w.verify_for_workers(4).unwrap();

    let mut rows_1w = collect_rows(&Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap().0);
    let mut rows_4w = collect_rows(&Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap().0);
    rows_1w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows_4w.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(rows_4w, rows_1w);
}
