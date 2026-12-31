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

//! Targeted regressions for Perf-Fix-1:
//! 1. Distributed `RightSemi` (Q04 shape) cuts the smaller right side first and pushes cross-stage
//!    Runtime Filters down to the large left scan instead of cutting the large left side without
//!    RF.
//! 2. Small `HashJoin` build subtrees (e.g. `supplier JOIN nation`) keep direct static Broadcast
//!    without low-confidence Hash downgrade, and multi-join probes with catalog/runtime estimates
//!    promote medium builds (`> limit/8`) via `estimate_plan_memory` while preserving unknown-probe
//!    (`None`) decline semantics.
//! 3. Single-node wide-dimension joins (Q10 shape) push eager `HashAgg(Partial)` below the wide
//!    dimension join while preserving `<10%` reduction and selective-dimension negative guards.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use goose_distributed::cluster::Coordinator;
use goose_distributed::cluster::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfileNode;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::planner::BuildSide;
use goose_ir::BinaryOp;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;

use super::rows::make_batch;

fn batch_from_rows(schema: &Schema, rows: &[Vec<ScalarValue>]) -> RowVector {
    let ncols = schema.len();
    let mut cols: Vec<Vec<ScalarValue>> =
        (0..ncols).map(|_| Vec::with_capacity(rows.len())).collect();
    for r in rows {
        for (c, v) in r.iter().enumerate() {
            cols[c].push(v.clone());
        }
    }
    make_batch(schema, cols)
}

fn collect_sorted_rows(schema: &Schema, batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    if batches.is_empty() {
        return Vec::new();
    }
    let combined = RowVector::concat(Arc::new(schema.clone()), batches).unwrap();
    let mut rows: Vec<Vec<ScalarValue>> = (0..combined.num_rows)
        .map(|i| combined.get_row(i))
        .collect();
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows
}

fn binary(left: Expr, op: BinaryOp, right: Expr) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type: DataType::Boolean,
    }
}

fn sum_pruned_row_groups_for_table(node: &ExecutionProfileNode, table: &str) -> u64 {
    let own = if node.operator.contains(table) {
        node.metrics.pruned_row_groups
    } else {
        0
    };
    own + node
        .children
        .iter()
        .map(|c| sum_pruned_row_groups_for_table(c, table))
        .sum::<u64>()
}

#[test]
fn q04_right_semi_pushes_cross_stage_rf_from_smaller_right_to_large_left_tcp() {
    let dir = tempfile::tempdir().unwrap();
    let w_cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut w1 = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        w_cfg.clone(),
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let mut w2 = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        w_cfg,
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let addrs = vec![w1.addr(), w2.addr()];
    let coord = Coordinator::default();

    // Large left table (`lineitem`): 10 row groups of 1,024 rows each (10,240 rows total),
    // sorted by `l_orderkey` so a selective cross-stage RF from `orders` prunes >= 8 RGs.
    let li_schema = Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_commitdate", DataType::Int64, false),
        Field::new("l_receiptdate", DataType::Int64, false),
    ])
    .with_global_ids();
    let li_batches: Vec<RowVector> = (0..10i64)
        .map(|rg| {
            let base = rg * 1_024;
            let rows: Vec<Vec<ScalarValue>> = (0..1_024i64)
                .map(|j| {
                    let k = base + j;
                    vec![
                        ScalarValue::Int64(k),
                        ScalarValue::Int64(10),
                        ScalarValue::Int64(if k % 2 == 0 { 20 } else { 5 }),
                    ]
                })
                .collect();
            batch_from_rows(&li_schema, &rows)
        })
        .collect();
    let li_path = dir.path().join("lineitem_q04.parquet");
    goose_io::write_parquet_file(&li_path, &li_schema, &li_batches, 1_024).unwrap();
    let li_src: Arc<dyn TableSource> =
        Arc::new(goose_io::ParquetTableSource::open("lineitem", vec![li_path]).unwrap());

    // Smaller right table (`orders`): 2,000 rows filtered to `o_orderkey < 200` (only RG 0
    // matches).
    let ord_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_orderpriority", DataType::Utf8, false),
    ])
    .with_global_ids();
    let ord_rows: Vec<Vec<ScalarValue>> = (0..2_000i64)
        .map(|k| {
            vec![
                ScalarValue::Int64(k),
                ScalarValue::Utf8(format!("{}-PRI", (k % 5) + 1)),
            ]
        })
        .collect();
    let ord_src: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
        "orders",
        ord_schema.clone(),
        vec![batch_from_rows(&ord_schema, &ord_rows)],
    ));

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("lineitem".into(), li_src);
    catalog.insert("orders".into(), ord_src);

    let l_orderkey = goose_ir::col_ref(li_schema.field(0));
    let l_commitdate = goose_ir::col_ref(li_schema.field(1));
    let l_receiptdate = goose_ir::col_ref(li_schema.field(2));
    let o_orderkey = goose_ir::col_ref(ord_schema.field(0));
    let left_filtered = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("lineitem", li_schema),
        }),
        predicate: binary(l_commitdate, BinaryOp::Lt, l_receiptdate),
    };
    let right_filtered = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("orders", ord_schema.clone()),
        }),
        predicate: binary(
            o_orderkey.clone(),
            BinaryOp::Lt,
            lit(ScalarValue::Int64(200)),
        ),
    };

    let local_plan = PhysicalPlan::HashJoin {
        left: Box::new(left_filtered.clone()),
        right: Box::new(right_filtered.clone()),
        join_type: JoinType::RightSemi,
        on: vec![(l_orderkey.clone(), o_orderkey.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: ord_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let dist_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(left_filtered),
            partitioning: Partitioning::Hash(vec![l_orderkey.clone()], addrs.len()),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(right_filtered),
            partitioning: Partitioning::Hash(vec![o_orderkey.clone()], addrs.len()),
        }),
        join_type: JoinType::RightSemi,
        on: vec![(l_orderkey, o_orderkey)],
        null_equals_null: vec![false],
        filter: None,
        schema: ord_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };

    let cfg_local = ExecutionConfig::default().with_num_drivers(2);
    let mut cfg_tcp = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    cfg_tcp.aqe_enabled = true;
    // Large enough for `orders` (~8 KiB), smaller than `lineitem` (~240 KiB) so `RightSemi`
    // must cut the smaller right side first and push cross-stage RF to `lineitem`.
    cfg_tcp.aqe_broadcast_join_threshold_bytes = 64 * 1024;

    let (local_batches, _) = coord
        .execute_plan(&local_plan, &cfg_local, &catalog)
        .unwrap();
    let (dist_batches, dist_prof) = coord.execute_plan(&dist_plan, &cfg_tcp, &catalog).unwrap();

    assert_eq!(
        collect_sorted_rows(&ord_schema, &dist_batches),
        collect_sorted_rows(&ord_schema, &local_batches),
        "distributed Q04-shaped RightSemi output mismatch"
    );
    let pruned_rgs: u64 = dist_prof
        .root
        .iter()
        .chain(dist_prof.exchange_profiles.values())
        .map(|node| sum_pruned_row_groups_for_table(node, "lineitem"))
        .sum();
    assert!(
        pruned_rgs >= 8,
        "expected RightSemi cross-stage RF from smaller right (`orders`) to prune >= 8 lineitem row groups, got {pruned_rgs} (profile={dist_prof:?})"
    );

    w1.stop();
    w2.stop();
}

#[test]
fn small_join_subtree_broadcast_preserved_and_unknown_probe_aqe_promotes() {
    // Part A: A small static Broadcast build that is itself a `HashJoin` (`supplier JOIN nation`)
    // must NOT be downgraded to Hash Shuffle when its estimated output is <= broadcast_limit / 4.
    let w_cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut w1 = WorkerNode::start("127.0.0.1:0", w_cfg.clone()).unwrap();
    let mut w2 = WorkerNode::start("127.0.0.1:0", w_cfg).unwrap();
    let addrs = vec![w1.addr(), w2.addr()];
    let coord = Coordinator::default();

    let fact_schema = Schema::new(vec![
        Field::new("fk", DataType::Int64, false),
        Field::new("fv", DataType::Int64, false),
    ])
    .with_global_ids();
    let supp_schema = Schema::new(vec![
        Field::new("sk", DataType::Int64, false),
        Field::new("snk", DataType::Int64, false),
    ])
    .with_global_ids();
    let nat_schema = Schema::new(vec![
        Field::new("nk", DataType::Int64, false),
        Field::new("nname", DataType::Utf8, false),
    ])
    .with_global_ids();
    let fk_col = goose_ir::col_ref(fact_schema.field(0));
    let sk_col = goose_ir::col_ref(supp_schema.field(0));
    let snk_col = goose_ir::col_ref(supp_schema.field(1));
    let nk_col = goose_ir::col_ref(nat_schema.field(0));
    let fact_rows: Vec<Vec<ScalarValue>> = (0..4_000i64)
        .map(|i| vec![ScalarValue::Int64(i % 200), ScalarValue::Int64(i)])
        .collect();
    let supp_rows: Vec<Vec<ScalarValue>> = (0..200i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i % 10)])
        .collect();
    let nat_rows: Vec<Vec<ScalarValue>> = (0..10i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Utf8(format!("N{i}"))])
        .collect();

    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "fact".into(),
        Arc::new(MemoryTableSource::new(
            "fact",
            fact_schema.clone(),
            vec![batch_from_rows(&fact_schema, &fact_rows)],
        )),
    );
    cat.insert(
        "supplier".into(),
        Arc::new(MemoryTableSource::new(
            "supplier",
            supp_schema.clone(),
            vec![batch_from_rows(&supp_schema, &supp_rows)],
        )),
    );
    cat.insert(
        "nation".into(),
        Arc::new(MemoryTableSource::new(
            "nation",
            nat_schema.clone(),
            vec![batch_from_rows(&nat_schema, &nat_rows)],
        )),
    );

    let sub_join_schema = supp_schema.merge(&nat_schema);
    let small_join_subtree = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("supplier", supp_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("nation", nat_schema.clone()),
        }),
        join_type: JoinType::Inner,
        on: vec![(snk_col.clone(), nk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: sub_join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let dist_small_join_subtree = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("supplier", supp_schema),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("nation", nat_schema),
            }),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(snk_col, nk_col)],
        null_equals_null: vec![false],
        filter: None,
        schema: sub_join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let out_schema = fact_schema.merge(&sub_join_schema);
    let local_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact_schema.clone()),
        }),
        right: Box::new(small_join_subtree),
        join_type: JoinType::Inner,
        on: vec![(fk_col.clone(), sk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let dist_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(dist_small_join_subtree),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(fk_col.clone(), sk_col)],
        null_equals_null: vec![false],
        filter: None,
        schema: out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };

    let cfg_local = ExecutionConfig::default().with_num_drivers(2);
    let mut cfg_tcp = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    cfg_tcp.aqe_enabled = true;
    cfg_tcp.aqe_broadcast_join_threshold_bytes = 256 * 1024;

    let (lb, _) = coord.execute_plan(&local_plan, &cfg_local, &cat).unwrap();
    let (db, prof) = coord.execute_plan(&dist_plan, &cfg_tcp, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&out_schema, &db),
        collect_sorted_rows(&out_schema, &lb),
        "small Broadcast join subtree parity mismatch"
    );
    assert_eq!(
        prof.aqe.broadcast_declines, 0,
        "small join subtree (<= limit/4) must not be downgraded to Hash Shuffle"
    );
    assert_eq!(
        prof.aqe.broadcast_promotions, 0,
        "small join subtree should remain direct static Broadcast without Hash roundtrip"
    );

    // Part B: Hash-exchanged build whose runtime size is in `(limit / 8, limit / 2]` joined with
    // a multi-join probe (where `estimated_filter_rows(probe)` returns `None`, so `stage_dag`
    // falls back to `estimate_plan_memory` over catalog + completed exchanges) must promote to
    // Broadcast via `aqe_broadcast_worthwhile` rather than shuffling the larger multi-join probe.
    let fact2_schema = Schema::new(vec![
        Field::new("f2k", DataType::Int64, false),
        Field::new("f2v", DataType::Int64, false),
    ])
    .with_global_ids();
    let fact2_rows: Vec<Vec<ScalarValue>> = (0..400i64)
        .map(|i| vec![ScalarValue::Int64(i % 200), ScalarValue::Int64(i)])
        .collect();
    cat.insert(
        "fact2".into(),
        Arc::new(MemoryTableSource::new(
            "fact2",
            fact2_schema.clone(),
            vec![batch_from_rows(&fact2_schema, &fact2_rows)],
        )),
    );
    let mid_build_schema = Schema::new(vec![
        Field::new("mk", DataType::Int64, false),
        Field::new("mpad", DataType::Utf8, false),
    ])
    .with_global_ids();
    let f2k_col = goose_ir::col_ref(fact2_schema.field(0));
    let mk_col = goose_ir::col_ref(mid_build_schema.field(0));
    // 120 rows * ~64 B ~= 8 KiB: strictly > `32 KiB / 8` (4 KiB) and <= `32 KiB / 2` (16 KiB).
    let mid_build_rows: Vec<Vec<ScalarValue>> = (0..120i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i),
                ScalarValue::Utf8(format!("mid_build_{i:04}_{:040}", i)),
            ]
        })
        .collect();
    cat.insert(
        "mid_build".into(),
        Arc::new(MemoryTableSource::new(
            "mid_build",
            mid_build_schema.clone(),
            vec![batch_from_rows(&mid_build_schema, &mid_build_rows)],
        )),
    );
    let probe_join_schema = fact_schema.merge(&fact2_schema);
    let multi_join_probe = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact2", fact2_schema.clone()),
        }),
        join_type: JoinType::Inner,
        on: vec![(fk_col.clone(), f2k_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: probe_join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let dist_multi_join_probe = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact_schema),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("fact2", fact2_schema),
            }),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(fk_col.clone(), f2k_col)],
        null_equals_null: vec![false],
        filter: None,
        schema: probe_join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let mid_out_schema = probe_join_schema.merge(&mid_build_schema);
    let mid_local = PhysicalPlan::HashJoin {
        left: Box::new(multi_join_probe),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("mid_build", mid_build_schema.clone()),
        }),
        join_type: JoinType::Inner,
        on: vec![(fk_col.clone(), mk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: mid_out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let mid_dist = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(dist_multi_join_probe),
            partitioning: Partitioning::Hash(vec![fk_col.clone()], addrs.len()),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("mid_build", mid_build_schema),
            }),
            partitioning: Partitioning::Hash(vec![mk_col.clone()], addrs.len()),
        }),
        join_type: JoinType::Inner,
        on: vec![(fk_col, mk_col)],
        null_equals_null: vec![false],
        filter: None,
        schema: mid_out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let mut cfg_mid = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    cfg_mid.aqe_enabled = true;
    cfg_mid.aqe_broadcast_join_threshold_bytes = 32 * 1024;

    let (mid_lb, _) = coord.execute_plan(&mid_local, &cfg_local, &cat).unwrap();
    let (mid_db, mid_prof) = coord.execute_plan(&mid_dist, &cfg_mid, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&mid_out_schema, &mid_db),
        collect_sorted_rows(&mid_out_schema, &mid_lb),
        "unknown-probe AQE Broadcast promotion parity mismatch"
    );
    assert!(
        mid_prof.aqe.broadcast_promotions >= 1,
        "expected build in (limit/8, limit/2] with unknown multi-join probe to promote to Broadcast, got {:?}",
        mid_prof.aqe
    );

    // Part C (P1 OOM guard): A small-left + large-filtered-right `HashJoin` build subtree
    // (`dim_small(20)` JOIN `fact_big(10_000, filtered)`) MUST still be treated as
    // low-confidence by `is_low_confidence_broadcast_build` (never bypassing AQE into static
    // Broadcast), so when the right filter actually passes many rows (> `broadcast_limit`) AQE
    // declines Broadcast and safely executes Hash Shuffle with exact parity.
    let small_dim_schema = Schema::new(vec![
        Field::new("sdk", DataType::Int64, false),
        Field::new("sdv", DataType::Int64, false),
    ])
    .with_global_ids();
    let big_right_schema = Schema::new(vec![
        Field::new("brk", DataType::Int64, false),
        Field::new("brv", DataType::Int64, false),
        Field::new("brpad", DataType::Utf8, false),
    ])
    .with_global_ids();
    let sdk_col = goose_ir::col_ref(small_dim_schema.field(0));
    let brk_col = goose_ir::col_ref(big_right_schema.field(0));
    let brv_col = goose_ir::col_ref(big_right_schema.field(1));
    let small_dim_rows: Vec<Vec<ScalarValue>> = (0..20i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i * 10)])
        .collect();
    let big_right_rows: Vec<Vec<ScalarValue>> = (0..5_000i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i % 20),
                ScalarValue::Int64(i),
                ScalarValue::Utf8(format!("big_right_payload_{i:06}_padding_bytes")),
            ]
        })
        .collect();
    cat.insert(
        "small_dim".into(),
        Arc::new(MemoryTableSource::new(
            "small_dim",
            small_dim_schema.clone(),
            vec![batch_from_rows(&small_dim_schema, &small_dim_rows)],
        )),
    );
    cat.insert(
        "big_right".into(),
        Arc::new(MemoryTableSource::new(
            "big_right",
            big_right_schema.clone(),
            vec![batch_from_rows(&big_right_schema, &big_right_rows)],
        )),
    );
    let oom_sub_schema = small_dim_schema.merge(&big_right_schema);
    // Filter passes all 5,000 rows (~250 KiB >> 32 KiB limit) despite `small_dim` having only
    // 20 rows on the left side.
    let filtered_big_right = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("big_right", big_right_schema),
        }),
        predicate: binary(brv_col, BinaryOp::GtEq, lit(ScalarValue::Int64(0))),
    };
    let oom_build_local = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("small_dim", small_dim_schema.clone()),
        }),
        right: Box::new(filtered_big_right.clone()),
        join_type: JoinType::Inner,
        on: vec![(sdk_col.clone(), brk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: oom_sub_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let oom_build_dist = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("small_dim", small_dim_schema),
            }),
            partitioning: Partitioning::Hash(vec![sdk_col.clone()], addrs.len()),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(filtered_big_right),
            partitioning: Partitioning::Hash(vec![brk_col.clone()], addrs.len()),
        }),
        join_type: JoinType::Inner,
        on: vec![(sdk_col.clone(), brk_col)],
        null_equals_null: vec![false],
        filter: None,
        schema: oom_sub_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let probe_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("pv", DataType::Int64, false),
    ])
    .with_global_ids();
    let pk_col = goose_ir::col_ref(probe_schema.field(0));
    let probe_rows: Vec<Vec<ScalarValue>> = (0..100i64)
        .map(|i| vec![ScalarValue::Int64(i % 20), ScalarValue::Int64(i)])
        .collect();
    cat.insert(
        "oom_probe".into(),
        Arc::new(MemoryTableSource::new(
            "oom_probe",
            probe_schema.clone(),
            vec![batch_from_rows(&probe_schema, &probe_rows)],
        )),
    );
    let oom_out_schema = probe_schema.merge(&oom_sub_schema);
    let oom_local = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("oom_probe", probe_schema.clone()),
        }),
        right: Box::new(oom_build_local),
        join_type: JoinType::Inner,
        on: vec![(pk_col.clone(), sdk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: oom_out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let oom_dist = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("oom_probe", probe_schema),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(oom_build_dist),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(pk_col, sdk_col)],
        null_equals_null: vec![false],
        filter: None,
        schema: oom_out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let (oom_lb, _) = coord.execute_plan(&oom_local, &cfg_local, &cat).unwrap();
    let (oom_db, oom_prof) = coord.execute_plan(&oom_dist, &cfg_mid, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&oom_out_schema, &oom_db),
        collect_sorted_rows(&oom_out_schema, &oom_lb),
        "small-left large-filtered-right low-confidence Broadcast guard parity mismatch"
    );
    assert!(
        oom_prof.aqe.broadcast_declines >= 1,
        "small-left + large-filtered-right HashJoin build must remain low-confidence and decline Broadcast when runtime output exceeds limit, got {:?}",
        oom_prof.aqe
    );

    // Part D (P1 `Estimate::Upper` guard): Even when the right scan reports
    // `distinct_estimate == Estimate::Upper { limit: rows }` (as standard Parquet / multi-stripe
    // `.goose` do for skewed integer columns whose `max - min + 1 >= rows`), `is_unique_on_keys`
    // MUST NOT treat `Estimate::Upper` as a proven unique key to shrink `worst_case_rows` down
    // to `left` (20 rows) and bypass AQE into static Broadcast.
    struct UpperNdvTableSource {
        inner: MemoryTableSource,
        rows: u64,
        upper_ndv_col: &'static str,
    }
    impl TableSource for UpperNdvTableSource {
        fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
            self.inner.encode_stage_source(filters)
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_row_count(&self) -> Option<Estimate<u64>> {
            Some(Estimate::Exact {
                value: self.rows,
                source: Provenance::Catalog,
            })
        }
        fn row_count_upper_bound(&self) -> Option<u64> {
            Some(self.rows)
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn column_stats(&self, column: &str) -> Option<ColumnStatistics> {
            if column == self.upper_ndv_col {
                Some(ColumnStatistics {
                    null_count: Some(0),
                    distinct_count: Some(Estimate::Upper {
                        limit: self.rows,
                        source: Provenance::Catalog,
                    }),
                    ..Default::default()
                })
            } else {
                self.inner.column_stats(column)
            }
        }
        fn storage(&self) -> goose_vector::source::TableStorage<'_> {
            self.inner.storage()
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            self.inner.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            self.inner.read_morsel(morsel, batch_size)
        }
    }

    let upper_right_schema = Schema::new(vec![
        Field::new("brk", DataType::Int64, false),
        Field::new("brv", DataType::Int64, false),
        Field::new("brpad", DataType::Utf8, false),
    ]);
    cat.insert(
        "big_right".into(),
        Arc::new(UpperNdvTableSource {
            inner: MemoryTableSource::new(
                "big_right",
                upper_right_schema.clone(),
                vec![batch_from_rows(&upper_right_schema, &big_right_rows)],
            ),
            rows: big_right_rows.len() as u64,
            upper_ndv_col: "brk",
        }),
    );
    let (upper_db, upper_prof) = coord.execute_plan(&oom_dist, &cfg_mid, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&oom_out_schema, &upper_db),
        collect_sorted_rows(&oom_out_schema, &oom_lb),
        "Estimate::Upper low-confidence Broadcast guard parity mismatch"
    );
    assert!(
        upper_prof.aqe.broadcast_declines >= 1,
        "Estimate::Upper NDV must NOT be treated as proven uniqueness to bypass low-confidence AQE guard, got {:?}",
        upper_prof.aqe
    );

    w1.stop();
    w2.stop();
}

struct StatsOnlyTable {
    name: &'static str,
    schema: Schema,
    rows: u64,
    bytes: u64,
    ndvs: Vec<(&'static str, u64)>,
}

impl TableSource for StatsOnlyTable {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        Some(Estimate::Exact {
            value: self.rows,
            source: Provenance::Catalog,
        })
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.bytes)
    }

    fn column_stats(&self, column: &str) -> Option<ColumnStatistics> {
        self.ndvs
            .iter()
            .find(|(c, _)| *c == column)
            .map(|(_, ndv)| ColumnStatistics {
                null_count: Some(0),
                distinct_count: Some(Estimate::Exact {
                    value: *ndv,
                    source: Provenance::Catalog,
                }),
                ..Default::default()
            })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn plan_morsels(
        &self,
        _req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        Ok((Vec::new(), ScanPlanStats::default()))
    }

    fn read_morsel(
        &self,
        _morsel: &IoMorsel,
        _batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        Ok(Vec::new())
    }
}

#[test]
fn single_node_wide_dim_pushes_eager_partial_only_when_probes_outweigh_regrouping() {
    let fact_schema = Schema::new(vec![
        Field::new("o_custkey", DataType::Int64, false),
        Field::new("rev", DataType::Decimal(18, 2), false),
    ])
    .with_global_ids();
    let cust_schema = Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_name", DataType::Utf8, false),
        Field::new("c_acctbal", DataType::Decimal(18, 2), false),
        Field::new("c_phone", DataType::Utf8, false),
        Field::new("c_address", DataType::Utf8, false),
        Field::new("c_comment", DataType::Utf8, false),
        Field::new("n_name", DataType::Utf8, false),
    ])
    .with_global_ids();
    let join_schema = fact_schema.merge(&cust_schema);

    let make_logical_q10 = |narrow_group: bool| -> LogicalPlan {
        let join = LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "fact_ord",
                fact_schema.clone(),
            ))),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "wide_cust",
                cust_schema.clone(),
            ))),
            kind: JoinKind::Regular(JoinType::Inner),
            condition: Some(binary(
                col_ref(fact_schema.field(0)),
                BinaryOp::Eq,
                col_ref(cust_schema.field(0)),
            )),
            schema: join_schema.clone(),
        };
        let (group_exprs, aggr_exprs, out_fields) = if narrow_group {
            let g = vec![col_ref(cust_schema.field(0)), col_ref(cust_schema.field(6))];
            let a = vec![goose_ir::sum(col_ref(fact_schema.field(1)))];
            let fields = vec![
                cust_schema.field(0).clone(),
                cust_schema.field(6).clone(),
                Field::new("sum_rev", DataType::Decimal(38, 2), true)
                    .with_id(goose_ir::next_column_id()),
            ];
            (g, a, fields)
        } else {
            // Classic Q10 shape: full 7-column wide `GROUP BY` + `SUM(rev)`.
            let g: Vec<Expr> = cust_schema.fields.iter().map(col_ref).collect();
            let a = vec![goose_ir::sum(col_ref(fact_schema.field(1)))];
            let mut fields = cust_schema.fields.to_vec();
            fields.push(
                Field::new("sum_rev", DataType::Decimal(38, 2), true)
                    .with_id(goose_ir::next_column_id()),
            );
            (g, a, fields)
        };
        LogicalPlan::Aggregate {
            input: Box::new(join),
            group_exprs,
            aggr_exprs,
            grouping_sets: Vec::new(),
            default_groups: Vec::new(),
            schema: Schema::new(out_fields),
        }
    };

    let cfg = ExecutionConfig::default().with_num_drivers(4);
    let cust_src: Arc<dyn TableSource> = Arc::new(StatsOnlyTable {
        name: "wide_cust",
        schema: cust_schema.clone(),
        rows: 150_000,
        bytes: 150_000 * 216,
        ndvs: vec![("c_custkey", 150_000)],
    });

    // 1. GROUP BY keeps the join key over a 150K-row wide dimension (not cache-resident): a
    //    marginal 1.15x reduction still declines eager Partial, whereas Q10-scale (6x) and high
    //    (600x) reductions save enough wide-dimension probes and payload copies to pay for
    //    pre-aggregation.
    for (rows, push) in [(58_000, false), (300_000, true), (30_000_000, true)] {
        let fact: Arc<dyn TableSource> = Arc::new(StatsOnlyTable {
            name: "fact_ord",
            schema: fact_schema.clone(),
            rows,
            bytes: rows * 24,
            ndvs: vec![("o_custkey", 50_000)],
        });
        let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
            ("fact_ord".into(), fact),
            ("wide_cust".into(), Arc::clone(&cust_src)),
        ]);
        for narrow_group in [false, true] {
            let tree = PhysicalPlanner::new(&cfg, &catalog)
                .plan_for_workers(&make_logical_q10(narrow_group), 1)
                .unwrap()
                .display_tree();
            assert_eq!(
                tree.contains("HashAggExec (Partial)"),
                push,
                "rows={rows} narrow_group={narrow_group}:\n{tree}"
            );
        }
    }

    // 2. Negative guard (<10% reduction): 300,000 fact rows with 285,000 distinct keys MUST decline
    //    eager Partial and stay `HashAggExec (Single)`.
    let low_red_fact: Arc<dyn TableSource> = Arc::new(StatsOnlyTable {
        name: "fact_ord",
        schema: fact_schema.clone(),
        rows: 300_000,
        bytes: 300_000 * 24,
        ndvs: vec![("o_custkey", 285_000)],
    });
    let low_red_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("fact_ord".into(), low_red_fact),
        ("wide_cust".into(), cust_src),
    ]);
    let low_red_phys = PhysicalPlanner::new(&cfg, &low_red_cat)
        .plan_for_workers(&make_logical_q10(false), 1)
        .unwrap();
    let low_red_tree = low_red_phys.display_tree();
    assert!(
        low_red_tree.contains("HashAggExec (Single)")
            && !low_red_tree.contains("HashAggExec (Partial)"),
        "<10% reduction must decline eager Partial pushdown:\n{low_red_tree}"
    );
}
