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

use std::sync::Arc;

use goose_distributed::Coordinator;
use goose_distributed::WorkerNode;
use goose_exec::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::avg;
use goose_ir::col;
use goose_ir::count_star;
use goose_ir::lit;
use goose_ir::sum;
use goose_vector::RowVector;

use crate::common::make_test_catalog;

#[test]
fn grouping_metadata_roundtrip_validates_types_width_and_mode() {
    use goose_distributed::protocol::BufReader;
    use goose_distributed::protocol::BufWriter;
    use goose_distributed::protocol::decode_physical_plan;
    use goose_distributed::protocol::encode_physical_plan;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let input = PhysicalPlan::Values {
        schema: schema.clone(),
        rows: vec![],
    };
    let roundtrip = |plan: &PhysicalPlan| {
        let mut w = BufWriter::new();
        encode_physical_plan(&mut w, plan);
        decode_physical_plan(&mut BufReader::new(&w.buf))
    };
    let agg = |default_groups, mode| PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        input: Box::new(input.clone()),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![],
        schema: schema.clone(),
        default_groups,
        mode,
    };
    let keys = vec![vec![ScalarValue::Null(DataType::Int64)]];
    assert!(roundtrip(&agg(keys.clone(), HashAggMode::Final)).is_ok());
    assert!(roundtrip(&agg(keys, HashAggMode::Partial)).is_err());
    assert!(roundtrip(&agg(vec![vec![]], HashAggMode::Single)).is_err());
    assert!(
        roundtrip(&agg(
            vec![vec![ScalarValue::Null(DataType::Utf8)]],
            HashAggMode::Single
        ))
        .is_err()
    );

    let mut ordered = goose_ir::Expr::Aggregate {
        func: goose_ir::AggFunc::ArrayAgg,
        args: vec![col("k")],
        data_type: DataType::Variant,
        distinct: false,
        filter: None,
        order_by: vec![SortExpr::new(col("k"), false, true)],
        ignore_nulls: false,
        limit: None,
    };
    for valid in [true, false] {
        let mut writer = BufWriter::new();
        goose_distributed::protocol::encode_expr(&mut writer, &ordered);
        let result = goose_distributed::protocol::decode_expr(&mut BufReader::new(&writer.buf));
        if valid {
            assert_eq!(result.unwrap(), ordered);
        } else {
            assert!(result.is_err());
        }
        if let goose_ir::Expr::Aggregate { distinct, .. } = &mut ordered {
            *distinct = true;
        }
    }
    let expand = |sets, schema| PhysicalPlan::Expand {
        input: Box::new(input.clone()),
        projections: sets,
        schema,
    };
    assert!(roundtrip(&expand(vec![vec![col("k")], vec![]], schema.clone())).is_err());
    assert!(
        roundtrip(&expand(
            vec![vec![col("k")], vec![lit("oops")]],
            schema.clone()
        ))
        .is_err()
    );
    assert!(
        roundtrip(&expand(
            vec![vec![col("k")]],
            Schema::new(vec![Field::new("k", DataType::Int64, false)])
        ))
        .is_err()
    );
    assert!(roundtrip(&expand(vec![vec![], vec![]], Schema::empty())).is_ok());
}

#[test]
fn test_distributed_in_process_and_tcp_cluster_equivalence() {
    let cat = make_test_catalog();
    let l_schema = cat["lineitem"].schema().clone();
    let agg_schema = Schema::new(vec![
        Field::new("l_flag", DataType::Utf8, false),
        Field::new("SUM(l_qty)", DataType::Float64, true),
        Field::new("AVG(l_qty)", DataType::Float64, true),
        Field::new("COUNT(*)", DataType::Int64, false),
    ]);
    let logical = LogicalPlan::Sort {
        input: Box::new(LogicalPlan::Aggregate {
            grouping_sets: vec![],
            default_groups: vec![],
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "lineitem", l_schema,
            ))),
            group_exprs: vec![col("l_flag")],
            aggr_exprs: vec![sum(col("l_qty")), avg(col("l_qty")), count_star()],
            schema: agg_schema.clone(),
        }),
        exprs: vec![SortExpr::new(col("l_flag"), true, false)],
    };

    let logical = goose_ir::test_support::bind_test_plan(logical);

    // 1. Local
    let cfg_local = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_morsel_size(1024);
    let phys_local = PhysicalPlanner::new(&cfg_local, &cat)
        .plan(&logical)
        .unwrap();
    let (b_local, profile) = Coordinator::execute(&phys_local, &cfg_local, &cat).unwrap();
    assert!(profile.total_wall_ns > 0);
    let r_local = RowVector::concat(Arc::new(agg_schema.clone()), &b_local).unwrap();
    assert_eq!(r_local.num_rows, 3);
    assert_eq!(r_local.get_row(0)[0], ScalarValue::Utf8("A".into()));

    // 2. DistributedInProcess (2 workers)
    let cfg_inproc = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
    let phys_inproc = PhysicalPlanner::new(&cfg_inproc, &cat)
        .plan(&logical)
        .unwrap();
    let (b_inproc, _) = Coordinator::execute(&phys_inproc, &cfg_inproc, &cat).unwrap();
    let r_inproc = RowVector::concat(Arc::new(agg_schema.clone()), &b_inproc).unwrap();
    assert_eq!(r_local.num_rows, r_inproc.num_rows);
    for i in 0..r_local.num_rows {
        assert_eq!(r_local.get_row(i), r_inproc.get_row(i));
    }

    // 3. DistributedTcp (2 real TCP worker nodes)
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
    let cfg_tcp = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        });
    let phys_tcp = PhysicalPlanner::new(&cfg_tcp, &cat).plan(&logical).unwrap();
    let (b_tcp, _) = Coordinator::execute(&phys_tcp, &cfg_tcp, &cat).unwrap();
    let r_tcp = RowVector::concat(Arc::new(agg_schema), &b_tcp).unwrap();
    assert_eq!(r_local.num_rows, r_tcp.num_rows);
    for i in 0..r_local.num_rows {
        assert_eq!(r_local.get_row(i), r_tcp.get_row(i));
    }
    w1.stop();
    w2.stop();
}

#[test]
fn test_nested_morsel_pool_scope_zero_deadlock() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    let total = AtomicUsize::new(0);
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let pool = goose_exec::pool::MorselThreadPool::for_host(&host);
    let outer = pool.num_workers() + 4;
    pool.scope(outer, &|i| {
        pool.scope(4, &|j| {
            pool.scope(3, &|k| {
                total.fetch_add(i + j + k + 1, Ordering::Relaxed);
            });
        });
    });
    let expected: usize = (0..outer)
        .flat_map(|i| (0..4).flat_map(move |j| (0..3).map(move |k| i + j + k + 1)))
        .sum();
    assert_eq!(total.load(Ordering::Relaxed), expected);
}

#[test]
fn profile_totals_distinguish_root_and_exchange_counters() {
    let node = |amount| ExecutionProfileNode {
        kind: goose_exec::metrics::ProfileOperatorKind::Other,
        operator: "test operator".into(),
        rf_meta: Default::default(),
        metrics: MetricsSnapshot {
            bytes_scanned: amount,
            pruned_files: 1,
            pruned_row_groups: amount,
            spilled_bytes: amount,
            spill_files: 1,
            ..Default::default()
        },
        children: vec![],
    };
    let mut root = node(5);
    root.children.push(node(3));
    let mut profile = ExecutionProfile {
        root: Some(root),
        spill_files: 5,
        ..Default::default()
    };
    profile.exchange_profiles.insert(1, node(21));
    assert_eq!(profile.aggregate_bytes_scanned(), 8);
    assert_eq!(profile.aggregate_pruned_files(), 3);
    assert_eq!(profile.aggregate_pruned_row_groups(), 29);
    assert_eq!(profile.aggregate_spilled_bytes(), 29);
    assert_eq!(profile.aggregate_spill_files(), 5);
    profile.exchange_profiles.insert(2, node(u64::MAX));
    assert_eq!(profile.aggregate_pruned_files(), 4);
    assert_eq!(profile.aggregate_pruned_row_groups(), u64::MAX);
    assert_eq!(profile.aggregate_spilled_bytes(), u64::MAX);
}
