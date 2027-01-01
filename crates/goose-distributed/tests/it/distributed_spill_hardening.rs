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
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use fastant::Instant;
use goose_distributed::Coordinator;
use goose_distributed::WorkerNode;
use goose_distributed::test_utils::WorkerNodeTestExt;
use goose_distributed::test_utils::cluster::coordinator::observe_pools;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan as Plan;
use goose_exec::engine::RootOutput;
use goose_exec::metrics::shuffle::ShuffleMetric;
use goose_exec::planner::BuildSide;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::StageExecutionMode;
use goose_ir::TableScanSpec;
use goose_ir::count_star;
use goose_ir::sum;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;
use parking_lot::Mutex;

type Catalog = HashMap<String, Arc<dyn TableSource>>;

fn cluster() -> (tempfile::TempDir, Vec<WorkerNode>, ExecutionConfig) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_memory_limit_bytes(Some(64 << 20));
    cfg.shuffle_force_spill = true;
    cfg.aqe_broadcast_join_threshold_bytes = 0;
    let workers: Vec<_> = (0..3)
        .map(|id| {
            WorkerNode::start_with_storage(
                "127.0.0.1:0",
                cfg.clone(),
                goose_lakehouse::io_storage_provider_with_spill_dir(Some(
                    dir.path().join(id.to_string()),
                )),
            )
            .unwrap()
        })
        .collect();
    cfg.execution_mode = ExecutionMode::DistributedTcp {
        worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
    };
    (dir, workers, cfg)
}

fn fixture(repeats: i64) -> (Catalog, Plan, Plan) {
    let mut catalog = Catalog::new();
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("i", DataType::Int64, false),
    ])
    .with_global_ids();
    let batches = (0..36)
        .map(|chunk| {
            let ids = chunk * 512..(chunk + 1) * 512;
            let keys: Vec<_> = ids
                .clone()
                .map(|i| V::Int64(if i % 512 < 400 { 7 } else { i % 251 }))
                .collect();
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ids.map(V::Int64).collect::<Vec<_>>())
                        .unwrap(),
                ],
            )
            .unwrap()
        })
        .collect();
    catalog.insert(
        "fact".into(),
        Arc::new(MemoryTableSource::new("fact", schema.clone(), batches)),
    );
    let fact = Plan::Scan {
        spec: TableScanSpec::new("fact", schema),
    };
    let dim_schema = Schema::new(vec![Field::new("d", DataType::Int64, false)]).with_global_ids();
    let keys: Vec<_> = (0..repeats * 32)
        .map(|i| V::Int64(7 + (i % 32) * 1009))
        .collect();
    let dim_batch = RowVector::new(
        Arc::new(dim_schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &keys).unwrap()],
    )
    .unwrap();
    catalog.insert(
        "dim".into(),
        Arc::new(MemoryTableSource::new(
            "dim",
            dim_schema.clone(),
            vec![dim_batch],
        )),
    );
    let dim = Plan::Scan {
        spec: TableScanSpec::new("dim", dim_schema),
    };
    (catalog, fact, dim)
}

fn join(left: Box<Plan>, right: Box<Plan>) -> Plan {
    let lk = goose_ir::col_ref(left.schema().field(0));
    let rk = goose_ir::col_ref(right.schema().field(0));
    Plan::HashJoin {
        schema: left.schema().merge(&right.schema()),
        left,
        right,
        on: vec![(lk, rk)],
        null_equals_null: vec![false],
        join_type: JoinType::Inner,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
    }
}

fn exchange(input: Plan, partitioning: Partitioning) -> Box<Plan> {
    Box::new(Plan::Exchange {
        input: Box::new(input),
        partitioning,
    })
}

fn rows(batches: Vec<RowVector>, ordered: bool) -> Vec<Vec<V>> {
    let mut rows = Vec::new();
    for b in batches {
        rows.extend(b.active_indices().map(|i| b.get_row(i)));
    }
    if !ordered {
        rows.sort();
    }
    rows
}

#[test]
fn tcp_barrier_skew_and_global_order_match_local() {
    let (_dir, workers, mut cfg) = cluster();
    let (catalog, fact, dim) = fixture(1);
    let coord = Coordinator::default();
    let compare = |local_plan: &Plan, plan: &Plan, cfg: &ExecutionConfig, ordered| {
        let (local, _) = coord
            .execute_plan(
                local_plan,
                &ExecutionConfig::default().with_num_drivers(1),
                &catalog,
            )
            .unwrap();
        let (remote, p) = coord.execute_plan(plan, cfg, &catalog).unwrap();
        assert!(!local.is_empty());
        let actual = rows(remote, ordered);
        let expected = rows(local, ordered);
        assert_eq!(actual.len(), expected.len());
        for (a, b) in actual.iter().zip(expected) {
            assert_eq!(a, &b);
        }
        p
    };
    cfg.stage_execution_mode = StageExecutionMode::Interactive;
    cfg.pipeline_overlap_enabled = true;
    let local = join(Box::new(fact.clone()), Box::new(dim.clone()));
    let broadcast = join(
        exchange(fact.clone(), Partitioning::RoundRobin(3)),
        exchange(dim.clone(), Partitioning::Broadcast),
    );
    let p = compare(&local, &broadcast, &cfg, false);
    assert!(p.exchange_profiles.len() >= 2);
    assert!(
        p.shuffle.as_ref().unwrap().edges.values().any(|c| c
            .get(&ShuffleMetric::RetainedSpillBytes)
            .copied()
            .unwrap_or_default()
            > 0),
        "{:?}",
        p.shuffle
    );
    cfg.stage_execution_mode = StageExecutionMode::Batch;
    cfg.pipeline_overlap_enabled = false;
    let k_col = goose_ir::col_ref(fact.schema().field(0));
    let i_col = goose_ir::col_ref(fact.schema().field(1));
    let d_col = goose_ir::col_ref(dim.schema().field(0));
    let hash = join(
        exchange(fact.clone(), Partitioning::Hash(vec![k_col.clone()], 3)),
        exchange(dim, Partitioning::Hash(vec![d_col], 3)),
    );
    let p = compare(&local, &hash, &cfg, false);
    // Producer zero identifies the filter published by a completed exchange.
    assert!(
        p.exchange_profiles
            .values()
            .any(|node| node.rf_meta.applied_producer_join_ids.contains(&0)),
        "{:?}",
        p.exchange_profiles
    );
    cfg.aqe_enabled = true;
    cfg.aqe_skew_factor = 3;
    cfg.aqe_skew_bucket_min_bytes = 16 << 10;
    let agg = Plan::HashAgg {
        grouping_plan: Default::default(),
        input: exchange(fact.clone(), Partitioning::Hash(vec![k_col.clone()], 3)),
        group_exprs: vec![k_col.clone()],
        aggr_exprs: vec![count_star(), sum(i_col.clone())],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: Schema::new(vec![
            fact.schema().field(0).clone(),
            Field::new("n", DataType::Int64, false).with_id(goose_ir::next_column_id()),
            Field::new("s", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };
    let p = compare(&agg, &agg, &cfg, false);
    assert!(p.aqe.skew_splits > 0 && p.aqe.skew_hot_buckets > 0);
    let sort = Plan::Sort {
        input: exchange(fact, Partitioning::Single),
        exprs: vec![
            SortExpr::new(k_col, false, true),
            SortExpr::new(i_col, true, false),
        ],
    };
    let p = compare(&sort, &sort, &cfg, true);
    assert!(
        p.exchange_profiles
            .values()
            .any(|node| node.operator.contains("range-partitioned sort"))
    );
    for worker in workers {
        assert_eq!(worker.state().memory.reserved_bytes(), 0);
    }
}

#[test]
fn interrupt_live_tcp_results() {
    let timeout = Duration::from_secs(15);
    for shutdown in [false, true] {
        let (_dir, mut workers, mut cfg) = cluster();
        cfg.stage_execution_mode = StageExecutionMode::Interactive;
        cfg.pipeline_overlap_enabled = true;
        let (catalog, fact, dim) = fixture(32);
        let plan = join(
            exchange(fact, Partitioning::RoundRobin(3)),
            exchange(dim, Partitioning::Broadcast),
        );
        // Hold the first batch until the query is cancelled or the workers stop.
        let mut coord = Coordinator::default();
        let pools = observe_pools(&mut coord);
        let cancel = Arc::new(AtomicBool::new(false));
        let flag = cancel.clone();
        let (ready, started) = mpsc::sync_channel(1);
        let (resume, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        let first = AtomicBool::new(true);
        let output: RootOutput = Arc::new(move |batch| {
            assert!(batch.active_rows() > 0);
            if first.swap(false, Ordering::AcqRel) {
                ready.send(()).unwrap();
                wait.lock().recv_timeout(timeout).unwrap();
            }
            Ok(())
        });
        let (done, result) = mpsc::channel();
        let query = std::thread::spawn(move || {
            let res = coord.execute_plan_with_options(
                &plan,
                &cfg,
                &catalog,
                goose_distributed::cluster::ExecuteOptions {
                    cancel: Some(flag),
                    output: Some(&output),
                    ..Default::default()
                },
            );
            done.send(res.map_err(|e| e.code)).unwrap();
        });
        started.recv_timeout(timeout).unwrap();
        assert!(workers.iter().any(|w| w.active_tasks() > 0));
        if shutdown {
            let (finished, stopped) = mpsc::channel();
            std::thread::spawn(move || {
                for worker in &mut workers {
                    worker.stop();
                }
                finished.send(workers).unwrap();
            });
            workers = stopped.recv_timeout(timeout).unwrap();
        } else {
            cancel.store(true, Ordering::Release);
            let deadline = Instant::now() + timeout;
            while workers.iter().any(|w| w.active_tasks() > 0) {
                assert!(
                    Instant::now() < deadline,
                    "workers did not finish cancelling active tasks before timeout"
                );
                std::thread::yield_now();
            }
        }
        resume.send(()).unwrap();
        let code = result.recv_timeout(timeout).unwrap().unwrap_err();
        if !shutdown {
            assert_eq!(code, ErrorCode::Cancelled);
        }
        query.join().unwrap();
        let pools: Vec<_> = pools.try_iter().collect();
        assert!(!pools.is_empty());
        for pool in pools {
            assert_eq!(pool.reserved_bytes(), 0);
        }
        for worker in workers {
            let pool = worker.state().memory.clone();
            if shutdown {
                drop(worker);
            }
            assert_eq!(pool.reserved_bytes(), 0, "shutdown={shutdown}");
        }
    }
}
