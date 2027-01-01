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

use goose_distributed::Coordinator;
use goose_distributed::WorkerNode;
use goose_distributed::range_sort::RangePartitionSpec;
use goose_distributed::range_sort::SortSample;
use goose_distributed::range_sort::compare_sort_key_rows;
use goose_distributed::range_sort::compute_range_splitters;
use goose_distributed::range_sort::range_partition_for_key;
use goose_exec::HashAggMode;
use goose_exec::planner::BuildSide;
use goose_exec::*;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::StageExecutionMode;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::count_star;
use goose_ir::sum;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;

use crate::common::make_batch;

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

fn start_workers(n: usize) -> (Vec<WorkerNode>, Vec<String>) {
    let w_cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut nodes = Vec::with_capacity(n);
    let mut addrs = Vec::with_capacity(n);
    for _ in 0..n {
        let w = WorkerNode::start_with_storage(
            "127.0.0.1:0",
            w_cfg.clone(),
            goose_lakehouse::io_storage_provider(),
        )
        .unwrap();
        addrs.push(w.addr());
        nodes.push(w);
    }
    (nodes, addrs)
}

fn collect_rows_in_order(schema: &Schema, batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    if batches.is_empty() {
        return Vec::new();
    }
    let combined = RowVector::concat(Arc::new(schema.clone()), batches).unwrap();
    (0..combined.num_rows)
        .map(|i| combined.get_row(i))
        .collect()
}

fn collect_sorted_rows(schema: &Schema, batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = collect_rows_in_order(schema, batches);
    rows.sort_by(|a, b| {
        for (x, y) in a.iter().zip(b.iter()) {
            let ord = format!("{x:?}").cmp(&format!("{y:?}"));
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
    rows
}

#[test]
fn c3_hardware_bidirectional_transport_scaling() {
    use goose_distributed::pull_stream::PullShuffleConfig;
    use goose_exec::memory_pool::MemoryPool;

    // 1-core container avoids forced 4-thread oversubscription; high-core host lifts prefetch cap.
    let pool = MemoryPool::new(512 << 20);
    let small = PullShuffleConfig::for_pool(&pool, 1, false);
    assert_eq!(small.prefetch_workers, 1);
    let medium = PullShuffleConfig::for_pool(&pool, 8, false);
    assert_eq!(medium.prefetch_workers, 8);
    let large = PullShuffleConfig::for_pool(&pool, 64, false);
    assert_eq!(large.prefetch_workers, 32);
}

#[test]
fn c3_hash_join_build_barrier_pipelined_probe_tcp() {
    let (mut workers, addrs) = start_workers(2);

    let probe_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("pv", DataType::Int64, false),
    ])
    .with_global_ids();
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ])
    .with_global_ids();
    let pk_col = goose_ir::col_ref(probe_schema.field(0));
    let bk_col = goose_ir::col_ref(build_schema.field(0));

    let mut probe_batches = Vec::new();
    for chunk in 0..8i64 {
        let rows: Vec<Vec<ScalarValue>> = (0..1024i64)
            .map(|i| {
                let id = chunk * 1024 + i;
                vec![ScalarValue::Int64(id % 256), ScalarValue::Int64(id)]
            })
            .collect();
        probe_batches.push(batch_from_rows(&probe_schema, &rows));
    }
    let build_rows: Vec<Vec<ScalarValue>> = (0..256i64)
        .map(|k| vec![ScalarValue::Int64(k), ScalarValue::Int64(k * 10)])
        .collect();

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "probe_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "probe_t",
            probe_schema.clone(),
            probe_batches,
        )),
    );
    catalog.insert(
        "build_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "build_t",
            build_schema.clone(),
            vec![batch_from_rows(&build_schema, &build_rows)],
        )),
    );

    let join_schema = probe_schema.merge(&build_schema);

    // 1. Broadcast build barrier + pipelined RoundRobin probe.
    let bcast_join = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("probe_t", probe_schema.clone()),
            }),
            partitioning: Partitioning::RoundRobin(2),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("build_t", build_schema.clone()),
            }),
            partitioning: Partitioning::Broadcast,
        }),
        on: vec![(pk_col.clone(), bk_col.clone())],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: join_schema.clone(),
    };

    // 2. Co-partitioned Hash build barrier + pipelined Hash probe.
    let hash_join = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("probe_t", probe_schema.clone()),
            }),
            partitioning: Partitioning::Hash(vec![pk_col.clone()], 2),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("build_t", build_schema.clone()),
            }),
            partitioning: Partitioning::Hash(vec![bk_col.clone()], 2),
        }),
        on: vec![(pk_col.clone(), bk_col.clone())],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: join_schema.clone(),
    };

    let local_join = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("probe_t", probe_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("build_t", build_schema.clone()),
        }),
        on: vec![(pk_col, bk_col)],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: join_schema.clone(),
    };

    let local_cfg = ExecutionConfig::default().with_num_drivers(2);
    let coord = Coordinator::default();
    let (local_batches, _) = coord
        .execute_plan(&local_join, &local_cfg, &catalog)
        .unwrap();
    let expected = collect_sorted_rows(&join_schema, &local_batches);
    assert_eq!(expected.len(), 8192, "expected 8192 joined rows");

    for (label, plan) in [("broadcast_build", bcast_join), ("hash_build", hash_join)] {
        for mode in [
            StageExecutionMode::Interactive,
            StageExecutionMode::Auto,
            StageExecutionMode::Batch,
        ] {
            let mut tcp_cfg = ExecutionConfig::default()
                .with_num_drivers(2)
                .with_execution_mode(ExecutionMode::DistributedTcp {
                    worker_addrs: addrs.clone(),
                });
            tcp_cfg.stage_execution_mode = mode;
            tcp_cfg.pipeline_overlap_enabled = mode != StageExecutionMode::Batch;
            tcp_cfg.aqe_broadcast_join_threshold_bytes = 0;

            let (tcp_batches, _) = coord.execute_plan(&plan, &tcp_cfg, &catalog).unwrap();
            let actual = collect_sorted_rows(&join_schema, &tcp_batches);
            assert_eq!(actual, expected, "{label} parity mismatch in {mode:?} mode");
        }
    }

    for w in &mut workers {
        w.stop();
    }
}

#[test]
fn c3_skewed_hash_agg_final_single_and_distinct_tcp() {
    let (mut workers, addrs) = start_workers(3);

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("val", DataType::Float64, true),
    ])
    .with_global_ids();
    let k_col = goose_ir::col_ref(schema.field(0));
    let cnt_col = goose_ir::col_ref(schema.field(1));
    let val_col = goose_ir::col_ref(schema.field(2));

    // Build heavily skewed input: 36 chunks x 512 rows where 85% of rows share k=7 or k=NULL,
    // plus 200 distinct light keys spread across all hash buckets.
    let mut batches = Vec::new();
    for chunk in 0..36i64 {
        let mut rows = Vec::with_capacity(512);
        for i in 0..512i64 {
            let global = chunk * 512 + i;
            let k = if i < 220 {
                ScalarValue::Int64(7)
            } else if i < 440 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(100 + (global % 200))
            };
            let val = if global % 11 == 0 {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64((global % 37) as f64 + 0.5)
            };
            rows.push(vec![k, ScalarValue::Int64(1), val]);
        }
        batches.push(batch_from_rows(&schema, &rows));
    }

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "skew_agg_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "skew_agg_t",
            schema.clone(),
            batches,
        )),
    );

    let local_cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut tcp_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    tcp_cfg.pipeline_overlap_enabled = false;
    tcp_cfg.aqe_enabled = true;
    tcp_cfg.aqe_skew_factor = 3;
    tcp_cfg.aqe_skew_bucket_min_bytes = 16 * 1024;
    let coord = Coordinator::default();

    // 1. Skewed HashAgg(Final): COUNT(*) + SUM(Float64) + MIN(Float64) + MAX(Float64)
    let final_schema = Schema::new(vec![
        schema.field(0).clone(),
        Field::new("c", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        Field::new("s", DataType::Float64, true).with_id(goose_ir::next_column_id()),
    ]);
    let final_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("skew_agg_t", schema.clone()),
            }),
            partitioning: Partitioning::Hash(vec![k_col.clone()], 3),
        }),
        group_exprs: vec![k_col.clone()],
        aggr_exprs: vec![count_star(), sum(val_col.clone())],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Final,
        schema: final_schema.clone(),
    };
    let (exp_final, _) = coord
        .execute_plan(&final_plan, &local_cfg, &catalog)
        .unwrap();
    let (act_final, prof_final) = coord.execute_plan(&final_plan, &tcp_cfg, &catalog).unwrap();
    assert!(
        prof_final.aqe.skew_splits >= 1 && prof_final.aqe.skew_hot_buckets >= 1,
        "expected skewed HashAgg(Final) split, got {:?}",
        prof_final.aqe
    );
    assert_eq!(
        collect_sorted_rows(&final_schema, &act_final),
        collect_sorted_rows(&final_schema, &exp_final),
        "HashAgg(Final) skew split parity mismatch"
    );

    // 2. Skewed HashAgg(Single): COUNT(*) + SUM(Int64) + AVG(Float64)
    let single_schema = Schema::new(vec![
        schema.field(0).clone(),
        Field::new("c", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        Field::new("s", DataType::Int64, true).with_id(goose_ir::next_column_id()),
        Field::new("a", DataType::Float64, true).with_id(goose_ir::next_column_id()),
    ]);
    let avg_expr = Expr::Aggregate {
        func: AggFunc::Avg,
        args: vec![val_col],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        order_by: vec![],
        data_type: DataType::Float64,
    };
    let single_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("skew_agg_t", schema.clone()),
            }),
            partitioning: Partitioning::Hash(vec![k_col.clone()], 3),
        }),
        group_exprs: vec![k_col.clone()],
        aggr_exprs: vec![count_star(), sum(cnt_col), avg_expr],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: single_schema.clone(),
    };
    let (exp_single, _) = coord
        .execute_plan(&single_plan, &local_cfg, &catalog)
        .unwrap();
    let (act_single, prof_single) = coord
        .execute_plan(&single_plan, &tcp_cfg, &catalog)
        .unwrap();
    assert!(
        prof_single.aqe.skew_splits >= 1 && prof_single.aqe.skew_hot_buckets >= 1,
        "expected skewed HashAgg(Single) split, got {:?}",
        prof_single.aqe
    );
    assert_eq!(
        collect_sorted_rows(&single_schema, &act_single),
        collect_sorted_rows(&single_schema, &exp_single),
        "HashAgg(Single) skew split parity mismatch"
    );

    // 3. Skewed global Distinct (including NULL keys and hot duplicate keys)
    let distinct_schema = Schema::new(vec![schema.field(0).clone()]);
    let distinct_plan = PhysicalPlan::Distinct {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Project {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("skew_agg_t", schema.clone()),
                }),
                exprs: vec![k_col.clone()],
                schema: distinct_schema.clone(),
            }),
            partitioning: Partitioning::Hash(vec![k_col], 3),
        }),
        partial: false,
    };
    let (exp_dist, _) = coord
        .execute_plan(&distinct_plan, &local_cfg, &catalog)
        .unwrap();
    let (act_dist, prof_dist) = coord
        .execute_plan(&distinct_plan, &tcp_cfg, &catalog)
        .unwrap();
    assert!(
        prof_dist.aqe.skew_splits >= 1 && prof_dist.aqe.skew_hot_buckets >= 1,
        "expected skewed Distinct split, got {:?}",
        prof_dist.aqe
    );
    assert_eq!(
        collect_sorted_rows(&distinct_schema, &act_dist),
        collect_sorted_rows(&distinct_schema, &exp_dist),
        "Distinct skew split parity mismatch"
    );

    for w in &mut workers {
        w.stop();
    }
}

#[test]
fn range_splitters_weight_driver_and_worker_populations() {
    use goose_distributed::range_sort::SortKeySampler;

    let pool = MemoryPool::new(1 << 20);
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let exprs = [SortExpr::new(
        goose_ir::col_ref(&schema.fields[0]),
        true,
        false,
    )];
    let sample = |seed, range: std::ops::Range<i64>| {
        let mut sampler = SortKeySampler::new(256, seed, &pool);
        let batch = make_batch(&schema, vec![range.map(ScalarValue::Int64).collect()]);
        sampler.observe_batch(&batch, &exprs).unwrap();
        sampler
    };
    for large_first in [false, true] {
        let mut worker = SortKeySampler::new(256, 17, &pool);
        let mut drivers = [sample(1, -256..0), sample(2, 0..65536)];
        if large_first {
            drivers.reverse();
        }
        for driver in drivers {
            worker.merge(driver);
        }
        let mut samples = worker.into_samples();
        assert_eq!(samples.len(), 256);
        samples.extend(sample(3, 65536..65792).into_samples());
        assert_eq!(samples.iter().map(|s| s.weight).sum::<u64>(), 66048);
        let cuts = compute_range_splitters(&mut samples, &exprs, 4);
        assert_eq!(cuts.len(), 3);
        for (cut, expected) in cuts.iter().zip([16384, 32768, 49152]) {
            let ScalarValue::Int64(key) = cut[0] else {
                panic!("integer key")
            };
            assert!(key.abs_diff(expected) < 8192, "{cuts:?}");
        }
    }
}

#[test]
fn c3_sampled_range_partitioned_parallel_global_sort_tcp() {
    // Unit-check splitter ordering & tie determinism first.
    let exprs = vec![
        SortExpr {
            expr: col("k1"),
            asc: false,
            nulls_first: true,
        },
        SortExpr {
            expr: col("k2"),
            asc: true,
            nulls_first: false,
        },
    ];
    let mut unit_samples: Vec<_> = [
        vec![ScalarValue::Int64(10), ScalarValue::Int64(1)],
        vec![ScalarValue::Null(DataType::Int64), ScalarValue::Int64(5)],
        vec![ScalarValue::Int64(50), ScalarValue::Null(DataType::Int64)],
        vec![ScalarValue::Int64(50), ScalarValue::Int64(2)],
        vec![ScalarValue::Int64(50), ScalarValue::Int64(2)],
        vec![ScalarValue::Int64(20), ScalarValue::Int64(3)],
    ]
    .map(|key| SortSample { key, weight: 1 })
    .into();
    let splitters = compute_range_splitters(&mut unit_samples, &exprs, 4);
    assert!(!splitters.is_empty());
    let spec = RangePartitionSpec {
        exprs: exprs.clone(),
        splitters: splitters.clone(),
        num_partitions: (splitters.len() + 1) as u16,
    };
    // Equal keys map to identical partitions; ordered keys map monotonically.
    let p_tie_a = range_partition_for_key(&[ScalarValue::Int64(50), ScalarValue::Int64(2)], &spec);
    let p_tie_b = range_partition_for_key(&[ScalarValue::Int64(50), ScalarValue::Int64(2)], &spec);
    assert_eq!(p_tie_a, p_tie_b);
    let mut prev_part = 0usize;
    for row in &unit_samples {
        let p = range_partition_for_key(row, &spec);
        assert!(p >= prev_part, "range partition must be monotonic");
        prev_part = p;
    }

    // Real 4-worker TCP global sort with multi-column ASC/DESC, NULLS FIRST/LAST, heavy ties,
    // floats (-0.0, 0.0, NaN), Utf8, and Decimal128.
    let (mut workers, addrs) = start_workers(4);
    let schema = Schema::new(vec![
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Float64, true),
        Field::new("label", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]);
    let mut batches = Vec::new();
    for chunk in 0..16i64 {
        let mut rows = Vec::with_capacity(1024);
        for i in 0..1024i64 {
            let g = chunk * 1024 + i;
            let mixed = g
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let k1 = match mixed & 31 {
                0 => ScalarValue::Null(DataType::Int64),
                1..=4 => ScalarValue::Int64(42), // heavy tie group
                _ => ScalarValue::Int64(((mixed >> 8) % 500) - 250),
            };
            let k2 = match (mixed >> 16) & 15 {
                0 => ScalarValue::Null(DataType::Float64),
                1 => ScalarValue::Float64(-0.0),
                2 => ScalarValue::Float64(0.0),
                3 => ScalarValue::Float64(f64::NAN),
                _ => ScalarValue::Float64((((mixed >> 20) % 200) as f64) - 100.0),
            };
            let label = if (mixed >> 28) & 7 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("k{:03}", (mixed >> 32) % 250))
            };
            rows.push(vec![k1, k2, label, ScalarValue::Int64(g)]);
        }
        batches.push(batch_from_rows(&schema, &rows));
    }

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "big_sort_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "big_sort_t",
            schema.clone(),
            batches,
        )),
    );
    catalog.insert(
        "small_sort_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "small_sort_t",
            schema.clone(),
            vec![batch_from_rows(
                &schema,
                &(0..64i64)
                    .map(|i| {
                        vec![
                            ScalarValue::Int64(64 - i),
                            ScalarValue::Float64(i as f64),
                            ScalarValue::Utf8(format!("s{i:02}")),
                            ScalarValue::Int64(i),
                        ]
                    })
                    .collect::<Vec<_>>(),
            )],
        )),
    );

    let sort_exprs = vec![
        SortExpr {
            expr: col("k1"),
            asc: false,
            nulls_first: true,
        },
        SortExpr {
            expr: col("k2"),
            asc: true,
            nulls_first: false,
        },
        SortExpr {
            expr: col("label"),
            asc: true,
            nulls_first: true,
        },
        SortExpr {
            expr: col("id"),
            asc: true,
            nulls_first: false,
        },
    ];
    let make_sort_plan = |tbl: &str| PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new(tbl, schema.clone()),
            }),
            partitioning: Partitioning::Single,
        }),
        exprs: sort_exprs.clone(),
    };

    let coord = Coordinator::default();
    let local_cfg = ExecutionConfig::default().with_num_drivers(2);
    let tcp_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });

    // Big sort (16,384 rows): activates sampled range-partitioned parallel sort across 4 workers.
    let big_plan = make_sort_plan("big_sort_t");
    let (exp_batches, _) = coord.execute_plan(&big_plan, &local_cfg, &catalog).unwrap();
    let (act_batches, profile) = coord.execute_plan(&big_plan, &tcp_cfg, &catalog).unwrap();
    assert!(
        profile
            .exchange_profiles
            .values()
            .any(|p| p.operator.contains("[range-partitioned sort")),
        "expected range-partitioned parallel sort in profile, got {:?}",
        profile
            .exchange_profiles
            .values()
            .map(|p| &p.operator)
            .collect::<Vec<_>>()
    );
    let exp_rows = collect_rows_in_order(&schema, &exp_batches);
    let act_rows = collect_rows_in_order(&schema, &act_batches);
    assert_eq!(act_rows.len(), exp_rows.len());
    assert_eq!(act_rows.len(), 16_384);
    for (idx, (a, e)) in act_rows.iter().zip(exp_rows.iter()).enumerate() {
        assert_eq!(
            compare_sort_key_rows(a, e, &sort_exprs),
            std::cmp::Ordering::Equal,
            "sort key mismatch at row {idx}: actual={a:?}, expected={e:?}"
        );
        assert_eq!(a[3], e[3], "tie-break id mismatch at row {idx}");
    }

    // Paged root query must also preserve strict global 0..W partition order.
    let paged = coord
        .execute_plan_paged(&big_plan, &tcp_cfg, &catalog, None, None)
        .unwrap();
    let mut paged_batches = Vec::new();
    loop {
        let page = paged.next_page(2048).unwrap();
        if page.is_empty() {
            break;
        }
        paged_batches.extend(page);
    }
    let paged_rows = collect_rows_in_order(&schema, &paged_batches);
    assert_eq!(paged_rows.len(), exp_rows.len());
    for (idx, (a, e)) in paged_rows.iter().zip(exp_rows.iter()).enumerate() {
        assert_eq!(
            compare_sort_key_rows(a, e, &sort_exprs),
            std::cmp::Ordering::Equal,
            "paged sort order mismatch at row {idx}"
        );
        assert_eq!(a[3], e[3], "paged tie-break id mismatch at row {idx}");
    }

    // Small sort (64 rows < threshold): takes single-worker fast path with exact order parity.
    let small_plan = make_sort_plan("small_sort_t");
    let (exp_small, _) = coord
        .execute_plan(&small_plan, &local_cfg, &catalog)
        .unwrap();
    let (act_small, small_prof) = coord.execute_plan(&small_plan, &tcp_cfg, &catalog).unwrap();
    assert!(
        !small_prof
            .exchange_profiles
            .values()
            .any(|p| p.operator.contains("[range-partitioned sort")),
        "small sort should keep single-worker fast path"
    );
    assert_eq!(
        collect_rows_in_order(&schema, &act_small),
        collect_rows_in_order(&schema, &exp_small)
    );

    for w in &mut workers {
        w.stop();
    }
}

#[test]
fn c3_exchange_scatter_bounded_and_single_gather_parity() {
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::test_utils::operators::exchange::CompiledPartitioning;
    use goose_exec::test_utils::operators::exchange::partition_batch;

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]);
    let rows: Vec<Vec<ScalarValue>> = (0..8192i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i * 13),
                ScalarValue::Utf8(format!("v{i}")),
            ]
        })
        .collect();
    let batch = batch_from_rows(&schema, &rows);
    let part = Partitioning::Hash(vec![col("k")], 64);

    let expected = partition_batch(batch.clone(), &part, 64, &Default::default()).unwrap();
    let mut exp_by_bucket: Vec<Vec<i64>> = vec![Vec::new(); 64];
    for (b, shard) in expected {
        for r in 0..shard.num_rows {
            let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                unreachable!();
            };
            exp_by_bucket[b].push(v);
        }
    }

    // 1. Unconstrained single-gather scatter across 64 buckets.
    let compiled = CompiledPartitioning::new(&part);
    let mut act_unconstrained: Vec<Vec<i64>> = vec![Vec::new(); 64];
    compiled
        .scatter_batch_compiled(
            batch.clone(),
            64,
            &Default::default(),
            0,
            &|| Ok(()),
            |b, shard| {
                for r in 0..shard.num_rows {
                    let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                        unreachable!();
                    };
                    act_unconstrained[b].push(v);
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(act_unconstrained, exp_by_bucket);

    // 2. Tight memory pool forcing `scatter_bounded` single-pass `bucket_ids` across 64 buckets.
    let tight_pool = MemoryPool::new(48 * 1024);
    let bounded = CompiledPartitioning::new(&part).with_pool(Some(&tight_pool));
    let mut act_bounded: Vec<Vec<i64>> = vec![Vec::new(); 64];
    bounded
        .scatter_batch_compiled(batch, 64, &Default::default(), 0, &|| Ok(()), |b, shard| {
            for r in 0..shard.num_rows {
                let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                    unreachable!();
                };
                act_bounded[b].push(v);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(act_bounded, exp_by_bucket);
    assert!(tight_pool.peak_bytes() <= 48 * 1024);

    // 3. Virtual bucketing: plan carries `plan_parts = 4` while runtime scatters into `16` buckets
    //    under a tight pool forcing `scatter_bounded`. Buckets `4..16` must match
    //    `partition_batch(..., 16)` exactly.
    let virtual_part = Partitioning::Hash(vec![col("k")], 4);
    let batch_v = batch_from_rows(&schema, &rows);
    let exp_v = partition_batch(batch_v.clone(), &virtual_part, 16, &Default::default()).unwrap();
    let mut exp_v_buckets: Vec<Vec<i64>> = vec![Vec::new(); 16];
    for (b, shard) in exp_v {
        for r in 0..shard.num_rows {
            let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                unreachable!();
            };
            exp_v_buckets[b].push(v);
        }
    }
    assert!(
        exp_v_buckets[4..].iter().any(|b| !b.is_empty()),
        "virtual bucketing must populate buckets beyond plan_parts=4"
    );
    let tight_v_pool = MemoryPool::new(48 * 1024);
    let bounded_v = CompiledPartitioning::new(&virtual_part).with_pool(Some(&tight_v_pool));
    let mut act_v_buckets: Vec<Vec<i64>> = vec![Vec::new(); 16];
    bounded_v
        .scatter_batch_compiled(
            batch_v,
            16,
            &Default::default(),
            0,
            &|| Ok(()),
            |b, shard| {
                for r in 0..shard.num_rows {
                    let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                        unreachable!();
                    };
                    act_v_buckets[b].push(v);
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(act_v_buckets, exp_v_buckets);
    assert!(tight_v_pool.peak_bytes() <= 48 * 1024);
}

#[test]
fn c3_sampled_range_global_sort_mixed_inline_paged_order_tcp() {
    use parking_lot::Mutex;

    let (mut workers, addrs) = start_workers(2);
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);

    // 15,000 wide rows with k = 1 (~2 MiB -> Worker 0 exceeds 64 KiB inline threshold)
    // + 1,384 narrow rows with k = 1000..2384 (~16 KiB -> Worker 1 would inline if threshold
    // were not forced to 0 for ordered range-sort workers).
    let wide = "A".repeat(128);
    let mut batches = Vec::new();
    for chunk in 0..16i64 {
        let mut rows = Vec::with_capacity(1024);
        for i in 0..1024i64 {
            let g = chunk * 1024 + i;
            if g < 15_000 {
                rows.push(vec![ScalarValue::Int64(1), ScalarValue::Utf8(wide.clone())]);
            } else {
                rows.push(vec![
                    ScalarValue::Int64(1000 + (g - 15_000)),
                    ScalarValue::Utf8(String::new()),
                ]);
            }
        }
        batches.push(batch_from_rows(&schema, &rows));
    }

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "skew_sort_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "skew_sort_t",
            schema.clone(),
            batches,
        )),
    );

    let sort_exprs = vec![SortExpr {
        expr: col("k"),
        asc: true,
        nulls_first: false,
    }];
    let plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("skew_sort_t", schema.clone()),
            }),
            partitioning: Partitioning::Single,
        }),
        exprs: sort_exprs.clone(),
    };

    let coord = Coordinator::default();
    let local_cfg = ExecutionConfig::default().with_num_drivers(2);
    let (exp_batches, _) = coord.execute_plan(&plan, &local_cfg, &catalog).unwrap();
    let exp_keys: Vec<i64> = collect_rows_in_order(&schema, &exp_batches)
        .into_iter()
        .map(|r| match r[0] {
            ScalarValue::Int64(v) => v,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(exp_keys.len(), 16_384);
    assert_eq!(exp_keys[0], 1);
    assert_eq!(exp_keys[14_999], 1);
    assert_eq!(exp_keys[15_000], 1000);
    assert_eq!(exp_keys[16_383], 2383);

    let mut tcp_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    tcp_cfg.result_page_inline_threshold_bytes = Some(64 * 1024);

    // 1. Standard `execute_plan` must preserve strict Worker 0 -> Worker 1 global order.
    let (act_batches, profile) = coord.execute_plan(&plan, &tcp_cfg, &catalog).unwrap();
    assert!(
        profile
            .exchange_profiles
            .values()
            .any(|p| p.operator.contains("[range-partitioned sort")),
        "expected range-partitioned parallel sort to activate"
    );
    let act_keys: Vec<i64> = collect_rows_in_order(&schema, &act_batches)
        .into_iter()
        .map(|r| match r[0] {
            ScalarValue::Int64(v) => v,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(
        act_keys, exp_keys,
        "mixed-size range-sort workers must not reorder inline vs paged output"
    );

    // 2. `execute_plan_paged` must preserve strict Worker 0 -> Worker 1 global order.
    let paged = coord
        .execute_plan_paged(&plan, &tcp_cfg, &catalog, None, None)
        .unwrap();
    let mut paged_batches = Vec::new();
    loop {
        let page = paged.next_page(2048).unwrap();
        if page.is_empty() {
            break;
        }
        paged_batches.extend(page);
    }
    let paged_keys: Vec<i64> = collect_rows_in_order(&schema, &paged_batches)
        .into_iter()
        .map(|r| match r[0] {
            ScalarValue::Int64(v) => v,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(paged_keys, exp_keys, "paged mixed-size range sort mismatch");

    // 3. `execute_plan_with_output` streaming callback must also receive strict 0..W order.
    let streamed = Arc::new(Mutex::new(Vec::<RowVector>::new()));
    let streamed_cb = Arc::clone(&streamed);
    let output: goose_exec::engine::RootOutput = Arc::new(move |batch| {
        streamed_cb.lock().push(batch);
        Ok(())
    });
    let (ret_batches, _) = coord
        .execute_plan_with_options(
            &plan,
            &tcp_cfg,
            &catalog,
            goose_distributed::cluster::ExecuteOptions {
                output: Some(&output),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(ret_batches.is_empty());
    let streamed_guard = streamed.lock();
    let streamed_keys: Vec<i64> = collect_rows_in_order(&schema, &streamed_guard)
        .into_iter()
        .map(|r| match r[0] {
            ScalarValue::Int64(v) => v,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(
        streamed_keys, exp_keys,
        "streamed mixed-size range sort mismatch"
    );

    for w in &mut workers {
        w.stop();
    }
}

#[test]
#[ignore = "manual release timing measurement for C3 parallel sort and pipelined join"]
fn c3_release_timing_evidence() {
    use fastant::Instant;

    let (mut workers, addrs4) = start_workers(4);
    let addrs1 = vec![addrs4[0].clone()];

    // 1. Global Sort: 1-worker vs 4-worker sampled range-partitioned parallel sort (262,144 rows).
    let sort_schema = Schema::new(vec![
        Field::new("k1", DataType::Int64, false),
        Field::new("k2", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
    ]);
    let mut sort_batches = Vec::new();
    for chunk in 0..64i64 {
        let mut rows = Vec::with_capacity(4096);
        for i in 0..4096i64 {
            let g = chunk * 4096 + i;
            let h = g.wrapping_mul(6364136223846793005).wrapping_add(1);
            rows.push(vec![
                ScalarValue::Int64((h >> 12) % 1_000_000),
                ScalarValue::Utf8(format!("key_{:06}", (h >> 24) % 500_000)),
                ScalarValue::Int64(g),
            ]);
        }
        sort_batches.push(batch_from_rows(&sort_schema, &rows));
    }
    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "bench_sort".to_owned(),
        Arc::new(MemoryTableSource::new(
            "bench_sort",
            sort_schema.clone(),
            sort_batches,
        )),
    );
    let sort_plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("bench_sort", sort_schema.clone()),
            }),
            partitioning: Partitioning::Single,
        }),
        exprs: vec![
            SortExpr {
                expr: col("k1"),
                asc: false,
                nulls_first: true,
            },
            SortExpr {
                expr: col("k2"),
                asc: true,
                nulls_first: false,
            },
            SortExpr {
                expr: col("id"),
                asc: true,
                nulls_first: false,
            },
        ],
    };
    let coord = Coordinator::default();
    let cfg_1w = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs1,
        });
    let cfg_4w = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs4.clone(),
        });
    // Warmup
    let _ = coord.execute_plan(&sort_plan, &cfg_1w, &cat).unwrap();
    let _ = coord.execute_plan(&sort_plan, &cfg_4w, &cat).unwrap();
    let mut t1_ms = Vec::new();
    let mut t4_ms = Vec::new();
    for _ in 0..3 {
        let s = Instant::now();
        let (b1, _) = coord.execute_plan(&sort_plan, &cfg_1w, &cat).unwrap();
        t1_ms.push(s.elapsed().as_secs_f64() * 1000.0);
        let s = Instant::now();
        let (b4, _) = coord.execute_plan(&sort_plan, &cfg_4w, &cat).unwrap();
        t4_ms.push(s.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(
            b1.iter().map(RowVector::active_rows).sum::<usize>(),
            b4.iter().map(RowVector::active_rows).sum::<usize>()
        );
    }
    t1_ms.sort_by(f64::total_cmp);
    t4_ms.sort_by(f64::total_cmp);

    // 2. HashJoin Build-Barrier + Pipelined-Probe (Interactive) vs Batch on 262,144 probe rows.
    let probe_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("pv", DataType::Int64, false),
    ])
    .with_global_ids();
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ])
    .with_global_ids();
    let pk_col = goose_ir::col_ref(probe_schema.field(0));
    let bk_col = goose_ir::col_ref(build_schema.field(0));
    let mut probe_batches = Vec::new();
    for chunk in 0..64i64 {
        let rows: Vec<Vec<ScalarValue>> = (0..4096i64)
            .map(|i| {
                let id = chunk * 4096 + i;
                vec![ScalarValue::Int64(id % 1024), ScalarValue::Int64(id)]
            })
            .collect();
        probe_batches.push(batch_from_rows(&probe_schema, &rows));
    }
    let build_rows: Vec<Vec<ScalarValue>> = (0..1024i64)
        .map(|k| vec![ScalarValue::Int64(k), ScalarValue::Int64(k * 7)])
        .collect();
    cat.insert(
        "bench_probe".to_owned(),
        Arc::new(MemoryTableSource::new(
            "bench_probe",
            probe_schema.clone(),
            probe_batches,
        )),
    );
    cat.insert(
        "bench_build".to_owned(),
        Arc::new(MemoryTableSource::new(
            "bench_build",
            build_schema.clone(),
            vec![batch_from_rows(&build_schema, &build_rows)],
        )),
    );
    let join_schema = probe_schema.merge(&build_schema);
    let join_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("bench_probe", probe_schema),
            }),
            partitioning: Partitioning::RoundRobin(4),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("bench_build", build_schema),
            }),
            partitioning: Partitioning::Broadcast,
        }),
        on: vec![(pk_col, bk_col)],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: join_schema,
    };
    let mut cfg_batch = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs4.clone(),
        });
    cfg_batch.stage_execution_mode = StageExecutionMode::Batch;
    cfg_batch.pipeline_overlap_enabled = false;
    let mut cfg_pipe = cfg_batch.clone();
    cfg_pipe.stage_execution_mode = StageExecutionMode::Interactive;
    cfg_pipe.pipeline_overlap_enabled = true;
    let _ = coord.execute_plan(&join_plan, &cfg_batch, &cat).unwrap();
    let _ = coord.execute_plan(&join_plan, &cfg_pipe, &cat).unwrap();
    let mut tb_ms = Vec::new();
    let mut tp_ms = Vec::new();
    for _ in 0..3 {
        let s = Instant::now();
        let _ = coord.execute_plan(&join_plan, &cfg_batch, &cat).unwrap();
        tb_ms.push(s.elapsed().as_secs_f64() * 1000.0);
        let s = Instant::now();
        let _ = coord.execute_plan(&join_plan, &cfg_pipe, &cat).unwrap();
        tp_ms.push(s.elapsed().as_secs_f64() * 1000.0);
    }
    tb_ms.sort_by(f64::total_cmp);
    tp_ms.sort_by(f64::total_cmp);

    eprintln!(
        "C3_TIMING sort_262k: 1w_median={:.2}ms 4w_range_median={:.2}ms speedup={:.2}x | join_probe_262k: batch_median={:.2}ms pipelined_median={:.2}ms speedup={:.2}x",
        t1_ms[1],
        t4_ms[1],
        t1_ms[1] / t4_ms[1].max(0.01),
        tb_ms[1],
        tp_ms[1],
        tb_ms[1] / tp_ms[1].max(0.01),
    );
    for w in &mut workers {
        w.stop();
    }
}
