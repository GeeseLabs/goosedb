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
use goose_distributed::pull_stream::PullShuffleConfig;
use goose_exec::planner::BuildSide;
use goose_exec::*;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::count_star;
use goose_ir::lit;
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

fn start_two_workers() -> (WorkerNode, WorkerNode, Vec<String>) {
    let w_cfg = ExecutionConfig::default().with_num_drivers(2);
    let w1 = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        w_cfg.clone(),
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let w2 = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        w_cfg,
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let addrs = vec![w1.addr(), w2.addr()];
    (w1, w2, addrs)
}

fn collect_sorted_rows(schema: &Schema, batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    if batches.is_empty() {
        return Vec::new();
    }
    let combined = RowVector::concat(Arc::new(schema.clone()), batches).unwrap();
    let mut rows: Vec<Vec<ScalarValue>> = (0..combined.num_rows)
        .map(|i| combined.get_row(i))
        .collect();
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
fn work_lease_morsels_and_files_wired_in_tcp_scans_exact_parity() {
    let (mut w1, mut w2, addrs) = start_two_workers();

    // 1. Mode B (Morsels): 64 morsels of 16 rows each on an in-memory source with threshold = 4.
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let mut mem_batches = Vec::new();
    let mut expected_sum = 0i64;
    let mut expected_count = 0i64;
    for chunk in 0..64i64 {
        let mut rows = Vec::new();
        for i in 0..16i64 {
            let id = chunk * 16 + i;
            let val = (id % 97) + 1;
            expected_sum += val;
            expected_count += 1;
            rows.push(vec![ScalarValue::Int64(id), ScalarValue::Int64(val)]);
        }
        mem_batches.push(batch_from_rows(&schema, &rows));
    }
    let mem_src = Arc::new(MemoryTableSource::new(
        "morsel_tbl",
        schema.clone(),
        mem_batches,
    ));

    // 2. Mode A (Files): 12 Parquet files on disk with threshold = 4.
    let dir = tempfile::tempdir().unwrap();
    let mut paths = Vec::new();
    let mut expected_pq_sum = 0i64;
    let mut expected_pq_count = 0i64;
    for file_idx in 0..12i64 {
        let mut rows = Vec::new();
        for i in 0..32i64 {
            let id = file_idx * 32 + i;
            let val = (id % 53) + 3;
            expected_pq_sum += val;
            expected_pq_count += 1;
            rows.push(vec![ScalarValue::Int64(id), ScalarValue::Int64(val)]);
        }
        let batch = batch_from_rows(&schema, &rows);
        let path = dir.path().join(format!("part_{file_idx:03}.parquet"));
        goose_io::write_parquet_file(&path, &schema, &[batch], 16).unwrap();
        paths.push(path);
    }
    let pq_src = Arc::new(goose_io::ParquetTableSource::open("pq_tbl", paths).unwrap());

    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert("morsel_tbl".into(), mem_src);
    cat.insert("pq_tbl".into(), pq_src);

    let agg_schema = Schema::new(vec![
        Field::new("cnt", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]);
    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(16)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    cfg.dynamic_work_lease_threshold = 4;

    let coord = Coordinator::default();
    for (tbl, exp_cnt, exp_sum) in [
        ("morsel_tbl", expected_count, expected_sum),
        ("pq_tbl", expected_pq_count, expected_pq_sum),
    ] {
        let logical = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
            grouping_sets: vec![],
            default_groups: vec![],
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                tbl,
                schema.clone(),
            ))),
            group_exprs: vec![],
            aggr_exprs: vec![count_star(), sum(col("v"))],
            schema: agg_schema.clone(),
        });
        let phys = PhysicalPlanner::new(&cfg, &cat).plan(&logical).unwrap();
        let (batches, _) = coord.execute_plan(&phys, &cfg, &cat).unwrap();
        let rows = collect_sorted_rows(&agg_schema, &batches);
        assert_eq!(
            rows,
            vec![vec![
                ScalarValue::Int64(exp_cnt),
                ScalarValue::Int64(exp_sum)
            ]],
            "exact row parity under WorkLeaseQueue for {tbl}"
        );
    }

    w1.stop();
    w2.stop();
}

#[test]
fn result_partition_pager_wired_in_tcp_paged_and_threshold_streaming() {
    let (mut w1, mut w2, addrs) = start_two_workers();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);
    let mut batches = Vec::new();
    let mut expected_rows = Vec::new();
    for chunk in 0..20i64 {
        let mut rows = Vec::new();
        for i in 0..200i64 {
            let id = chunk * 200 + i;
            let payload = format!("row_payload_{id:06}_abcdefghij");
            let r = vec![ScalarValue::Int64(id), ScalarValue::Utf8(payload)];
            expected_rows.push(r.clone());
            rows.push(r);
        }
        batches.push(batch_from_rows(&schema, &rows));
    }
    let src = Arc::new(MemoryTableSource::new("big_out", schema.clone(), batches));
    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert("big_out".into(), src);

    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("big_out", schema.clone()),
    };
    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(256)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    cfg.result_page_inline_threshold_bytes = Some(1024);

    let coord = Coordinator::default();

    // 1. Coordinator::execute_plan_paged streams pages under tight in-flight budget.
    let mut pull_cfg = PullShuffleConfig::for_pool(&MemoryPool::unbounded(), 2, false);
    pull_cfg.max_inflight_fetch_bytes = 64 * 1024;
    let paged = coord
        .execute_plan_paged(&plan, &cfg, &cat, None, Some(pull_cfg))
        .unwrap();
    let mut paged_batches = Vec::new();
    let mut pages = 0usize;
    loop {
        let page = paged.next_page(250).unwrap();
        if page.is_empty() {
            break;
        }
        let page_rows: usize = page.iter().map(|b| b.active_rows()).sum();
        assert!(page_rows <= 250, "page must respect max_rows bound");
        pages += 1;
        paged_batches.extend(page);
    }
    assert!(pages >= 16, "4000 rows in pages of <=250 needs >=16 pages");
    let stats = paged.pull_stats().expect("distributed pager stats");
    assert!(
        stats.wire_bytes_fetched > 0,
        "must fetch paged partition chunks"
    );
    drop(paged); // exercises PagedTcpJobGuard ClearJob cleanup

    expected_rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(collect_sorted_rows(&schema, &paged_batches), expected_rows);

    // 2. Regular execute_plan transparently drains paged worker results when inline threshold
    //    trips.
    let (regular_batches, _) = coord.execute_plan(&plan, &cfg, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&schema, &regular_batches),
        expected_rows
    );

    w1.stop();
    w2.stop();
}

#[test]
fn all_scalar_types_and_composite_key_cross_node_runtime_filters_tcp() {
    let (mut w1, mut w2, addrs) = start_two_workers();
    let coord = Coordinator::default();

    // Test every newly supported scalar key type with NULLs and selective build in a real
    // 2-worker TCP distributed hash join, asserting exact parity with single-node local execution.
    let run_scalar_join_case =
        |label: &str, dt: DataType, probe_keys: Vec<ScalarValue>, build_keys: Vec<ScalarValue>| {
            let p_schema = Schema::new(vec![
                Field::new("pk", dt.clone(), true),
                Field::new("pv", DataType::Int64, false),
            ])
            .with_global_ids();
            let b_schema = Schema::new(vec![
                Field::new("bk", dt.clone(), true),
                Field::new("bv", DataType::Int64, false),
            ])
            .with_global_ids();
            let pk_col = goose_ir::col_ref(p_schema.field(0));
            let bk_col = goose_ir::col_ref(b_schema.field(0));
            let bv_col = goose_ir::col_ref(b_schema.field(1));
            let p_rows: Vec<Vec<ScalarValue>> = probe_keys
                .into_iter()
                .enumerate()
                .map(|(i, k)| vec![k, ScalarValue::Int64(i as i64)])
                .collect();
            let b_rows: Vec<Vec<ScalarValue>> = build_keys
                .into_iter()
                .enumerate()
                .map(|(i, k)| vec![k, ScalarValue::Int64(i as i64)])
                .collect();
            let p_src = Arc::new(MemoryTableSource::new(
                "probe",
                p_schema.clone(),
                vec![batch_from_rows(&p_schema, &p_rows)],
            ));
            let b_src = Arc::new(MemoryTableSource::new(
                "build",
                b_schema.clone(),
                vec![batch_from_rows(&b_schema, &b_rows)],
            ));
            let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
            cat.insert("probe".into(), p_src);
            cat.insert("build".into(), b_src);

            let join_schema = p_schema.merge(&b_schema);
            // Force both inputs through Hash exchanges with a selective filter on build so the
            // distributed DAG emits cross-node Runtime Filter summaries (typed bounds + Bloom).
            let build_filtered = PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("build", b_schema.clone()),
                }),
                predicate: binary(bv_col, BinaryOp::Lt, lit(ScalarValue::Int64(10))),
            };
            let local_plan = PhysicalPlan::HashJoin {
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("probe", p_schema.clone()),
                }),
                right: Box::new(build_filtered.clone()),
                join_type: JoinType::Inner,
                on: vec![(pk_col.clone(), bk_col.clone())],
                null_equals_null: vec![false],
                filter: None,
                schema: join_schema.clone(),
                build_side: BuildSide::Right,
                output_projection: None,
            };
            let dist_plan = PhysicalPlan::HashJoin {
                left: Box::new(PhysicalPlan::Exchange {
                    input: Box::new(PhysicalPlan::Scan {
                        spec: TableScanSpec::new("probe", p_schema.clone()),
                    }),
                    partitioning: Partitioning::Hash(vec![pk_col.clone()], addrs.len()),
                }),
                right: Box::new(PhysicalPlan::Exchange {
                    input: Box::new(build_filtered),
                    partitioning: Partitioning::Hash(vec![bk_col.clone()], addrs.len()),
                }),
                join_type: JoinType::Inner,
                on: vec![(pk_col, bk_col)],
                null_equals_null: vec![false],
                filter: None,
                schema: join_schema.clone(),
                build_side: BuildSide::Right,
                output_projection: None,
            };
            let cfg_local = ExecutionConfig::default().with_num_drivers(2);
            let mut cfg_tcp = ExecutionConfig::default()
                .with_num_drivers(2)
                .with_morsel_size(128)
                .with_execution_mode(ExecutionMode::DistributedTcp {
                    worker_addrs: addrs.clone(),
                });
            cfg_tcp.aqe_enabled = true;
            cfg_tcp.aqe_broadcast_join_threshold_bytes = 0;
            cfg_tcp.aqe_target_stage_bytes_per_worker = 1024;

            let (local_b, _) = coord.execute_plan(&local_plan, &cfg_local, &cat).unwrap();
            let (tcp_b, _) = coord.execute_plan(&dist_plan, &cfg_tcp, &cat).unwrap();
            let expected = collect_sorted_rows(&join_schema, &local_b);
            let actual = collect_sorted_rows(&join_schema, &tcp_b);
            assert_eq!(actual, expected, "parity failed for scalar type {label}");
            assert!(
                !expected.is_empty(),
                "expected non-empty matches for {label}"
            );
        };

    let n_probe = 1000i64;
    let utf8_probe: Vec<_> = (0..n_probe)
        .map(|i| {
            if i % 50 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("key_{i:05}"))
            }
        })
        .collect();
    let utf8_build: Vec<_> = (0..30i64)
        .map(|i| {
            if i == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("key_{:05}", i * 37))
            }
        })
        .collect();
    run_scalar_join_case("Utf8", DataType::Utf8, utf8_probe, utf8_build);

    let bin_probe: Vec<_> = (0..n_probe)
        .map(|i| {
            if i % 50 == 0 {
                ScalarValue::Null(DataType::Binary)
            } else {
                ScalarValue::Binary(i.to_be_bytes().to_vec())
            }
        })
        .collect();
    let bin_build: Vec<_> = (0..30i64)
        .map(|i| ScalarValue::Binary((i * 29).to_be_bytes().to_vec()))
        .collect();
    run_scalar_join_case("Binary", DataType::Binary, bin_probe, bin_build);

    let date_probe: Vec<_> = (0..n_probe)
        .map(|i| ScalarValue::Date32(18_000 + i as i32))
        .collect();
    let date_build: Vec<_> = (0..30i64)
        .map(|i| ScalarValue::Date32(18_000 + (i * 19) as i32))
        .collect();
    run_scalar_join_case("Date32", DataType::Date32, date_probe, date_build);

    let ts_probe: Vec<_> = (0..n_probe)
        .map(|i| ScalarValue::TimestampMicros(1_700_000_000_000_000 + i * 1_000))
        .collect();
    let ts_build: Vec<_> = (0..30i64)
        .map(|i| ScalarValue::TimestampMicros(1_700_000_000_000_000 + i * 23_000))
        .collect();
    run_scalar_join_case(
        "TimestampMicros",
        DataType::TimestampMicros,
        ts_probe,
        ts_build,
    );

    let dec_dt = DataType::Decimal(18, 2);
    let dec_probe: Vec<_> = (0..n_probe)
        .map(|i| ScalarValue::Decimal128(i128::from(i * 100 + 25), 18, 2))
        .collect();
    let dec_build: Vec<_> = (0..30i64)
        .map(|i| ScalarValue::Decimal128(i128::from(i * 1700 + 25), 18, 2))
        .collect();
    run_scalar_join_case("Decimal128", dec_dt, dec_probe, dec_build);

    let i16_probe: Vec<_> = (0..n_probe)
        .map(|i| ScalarValue::Int16((i - 500) as i16))
        .collect();
    let i16_build: Vec<_> = (0..30i64)
        .map(|i| ScalarValue::Int16(((i * 31) - 500) as i16))
        .collect();
    run_scalar_join_case("Int16", DataType::Int16, i16_probe, i16_build);

    let u64_probe: Vec<_> = (0..n_probe)
        .map(|i| ScalarValue::UInt64((u64::MAX - 2000) + i as u64))
        .collect();
    let u64_build: Vec<_> = (0..30i64)
        .map(|i| ScalarValue::UInt64((u64::MAX - 2000) + (i * 13) as u64))
        .collect();
    run_scalar_join_case("UInt64", DataType::UInt64, u64_probe, u64_build);

    // Multi-column composite key (k1: Int64, k2: Utf8) where each individual column has full
    // overlap, so only the composite Bloom is selective.
    let cp_schema = Schema::new(vec![
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Utf8, true),
        Field::new("pv", DataType::Int64, false),
    ])
    .with_global_ids();
    let cb_schema = Schema::new(vec![
        Field::new("bk1", DataType::Int64, true),
        Field::new("bk2", DataType::Utf8, true),
        Field::new("bv", DataType::Int64, false),
    ])
    .with_global_ids();
    let mut cp_rows = Vec::new();
    for a in 0..40i64 {
        for b in 0..40i64 {
            let idx = a * 40 + b;
            let k1 = if idx % 101 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(a)
            };
            let k2 = if idx % 103 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("s{b:02}"))
            };
            cp_rows.push(vec![k1, k2, ScalarValue::Int64(idx)]);
        }
    }
    let mut cb_rows = Vec::new();
    // Only diagonal pairs (a, s{a}) match (40 out of 1600), while both individual columns cover
    // 0..40.
    for a in 0..40i64 {
        cb_rows.push(vec![
            ScalarValue::Int64(a),
            ScalarValue::Utf8(format!("s{a:02}")),
            ScalarValue::Int64(a),
        ]);
    }
    cb_rows.push(vec![
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Utf8("s00".into()),
        ScalarValue::Int64(999),
    ]);
    let mut c_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    c_cat.insert(
        "c_probe".into(),
        Arc::new(MemoryTableSource::new(
            "c_probe",
            cp_schema.clone(),
            vec![batch_from_rows(&cp_schema, &cp_rows)],
        )),
    );
    c_cat.insert(
        "c_build".into(),
        Arc::new(MemoryTableSource::new(
            "c_build",
            cb_schema.clone(),
            vec![batch_from_rows(&cb_schema, &cb_rows)],
        )),
    );
    let c_join_schema = cp_schema.merge(&cb_schema);
    let (ck1, ck2) = (
        goose_ir::col_ref(cp_schema.field(0)),
        goose_ir::col_ref(cp_schema.field(1)),
    );
    let (cbk1, cbk2, cbv) = (
        goose_ir::col_ref(cb_schema.field(0)),
        goose_ir::col_ref(cb_schema.field(1)),
        goose_ir::col_ref(cb_schema.field(2)),
    );
    let c_build_filtered = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("c_build", cb_schema.clone()),
        }),
        predicate: binary(cbv, BinaryOp::Lt, lit(ScalarValue::Int64(20))),
    };
    let c_local = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("c_probe", cp_schema.clone()),
        }),
        right: Box::new(c_build_filtered.clone()),
        join_type: JoinType::Inner,
        on: vec![(ck1.clone(), cbk1.clone()), (ck2.clone(), cbk2.clone())],
        null_equals_null: vec![false, false],
        filter: None,
        schema: c_join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let c_dist = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("c_probe", cp_schema),
            }),
            partitioning: Partitioning::Hash(vec![ck1.clone(), ck2.clone()], addrs.len()),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(c_build_filtered),
            partitioning: Partitioning::Hash(vec![cbk1.clone(), cbk2.clone()], addrs.len()),
        }),
        join_type: JoinType::Inner,
        on: vec![(ck1, cbk1), (ck2, cbk2)],
        null_equals_null: vec![false, false],
        filter: None,
        schema: c_join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let cfg_local = ExecutionConfig::default().with_num_drivers(2);
    let mut cfg_tcp = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(128)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    cfg_tcp.aqe_enabled = true;
    cfg_tcp.aqe_broadcast_join_threshold_bytes = 0;
    cfg_tcp.aqe_target_stage_bytes_per_worker = 1024;

    let (cl, _) = coord.execute_plan(&c_local, &cfg_local, &c_cat).unwrap();
    let (cd, _) = coord.execute_plan(&c_dist, &cfg_tcp, &c_cat).unwrap();
    let c_exp = collect_sorted_rows(&c_join_schema, &cl);
    let c_act = collect_sorted_rows(&c_join_schema, &cd);
    assert_eq!(c_act, c_exp, "composite-key Bloom TCP join parity");
    assert!(!c_exp.is_empty());

    w1.stop();
    w2.stop();
}

#[test]
fn aqe_symmetric_left_broadcast_and_low_confidence_broadcast_fallback_tcp() {
    let (mut w1, mut w2, addrs) = start_two_workers();
    let coord = Coordinator::default();

    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, true),
        Field::new("lv", DataType::Utf8, false),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, true),
        Field::new("rv", DataType::Utf8, false),
    ])
    .with_global_ids();
    let lk_col = goose_ir::col_ref(l_schema.field(0));
    let rk_col = goose_ir::col_ref(r_schema.field(0));
    let l_rows: Vec<Vec<ScalarValue>> = (0..1000i64)
        .map(|i| {
            let k = if i == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(i)
            };
            vec![k, ScalarValue::Utf8(format!("left_payload_{i:04}_zzzz"))]
        })
        .collect();
    let r_rows: Vec<Vec<ScalarValue>> = (0..2500i64)
        .map(|i| {
            let k = if i % 500 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(i % 1000)
            };
            vec![k, ScalarValue::Utf8(format!("right_payload_{i:04}_yyyy"))]
        })
        .collect();
    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "left_t".into(),
        Arc::new(MemoryTableSource::new(
            "left_t",
            l_schema.clone(),
            vec![batch_from_rows(&l_schema, &l_rows)],
        )),
    );
    cat.insert(
        "right_t".into(),
        Arc::new(MemoryTableSource::new(
            "right_t",
            r_schema.clone(),
            vec![batch_from_rows(&r_schema, &r_rows)],
        )),
    );

    let cfg_local = ExecutionConfig::default().with_num_drivers(2);

    // 1. Symmetric left-side runtime broadcast promotion on Right, RightSemi, and left-smaller
    //    Inner.
    for join_type in [JoinType::Right, JoinType::RightSemi, JoinType::Inner] {
        let join_schema = match join_type {
            JoinType::RightSemi => r_schema.clone(),
            JoinType::Right => Schema::new(vec![
                l_schema.field(0).clone().with_nullable(true),
                l_schema.field(1).clone().with_nullable(true),
                r_schema.field(0).clone(),
                r_schema.field(1).clone(),
            ]),
            _ => l_schema.merge(&r_schema),
        };
        let left_filtered = PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("left_t", l_schema.clone()),
            }),
            predicate: binary(lk_col.clone(), BinaryOp::Lt, lit(ScalarValue::Int64(8))),
        };
        let local_plan = PhysicalPlan::HashJoin {
            left: Box::new(left_filtered.clone()),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("right_t", r_schema.clone()),
            }),
            join_type,
            on: vec![(lk_col.clone(), rk_col.clone())],
            null_equals_null: vec![false],
            filter: None,
            schema: join_schema.clone(),
            build_side: BuildSide::Right,
            output_projection: None,
        };
        let dist_plan = PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Exchange {
                input: Box::new(left_filtered),
                partitioning: Partitioning::Hash(vec![lk_col.clone()], addrs.len()),
            }),
            right: Box::new(PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("right_t", r_schema.clone()),
                }),
                partitioning: Partitioning::Hash(vec![rk_col.clone()], addrs.len()),
            }),
            join_type,
            on: vec![(lk_col.clone(), rk_col.clone())],
            null_equals_null: vec![false],
            filter: None,
            schema: join_schema.clone(),
            build_side: BuildSide::Right,
            output_projection: None,
        };
        let mut cfg_tcp = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_execution_mode(ExecutionMode::DistributedTcp {
                worker_addrs: addrs.clone(),
            });
        cfg_tcp.aqe_enabled = true;
        cfg_tcp.aqe_broadcast_join_threshold_bytes = 256 * 1024;

        let (lb, _) = coord.execute_plan(&local_plan, &cfg_local, &cat).unwrap();
        let (db, prof) = coord.execute_plan(&dist_plan, &cfg_tcp, &cat).unwrap();
        assert!(
            prof.aqe.broadcast_promotions >= 1,
            "expected left-side runtime broadcast promotion for {join_type:?}, got {:?}",
            prof.aqe
        );
        assert_eq!(
            collect_sorted_rows(&join_schema, &db),
            collect_sorted_rows(&join_schema, &lb),
            "parity failed for left-broadcast {join_type:?}"
        );
    }

    // 2. Low-confidence static Broadcast fallback -> in-place Hash Shuffle when runtime build
    //    exceeds the broadcast threshold, and re-promotion when runtime build is tiny.
    let join_schema = l_schema.merge(&r_schema);
    // Low-confidence filtered build returning ~2000 rows (~60 KiB) against a 2 KiB broadcast cap.
    let big_filtered_build = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("right_t", r_schema.clone()),
        }),
        predicate: binary(rk_col.clone(), BinaryOp::GtEq, lit(ScalarValue::Int64(0))),
    };
    let static_bcast_big = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("left_t", l_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(big_filtered_build.clone()),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(lk_col.clone(), rk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let local_big = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("left_t", l_schema.clone()),
        }),
        right: Box::new(big_filtered_build),
        join_type: JoinType::Inner,
        on: vec![(lk_col.clone(), rk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let mut cfg_tight = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    cfg_tight.aqe_enabled = true;
    cfg_tight.aqe_broadcast_join_threshold_bytes = 2 * 1024; // 2 KiB cap forces fallback

    let (lb_big, _) = coord.execute_plan(&local_big, &cfg_local, &cat).unwrap();
    let (db_big, prof_big) = coord
        .execute_plan(&static_bcast_big, &cfg_tight, &cat)
        .unwrap();
    assert!(
        prof_big.aqe.broadcast_declines >= 1,
        "expected low-confidence static Broadcast fallback to Hash Shuffle, got {:?}",
        prof_big.aqe
    );
    assert_eq!(
        collect_sorted_rows(&join_schema, &db_big),
        collect_sorted_rows(&join_schema, &lb_big),
        "parity failed after low-confidence static Broadcast -> Hash fallback"
    );

    // Same low-confidence Broadcast shape when runtime build IS small (5 rows) promotes back to
    // Broadcast without shuffling probe.
    let tiny_filtered_build = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("right_t", r_schema),
        }),
        predicate: binary(rk_col.clone(), BinaryOp::Lt, lit(ScalarValue::Int64(3))),
    };
    let static_bcast_tiny = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("left_t", l_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(tiny_filtered_build.clone()),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(lk_col.clone(), rk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let local_tiny = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("left_t", l_schema),
        }),
        right: Box::new(tiny_filtered_build),
        join_type: JoinType::Inner,
        on: vec![(lk_col, rk_col)],
        null_equals_null: vec![false],
        filter: None,
        schema: join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let mut cfg_roomy = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    cfg_roomy.aqe_enabled = true;
    // Unfiltered `right_t` (~100 KiB) exceeds 16 KiB so the low-confidence guard activates,
    // while the filtered runtime output (~200 bytes) fits under 16 KiB and promotes back.
    cfg_roomy.aqe_broadcast_join_threshold_bytes = 16 * 1024;

    let (lb_tiny, _) = coord.execute_plan(&local_tiny, &cfg_local, &cat).unwrap();
    let (db_tiny, prof_tiny) = coord
        .execute_plan(&static_bcast_tiny, &cfg_roomy, &cat)
        .unwrap();
    assert!(
        prof_tiny.aqe.broadcast_promotions >= 1,
        "expected tiny low-confidence static Broadcast to promote back, got {:?}",
        prof_tiny.aqe
    );
    assert_eq!(
        collect_sorted_rows(&join_schema, &db_tiny),
        collect_sorted_rows(&join_schema, &lb_tiny),
        "parity failed when low-confidence static Broadcast stayed broadcast"
    );

    w1.stop();
    w2.stop();
}

#[test]
fn work_lease_morsels_single_file_multi_rg_local_broadcast_rf_resubdivision_parity() {
    // Regression for P0-1: single local Parquet file with 12 row groups (so Mode B `Morsels`
    // triggers because 1 file <= threshold while 12+ morsels > threshold) joined in the SAME stage
    // with a Broadcast build that prunes 11/12 RGs, causing `plan_morsels_for_drivers` to
    // re-subdivide the single surviving RG into multiple sub-morsels with non-zero offsets.
    // Also exercises folded scan projection (`output_projection` eliding the join key).
    let w_cfg = ExecutionConfig::default().with_num_drivers(4);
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

    let fact_schema = Schema::new(vec![
        Field::new("fk", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let dim_schema = Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("tag", DataType::Int64, false),
    ]);

    let rg_rows = 2_048i64;
    let num_rgs = 12i64;
    let mut fact_batches = Vec::new();
    for rg in 0..num_rgs {
        let mut rows = Vec::with_capacity(rg_rows as usize);
        for i in 0..rg_rows {
            let k = rg * rg_rows + i;
            rows.push(vec![
                ScalarValue::Int64(k),
                ScalarValue::Int64((k % 97) + 1),
            ]);
        }
        fact_batches.push(batch_from_rows(&fact_schema, &rows));
    }
    let dir = tempfile::tempdir().unwrap();
    let fact_path = dir.path().join("single_multi_rg.parquet");
    goose_io::write_parquet_file(&fact_path, &fact_schema, &fact_batches, rg_rows as usize)
        .unwrap();
    let fact_src = Arc::new(goose_io::ParquetTableSource::open("fact", vec![fact_path]).unwrap());

    // Build matches every row of RG #5 only (2048 rows -> surviving RG re-subdivides across 4
    // drivers).
    let target_rg = 5i64;
    let dim_rows: Vec<Vec<ScalarValue>> = (0..rg_rows)
        .map(|i| {
            let k = target_rg * rg_rows + i;
            vec![ScalarValue::Int64(k), ScalarValue::Int64(i)]
        })
        .collect();
    let dim_src = Arc::new(MemoryTableSource::new(
        "dim",
        dim_schema.clone(),
        vec![batch_from_rows(&dim_schema, &dim_rows)],
    ));

    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert("fact".into(), fact_src);
    cat.insert("dim".into(), dim_src);

    // Output only `val` and `tag` via `output_projection` so `fk` is elided from output.
    let join_schema = Schema::new(vec![
        Field::new("val", DataType::Int64, false),
        Field::new("tag", DataType::Int64, false),
    ]);
    let local_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("dim", dim_schema.clone()),
        }),
        join_type: JoinType::Inner,
        on: vec![(col("fk"), col("dk"))],
        null_equals_null: vec![false],
        filter: None,
        schema: join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: Some((vec![1], vec![1])),
    };
    let dist_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact_schema),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim", dim_schema),
            }),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(col("fk"), col("dk"))],
        null_equals_null: vec![false],
        filter: None,
        schema: join_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: Some((vec![1], vec![1])),
    };

    let coord = Coordinator::default();
    let cfg_local = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_morsel_size(512);
    let mut cfg_tcp = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_morsel_size(512)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    cfg_tcp.dynamic_work_lease_threshold = 4;
    // Keep the static Broadcast colocated in the scan stage so local Broadcast RF fires during scan
    // planning.
    cfg_tcp.aqe_broadcast_join_threshold_bytes = 0;

    let (local_b, _) = coord.execute_plan(&local_plan, &cfg_local, &cat).unwrap();
    let (tcp_b, _) = coord.execute_plan(&dist_plan, &cfg_tcp, &cat).unwrap();
    let expected = collect_sorted_rows(&join_schema, &local_b);
    let actual = collect_sorted_rows(&join_schema, &tcp_b);
    assert_eq!(expected.len(), rg_rows as usize);
    assert_eq!(
        actual, expected,
        "LeasedMorselCursor must not drop re-subdivided sub-morsels under local Broadcast RF"
    );

    w1.stop();
    w2.stop();
}

#[test]
fn execute_plan_paged_cancels_and_clears_workers_on_error() {
    use std::sync::atomic::AtomicBool;

    let (mut w1, mut w2, addrs) = start_two_workers();
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let rows: Vec<Vec<ScalarValue>> = (0..500i64).map(|i| vec![ScalarValue::Int64(i)]).collect();
    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "nums".into(),
        Arc::new(MemoryTableSource::new(
            "nums",
            schema.clone(),
            vec![batch_from_rows(&schema, &rows)],
        )),
    );

    let coord = Coordinator::default();
    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });

    // 1. Pre-cancelled execution fails immediately with ErrorCode::Cancelled.
    let pre_cancel = Arc::new(AtomicBool::new(true));
    let scan_plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("nums", schema.clone()),
    };
    let err = coord
        .execute_plan_paged(&scan_plan, &cfg, &cat, Some(pre_cancel), None)
        .err()
        .expect("cancelled paged query must fail");
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);

    // 2. Failing stage (division by zero) cleans up opened workers via PagedTcpJobGuard so a
    //    subsequent paged query on the same workers succeeds cleanly.
    let bad_plan = PhysicalPlan::Filter {
        input: Box::new(scan_plan.clone()),
        predicate: binary(
            binary(lit(ScalarValue::Int64(1)), BinaryOp::IntDiv, col("x")),
            BinaryOp::Gt,
            lit(ScalarValue::Int64(0)),
        ),
    };
    assert!(
        coord
            .execute_plan_paged(&bad_plan, &cfg, &cat, None, None)
            .is_err()
    );

    let ok_paged = coord
        .execute_plan_paged(&scan_plan, &cfg, &cat, None, None)
        .unwrap();
    let mut recovered = Vec::new();
    loop {
        let page = ok_paged.next_page(128).unwrap();
        if page.is_empty() {
            break;
        }
        recovered.extend(page);
    }
    assert_eq!(collect_sorted_rows(&schema, &recovered).len(), 500);
    drop(ok_paged);

    w1.stop();
    w2.stop();
}

#[test]
fn typed_exchange_filters_prune_parquet_before_the_join() {
    use ScalarValue::Date32;
    use ScalarValue::Decimal128;
    use ScalarValue::TimestampMicros;
    use ScalarValue::Utf8;
    let (mut w1, mut w2, worker_addrs) = start_two_workers();
    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp { worker_addrs });
    cfg.aqe_broadcast_join_threshold_bytes = 0;
    let coord = Coordinator::default();
    let limit = 10i128.pow(38) - 1;
    for keys in [
        ["", "租户-01", "租户-02", "租户-03", "🪿"].map(|s| Utf8(s.into())),
        ["a", "b", "c", "d", "e"].map(|s| Utf8(s.repeat(2048))),
        [-500, -99, 0, 80, 500].map(Date32),
        [-100, -2, 0, 3, 100].map(Date32),
        [i64::MIN, i64::MIN + 1, -1, i64::MAX - 1, i64::MAX].map(TimestampMicros),
        [-limit, 1 - limit, 0, limit - 1, limit].map(|n| Decimal128(n, 38, 2)),
    ] {
        let ty = keys[0].data_type();
        let probe = Schema::new(vec![Field::nullable("pk", ty.clone())]).with_global_ids();
        let build = Schema::new(vec![Field::nullable("bk", ty.clone())]).with_global_ids();
        let pk_col = goose_ir::col_ref(probe.field(0));
        let bk_col = goose_ir::col_ref(build.field(0));
        let null = ScalarValue::Null(ty.clone());
        // Two disjoint groups, one gap inside the build range, and one group with both hits.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("probe.parquet");
        let mut values = vec![keys[0].clone(); 128];
        values.extend(vec![keys[2].clone(); 128]);
        values.extend(vec![keys[4].clone(); 128]);
        values.extend([keys[1].clone(), keys[3].clone(), null.clone()]);
        let batch = make_batch(&probe, vec![values]);
        goose_io::write_parquet_file(&path, &probe, &[batch], 128).unwrap();
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "probe".into(),
            Arc::new(goose_io::ParquetTableSource::open("probe", vec![path]).unwrap()),
        );
        let exchange = |table, schema: Schema, key: goose_ir::Expr| {
            Box::new(PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new(table, schema),
                }),
                partitioning: Partitioning::Hash(vec![key], 2),
            })
        };
        let mut run = |join_type, null_safe, values: Vec<ScalarValue>| {
            let batches = if values.is_empty() {
                vec![]
            } else {
                vec![make_batch(&build, vec![values])]
            };
            catalog.insert(
                "build".into(),
                Arc::new(MemoryTableSource::new("build", build.clone(), batches)),
            );
            let plan = PhysicalPlan::HashJoin {
                left: exchange("probe", probe.clone(), pk_col.clone()),
                right: exchange("build", build.clone(), bk_col.clone()),
                join_type,
                on: vec![(pk_col.clone(), bk_col.clone())],
                null_equals_null: vec![null_safe],
                filter: None,
                schema: probe.merge(&build),
                build_side: BuildSide::Right,
                output_projection: None,
            };
            let (batches, profile) = coord.execute_plan(&plan, &cfg, &catalog).unwrap();
            let metric = |get: fn(&ExecutionProfileNode) -> u64| {
                profile
                    .exchange_profiles
                    .values()
                    .map(|root| {
                        root.sum_metric(|n| match &n.kind {
                            ProfileOperatorKind::Scan { table_name } if table_name == "probe" => {
                                get(n)
                            }
                            _ => 0,
                        })
                    })
                    .sum::<u64>()
            };
            (
                collect_sorted_rows(&plan.schema(), &batches),
                metric(|n| n.metrics.rows_out),
                metric(|n| n.metrics.pruned_row_groups),
                metric(|n| u64::from(n.rf_meta.applied_producer_join_ids.contains(&0))),
            )
        };
        let hits = vec![keys[1].clone(), keys[3].clone(), null.clone()];
        let (rows, scanned, pruned, applied) = run(JoinType::Inner, false, hits.clone());
        assert_eq!(rows.len(), 2, "{ty:?}");
        for k in [&keys[1], &keys[3]] {
            assert!(rows.contains(&vec![k.clone(), k.clone()]));
        }
        assert!(
            (2..128).contains(&scanned),
            "{ty:?} scanned {scanned}, pruned {pruned}, applied {applied}"
        );
        if !matches!(&keys[0], Utf8(s) if s.len() > 1024) {
            assert!(pruned >= 2, "{ty:?} pruned {pruned}");
        }
        assert!(applied > 0, "{ty:?}");
        if ty == DataType::Utf8 {
            let (safe, _, _, applied) = run(JoinType::Inner, true, hits.clone());
            assert_eq!((safe.len(), applied), (3, 0));
            assert!(safe.contains(&vec![null.clone(), null.clone()]));
            for (kind, count) in [(JoinType::Left, 387), (JoinType::Full, 388)] {
                let (rows, _, _, applied) = run(kind, false, hits.clone());
                assert_eq!((rows.len(), applied), (count, 0));
            }
            for empty in [vec![], vec![null]] {
                let (rows, scanned, ..) = run(JoinType::Inner, false, empty);
                assert!(rows.is_empty());
                assert_eq!(scanned, 0);
            }
        }
    }
    w1.stop();
    w2.stop();
}

#[test]
fn in_process_pages_fit_below_the_full_result_and_cancel_with_carry() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let batches = (0..64)
        .map(|i| {
            let values = (i * 1024..(i + 1) * 1024).map(ScalarValue::Int64).collect();
            make_batch(&schema, vec![values])
        })
        .collect();
    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "t".into(),
        Arc::new(MemoryTableSource::new("t", schema.clone(), batches)),
    );
    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema),
    };
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_morsel_size(1024)
        .with_memory_limit_bytes(Some(128 << 10))
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
    let coord = Coordinator::default();
    let cursor = coord
        .execute_plan_paged(&plan, &cfg, &cat, None, None)
        .unwrap();
    assert!(cursor.next_page(0).unwrap().is_empty());
    let mut ids = Vec::new();
    loop {
        let page = cursor.next_page(137).unwrap();
        if page.is_empty() {
            break;
        }
        assert!(page.iter().map(RowVector::active_rows).sum::<usize>() <= 137);
        for batch in page {
            for i in 0..batch.num_rows {
                let ScalarValue::Int64(id) = batch.get_row(i)[0] else {
                    panic!("expected id")
                };
                ids.push(id);
            }
        }
    }
    ids.sort_unstable();
    assert_eq!(ids, (0..65536).collect::<Vec<_>>());
    assert!(cursor.profile().root.is_some());
    let cancel = Arc::new(AtomicBool::new(false));
    let cursor = coord
        .execute_plan_paged(&plan, &cfg, &cat, Some(cancel.clone()), None)
        .unwrap();
    assert_eq!(cursor.next_page(1).unwrap()[0].active_rows(), 1);
    cancel.store(true, Ordering::Release);
    assert_eq!(
        cursor.next_page(1).unwrap_err().code,
        goose_ir::ErrorCode::Cancelled
    );
}

#[test]
fn tcp_root_payloads_obey_both_memory_limits() {
    use std::sync::OnceLock;
    use std::sync::Weak;

    use goose_distributed::protocol::WireMessage;
    use goose_distributed::test_utils::WorkerNodeTestExt;
    use goose_distributed::test_utils::cluster::worker::WorkerState;
    use goose_ir::GlobalContext;
    use goose_ir::runtime::SimClock;

    let clock = Arc::new(SimClock::new(
        goose_exec::pool::active_driver_host().monotonic_ns(),
    ));
    let host = GlobalContext::builder_from_host()
        .monotonic_clock(clock.clone())
        .build();
    let state = Arc::new(OnceLock::<Weak<WorkerState>>::new());
    let observed = state.clone();
    let (send, replies) = std::sync::mpsc::channel();
    let worker = WorkerNode::start_with_optional_observer_for_host(
        host,
        "127.0.0.1:0",
        ExecutionConfig::default().with_num_drivers(1),
        goose_lakehouse::io_storage_provider(),
        None,
        Some(Box::new(move |job, _, _, _| {
            let worker = observed.get().unwrap().upgrade().unwrap();
            let clock = clock.clone();
            let send = send.clone();
            Box::new(move |reply| {
                if let WireMessage::StageResult { batches_bytes, .. } = reply {
                    // Between stage execution and the write, even an expired idle lease
                    // must not retire a job that still owns an inline reply.
                    clock.advance_by(3_600_000_000_000);
                    worker.inbox.reap_idle();
                    send.send((
                        worker.memory.reserved_bytes(),
                        batches_bytes.len(),
                        worker.inbox.flag(job).is_ok(),
                    ))
                    .unwrap();
                }
            })
        })),
    )
    .unwrap();
    state.set(Arc::downgrade(worker.state())).unwrap();
    let check_reply = || {
        let (reserved, bytes, live) = replies.try_recv().unwrap();
        assert!(bytes > 0 && reserved >= bytes);
        assert!(live, "retired a job with {reserved} bytes still charged");
    };
    let plan = PhysicalPlan::Values {
        schema: Schema::new(vec![Field::new("id", DataType::Int64, false)]),
        rows: (0..4096).map(|i| vec![ScalarValue::Int64(i)]).collect(),
    };
    let mut coord = Coordinator::default();
    let pools = goose_distributed::test_utils::cluster::coordinator::observe_pools(&mut coord);
    let mut cfg = ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: vec![worker.addr()],
    });
    for threshold in [None, Some(1 << 20)] {
        cfg.result_page_inline_threshold_bytes = threshold;
        for (local, remote, label) in [
            (None, Some(96 << 10), "Root result encode"),
            (Some(96 << 10), None, "Root result decode"),
        ] {
            cfg.memory_limit_bytes = local;
            cfg.remote_stage_memory_limit_bytes = remote;
            let error = coord
                .execute_plan(&plan, &cfg, &HashMap::new())
                .unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
            assert!(error.message.contains(label), "{error:?}");
            assert_eq!(worker.memory_reserved_bytes(), 0);
            assert_eq!(pools.try_recv().unwrap().reserved_bytes(), 0);
            if local.is_some() {
                check_reply();
            }
        }
        cfg.memory_limit_bytes = None;
        cfg.remote_stage_memory_limit_bytes = None;
        let (rows, _) = coord.execute_plan(&plan, &cfg, &HashMap::new()).unwrap();
        assert_eq!(rows.iter().map(RowVector::active_rows).sum::<usize>(), 4096);
        check_reply();
        assert_eq!(worker.memory_reserved_bytes(), 0);
        assert_eq!(pools.try_recv().unwrap().reserved_bytes(), 0);
    }
}
