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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlanner;
use goose_exec::ShuffleMode;
use goose_exec::StageExecutionMode;
use goose_exec::config::DispatchEvent;
use goose_exec::config::DispatchObserver;
use goose_exec::metrics::AqeCounters;
use goose_exec::metrics::ExecutionProfile;
use goose_io::ensure_wire_chunk_compression;
use goose_io::io_storage_provider_with_spill_dir;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::common::test_dir::TestDir;
use crate::parquet_fixture::assert_dir_empty_or_missing;
use crate::parquet_fixture::batch_from_columns;
use crate::parquet_fixture::high_entropy_tag;
use crate::parquet_fixture::make_batch;
use crate::parquet_fixture::run_sql_with_profile;
use crate::parquet_fixture::sorted_canonical_rows;
use crate::parquet_fixture::write_aqe_join_inputs;
use crate::parquet_fixture::write_parquet_file;
use crate::parquet_fixture::write_spilled_rows;
use crate::worker_fixture::local_worker;
use crate::worker_fixture::start_worker;

#[derive(Default, Debug, Clone)]
struct DispatchTrace {
    started: usize,
    layout_repairs: usize,
    restarts: usize,
    stage_shards: BTreeMap<u64, Vec<usize>>,
}

impl DispatchTrace {
    fn stage_widths(&self) -> Vec<usize> {
        self.stage_shards.values().map(Vec::len).collect()
    }

    fn assert_healthy(&self, label: &str) {
        assert!(
            self.started >= 1,
            "{label}: expected DispatchObserver Started event"
        );
        assert_eq!(
            self.layout_repairs, 0,
            "{label}: unexpected LayoutRepair events in {self:?}"
        );
        assert_eq!(
            self.restarts, 0,
            "{label}: unexpected Restart events in {self:?}"
        );
    }
}

static DISPATCH_TRACES: LazyLock<Mutex<HashMap<String, DispatchTrace>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static DISPATCH_JOB_SEQ: AtomicU64 = AtomicU64::new(1);

fn record_dispatch(job: &str, _exec: u64, event: DispatchEvent<'_>) {
    let mut guard = DISPATCH_TRACES.lock();
    let trace = guard.entry(job.to_owned()).or_default();
    match event {
        DispatchEvent::Started => trace.started += 1,
        DispatchEvent::LayoutRepair { .. } => trace.layout_repairs += 1,
        DispatchEvent::Restart { .. } => trace.restarts += 1,
        DispatchEvent::Fragment { stage, shard, .. } => {
            trace.stage_shards.entry(stage).or_default().push(shard);
        }
    }
}

fn next_observer(prefix: &str) -> (String, DispatchObserver) {
    let seq = DISPATCH_JOB_SEQ.fetch_add(1, Ordering::Relaxed);
    let job = format!("{prefix}_{seq}");
    let observer = DispatchObserver {
        job: Arc::from(job.as_str()),
        emit: record_dispatch,
    };
    (job, observer)
}

fn take_trace(job: &str) -> DispatchTrace {
    DISPATCH_TRACES.lock().remove(job).unwrap_or_default()
}

fn base_worker_cfg() -> ExecutionConfig {
    ExecutionConfig {
        num_drivers: 2,
        batch_size: 2_048,
        morsel_size: 4_096,
        ..ExecutionConfig::default()
    }
}

fn start_cluster(count: usize, worker_cfg: &ExecutionConfig) -> (Vec<WorkerNode>, Vec<String>) {
    let workers: Vec<_> = (0..count)
        .map(|_| local_worker(worker_cfg.clone()))
        .collect();
    let addrs = workers.iter().map(WorkerNode::addr).collect();
    (workers, addrs)
}

fn stop_cluster(workers: Vec<WorkerNode>) {
    for mut worker in workers {
        worker.stop();
    }
}

fn register_tables(ctx: &mut SessionContext, tables: &[(&str, PathBuf)]) {
    for (name, path) in tables {
        ctx.register_parquet(*name, vec![path.clone()]).unwrap();
    }
}

fn run_oracle(tables: &[(&str, PathBuf)], sql: &str) -> Vec<String> {
    let mut ctx = SessionContext::with_config(base_worker_cfg());
    register_tables(&mut ctx, tables);
    let (batches, _) = run_sql_with_profile(&ctx, sql).unwrap();
    sorted_canonical_rows(&batches)
}

fn run_observed(
    mut cfg: ExecutionConfig,
    tables: &[(&str, PathBuf)],
    sql: &str,
    tag: &str,
) -> (Vec<RowVector>, ExecutionProfile, DispatchTrace) {
    let (job, observer) = next_observer(tag);
    cfg.dispatch_observer = Some(observer);
    let mut ctx = SessionContext::with_config(cfg);
    register_tables(&mut ctx, tables);
    let (batches, profile) = run_sql_with_profile(&ctx, sql).unwrap();
    let trace = take_trace(&job);
    (batches, profile, trace)
}

fn write_medium_broadcast_inputs(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let small_probe_path = dir.join("small_probe.parquet");
    let large_probe_path = dir.join("large_probe.parquet");
    let med_build_path = dir.join("med_build.parquet");

    let small_probe_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
    ]);
    // 8,000 narrow rows (~128 KiB nominal): more rows than `med_build` (4,000) so static
    // planning keeps `med_build` on the build side, while `build_wire * 3 (~960 KiB) > 128 KiB`.
    let sp_rows = 8_000usize;
    let sp_k: Vec<ScalarValue> = (0..sp_rows)
        .map(|i| {
            if i % 41 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 1_000) as i64)
            }
        })
        .collect();
    let sp_id: Vec<ScalarValue> = (0..sp_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    write_parquet_file(
        &small_probe_path,
        &small_probe_schema,
        4_096,
        &[make_batch(&small_probe_schema, vec![sp_k, sp_id])],
    );

    let large_probe_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
        Field::new("ppad", DataType::Utf8, false),
    ]);
    let lp_rows = 80_000usize;
    let mut lp_batches = Vec::new();
    let chunk = 20_000usize;
    let mut off = 0usize;
    while off < lp_rows {
        let len = (lp_rows - off).min(chunk);
        let ks: Vec<ScalarValue> = (off..off + len)
            .map(|i| {
                if i % 97 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i % 2_000) as i64)
                }
            })
            .collect();
        let ids: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Int64(i as i64))
            .collect();
        let pads: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Utf8(format!("probe-payload-{i:06}-padding-text")))
            .collect();
        lp_batches.push(make_batch(&large_probe_schema, vec![ks, ids, pads]));
        off += len;
    }
    write_parquet_file(&large_probe_path, &large_probe_schema, 8_192, &lp_batches);

    // ~4,000 rows with 64-byte high-entropy payload -> ~320 KiB wire, ~400 KiB build_est.
    let med_build_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("bid", DataType::Int64, false),
        Field::new("flag", DataType::Utf8, false),
        Field::new("bpad", DataType::Utf8, false),
    ]);
    let mb_rows = 4_000usize;
    let mb_k: Vec<ScalarValue> = (0..mb_rows)
        .map(|i| {
            if i % 53 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 1_000) as i64)
            }
        })
        .collect();
    let mb_id: Vec<ScalarValue> = (0..mb_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let mb_flag: Vec<ScalarValue> = (0..mb_rows)
        .map(|i| ScalarValue::Utf8(if i < 40 { "TINY".into() } else { "BULK".into() }))
        .collect();
    let mb_pad: Vec<ScalarValue> = (0..mb_rows)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 777, 64)))
        .collect();
    write_parquet_file(
        &med_build_path,
        &med_build_schema,
        2_048,
        &[make_batch(
            &med_build_schema,
            vec![mb_k, mb_id, mb_flag, mb_pad],
        )],
    );

    (small_probe_path, large_probe_path, med_build_path)
}

fn write_build_swap_inputs(dir: &Path) -> (PathBuf, PathBuf) {
    let p_path = dir.join("swap_probe.parquet");
    let b_path = dir.join("swap_build.parquet");

    let p_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("id", DataType::Int64, false),
        Field::new("d_key", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]);
    let p_rows = 300usize;
    let p_k: Vec<ScalarValue> = (0..p_rows)
        .map(|i| {
            if i % 19 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 120) as i64)
            }
        })
        .collect();
    let p_id: Vec<ScalarValue> = (0..p_rows)
        .map(|i| ScalarValue::Int64(10_000 + i as i64))
        .collect();
    let p_dkey: Vec<ScalarValue> = (0..p_rows)
        .map(|i| ScalarValue::Int64((i % 32) as i64))
        .collect();
    let p_tag: Vec<ScalarValue> = (0..p_rows)
        .map(|i| ScalarValue::Utf8(format!("p_{i:04}")))
        .collect();
    write_parquet_file(
        &p_path,
        &p_schema,
        1_024,
        &[make_batch(&p_schema, vec![p_k, p_id, p_dkey, p_tag])],
    );

    // c1 == c2 == c3 with heavy value skew on `1`: 1/10 of rows have c1 == 1 (~2,000 wide rows,
    // ~170 KiB), while the remaining rows span 2..=1001 so static min/max/NDV estimates ~1-20 rows
    // (smaller in both rows and bytes than `p_side` even with conjunctive correlation backoff),
    // leaving `b` on the build side until AQE observes the real runtime size.
    let b_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
        Field::new("c1", DataType::Int64, false),
        Field::new("c2", DataType::Int64, false),
        Field::new("c3", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);
    let b_rows = 20_000usize;
    let mut b_batches = Vec::new();
    let chunk = 5_000usize;
    let mut off = 0usize;
    while off < b_rows {
        let len = (b_rows - off).min(chunk);
        let bk: Vec<ScalarValue> = (off..off + len)
            .map(|i| {
                if i % 29 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i % 90) as i64)
                }
            })
            .collect();
        let bid: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Int64(i as i64))
            .collect();
        let btag: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Utf8(format!("b_{i:05}")))
            .collect();
        let c1: Vec<ScalarValue> = (off..off + len)
            .map(|i| {
                ScalarValue::Int64(if i % 10 == 1 {
                    1
                } else {
                    2 + (i % 1_000) as i64
                })
            })
            .collect();
        let c2 = c1.clone();
        let c3 = c1.clone();
        let payload: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 9001, 64)))
            .collect();
        b_batches.push(make_batch(
            &b_schema,
            vec![bk, bid, btag, c1, c2, c3, payload],
        ));
        off += len;
    }
    write_parquet_file(&b_path, &b_schema, 4_096, &b_batches);

    (p_path, b_path)
}

fn write_skew_inputs(dir: &Path) -> (PathBuf, PathBuf, usize) {
    let probe_path = dir.join("skew_probe.parquet");
    let build_path = dir.join("skew_build.parquet");

    let p_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
        Field::new("p_val", DataType::Int64, false),
        Field::new("ppad", DataType::Utf8, false),
    ]);
    let p_rows = 16_000usize;
    let mut p_batches = Vec::new();
    let chunk = 4_000usize;
    let mut off = 0usize;
    while off < p_rows {
        let len = (p_rows - off).min(chunk);
        let ks: Vec<ScalarValue> = (off..off + len)
            .map(|i| {
                if i % 251 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else if i % 10 < 8 {
                    ScalarValue::Int64(0)
                } else {
                    ScalarValue::Int64(((i % 400) + 1) as i64)
                }
            })
            .collect();
        let pids: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Int64(i as i64))
            .collect();
        let pvals: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Int64((i % 100) as i64))
            .collect();
        let ppads: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 31337, 48)))
            .collect();
        p_batches.push(make_batch(&p_schema, vec![ks, pids, pvals, ppads]));
        off += len;
    }
    write_parquet_file(&probe_path, &p_schema, 2_048, &p_batches);

    let b_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("bid", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("btag", DataType::Utf8, false),
    ]);
    let b_rows = 450usize;
    let bk: Vec<ScalarValue> = (0..b_rows)
        .map(|i| {
            if i == 0 || i == 1 {
                ScalarValue::Int64(0)
            } else if i % 73 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((i % 350) + 1) as i64)
            }
        })
        .collect();
    let bid: Vec<ScalarValue> = (0..b_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let grp: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Int64((i % 12) as i64))
        .collect();
    let btag: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Utf8(format!("bt_{i:04}")))
        .collect();
    write_parquet_file(
        &build_path,
        &b_schema,
        1_024,
        &[make_batch(&b_schema, vec![bk, bid, grp, btag])],
    );

    (probe_path, build_path, p_rows)
}

fn write_spill_join_agg_inputs(dir: &Path) -> (PathBuf, PathBuf) {
    let fact_path = dir.join("spill_fact.parquet");
    let dim_path = dir.join("spill_dim.parquet");

    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("g_str", DataType::Utf8, true),
        Field::new("v_i64", DataType::Int64, false),
    ]));
    let total_rows = 72_000usize;
    let num_groups = 24_000usize;
    let chunk = 12_000usize;
    let mut batches = Vec::new();
    let mut off = 0usize;
    while off < total_rows {
        let len = (total_rows - off).min(chunk);
        let mut ks = Vec::with_capacity(len);
        let mut g_strs = Vec::with_capacity(len);
        let mut vals = Vec::with_capacity(len);
        for i in off..off + len {
            let g = i % num_groups;
            ks.push(if i % 67 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 2_000) as i64)
            });
            g_strs.push(if g == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("spill_group_key_{g:06}_wide_payload_padding"))
            });
            vals.push(ScalarValue::Int64((i as i64 % 500) - 200));
        }
        batches.push(batch_from_columns(
            &fact_schema,
            &[&ks, &g_strs, &vals],
            len,
        ));
        off += len;
    }
    write_parquet_file(&fact_path, &fact_schema, 8_192, &batches);

    let dim_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("d_tag", DataType::Utf8, false),
    ]);
    let d_rows = 2_000usize;
    let dk: Vec<ScalarValue> = (0..d_rows)
        .map(|i| {
            if i % 59 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(i as i64)
            }
        })
        .collect();
    let dtag: Vec<ScalarValue> = (0..d_rows)
        .map(|i| ScalarValue::Utf8(format!("dim_{:02}", i % 16)))
        .collect();
    write_parquet_file(
        &dim_path,
        &dim_schema,
        2_048,
        &[make_batch(&dim_schema, vec![dk, dtag])],
    );

    (fact_path, dim_path)
}

#[test]
fn aqe_elides_probe_exchange_and_repeated_queries_keep_the_same_plan() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe");

    // Selective build side triggers runtime Dynamic Broadcast Join + probe-shuffle elision.
    let (probe_path, build_path) = write_aqe_join_inputs(dir.path());
    let tables = vec![("probe", probe_path.clone()), ("build", build_path.clone())];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(3, &worker_cfg);

    let (job, observer) = next_observer("aqe_elide");
    let dist_cfg = ExecutionConfig {
        dispatch_observer: Some(observer),
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 16 * 1024 * 1024,
        pipeline_overlap_enabled: false,
        ..worker_cfg.clone()
    };
    let mut dist = SessionContext::with_config(dist_cfg.clone());
    register_tables(&mut dist, &tables);

    let sql = "SELECT p.pid, p.k, b.bid, b.b_note FROM probe p JOIN build b ON p.k=b.k WHERE b.b_flag='HOT'";
    let oracle_rows = run_oracle(&tables, sql);
    let SqlStatement::Query(logical) = sql_to_plan(sql, &dist).unwrap() else {
        panic!("expected query");
    };
    let opt = dist
        .optimizer()
        .optimize_with_stats(logical, Some(&dist))
        .unwrap();
    let dist_cat = dist.effective_catalog();
    let phys = PhysicalPlanner::new(&dist_cfg, &dist_cat)
        .plan(&opt)
        .unwrap();
    let (batches, prof) = dist
        .execute_physical(goose_session::context::StatementPlan::standalone(&phys))
        .unwrap();
    let trace = take_trace(&job);
    trace.assert_healthy("aqe_elide");
    assert_eq!(prof.aqe.broadcast_promotions, 1);
    assert_eq!(prof.aqe.broadcast_declines, 0);
    assert_eq!(prof.exchange_profiles.len(), 1);
    assert_eq!(sorted_canonical_rows(&batches), oracle_rows);

    let dto = goose_control::execution_profile_to_dto(&prof).unwrap();
    let shuffle = dto.shuffle.unwrap();
    let path = shuffle.critical_path.unwrap();
    assert_eq!(path["path"].as_array().unwrap().len(), 2);
    assert!(path["groups"].as_array().unwrap().iter().any(|g| {
        g["operators"]
            .as_array()
            .unwrap()
            .iter()
            .any(|op| op == "Hash join")
    }));
    assert!(!path.to_string().contains("probe"));
    assert!(path["span_ns"].as_u64().unwrap() <= prof.total_wall_ns);
    for saved in path["savings_ns"].as_object().unwrap().values() {
        assert!(saved.as_u64().unwrap() <= path["span_ns"].as_u64().unwrap());
    }
    assert!(!batches.is_empty());

    let cp = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 2,
        scale_out_threshold_bytes: 1,
        ..ControlPlaneConfig::default()
    });
    cp.catalog
        .register_parquet("probe", vec![probe_path])
        .unwrap();
    cp.catalog
        .register_parquet("build", vec![build_path])
        .unwrap();
    for (idx, addr) in addrs.iter().enumerate() {
        cp.register_worker(format!("w{}", idx + 1), addr.clone(), None, 2)
            .unwrap();
    }
    let before = cp.explain_sql(sql).unwrap();
    let r1 = cp.execute_sql(sql, Some(10_000)).unwrap();
    let r2 = cp.execute_sql(sql, Some(10_000)).unwrap();
    assert_eq!(r1.total_rows, r2.total_rows);
    let after = cp.explain_sql(sql).unwrap();
    assert_eq!(before.optimized_plan, after.optimized_plan);
    assert_eq!(before.physical_plan, after.physical_plan);
    stop_cluster(workers);
}

#[test]
fn aqe_broadcast_promotes_small_build_and_declines_oversized_or_medium_build() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_bcast_matrix");
    let (small_probe, large_probe, med_build) = write_medium_broadcast_inputs(dir.path());
    let tables = vec![
        ("small_probe", small_probe),
        ("large_probe", large_probe),
        ("med_build", med_build),
    ];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);
    let base = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        },
        stage_execution_mode: StageExecutionMode::Batch,
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        pipeline_overlap_enabled: false,
        ..worker_cfg
    };

    // 1. Tiny filtered build (<= limit / 8) promotes even over a small probe.
    let tiny_sql = "SELECT p.pid, p.k, b.bid FROM small_probe p JOIN med_build b \
                    ON p.k = b.k WHERE b.flag = 'TINY'";
    let tiny_oracle = run_oracle(&tables, tiny_sql);
    let mut tiny_cfg = base.clone();
    tiny_cfg.aqe_broadcast_join_threshold_bytes = 1024 * 1024;
    let (rows, prof, trace) = run_observed(tiny_cfg, &tables, tiny_sql, "bcast_tiny");
    trace.assert_healthy("bcast_tiny");
    assert_eq!(prof.aqe.broadcast_promotions, 1);
    assert_eq!(prof.aqe.broadcast_declines, 0);
    assert_eq!(prof.exchange_profiles.len(), 1);
    assert_eq!(sorted_canonical_rows(&rows), tiny_oracle);

    // 2. Oversized build (> limit) declines broadcast and keeps probe hash-partitioned.
    let large_sql = "SELECT p.pid, p.k, b.bid, b.bpad FROM large_probe p JOIN med_build b \
                     ON p.k = b.k";
    let large_oracle = run_oracle(&tables, large_sql);
    let mut over_cfg = base.clone();
    over_cfg.aqe_broadcast_join_threshold_bytes = 64 * 1024;
    let (rows, prof, trace) = run_observed(over_cfg, &tables, large_sql, "bcast_oversized");
    trace.assert_healthy("bcast_oversized");
    assert_eq!(prof.aqe.broadcast_promotions, 0);
    assert_eq!(prof.aqe.broadcast_declines, 1);
    assert!(prof.exchange_profiles.len() >= 2);
    assert_eq!(sorted_canonical_rows(&rows), large_oracle);

    // 3. Medium build (limit/8 < build_est <= limit) declines when fan-out wire traffic (build_wire
    //    * (workers - 1)) exceeds the estimated small probe bytes.
    let small_sql = "SELECT p.pid, p.k, b.bid, b.bpad FROM small_probe p JOIN med_build b \
                     ON p.k = b.k";
    let small_oracle = run_oracle(&tables, small_sql);
    let mut med_decline_cfg = base.clone();
    med_decline_cfg.aqe_broadcast_join_threshold_bytes = 1024 * 1024;
    let (rows, prof, trace) =
        run_observed(med_decline_cfg, &tables, small_sql, "bcast_med_decline");
    trace.assert_healthy("bcast_med_decline");
    assert_eq!(prof.aqe.broadcast_promotions, 0);
    assert_eq!(prof.aqe.broadcast_declines, 1);
    assert!(prof.exchange_profiles.len() >= 2);
    assert_eq!(sorted_canonical_rows(&rows), small_oracle);

    // 4. Same medium build and 1 MiB threshold declines when `large_probe` projects only narrow
    //    `(p.pid, p.k)` (~1.28 MiB < wire + N-copy build amplification ~1.56 MiB), and promotes
    //    when projecting wide `p.ppad` (~3.2 MiB > 1.56 MiB).
    let wide_large_sql = "SELECT p.pid, p.k, p.ppad, b.bid, b.bpad \
                          FROM large_probe p JOIN med_build b ON p.k = b.k";
    let wide_large_oracle = run_oracle(&tables, wide_large_sql);
    let mut med_promote_cfg = base;
    med_promote_cfg.aqe_broadcast_join_threshold_bytes = 1024 * 1024;
    let (rows, prof, trace) = run_observed(
        med_promote_cfg.clone(),
        &tables,
        large_sql,
        "bcast_med_amp_decline",
    );
    trace.assert_healthy("bcast_med_amp_decline");
    assert_eq!(prof.aqe.broadcast_promotions, 0);
    assert_eq!(prof.aqe.broadcast_declines, 1);
    assert_eq!(sorted_canonical_rows(&rows), large_oracle);

    let (rows, prof, trace) = run_observed(
        med_promote_cfg,
        &tables,
        wide_large_sql,
        "bcast_med_promote",
    );
    trace.assert_healthy("bcast_med_promote");
    assert_eq!(prof.aqe.broadcast_promotions, 1);
    assert_eq!(prof.aqe.broadcast_declines, 0);
    assert_eq!(prof.exchange_profiles.len(), 1);
    assert_eq!(sorted_canonical_rows(&rows), wide_large_oracle);

    stop_cluster(workers);
}

#[test]
fn aqe_broadcast_unknown_probe_cardinality_baseline_regression() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_bcast_unknown_probe");
    let (_, _, med_build) = write_medium_broadcast_inputs(dir.path());
    let csv_probe = dir.path().join("unknown_probe.csv");
    let mut csv_body = String::from("k,pid\n");
    for i in 0..500usize {
        csv_body.push_str(&format!("{},{}\n", i % 250, i));
    }
    std::fs::write(&csv_probe, csv_body).unwrap();
    let tables = vec![("med_build", med_build)];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    // `read_csv(...)` plans as `TextTableSource` whose `estimated_row_count()` returns `None`,
    // so `stage_dag::estimated_filter_rows` returns `None` (`probe_bytes == None`). LEFT JOIN
    // keeps the CSV probe on the left and the medium build (~320 KiB wire, ~400 KiB est,
    // between limit/8 = 128 KiB and limit = 1 MiB) on the right.
    let sql = format!(
        "SELECT p.pid, p.k, b.bid, b.bpad \
         FROM read_csv('{}') AS p \
         LEFT JOIN med_build b ON p.k = b.k",
        csv_probe.display()
    );
    let oracle_rows = run_oracle(&tables, &sql);
    assert!(!oracle_rows.is_empty());

    let cfg = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        },
        stage_execution_mode: StageExecutionMode::Batch,
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 1024 * 1024,
        pipeline_overlap_enabled: false,
        ..worker_cfg
    };
    let (rows, prof, trace) = run_observed(cfg.clone(), &tables, &sql, "bcast_unknown_probe_med");
    trace.assert_healthy("bcast_unknown_probe_med");
    assert_eq!(sorted_canonical_rows(&rows), oracle_rows);
    // Medium build (> limit / 8) with unknown probe cardinality (`probe_bytes == None`) must
    // decline broadcast rather than blindly replicating across workers.
    assert_eq!(prof.aqe.broadcast_promotions, 0);
    assert_eq!(prof.aqe.broadcast_declines, 1);

    // Tiny filtered build (<= limit / 8) still promotes even when probe cardinality is unknown.
    let tiny_sql = format!(
        "SELECT p.pid, p.k, b.bid \
         FROM read_csv('{}') AS p \
         LEFT JOIN (SELECT * FROM med_build WHERE flag = 'TINY') b ON p.k = b.k",
        csv_probe.display()
    );
    let tiny_oracle = run_oracle(&tables, &tiny_sql);
    let (rows, prof, trace) = run_observed(cfg, &tables, &tiny_sql, "bcast_unknown_probe_tiny");
    trace.assert_healthy("bcast_unknown_probe_tiny");
    assert_eq!(sorted_canonical_rows(&rows), tiny_oracle);
    assert_eq!(prof.aqe.broadcast_promotions, 1);
    assert_eq!(prof.aqe.broadcast_declines, 0);

    stop_cluster(workers);
}

#[test]
fn aqe_swap_build_sides_reverses_misestimated_join_with_nulls_and_duplicate_column_names() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_swap_build");
    let (p_path, b_path) = write_build_swap_inputs(dir.path());
    let tables = vec![("p_side", p_path), ("b_side", b_path)];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    let queries = [
        (
            "inner_dup_cols",
            "SELECT p.k, b.k, p.id, b.id, p.tag, b.tag \
             FROM p_side p INNER JOIN (SELECT * FROM b_side WHERE c1 = 1 AND c2 = 1 AND c3 = 1) b \
             ON p.k = b.k",
            false,
        ),
        (
            "left_dup_cols",
            "SELECT p.k, b.k, p.id, b.id, p.tag, b.tag, b.payload \
             FROM p_side p LEFT JOIN (SELECT * FROM b_side WHERE c1 = 1 AND c2 = 1 AND c3 = 1) b \
             ON p.k = b.k",
            true,
        ),
    ];

    for (label, sql, expect_null_padding) in queries {
        let oracle = run_oracle(&tables, sql);
        assert!(!oracle.is_empty(), "{label}: expected non-empty oracle");
        if expect_null_padding {
            assert!(
                oracle.iter().any(|row| row.contains("Null(")),
                "{label}: expected NULL-padded rows in LEFT JOIN oracle"
            );
        }

        let mut base = ExecutionConfig {
            execution_mode: ExecutionMode::DistributedTcp {
                worker_addrs: addrs.clone(),
            },
            stage_execution_mode: StageExecutionMode::Batch,
            broadcast_threshold_bytes: 0,
            aqe_enabled: true,
            aqe_broadcast_join_threshold_bytes: 0,
            aqe_swap_build_min_bytes: 1_024,
            pipeline_overlap_enabled: false,
            ..worker_cfg.clone()
        };

        // Swap off arm.
        base.aqe_swap_build_ratio = 0;
        let (off_batches, off_prof, off_trace) =
            run_observed(base.clone(), &tables, sql, &format!("{label}_off"));
        off_trace.assert_healthy(&format!("{label}_off"));
        assert_eq!(off_prof.aqe.build_swaps, 0);
        assert_eq!(sorted_canonical_rows(&off_batches), oracle, "{label}_off");

        // Swap on arm: observed build (~170 KiB) >> probe (~10 KiB) triggers build swap.
        base.aqe_swap_build_ratio = 3;
        let (on_batches, on_prof, on_trace) =
            run_observed(base, &tables, sql, &format!("{label}_on"));
        on_trace.assert_healthy(&format!("{label}_on"));
        assert!(
            on_prof.aqe.build_swaps >= 1,
            "{label}: expected build_swaps >= 1, got {:?}",
            on_prof.aqe
        );
        assert_eq!(sorted_canonical_rows(&on_batches), oracle, "{label}_on");
        assert_eq!(
            on_batches[0].schema.fields.len(),
            off_batches[0].schema.fields.len(),
            "{label}: positional schema width drift after swap"
        );
        for (l, r) in off_batches[0]
            .schema
            .fields
            .iter()
            .zip(&on_batches[0].schema.fields)
        {
            assert_eq!(l.data_type, r.data_type, "{label}: field type drift");
            assert_eq!(l.nullable, r.nullable, "{label}: field nullability drift");
        }
    }

    stop_cluster(workers);
}

#[test]
fn aqe_bucket_coalescing_releases_idle_workers_across_transports() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_coalesce");
    let (p_path, b_path) = write_aqe_join_inputs(dir.path());
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();
    let tables = vec![("probe", p_path), ("build", b_path)];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    let sql = "SELECT b.b_flag, COUNT(*) AS cnt, SUM(p.p_val) AS total \
               FROM probe p JOIN build b ON p.k = b.k \
               WHERE p.pid < 500 AND b.bid < 200 \
               GROUP BY b.b_flag";
    let oracle = run_oracle(&tables, sql);
    assert!(!oracle.is_empty());

    for mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
        let mut cfg = ExecutionConfig {
            execution_mode: ExecutionMode::DistributedTcp {
                worker_addrs: addrs.clone(),
            },
            stage_execution_mode: StageExecutionMode::Batch,
            shuffle_mode: mode,
            shuffle_uri: (mode == ShuffleMode::ObjectStore)
                .then(|| shuffle_dir.to_string_lossy().into_owned()),
            broadcast_threshold_bytes: 0,
            aqe_enabled: true,
            aqe_broadcast_join_threshold_bytes: 0,
            aqe_target_stage_bytes_per_worker: 64 * 1024 * 1024,
            pipeline_overlap_enabled: false,
            ..worker_cfg.clone()
        };

        let tag = format!("coalesce_on_{mode:?}");
        let (rows, prof, trace) = run_observed(cfg.clone(), &tables, sql, &tag);
        trace.assert_healthy(&tag);
        assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag}");
        assert!(
            prof.aqe.bucket_coalesces >= 1,
            "{tag}: expected bucket_coalesces >= 1, got {:?}",
            prof.aqe
        );
        assert!(
            prof.aqe.coalesced_workers_released >= 3,
            "{tag}: expected >= 3 released workers, got {:?}",
            prof.aqe
        );
        let widths = trace.stage_widths();
        assert!(
            widths.contains(&1),
            "{tag}: expected coalesced 1-worker stage in DispatchObserver widths {widths:?}"
        );

        // Tiny target byte cap prevents coalescing and keeps full 4-worker dispatch.
        cfg.aqe_target_stage_bytes_per_worker = 1;
        let tag_off = format!("coalesce_capped_{mode:?}");
        let (rows, prof, trace) = run_observed(cfg, &tables, sql, &tag_off);
        trace.assert_healthy(&tag_off);
        assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag_off}");
        assert_eq!(prof.aqe.bucket_coalesces, 0, "{tag_off}");
        assert_eq!(prof.aqe.coalesced_workers_released, 0, "{tag_off}");
        assert!(
            trace.stage_widths().iter().filter(|&&w| w == 4).count() >= 2,
            "{tag_off}: expected full 4-worker stages, got {:?}",
            trace.stage_widths()
        );
    }

    stop_cluster(workers);
}

#[test]
fn aqe_skew_split_balances_hot_buckets_across_join_types_and_transports() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_skew");
    let (probe_path, build_path, probe_rows) = write_skew_inputs(dir.path());
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();
    let tables = vec![("skew_probe", probe_path), ("skew_build", build_path)];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    let cases = [
        (
            "inner",
            "SELECT p.pid, p.k, b.bid, b.btag FROM skew_probe p INNER JOIN skew_build b ON p.k = b.k",
            true,
        ),
        (
            "left",
            "SELECT p.pid, p.k, b.bid, b.btag FROM skew_probe p LEFT JOIN skew_build b ON p.k = b.k",
            true,
        ),
        (
            "left_semi",
            "SELECT p.pid, p.k, p.p_val FROM skew_probe p \
             WHERE EXISTS (SELECT 1 FROM skew_build b WHERE b.k = p.k)",
            true,
        ),
        (
            "left_anti",
            "SELECT p.pid, p.k, p.p_val FROM skew_probe p \
             WHERE NOT EXISTS (SELECT 1 FROM skew_build b WHERE b.k = p.k)",
            true,
        ),
        (
            "right",
            "SELECT p.pid, p.k, b.bid, b.btag FROM skew_probe p RIGHT JOIN skew_build b ON p.k = b.k",
            false,
        ),
        (
            "full",
            "SELECT p.pid, p.k, b.bid, b.btag FROM skew_probe p FULL OUTER JOIN skew_build b ON p.k = b.k",
            false,
        ),
    ];

    for (label, sql, expect_skew_split) in cases {
        let oracle = run_oracle(&tables, sql);
        for mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
            let cfg = ExecutionConfig {
                execution_mode: ExecutionMode::DistributedTcp {
                    worker_addrs: addrs.clone(),
                },
                stage_execution_mode: StageExecutionMode::Batch,
                shuffle_mode: mode,
                shuffle_uri: (mode == ShuffleMode::ObjectStore)
                    .then(|| shuffle_dir.to_string_lossy().into_owned()),
                broadcast_threshold_bytes: 0,
                aqe_enabled: true,
                aqe_broadcast_join_threshold_bytes: 0,
                aqe_skew_bucket_min_bytes: 32 * 1024,
                aqe_skew_factor: 2,
                aqe_target_stage_bytes_per_worker: 128 * 1024,
                pipeline_overlap_enabled: false,
                ..worker_cfg.clone()
            };
            let tag = format!("skew_{label}_{mode:?}");
            let (rows, prof, trace) = run_observed(cfg, &tables, sql, &tag);
            trace.assert_healthy(&tag);
            assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag}");
            if expect_skew_split {
                assert!(
                    prof.aqe.skew_splits >= 1 && prof.aqe.skew_hot_buckets >= 1,
                    "{tag}: expected skew split counters > 0, got {:?}",
                    prof.aqe
                );
                let join_stage = prof.stage_telemetry.iter().find(|s| {
                    s.worker_samples.len() == 4
                        && s.worker_samples
                            .iter()
                            .filter(|w| w.rows_out > (probe_rows / 10) as u64)
                            .count()
                            >= 2
                });
                assert!(
                    join_stage.is_some(),
                    "{tag}: expected hot probe rows spread across >= 2 workers in telemetry: {:?}",
                    prof.stage_telemetry
                );
            } else {
                assert_eq!(
                    prof.aqe.skew_splits, 0,
                    "{tag}: unsafe join type must not skew split, got {:?}",
                    prof.aqe
                );
            }
        }
    }

    stop_cluster(workers);
}

#[test]
fn aqe_stacked_skew_split_and_bucket_coalescing_in_multi_stage_query() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_stacked_skew_coalesce");
    let (probe_path, build_path, _) = write_skew_inputs(dir.path());
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();
    let tables = vec![("skew_probe", probe_path), ("skew_build", build_path)];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    // Stage A (HashJoin + HashAgg(Partial) referencing both sides so eager pre-join agg cannot
    // collapse `skew_probe` before the shuffle) triggers `skew_split` on the hot key `k = 0`;
    // Stage B (HashAgg(Final) over 12 tiny groups) triggers `bucket_coalescing` down to 1 worker.
    let sql = "SELECT b.grp, COUNT(*) AS cnt, SUM(p.p_val + b.bid) AS total, \
                      MIN(p.ppad || b.btag) AS min_tag \
               FROM skew_probe p JOIN skew_build b ON p.k = b.k \
               GROUP BY b.grp";
    let oracle = run_oracle(&tables, sql);
    assert!(!oracle.is_empty());

    for mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
        let cfg = ExecutionConfig {
            execution_mode: ExecutionMode::DistributedTcp {
                worker_addrs: addrs.clone(),
            },
            stage_execution_mode: StageExecutionMode::Batch,
            shuffle_mode: mode,
            shuffle_uri: (mode == ShuffleMode::ObjectStore)
                .then(|| shuffle_dir.to_string_lossy().into_owned()),
            broadcast_threshold_bytes: 0,
            aqe_enabled: true,
            aqe_broadcast_join_threshold_bytes: 0,
            aqe_skew_bucket_min_bytes: 32 * 1024,
            aqe_skew_factor: 2,
            aqe_target_stage_bytes_per_worker: 128 * 1024,
            pipeline_overlap_enabled: false,
            ..worker_cfg.clone()
        };
        let tag = format!("stacked_skew_coalesce_{mode:?}");
        let (rows, prof, trace) = run_observed(cfg, &tables, sql, &tag);
        trace.assert_healthy(&tag);
        assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag}");
        assert!(
            prof.aqe.skew_splits >= 1 && prof.aqe.skew_hot_buckets >= 1,
            "{tag}: expected skew_split in stacked query, got {:?}",
            prof.aqe
        );
        assert!(
            prof.aqe.bucket_coalesces >= 1 && prof.aqe.coalesced_workers_released >= 3,
            "{tag}: expected downstream bucket_coalescing in stacked query, got {:?}",
            prof.aqe
        );
        let widths = trace.stage_widths();
        assert!(
            widths.contains(&4) && widths.contains(&1),
            "{tag}: expected both 4-worker skew stage and 1-worker coalesced stage, got {widths:?}"
        );
    }

    stop_cluster(workers);
}

#[test]
fn aqe_stacked_broadcast_promotion_build_swap_and_coalescing() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_stacked_combo");
    let (p_path, b_path) = write_build_swap_inputs(dir.path());
    let dim_path = dir.path().join("tiny_dim.parquet");
    let dim_schema = Schema::new(vec![
        Field::new("d_key", DataType::Int64, true),
        Field::new("grp", DataType::Int64, false),
        Field::new("d_flag", DataType::Utf8, false),
    ]);
    let dk: Vec<ScalarValue> = (0..1_000).map(|i| ScalarValue::Int64(i % 32)).collect();
    let dgrp: Vec<ScalarValue> = (0..1_000).map(|i| ScalarValue::Int64(i % 8)).collect();
    let dflag: Vec<ScalarValue> = (0..1_000)
        .map(|i| ScalarValue::Utf8(if i < 40 { "HOT".into() } else { "COLD".into() }))
        .collect();
    write_parquet_file(
        &dim_path,
        &dim_schema,
        1_024,
        &[make_batch(&dim_schema, vec![dk, dgrp, dflag])],
    );

    let tables = vec![
        ("p_side", p_path),
        ("b_side", b_path),
        ("tiny_dim", dim_path),
    ];
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    // Distinct join keys (`k` then `d_key` then `GROUP BY grp`) separate the three stages:
    // - Join 1 (`p_side` LEFT JOIN filtered wide `b_side`, ~170 KiB > 64 KiB broadcast threshold):
    //   declines broadcast and swaps build sides (`build_swaps >= 1`).
    // - Join 2 (joined with selective `tiny_dim WHERE d_flag = 'HOT'` on `d_key`, ~2 KiB <= 64
    //   KiB): promotes to broadcast (`broadcast_promotions >= 1`).
    // - Downstream `GROUP BY d.grp`: coalesces tiny groups onto 1 worker (`bucket_coalesces >= 1`).
    let sql = "SELECT d.grp, COUNT(*) AS cnt, SUM(j.id) AS sum_pid, MIN(j.payload) AS min_pay \
               FROM (SELECT p.id, p.d_key, b.payload \
                     FROM p_side p \
                     LEFT JOIN (SELECT * FROM b_side WHERE c1 = 1 AND c2 = 1) b ON p.k = b.k) j \
               JOIN (SELECT * FROM tiny_dim WHERE d_flag = 'HOT') d ON j.d_key = d.d_key \
               GROUP BY d.grp";
    let oracle = run_oracle(&tables, sql);
    assert!(!oracle.is_empty());

    for mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
        let cfg = ExecutionConfig {
            execution_mode: ExecutionMode::DistributedTcp {
                worker_addrs: addrs.clone(),
            },
            stage_execution_mode: StageExecutionMode::Batch,
            shuffle_mode: mode,
            shuffle_uri: (mode == ShuffleMode::ObjectStore)
                .then(|| shuffle_dir.to_string_lossy().into_owned()),
            broadcast_threshold_bytes: 0,
            aqe_enabled: true,
            aqe_broadcast_join_threshold_bytes: 64 * 1024,
            aqe_swap_build_ratio: 3,
            aqe_swap_build_min_bytes: 1_024,
            aqe_target_stage_bytes_per_worker: 64 * 1024 * 1024,
            pipeline_overlap_enabled: false,
            ..worker_cfg.clone()
        };
        let tag = format!("stacked_combo_{mode:?}");
        let (rows, prof, trace) = run_observed(cfg, &tables, sql, &tag);
        trace.assert_healthy(&tag);
        assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag}");
        assert!(
            prof.aqe.broadcast_promotions >= 1,
            "{tag}: expected broadcast_promotions >= 1, got {:?}",
            prof.aqe
        );
        assert!(
            prof.aqe.build_swaps >= 1,
            "{tag}: expected build_swaps >= 1, got {:?}",
            prof.aqe
        );
        assert!(
            prof.aqe.bucket_coalesces >= 1,
            "{tag}: expected bucket_coalesces >= 1, got {:?}",
            prof.aqe
        );
    }

    stop_cluster(workers);
}

#[test]
fn aqe_small_leaf_collapse_dispatches_single_fragment_with_parity() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_small_leaf");
    let dim_path = dir.path().join("dim.parquet");
    let fact_path = dir.path().join("fact.parquet");

    let dim_schema = Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("dname", DataType::Utf8, false),
    ]);
    let dks: Vec<ScalarValue> = (0..64).map(ScalarValue::Int64).collect();
    let dnames: Vec<ScalarValue> = (0..64)
        .map(|i| ScalarValue::Utf8(format!("d_{i:02}")))
        .collect();
    write_parquet_file(
        &dim_path,
        &dim_schema,
        1_024,
        &[make_batch(&dim_schema, vec![dks, dnames])],
    );

    let fact_schema = Schema::new(vec![
        Field::new("fk", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    // Exceeds SMALL_LEAF_STAGE_MAX_ROWS (256_000) so the fact stage fans out to all 4 workers.
    let fact_rows = 262_144usize;
    let mut fact_batches = Vec::new();
    let chunk = 65_536usize;
    let mut off = 0usize;
    while off < fact_rows {
        let len = (fact_rows - off).min(chunk);
        let fks: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Int64((i % 128) as i64))
            .collect();
        let vals: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Int64((i % 17) as i64))
            .collect();
        fact_batches.push(make_batch(&fact_schema, vec![fks, vals]));
        off += len;
    }
    write_parquet_file(&fact_path, &fact_schema, 32_768, &fact_batches);

    let tables = vec![("dim", dim_path), ("fact", fact_path)];
    let sql = "SELECT d.dname, COUNT(*) AS cnt, SUM(f.val) AS s \
               FROM fact f JOIN dim d ON f.fk = d.dk GROUP BY d.dname";
    let oracle = run_oracle(&tables, sql);

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    let cfg_on = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        stage_execution_mode: StageExecutionMode::Batch,
        broadcast_threshold_bytes: 16 * 1024 * 1024,
        aqe_enabled: true,
        pipeline_overlap_enabled: false,
        ..worker_cfg.clone()
    };
    let (rows_on, prof_on, trace_on) = run_observed(cfg_on, &tables, sql, "small_leaf_on");
    trace_on.assert_healthy("small_leaf_on");
    assert_eq!(sorted_canonical_rows(&rows_on), oracle);
    assert!(
        prof_on.aqe.small_leaf_collapses >= 1,
        "expected small_leaf_collapses >= 1, got {:?}",
        prof_on.aqe
    );
    let widths = trace_on.stage_widths();
    assert!(widths.contains(&4) && widths.contains(&1), "{widths:?}");

    let cfg_off = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        },
        stage_execution_mode: StageExecutionMode::Batch,
        broadcast_threshold_bytes: 16 * 1024 * 1024,
        aqe_enabled: false,
        pipeline_overlap_enabled: false,
        ..worker_cfg
    };
    let (rows_off, prof_off, trace_off) = run_observed(cfg_off, &tables, sql, "small_leaf_off");
    trace_off.assert_healthy("small_leaf_off");
    assert_eq!(sorted_canonical_rows(&rows_off), oracle);
    assert_eq!(prof_off.aqe, AqeCounters::default());

    stop_cluster(workers);
}

#[test]
fn aqe_stage_execution_modes_and_transports_match_single_worker_oracle() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_mode_transport_matrix");
    let (probe_path, build_path) = write_aqe_join_inputs(dir.path());
    let (swap_p, swap_b) = write_build_swap_inputs(dir.path());
    let (skew_p, skew_b, _) = write_skew_inputs(dir.path());
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();

    let tables = vec![
        ("probe", probe_path),
        ("build", build_path),
        ("p_side", swap_p),
        ("b_side", swap_b),
        ("skew_probe", skew_p),
        ("skew_build", skew_b),
    ];

    let workload = [
        (
            "bcast_promote",
            "SELECT p.pid, p.k, b.bid, b.b_note FROM probe p JOIN build b \
             ON p.k = b.k WHERE b.b_flag = 'HOT'",
        ),
        (
            "swap_build",
            "SELECT p.k, b.k, p.id, b.id FROM p_side p \
             LEFT JOIN (SELECT * FROM b_side WHERE c1 = 1 AND c2 = 1) b ON p.k = b.k",
        ),
        (
            "skew_join_agg",
            "SELECT b.grp, COUNT(*) AS cnt, SUM(p.p_val + b.bid) AS total, \
                    MIN(p.ppad || b.btag) AS min_tag \
             FROM skew_probe p JOIN skew_build b ON p.k = b.k GROUP BY b.grp",
        ),
    ];
    let oracles: Vec<(&str, &str, Vec<String>)> = workload
        .iter()
        .map(|&(name, sql)| (name, sql, run_oracle(&tables, sql)))
        .collect();

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    for stage_mode in [
        StageExecutionMode::Auto,
        StageExecutionMode::Batch,
        StageExecutionMode::Interactive,
    ] {
        for shuffle_mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
            for (name, sql, oracle) in &oracles {
                let mut cfg = ExecutionConfig {
                    execution_mode: ExecutionMode::DistributedTcp {
                        worker_addrs: addrs.clone(),
                    },
                    stage_execution_mode: stage_mode,
                    shuffle_mode,
                    shuffle_uri: (shuffle_mode == ShuffleMode::ObjectStore)
                        .then(|| shuffle_dir.to_string_lossy().into_owned()),
                    broadcast_threshold_bytes: 0,
                    aqe_enabled: true,
                    aqe_broadcast_join_threshold_bytes: if *name == "bcast_promote" {
                        16 * 1024 * 1024
                    } else {
                        0
                    },
                    aqe_swap_build_ratio: 3,
                    aqe_swap_build_min_bytes: 1_024,
                    aqe_skew_bucket_min_bytes: 32 * 1024,
                    aqe_skew_factor: 2,
                    aqe_target_stage_bytes_per_worker: 128 * 1024,
                    pipeline_overlap_enabled: stage_mode != StageExecutionMode::Batch,
                    ..worker_cfg.clone()
                };
                if *name == "bcast_promote" {
                    cfg.aqe_target_stage_bytes_per_worker = 64 * 1024 * 1024;
                }
                let tag = format!("matrix_{name}_{stage_mode:?}_{shuffle_mode:?}");
                let (rows, prof, trace) = run_observed(cfg, &tables, sql, &tag);
                trace.assert_healthy(&tag);
                assert_eq!(sorted_canonical_rows(&rows), *oracle, "{tag}");

                // Broadcast promotion stages never pipeline (`promote_from.is_some()`), so
                // broadcast_promotions fires across all three stage modes and both transports.
                if *name == "bcast_promote" {
                    assert_eq!(prof.aqe.broadcast_promotions, 1, "{tag}");
                }
                // Materialized boundaries (Batch, Auto with adaptive gating, or ObjectStore)
                // deterministically fire swap/skew/coalesce.
                let materialized = stage_mode != StageExecutionMode::Interactive
                    || shuffle_mode == ShuffleMode::ObjectStore;
                if materialized && *name == "swap_build" {
                    assert!(
                        prof.aqe.build_swaps >= 1,
                        "{tag}: expected build_swaps >= 1, got {:?}",
                        prof.aqe
                    );
                }
                if materialized && *name == "skew_join_agg" {
                    assert!(
                        prof.aqe.skew_splits >= 1 && prof.aqe.bucket_coalesces >= 1,
                        "{tag}: expected skew_splits + bucket_coalesces, got {:?}",
                        prof.aqe
                    );
                    if stage_mode == StageExecutionMode::Auto
                        && shuffle_mode == ShuffleMode::DirectTcp
                    {
                        assert!(
                            prof.aqe.auto_materialization_barriers >= 1,
                            "{tag}: expected Auto materialization barrier to unlock AQE, got {:?}",
                            prof.aqe
                        );
                    }
                }
            }
        }
    }

    stop_cluster(workers);
}

#[test]
fn aqe_tight_memory_spill_across_stage_modes_and_transports() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_tight_spill");
    let (fact_path, dim_path) = write_spill_join_agg_inputs(dir.path());
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();
    let tables = vec![("fact", fact_path), ("dim", dim_path)];

    // Co-partitioned HashJoin + HashAgg(Single) over 24,000 wide string groups under a 2 MiB
    // per-worker memory cap, referencing both sides in the aggregate so the scan stages stay
    // streaming while the co-partitioned join+agg stage forces real disk spill across all stage
    // modes and shuffle transports.
    let sql = "SELECT f.k, f.g_str, d.d_tag, COUNT(*) AS cnt, SUM(f.v_i64 + d.k) AS total \
               FROM fact f JOIN dim d ON f.k = d.k \
               GROUP BY f.k, f.g_str, d.d_tag";
    let oracle = run_oracle(&tables, sql);
    assert!(!oracle.is_empty());

    let coord_spill = dir.path().join("coord_spill");
    let worker_spills: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("worker_spill_{i}")))
        .collect();
    let worker_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 2_048,
        morsel_size: 4_096,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        ..ExecutionConfig::default()
    };
    let workers: Vec<WorkerNode> = worker_spills
        .iter()
        .map(|spill| {
            start_worker(
                worker_cfg.clone(),
                io_storage_provider_with_spill_dir(Some(spill.clone())),
            )
        })
        .collect();
    let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();

    for stage_mode in [
        StageExecutionMode::Auto,
        StageExecutionMode::Batch,
        StageExecutionMode::Interactive,
    ] {
        for shuffle_mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
            let tag = format!("spill_{stage_mode:?}_{shuffle_mode:?}");
            let (job, observer) = next_observer(&tag);
            let cfg = ExecutionConfig {
                dispatch_observer: Some(observer),
                num_drivers: 2,
                batch_size: 2_048,
                morsel_size: 4_096,
                memory_limit_bytes: Some(2 * 1024 * 1024),
                execution_mode: ExecutionMode::DistributedTcp {
                    worker_addrs: addrs.clone(),
                },
                stage_execution_mode: stage_mode,
                shuffle_mode,
                shuffle_uri: (shuffle_mode == ShuffleMode::ObjectStore)
                    .then(|| shuffle_dir.to_string_lossy().into_owned()),
                broadcast_threshold_bytes: 0,
                aqe_enabled: true,
                aqe_broadcast_join_threshold_bytes: 0,
                pipeline_overlap_enabled: stage_mode != StageExecutionMode::Batch,
                ..ExecutionConfig::default()
            };
            let mut ctx = SessionContext::with_config(cfg).with_spill_dir(coord_spill.clone());
            register_tables(&mut ctx, &tables);
            let out_dir = dir.path().join(format!("out_{tag}"));
            let (rows, prof) = write_spilled_rows(&ctx, sql, &out_dir);
            let trace = take_trace(&job);
            trace.assert_healthy(&tag);
            assert!(
                prof.spilled_bytes > 0 && prof.spill_files > 0,
                "{tag}: expected tight-memory spill (spilled_bytes={}, spill_files={})",
                prof.spilled_bytes,
                prof.spill_files
            );
            assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag}");
        }
    }

    stop_cluster(workers);
    assert_dir_empty_or_missing(&coord_spill);
    for spill in &worker_spills {
        assert_dir_empty_or_missing(spill);
    }
}

#[test]
fn aqe_tight_memory_caps_broadcast_promotion_budget() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_mem_cap_bcast");
    let (_, large_probe, med_build) = write_medium_broadcast_inputs(dir.path());
    let tables = vec![("large_probe", large_probe), ("med_build", med_build)];

    let sql = "SELECT p.pid, p.k, b.bid, b.bpad FROM large_probe p JOIN med_build b ON p.k = b.k";
    let oracle = run_oracle(&tables, sql);

    let worker_spills: Vec<PathBuf> = (0..4)
        .map(|i| dir.path().join(format!("w_spill_{i}")))
        .collect();
    let coord_spill = dir.path().join("c_spill");
    let workers: Vec<WorkerNode> = worker_spills
        .iter()
        .map(|spill| {
            start_worker(
                base_worker_cfg(),
                io_storage_provider_with_spill_dir(Some(spill.clone())),
            )
        })
        .collect();
    let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();

    // Unbounded memory: med_build (~330 KiB est) promotes against large_probe (~1.9 MiB).
    let unbounded = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        stage_execution_mode: StageExecutionMode::Batch,
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 16 * 1024 * 1024,
        memory_limit_bytes: None,
        pipeline_overlap_enabled: false,
        ..base_worker_cfg()
    };
    let (rows, prof, trace) = run_observed(unbounded, &tables, sql, "mem_cap_unbounded");
    trace.assert_healthy("mem_cap_unbounded");
    assert_eq!(sorted_canonical_rows(&rows), oracle);
    assert_eq!(prof.aqe.broadcast_promotions, 1);
    assert_eq!(prof.aqe.broadcast_declines, 0);

    // 1 MiB stage memory limit shrinks replication_budget = mem / 4 = 256 KiB < ~330 KiB build_est:
    // AQE must decline broadcast even though `aqe_broadcast_join_threshold_bytes` is 16 MiB.
    let (job, observer) = next_observer("mem_cap_tight");
    let tight = ExecutionConfig {
        dispatch_observer: Some(observer),
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        },
        stage_execution_mode: StageExecutionMode::Batch,
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 16 * 1024 * 1024,
        memory_limit_bytes: Some(1024 * 1024),
        remote_stage_memory_limit_bytes: Some(1024 * 1024),
        pipeline_overlap_enabled: false,
        ..base_worker_cfg()
    };
    let mut tight_ctx = SessionContext::with_config(tight).with_spill_dir(coord_spill.clone());
    register_tables(&mut tight_ctx, &tables);
    let out_dir = dir.path().join("tight_out");
    let (rows, prof) = write_spilled_rows(&tight_ctx, sql, &out_dir);
    let trace = take_trace(&job);
    trace.assert_healthy("mem_cap_tight");
    assert_eq!(sorted_canonical_rows(&rows), oracle);
    assert_eq!(
        prof.aqe.broadcast_promotions, 0,
        "tight memory_limit_bytes must cap broadcast promotion, got {:?}",
        prof.aqe
    );
    assert!(
        prof.aqe.broadcast_declines >= 1,
        "expected broadcast_declines >= 1 under tight memory limit, got {:?}",
        prof.aqe
    );

    stop_cluster(workers);
    assert_dir_empty_or_missing(&coord_spill);
    for spill in &worker_spills {
        assert_dir_empty_or_missing(spill);
    }
}

#[test]
fn aqe_disabled_produces_zero_aqe_counters_and_matches_oracle() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_disabled");
    let (probe_path, build_path) = write_aqe_join_inputs(dir.path());
    let (swap_p, swap_b) = write_build_swap_inputs(dir.path());
    let (skew_p, skew_b, _) = write_skew_inputs(dir.path());
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();

    let tables = vec![
        ("probe", probe_path),
        ("build", build_path),
        ("p_side", swap_p),
        ("b_side", swap_b),
        ("skew_probe", skew_p),
        ("skew_build", skew_b),
    ];
    let queries = [
        (
            "bcast",
            "SELECT p.pid, p.k, b.bid FROM probe p JOIN build b ON p.k = b.k WHERE b.b_flag = 'HOT'",
        ),
        (
            "swap",
            "SELECT p.k, b.k, p.id, b.id FROM p_side p \
             JOIN (SELECT * FROM b_side WHERE c1 = 1 AND c2 = 1) b ON p.k = b.k",
        ),
        (
            "skew_coalesce",
            "SELECT b.grp, COUNT(*) AS cnt FROM skew_probe p JOIN skew_build b \
             ON p.k = b.k GROUP BY b.grp",
        ),
    ];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    for (name, sql) in queries {
        let oracle = run_oracle(&tables, sql);
        for mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
            let cfg = ExecutionConfig {
                execution_mode: ExecutionMode::DistributedTcp {
                    worker_addrs: addrs.clone(),
                },
                stage_execution_mode: StageExecutionMode::Batch,
                shuffle_mode: mode,
                shuffle_uri: (mode == ShuffleMode::ObjectStore)
                    .then(|| shuffle_dir.to_string_lossy().into_owned()),
                broadcast_threshold_bytes: 0,
                aqe_enabled: false,
                aqe_broadcast_join_threshold_bytes: 16 * 1024 * 1024,
                aqe_swap_build_ratio: 3,
                aqe_swap_build_min_bytes: 1_024,
                aqe_skew_bucket_min_bytes: 32 * 1024,
                aqe_skew_factor: 2,
                aqe_target_stage_bytes_per_worker: 64 * 1024 * 1024,
                pipeline_overlap_enabled: false,
                ..worker_cfg.clone()
            };
            let tag = format!("disabled_{name}_{mode:?}");
            let (rows, prof, trace) = run_observed(cfg, &tables, sql, &tag);
            trace.assert_healthy(&tag);
            assert_eq!(prof.aqe, AqeCounters::default(), "{tag}");
            assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag}");
        }
    }

    stop_cluster(workers);
}

#[test]
fn aqe_handles_empty_build_empty_probe_and_all_null_keys_with_parity() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_empty_null");
    let (probe_path, build_path) = write_aqe_join_inputs(dir.path());
    let all_null_path = dir.path().join("all_null.parquet");
    let null_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("nid", DataType::Int64, false),
    ]);
    let n_rows = 256usize;
    write_parquet_file(
        &all_null_path,
        &null_schema,
        256,
        &[make_batch(
            &null_schema,
            vec![
                vec![ScalarValue::Null(DataType::Int64); n_rows],
                (0..n_rows).map(|i| ScalarValue::Int64(i as i64)).collect(),
            ],
        )],
    );
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();

    let tables = vec![
        ("probe", probe_path),
        ("build", build_path),
        ("all_null", all_null_path),
    ];
    let cases = [
        (
            "runtime_empty_build_inner",
            // Modulus predicate cannot be statically pruned by Parquet min/max stats, so the
            // planner keeps a Hash-Hash join and AQE promotes the observed 0-row build.
            "SELECT p.pid, b.bid FROM probe p INNER JOIN build b \
             ON p.k = b.k WHERE b.bid % 99991 = 99990",
            true,
        ),
        (
            "runtime_empty_build_left",
            "SELECT p.pid, b.bid FROM probe p \
             LEFT JOIN (SELECT * FROM build WHERE bid % 99991 = 99990) b ON p.k = b.k",
            true,
        ),
        (
            "static_empty_build_inner",
            "SELECT p.pid, b.bid FROM probe p INNER JOIN build b ON p.k = b.k WHERE b.b_flag = 'NONE'",
            false,
        ),
        (
            "empty_build_anti",
            "SELECT p.pid FROM probe p WHERE NOT EXISTS (SELECT 1 FROM build b WHERE b.k = p.k AND b.b_flag = 'NONE')",
            false,
        ),
        (
            "empty_probe_left",
            "SELECT p.pid, b.bid FROM (SELECT * FROM probe WHERE pid < 0) p LEFT JOIN build b ON p.k = b.k",
            false,
        ),
        (
            "all_null_left",
            "SELECT n.nid, b.bid FROM all_null n LEFT JOIN build b ON n.k = b.k WHERE b.b_flag = 'HOT' OR b.bid IS NULL",
            false,
        ),
        (
            "all_null_full",
            "SELECT n.nid, b.bid FROM all_null n FULL OUTER JOIN (SELECT * FROM build WHERE b_flag = 'HOT') b ON n.k = b.k",
            false,
        ),
    ];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    for (name, sql, expect_bcast_promote) in cases {
        let oracle = run_oracle(&tables, sql);
        for mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
            let cfg = ExecutionConfig {
                execution_mode: ExecutionMode::DistributedTcp {
                    worker_addrs: addrs.clone(),
                },
                stage_execution_mode: StageExecutionMode::Batch,
                shuffle_mode: mode,
                shuffle_uri: (mode == ShuffleMode::ObjectStore)
                    .then(|| shuffle_dir.to_string_lossy().into_owned()),
                broadcast_threshold_bytes: 0,
                aqe_enabled: true,
                aqe_broadcast_join_threshold_bytes: 16 * 1024 * 1024,
                aqe_swap_build_ratio: 3,
                aqe_swap_build_min_bytes: 0,
                aqe_skew_bucket_min_bytes: 16 * 1024,
                aqe_skew_factor: 2,
                aqe_target_stage_bytes_per_worker: 64 * 1024 * 1024,
                pipeline_overlap_enabled: false,
                ..worker_cfg.clone()
            };
            let tag = format!("edge_{name}_{mode:?}");
            let (rows, prof, trace) = run_observed(cfg, &tables, sql, &tag);
            trace.assert_healthy(&tag);
            assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag}");
            if expect_bcast_promote {
                assert!(
                    prof.aqe.broadcast_promotions >= 1,
                    "{tag}: expected 0-row build broadcast promotion, got {:?}",
                    prof.aqe
                );
            }
        }
    }

    stop_cluster(workers);
}

#[test]
fn auto_stage_mode_isolates_tight_memory_unlocks_aqe_and_preserves_light_pipelines() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("auto_stage_gate");
    let (fact_path, _) = write_spill_join_agg_inputs(dir.path());
    let (skew_p, skew_b, _) = write_skew_inputs(dir.path());
    let tables = vec![
        ("fact", fact_path),
        ("skew_probe", skew_p),
        ("skew_build", skew_b),
    ];

    let grouped_sql =
        "SELECT k, g_str, COUNT(*) AS cnt, SUM(v_i64) AS total FROM fact GROUP BY k, g_str";
    let scalar_sql = "SELECT COUNT(*) AS cnt, SUM(v_i64) AS total FROM fact";
    let skew_join_agg_sql = "SELECT b.grp, COUNT(*) AS cnt, SUM(p.p_val + b.bid) AS total \
                             FROM skew_probe p JOIN skew_build b ON p.k = b.k GROUP BY b.grp";

    let grouped_oracle = run_oracle(&tables, grouped_sql);
    let scalar_oracle = run_oracle(&tables, scalar_sql);
    let skew_join_agg_oracle = run_oracle(&tables, skew_join_agg_sql);

    let coord_spill = dir.path().join("coord_spill");
    let worker_spills: Vec<PathBuf> = (0..4)
        .map(|i| dir.path().join(format!("worker_spill_{i}")))
        .collect();
    let worker_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 2_048,
        morsel_size: 4_096,
        ..ExecutionConfig::default()
    };
    let workers: Vec<WorkerNode> = worker_spills
        .iter()
        .map(|spill| {
            start_worker(
                worker_cfg.clone(),
                io_storage_provider_with_spill_dir(Some(spill.clone())),
            )
        })
        .collect();
    let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();

    // 1. Tight memory (2 MiB) on 2-stage grouped aggregate: S1 + S2 > M / 2 must cut an Auto
    //    materialization barrier to isolate producer and consumer hash tables.
    let (job, observer) = next_observer("auto_tight_grouped");
    let tight_cfg = ExecutionConfig {
        dispatch_observer: Some(observer),
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        stage_execution_mode: StageExecutionMode::Auto,
        shuffle_mode: ShuffleMode::DirectTcp,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        remote_stage_memory_limit_bytes: Some(2 * 1024 * 1024),
        aqe_enabled: true,
        pipeline_overlap_enabled: true,
        ..worker_cfg.clone()
    };
    let mut tight_ctx = SessionContext::with_config(tight_cfg).with_spill_dir(coord_spill.clone());
    register_tables(&mut tight_ctx, &tables);
    let out_dir = dir.path().join("tight_grouped_out");
    let (rows, prof) = write_spilled_rows(&tight_ctx, grouped_sql, &out_dir);
    let trace = take_trace(&job);
    trace.assert_healthy("auto_tight_grouped");
    assert_eq!(sorted_canonical_rows(&rows), grouped_oracle);
    assert!(
        prof.aqe.auto_materialization_barriers >= 1,
        "expected tight-memory Auto grouped agg to insert a materialization barrier, got {:?}",
        prof.aqe
    );

    // 2. Scalar aggregate under the exact same 2 MiB tight limit stays pipelined (0 barriers).
    let scalar_tight_cfg = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        stage_execution_mode: StageExecutionMode::Auto,
        shuffle_mode: ShuffleMode::DirectTcp,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        remote_stage_memory_limit_bytes: Some(2 * 1024 * 1024),
        aqe_enabled: true,
        pipeline_overlap_enabled: true,
        ..worker_cfg.clone()
    };
    let (rows, prof, trace) = run_observed(scalar_tight_cfg, &tables, scalar_sql, "auto_scalar");
    trace.assert_healthy("auto_scalar");
    assert_eq!(sorted_canonical_rows(&rows), scalar_oracle);
    assert_eq!(
        prof.aqe.auto_materialization_barriers, 0,
        "scalar aggregate must stay pipelined in Auto mode, got {:?}",
        prof.aqe
    );

    // 3. Same grouped aggregate under ample memory (128 MiB) stays pipelined (0 barriers).
    let ample_cfg = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        stage_execution_mode: StageExecutionMode::Auto,
        shuffle_mode: ShuffleMode::DirectTcp,
        memory_limit_bytes: Some(128 * 1024 * 1024),
        remote_stage_memory_limit_bytes: Some(128 * 1024 * 1024),
        aqe_enabled: true,
        pipeline_overlap_enabled: true,
        ..worker_cfg.clone()
    };
    let (rows, prof, trace) = run_observed(ample_cfg, &tables, grouped_sql, "auto_ample_grouped");
    trace.assert_healthy("auto_ample_grouped");
    assert_eq!(sorted_canonical_rows(&rows), grouped_oracle);
    assert_eq!(
        prof.aqe.auto_materialization_barriers, 0,
        "ample-memory grouped aggregate with known stats must stay pipelined, got {:?}",
        prof.aqe
    );

    // 4. Skewed HashJoin + HashAgg(Partial) -> HashAgg(Final) in Auto mode: Auto must cut a
    //    materialization barrier on the low-confidence join-agg output and unlock BOTH runtime skew
    //    splitting and downstream bucket coalescing without requiring Batch mode.
    let skew_cfg = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        },
        stage_execution_mode: StageExecutionMode::Auto,
        shuffle_mode: ShuffleMode::DirectTcp,
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 0,
        aqe_skew_bucket_min_bytes: 32 * 1024,
        aqe_skew_factor: 2,
        aqe_target_stage_bytes_per_worker: 128 * 1024,
        pipeline_overlap_enabled: true,
        ..worker_cfg
    };
    let (rows, prof, trace) =
        run_observed(skew_cfg, &tables, skew_join_agg_sql, "auto_skew_join_agg");
    trace.assert_healthy("auto_skew_join_agg");
    assert_eq!(sorted_canonical_rows(&rows), skew_join_agg_oracle);
    assert!(
        prof.aqe.auto_materialization_barriers >= 1
            && prof.aqe.skew_splits >= 1
            && prof.aqe.bucket_coalesces >= 1,
        "skewed join-agg in Auto mode must materialize barrier and unlock skew_splits + bucket_coalesces, got {:?}",
        prof.aqe
    );

    stop_cluster(workers);
    assert_dir_empty_or_missing(&coord_spill);
    for spill in &worker_spills {
        assert_dir_empty_or_missing(spill);
    }
}

fn write_nested_zipf_skew_inputs(dir: &Path) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
    let probe_path = dir.join("zipf_probe.parquet");
    let build1_path = dir.join("zipf_build1.parquet");
    let build2_path = dir.join("zipf_build2.parquet");
    let dim_path = dir.join("tiny_dim.parquet");

    let p_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
        Field::new("p_val", DataType::Int64, false),
        Field::new("ppad", DataType::Utf8, false),
    ]);
    let p_rows = 24_000usize;
    let mut p_batches = Vec::new();
    let chunk = 6_000usize;
    let mut off = 0usize;
    while off < p_rows {
        let len = (p_rows - off).min(chunk);
        let ks: Vec<ScalarValue> = (off..off + len)
            .map(|i| {
                let slot = i % 100;
                if slot < 60 {
                    ScalarValue::Int64(0)
                } else if slot < 72 {
                    ScalarValue::Int64(1)
                } else if slot < 80 {
                    ScalarValue::Int64(2)
                } else if slot == 80 || slot == 81 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(((i % 380) + 3) as i64)
                }
            })
            .collect();
        let pids: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Int64(i as i64))
            .collect();
        let pvals: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Int64((i % 100) as i64))
            .collect();
        let ppads: Vec<ScalarValue> = (off..off + len)
            .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 91_827, 48)))
            .collect();
        p_batches.push(make_batch(&p_schema, vec![ks, pids, pvals, ppads]));
        off += len;
    }
    write_parquet_file(&probe_path, &p_schema, 2_048, &p_batches);

    let b1_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("bid", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("btag", DataType::Utf8, false),
        Field::new("bpad", DataType::Utf8, false),
    ]);
    let b_rows = 450usize;
    let b1k: Vec<ScalarValue> = (0..b_rows)
        .map(|i| {
            if i == 0 || i == 1 {
                ScalarValue::Int64(0)
            } else if i % 73 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((i % 360) + 1) as i64)
            }
        })
        .collect();
    let b1id: Vec<ScalarValue> = (0..b_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let b1grp: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Int64((i % 12) as i64))
        .collect();
    let b1tag: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Utf8(format!("b1_{i:04}")))
        .collect();
    let b1pad: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 10_001, 48)))
        .collect();
    write_parquet_file(
        &build1_path,
        &b1_schema,
        1_024,
        &[make_batch(&b1_schema, vec![b1k, b1id, b1grp, b1tag, b1pad])],
    );

    let b2_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("b2id", DataType::Int64, false),
        Field::new("b2pad", DataType::Utf8, false),
    ]);
    let b2k: Vec<ScalarValue> = (0..b_rows)
        .map(|i| {
            if i == 0 {
                ScalarValue::Int64(0)
            } else if i % 61 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((i % 300) + 1) as i64)
            }
        })
        .collect();
    let b2id: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Int64(1_000 + i as i64))
        .collect();
    let b2pad: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 20_002, 48)))
        .collect();
    write_parquet_file(
        &build2_path,
        &b2_schema,
        1_024,
        &[make_batch(&b2_schema, vec![b2k, b2id, b2pad])],
    );

    let dim_schema = Schema::new(vec![
        Field::new("d_id", DataType::Int64, false),
        Field::new("d_label", DataType::Utf8, false),
    ]);
    let d_rows = 12usize;
    let d_id: Vec<ScalarValue> = (0..d_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let d_label: Vec<ScalarValue> = (0..d_rows)
        .map(|i| ScalarValue::Utf8(format!("dim_{i:02}")))
        .collect();
    write_parquet_file(
        &dim_path,
        &dim_schema,
        128,
        &[make_batch(&dim_schema, vec![d_id, d_label])],
    );

    (probe_path, build1_path, build2_path, dim_path)
}

#[test]
fn aqe_skew_split_nested_stages_zipf_parity() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe_nested_skew_zipf");
    let (probe_path, build1_path, build2_path, dim_path) =
        write_nested_zipf_skew_inputs(dir.path());
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();
    let tables = vec![
        ("zipf_probe", probe_path),
        ("zipf_build1", build1_path),
        ("zipf_build2", build2_path),
        ("tiny_dim", dim_path),
    ];

    let worker_cfg = base_worker_cfg();
    let (workers, addrs) = start_cluster(4, &worker_cfg);

    let cases: [(&str, &str, bool, &[&str]); 6] = [
        (
            "outer_bcast_partial_agg",
            "SELECT d.d_label, b.grp, COUNT(*) AS cnt, SUM(p.p_val + b.bid) AS total, \
                    MIN(b.bpad) AS min_bpad \
             FROM zipf_probe p \
             LEFT JOIN zipf_build1 b ON p.k = b.k \
             LEFT JOIN tiny_dim d ON b.grp = d.d_id \
             WHERE p.p_val >= 0 \
             GROUP BY d.d_label, b.grp",
            true,
            &["HashAggExec (Partial)", "ShuffleExchangeExec: Broadcast"],
        ),
        (
            "outer_bcast_left_partial_distinct",
            "SELECT DISTINCT b.grp, d.d_label, p.ppad || COALESCE(b.btag, 'none') AS combo \
             FROM zipf_probe p \
             LEFT JOIN zipf_build1 b ON p.k = b.k \
             LEFT JOIN tiny_dim d ON b.grp = d.d_id \
             WHERE p.p_val < 95",
            true,
            &[
                "HashAggExec (Partial)",
                "aggs=[]",
                "ShuffleExchangeExec: Broadcast",
            ],
        ),
        (
            "chained_hash_joins_plus_outer_bcast",
            "SELECT d.d_label, COUNT(*) AS cnt, SUM(p.p_val + b1.bid + COALESCE(b2.b2id, 0)) AS total \
             FROM zipf_probe p \
             INNER JOIN zipf_build1 b1 ON p.k = b1.k \
             LEFT JOIN zipf_build2 b2 ON p.k = b2.k \
             INNER JOIN tiny_dim d ON b1.grp = d.d_id \
             GROUP BY d.d_label",
            true,
            &[
                "HashAggExec (Partial)",
                "MorselScanExec: zipf_build2",
                "ShuffleExchangeExec: Broadcast",
            ],
        ),
        (
            "outer_bcast_partial_window_prefix",
            "SELECT grp, pid, btag, d_label FROM (\
                SELECT b.grp, p.pid, b.btag, d.d_label, \
                       ROW_NUMBER() OVER (PARTITION BY b.grp ORDER BY p.pid DESC) AS rn \
                FROM zipf_probe p \
                LEFT JOIN zipf_build1 b ON p.k = b.k \
                LEFT JOIN tiny_dim d ON b.grp = d.d_id \
                WHERE p.p_val >= 0\
             ) t WHERE rn <= 5",
            true,
            &["WindowExec (Partial)", "ShuffleExchangeExec: Broadcast"],
        ),
        (
            "single_agg_barrier_blocks_skew_split",
            "SELECT p.k, COUNT(*) AS cnt, SUM(p.p_val + COALESCE(b.bid, 0)) AS total, \
                    MAX(b.bpad) AS max_bpad, MAX(d.d_label) AS max_dim \
             FROM zipf_probe p \
             LEFT JOIN zipf_build1 b ON p.k = b.k \
             LEFT JOIN tiny_dim d ON b.grp = d.d_id \
             GROUP BY p.k",
            false,
            &[
                "HashAggExec (Single)",
                "ShuffleExchangeExec: Hash([k], 4)",
                "ShuffleExchangeExec: Broadcast",
            ],
        ),
        (
            "nested_right_join_blocks_skew_split",
            "SELECT p.pid, b.bid, d.d_label \
             FROM zipf_probe p \
             RIGHT JOIN zipf_build1 b ON p.k = b.k \
             LEFT JOIN tiny_dim d ON b.grp = d.d_id",
            false,
            &[
                "HashJoinExec (Right)",
                "ShuffleExchangeExec: Hash([k], 4)",
                "ShuffleExchangeExec: Broadcast",
            ],
        ),
    ];

    for (label, sql, expect_skew_split, required_plan_markers) in cases {
        let oracle = run_oracle(&tables, sql);
        assert!(!oracle.is_empty(), "{label}: expected non-empty oracle");
        {
            let plan_cfg = ExecutionConfig {
                execution_mode: ExecutionMode::DistributedTcp {
                    worker_addrs: addrs.clone(),
                },
                broadcast_threshold_bytes: 8 * 1024,
                ..worker_cfg.clone()
            };
            let mut plan_ctx = SessionContext::with_config(plan_cfg.clone());
            register_tables(&mut plan_ctx, &tables);
            let SqlStatement::Query(logical) = sql_to_plan(sql, &plan_ctx).unwrap() else {
                panic!("expected query");
            };
            let opt = plan_ctx
                .optimizer()
                .optimize_with_stats(logical, Some(&plan_ctx))
                .unwrap();
            let cat = plan_ctx.effective_catalog();
            let phys = PhysicalPlanner::new(&plan_cfg, &cat).plan(&opt).unwrap();
            let tree = phys.display_tree();
            for marker in required_plan_markers {
                assert!(
                    tree.contains(marker),
                    "{label}: expected `{marker}` in physical plan:\n{tree}"
                );
            }
        }
        for mode in [ShuffleMode::DirectTcp, ShuffleMode::ObjectStore] {
            let cfg = ExecutionConfig {
                execution_mode: ExecutionMode::DistributedTcp {
                    worker_addrs: addrs.clone(),
                },
                stage_execution_mode: StageExecutionMode::Batch,
                shuffle_mode: mode,
                shuffle_uri: (mode == ShuffleMode::ObjectStore)
                    .then(|| shuffle_dir.to_string_lossy().into_owned()),
                // Statically broadcast `tiny_dim` (< 8 KiB) while keeping
                // `zipf_build1`/`zipf_build2` (~28 KiB) on co-partitioned hash
                // exchanges.
                broadcast_threshold_bytes: 8 * 1024,
                aqe_enabled: true,
                aqe_broadcast_join_threshold_bytes: 0,
                aqe_skew_bucket_min_bytes: 32 * 1024,
                aqe_skew_factor: 2,
                aqe_target_stage_bytes_per_worker: 128 * 1024,
                pipeline_overlap_enabled: false,
                ..worker_cfg.clone()
            };
            let tag = format!("nested_skew_{label}_{mode:?}");
            let (rows, prof, trace) = run_observed(cfg, &tables, sql, &tag);
            trace.assert_healthy(&tag);
            assert_eq!(sorted_canonical_rows(&rows), oracle, "{tag}");
            if expect_skew_split {
                assert!(
                    prof.aqe.skew_splits >= 1 && prof.aqe.skew_hot_buckets >= 1,
                    "{tag}: expected skew split in nested stage, got {:?}",
                    prof.aqe
                );
            } else {
                assert_eq!(
                    prof.aqe.skew_splits, 0,
                    "{tag}: barrier/unsafe join must not skew split, got {:?}",
                    prof.aqe
                );
            }
        }
    }

    stop_cluster(workers);
}
