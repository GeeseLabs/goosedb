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
use std::path::PathBuf;
use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_exec::engine::ExecutionContext;
use goose_exec::engine::execute_physical_plan;
use goose_exec::engine::execute_physical_plan_stream;
use goose_exec::planner::PhysicalPlan;
use goose_exec::planner::PhysicalPlanner;
use goose_exec::test_utils::flow::*;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::lit;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::WorkerScanSnapshot;
use parking_lot::Mutex;

static SAMPLER_TEST_LOCK: Mutex<()> = Mutex::new(());

fn with_flow_sink(host: Arc<GlobalContext>) -> Arc<GlobalContext> {
    host.set_extension(Arc::new(FlowSink {
        open: |path| Ok(Box::new(std::fs::File::create_new(path)?)),
    }));
    host
}

fn ctx_with_env(vars: &[(&str, &str)]) -> Arc<GlobalContext> {
    let mut builder = GlobalContext::isolated();
    for (k, v) in vars {
        builder = builder.env(*k, *v);
    }
    with_flow_sink(builder.build())
}

#[cfg(unix)]
fn host_ctx_with_env(vars: &[(&str, &str)]) -> Arc<GlobalContext> {
    let mut builder = GlobalContext::builder_from_host();
    for (k, v) in vars {
        builder = builder.env(*k, *v);
    }
    with_flow_sink(builder.build())
}

fn make_table(rows: usize) -> Arc<dyn TableSource> {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ])
        .with_global_ids(),
    );
    let ks: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Int64((i % 4) as i64))
        .collect();
    let vs: Vec<ScalarValue> = (0..rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
        ],
    )
    .unwrap();
    Arc::new(MemoryTableSource::new("t", (*schema).clone(), vec![batch]))
}

fn extract_u64(line: &str, key: &str) -> u64 {
    let pat = format!("\"{key}\":");
    let start = line
        .find(&pat)
        .unwrap_or_else(|| panic!("missing {key} in {line}"))
        + pat.len();
    let tail = &line[start..];
    let end = tail
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(tail.len());
    tail[..end].parse::<u64>().unwrap()
}

fn enter_host(
    host: &Arc<GlobalContext>,
) -> (
    goose_ir::GlobalContextGuard,
    goose_exec::pool::DriverHostScope,
) {
    (
        host.enter(),
        goose_exec::pool::enter_driver_host(Arc::clone(host)),
    )
}

#[test]
fn env_gating_requires_sink_interval_and_output_path() {
    {
        let host = GlobalContext::isolated()
            .env(FLOW_SAMPLE_MS_ENV, "50")
            .env(FLOW_SAMPLE_OUT_ENV, "/tmp/flow_test.jsonl")
            .build();
        let _guard = enter_host(&host);
        assert_eq!(resolve_config(), None);
    }
    {
        let host = ctx_with_env(&[]);
        let _g = enter_host(&host);
        assert_eq!(resolve_config(), None);
    }
    {
        let host = ctx_with_env(&[(FLOW_SAMPLE_MS_ENV, "0"), (FLOW_SAMPLE_OUT_ENV, "/tmp/x")]);
        let _g = enter_host(&host);
        assert_eq!(resolve_config(), None);
    }
    {
        let host = ctx_with_env(&[(FLOW_SAMPLE_MS_ENV, "100")]);
        let _g = enter_host(&host);
        assert_eq!(resolve_config(), None);
        assert!(matches!(
            resolve_config_checked(),
            FlowSampleConfigResolution::Invalid(_)
        ));
    }
    {
        let host = ctx_with_env(&[(FLOW_SAMPLE_MS_ENV, "100"), (FLOW_SAMPLE_OUT_ENV, "   ")]);
        let _g = enter_host(&host);
        assert_eq!(resolve_config(), None);
    }
    {
        let host = ctx_with_env(&[
            (FLOW_SAMPLE_MS_ENV, "50"),
            (FLOW_SAMPLE_OUT_ENV, "/tmp/flow_test.jsonl"),
        ]);
        let _g = enter_host(&host);
        assert_eq!(
            resolve_config(),
            Some(FlowSampleConfig {
                sample_ms: 50,
                output_path: PathBuf::from("/tmp/flow_test.jsonl"),
            })
        );
    }
}

#[test]
fn always_on_pipeline_and_driver_ids_work_without_timeline_observer() {
    assert!(!goose_ir::timeline::is_active());
    let p1 = goose_ir::timeline::pipeline_id();
    let p2 = goose_ir::timeline::pipeline_id();
    assert_ne!(p1, 0);
    assert_ne!(p2, 0);
    assert_ne!(p1, p2);

    let host = goose_ir::GlobalContext::builder_from_host().build();
    let seen = parking_lot::Mutex::new(Vec::new());
    goose_exec::pool::MorselThreadPool::for_host(&host).scope(2, &|driver| {
        let current = goose_exec::test_utils::pool::current_pipeline_driver();
        seen.lock().push((driver, current));
    });
    let seen = seen.into_inner();
    assert_eq!(seen.len(), 2);
    for (driver, current) in &seen {
        let (pipe, drv) = current.expect("pipeline/driver id should be set");
        assert_ne!(pipe, 0);
        assert_eq!(drv, *driver);
    }
    assert_eq!(seen[0].1.unwrap().0, seen[1].1.unwrap().0);
}

#[test]
fn local_execution_emits_valid_jsonl_matching_profile_counts() {
    let _lock = SAMPLER_TEST_LOCK.lock();
    let out_path = std::env::temp_dir().join(format!(
        "goose_flow_local_{}.jsonl",
        goose_ir::timeline::pipeline_id()
    ));
    let _ = std::fs::remove_file(&out_path);

    let host = ctx_with_env(&[
        (FLOW_SAMPLE_MS_ENV, "20"),
        (FLOW_SAMPLE_OUT_ENV, out_path.to_str().unwrap()),
    ]);
    let _host_guard = enter_host(&host);

    let table = make_table(2048);
    let schema = table.schema().clone();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("t".to_string(), table)]);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: Expr::BinaryExpr {
            left: Box::new(col_ref(schema.field(1))),
            op: BinaryOp::Lt,
            right: Box::new(lit(ScalarValue::Int64(1000))),
            data_type: DataType::Boolean,
        },
    };
    let agg = LogicalPlan::Aggregate {
        input: Box::new(filtered),
        group_exprs: vec![col_ref(schema.field(0))],
        aggr_exprs: vec![count_star()],
        grouping_sets: vec![],
        default_groups: Vec::new(),
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("count", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.query_hash = Some(hash_query_text(
        "SELECT k, count(*) FROM t WHERE v < 1000 GROUP BY k",
    ));
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&agg).unwrap();
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let (batches, profile) = execute_physical_plan(&plan, &ctx).unwrap();
    let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
    assert_eq!(total_rows, 4);
    assert!(
        !is_active(),
        "sampler must decrement ACTIVE_SAMPLERS on finish"
    );

    let content = std::fs::read_to_string(&out_path).unwrap();
    let lines: Vec<&str> = content.lines().collect();
    assert!(
        lines.len() >= 4,
        "expected header + samples, got:\n{content}"
    );

    // Header checks
    let header = lines[0];
    assert!(header.contains("\"format\":\"goose-flow-v0\""), "{header}");
    assert!(header.contains("\"synthetic\":false"), "{header}");
    assert!(header.contains("\"query_hash\":"), "{header}");
    assert!(header.contains("\"commit\":"), "{header}");
    assert!(header.contains("\"sample_ms\":20"), "{header}");
    assert!(header.contains("\"workers\":[\"w0\"]"), "{header}");
    assert!(header.contains("\"table\":\"t\""), "{header}");

    // Find last sample per operator and worker row
    let mut last_by_op: HashMap<String, &str> = HashMap::new();
    let mut last_worker: Option<&str> = None;
    for &line in &lines[1..] {
        if line.contains("\"op\":null") {
            assert!(line.contains("\"mem_bytes\":"), "{line}");
            assert!(line.contains("\"disk_bytes\":"), "{line}");
            assert!(line.contains("\"s3_bytes_read\":"), "{line}");
            assert!(line.contains("\"prefetch_bytes\":"), "{line}");
            assert!(line.contains("\"cpu_busy\":"), "{line}");
            last_worker = Some(line);
        } else {
            let op_start = line.find("\"op\":\"").unwrap() + 6;
            let op_end = op_start + line[op_start..].find('"').unwrap();
            last_by_op.insert(line[op_start..op_end].to_string(), line);
        }
    }
    assert!(last_worker.is_some());

    // Reconcile terminal sample counts against ExecutionProfile
    let root_prof = profile.root.as_ref().unwrap();
    let agg_line = last_by_op
        .values()
        .find(|l| l.contains("HashAggregate"))
        .unwrap();
    assert_eq!(extract_u64(agg_line, "rows_in"), root_prof.metrics.rows_in);
    assert_eq!(
        extract_u64(agg_line, "rows_out"),
        root_prof.metrics.rows_out
    );
    assert_eq!(extract_u64(agg_line, "rows_in"), 1000);
    assert_eq!(extract_u64(agg_line, "rows_out"), 4);
    assert!(extract_u64(agg_line, "bytes_in") > 0, "{agg_line}");
    assert!(extract_u64(agg_line, "bytes_out") > 0, "{agg_line}");

    let scan_line = last_by_op
        .values()
        .find(|l| l.contains("ParquetScan"))
        .unwrap();
    assert_eq!(extract_u64(scan_line, "rows_out"), 2048);
    assert!(extract_u64(scan_line, "bytes_out") > 0, "{scan_line}");

    let filter_line = last_by_op
        .values()
        .find(|l| l.contains("\"Filter\""))
        .unwrap();
    assert_eq!(extract_u64(filter_line, "rows_in"), 2048);
    assert_eq!(extract_u64(filter_line, "rows_out"), 1000);
    assert!(extract_u64(filter_line, "bytes_in") > 0, "{filter_line}");
    assert!(extract_u64(filter_line, "bytes_out") > 0, "{filter_line}");

    // Also verify streaming execution path (`execute_physical_plan_stream`).
    let stream_out = std::env::temp_dir().join(format!(
        "goose_flow_stream_{}.jsonl",
        goose_ir::timeline::pipeline_id()
    ));
    let _ = std::fs::remove_file(&stream_out);
    let stream_host = ctx_with_env(&[
        (FLOW_SAMPLE_MS_ENV, "20"),
        (FLOW_SAMPLE_OUT_ENV, stream_out.to_str().unwrap()),
    ]);
    let _stream_guard = enter_host(&stream_host);
    let stream_cfg = ExecutionConfig {
        host: Some(Arc::clone(&stream_host)),
        ..cfg.clone()
    };
    let stream_ctx = ExecutionContext::local(&stream_cfg, &catalog);
    let stream = execute_physical_plan_stream(&plan, &stream_ctx).unwrap();
    for batch in stream {
        let _ = batch.unwrap();
    }
    let stream_content = std::fs::read_to_string(&stream_out).unwrap();
    assert!(stream_content.contains("\"format\":\"goose-flow-v0\""));
    assert!(stream_content.contains("\"rows_out\":4"));
    assert!(!is_active());

    let _ = std::fs::remove_file(&out_path);
    let _ = std::fs::remove_file(&stream_out);
}

#[test]
fn distributed_flow_workers_emit_multi_worker_rows() {
    let _lock = SAMPLER_TEST_LOCK.lock();
    let out_path = std::env::temp_dir().join(format!(
        "goose_flow_dist_{}.jsonl",
        goose_ir::timeline::pipeline_id()
    ));
    let _ = std::fs::remove_file(&out_path);
    let host = ctx_with_env(&[
        (FLOW_SAMPLE_MS_ENV, "20"),
        (FLOW_SAMPLE_OUT_ENV, out_path.to_str().unwrap()),
    ]);
    let _guard = enter_host(&host);

    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema),
    };
    let workers = DistributedFlowWorkers::new(&["127.0.0.1:5001".into(), "127.0.0.1:5002".into()]);
    workers.update(
        "127.0.0.1:5001",
        WorkerScanSnapshot {
            cpu: Some((50_000_000, 4)),
            mem_bytes: 1024,
            live_disk_bytes: 2048,
            s3_bytes_read: 4096,
            prefetch_bytes: 512,
            ..Default::default()
        },
    );
    workers.update(
        "127.0.0.1:5002",
        WorkerScanSnapshot {
            cpu: Some((25_000_000, 4)),
            mem_bytes: 3072,
            live_disk_bytes: 0,
            s3_bytes_read: 8192,
            prefetch_bytes: 256,
            ..Default::default()
        },
    );
    let mut sampler = FlowSampler::start_distributed_for_host(
        Arc::clone(&host),
        &plan,
        workers,
        Some("deadbeef"),
        Some("1234abcd"),
    )
    .unwrap();
    sampler.finish();

    let content = std::fs::read_to_string(&out_path).unwrap();
    let lines: Vec<&str> = content.lines().collect();
    assert!(
        lines[0].contains("\"workers\":[\"w0\",\"w1\"]"),
        "{}",
        lines[0]
    );
    assert!(lines[0].contains("\"query_hash\":\"deadbeef\""));
    assert!(lines[0].contains("\"commit\":\"1234abcd\""));
    assert!(content.contains("\"worker\":\"w0\",\"op\":null,\"mem_bytes\":1024,\"disk_bytes\":2048,\"s3_bytes_read\":4096,\"prefetch_bytes\":512"));
    assert!(content.contains("\"worker\":\"w1\",\"op\":null,\"mem_bytes\":3072,\"disk_bytes\":0,\"s3_bytes_read\":8192,\"prefetch_bytes\":256"));
    let _ = std::fs::remove_file(&out_path);
}

#[test]
fn thread_heat_tracker_sorts_naturally_and_clears_idle_ops() {
    let nodes = vec![
        FlowPlanNode {
            id: "n0".into(),
            kind: "ParquetScan".into(),
            table: Some("t".into()),
            pipeline: 0,
            children: vec![],
            is_scan: true,
        },
        FlowPlanNode {
            id: "n12".into(),
            kind: "HashAggregate".into(),
            table: None,
            pipeline: 1,
            children: vec!["n0".into()],
            is_scan: false,
        },
    ];
    let mut tracker = ThreadCpuTracker::new();
    // Tick 0: baseline (dt=0 -> cpu_busy=0.0).
    let t0 = tracker.compute(
        0,
        Some(vec![
            goose_vector::ThreadCpuSnapshot {
                id: "goose-worker-10".into(),
                cpu_ns: 0,
                active: false,
                active_op: None,
                last_op: None,
            },
            goose_vector::ThreadCpuSnapshot {
                id: "goose-worker-2".into(),
                cpu_ns: 0,
                active: false,
                active_op: None,
                last_op: None,
            },
            goose_vector::ThreadCpuSnapshot {
                id: "main".into(),
                cpu_ns: 0,
                active: true,
                active_op: Some(1),
                last_op: Some(1),
            },
        ]),
        &nodes,
    );
    let ids: Vec<&str> = t0.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids, vec!["main", "goose-worker-2", "goose-worker-10"]);
    assert_eq!(t0[0].op, Some("n12"));
    assert_eq!(t0[1].op, None);

    // Tick 1 (100 ms later): main burned 98 ms on n12, worker-2 burned 80 ms on n0 and just
    // parked right before the tick, worker-10 stayed idle with stale last_op=0.
    let t1 = tracker.compute(
        100_000_000,
        Some(vec![
            goose_vector::ThreadCpuSnapshot {
                id: "goose-worker-10".into(),
                cpu_ns: 0,
                active: false,
                active_op: None,
                last_op: Some(0),
            },
            goose_vector::ThreadCpuSnapshot {
                id: "goose-worker-2".into(),
                cpu_ns: 80_000_000,
                active: false,
                active_op: None,
                last_op: Some(0),
            },
            goose_vector::ThreadCpuSnapshot {
                id: "main".into(),
                cpu_ns: 98_000_000,
                active: true,
                active_op: Some(1),
                last_op: Some(1),
            },
        ]),
        &nodes,
    );
    assert_eq!(t1[0].cpu_busy, 0.98);
    assert_eq!(t1[0].op, Some("n12"));
    assert_eq!(t1[1].cpu_busy, 0.80);
    assert_eq!(t1[1].op, Some("n0"));
    assert_eq!(t1[2].cpu_busy, 0.0);
    assert_eq!(t1[2].op, None);
}

#[cfg(any(
    target_os = "macos",
    all(target_os = "linux", target_pointer_width = "64")
))]
#[test]
fn local_flow_sampler_emits_per_thread_heat_with_active_ops_and_pool_propagation() {
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::metrics::OperatorMetrics;
    use goose_vector::ScanByteBudget;

    let _lock = SAMPLER_TEST_LOCK.lock();
    let out_path = std::env::temp_dir().join(format!(
        "goose_flow_threads_{}.jsonl",
        goose_ir::timeline::pipeline_id()
    ));
    let _ = std::fs::remove_file(&out_path);
    let host = host_ctx_with_env(&[
        (FLOW_SAMPLE_MS_ENV, "15"),
        (FLOW_SAMPLE_OUT_ENV, out_path.to_str().unwrap()),
    ]);
    let _guard = enter_host(&host);

    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema),
    };
    let host = goose_ir::GlobalContext::current();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
    let pool = MemoryPool::unbounded();
    let budget = ScanByteBudget::tracked_for_host(Arc::clone(&host), None);
    budget.set_cpu_capacity(4);
    let _scan = budget.enter();
    let _cpu = budget.enter_query_cpu();
    let mut sampler = FlowSampler::start_local(
        &plan,
        pool,
        None,
        budget.clone(),
        Some("cafebabe"),
        Some("296189bf"),
    )
    .unwrap();
    let reg = sampler.registry();
    let metrics = OperatorMetrics::new_arc();
    reg.register_plan(goose_ir::PlanId::new(0), &metrics);
    {
        let _op = enter_op(&metrics);
        // Fan out across the host MorselThreadPool so worker threads inherit flow_op="n0".
        goose_exec::pool::MorselThreadPool::for_host(&host).map(4, 4, |_| {
            let ctx = goose_ir::GlobalContext::current();
            let start = ctx.thread_cpu_time_ns().unwrap();
            while ctx.thread_cpu_time_ns().unwrap() - start < 25_000_000 {
                std::hint::spin_loop();
            }
        });
    }
    sampler.finish();

    let content = std::fs::read_to_string(&out_path).unwrap();
    let worker_rows: Vec<&str> = content
        .lines()
        .skip(1)
        .filter(|l| l.contains("\"op\":null"))
        .collect();
    assert!(
        worker_rows.iter().any(|l| l.contains("\"threads\":[")),
        "expected per-thread breakdown on local worker rows:\n{content}"
    );
    assert!(
        worker_rows
            .iter()
            .any(|l| l.contains("\"op\":\"n0\"") && l.contains("goose-worker-")),
        "expected goose-worker-* threads to inherit active op n0:\n{content}"
    );
    let _ = std::fs::remove_file(&out_path);
}
