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

mod dataset;
mod queries;
mod shard;

use std::path::PathBuf;
use std::sync::Arc;

use dataset::SsbPaths;
use dataset::ensure_ssb_dataset;
use fastant::Instant;
use goose_bench::BenchError;
use goose_bench::next_arg;
use goose_bench::parse_next_arg;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::metrics::ExecutionProfile;
use goose_exec::metrics::ExecutionProfileNode;
use goose_io::CoalesceOptions;
use goose_io::ObjectStore;
use goose_io::ObjectStoreMetricsSnapshot;
use goose_io::ObjectStoreScanMode;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use goose_ir::ScalarValue;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_vector::RowVector;
use queries::SSB_QUERIES;
use serde::Serialize;

#[derive(Serialize)]
struct JsonProfileNode {
    operator: String,
    wall_time_ms: f64,
    rows_in: u64,
    rows_out: u64,
    batches_in: u64,
    batches_out: u64,
    morsels_processed: u64,
    bytes_scanned: u64,
    pruned_row_groups: u64,
    pruned_files: u64,
    children: Vec<JsonProfileNode>,
}

impl JsonProfileNode {
    fn from_exec(node: &ExecutionProfileNode) -> Self {
        Self {
            operator: node.operator.clone(),
            wall_time_ms: node.metrics.wall_time_ns as f64 / 1_000_000.0,
            rows_in: node.metrics.rows_in,
            rows_out: node.metrics.rows_out,
            batches_in: node.metrics.batches_in,
            batches_out: node.metrics.batches_out,
            morsels_processed: node.metrics.morsels_processed,
            bytes_scanned: node.metrics.bytes_scanned,
            pruned_row_groups: node.metrics.pruned_row_groups,
            pruned_files: node.metrics.pruned_files,
            children: node.children.iter().map(Self::from_exec).collect(),
        }
    }
}

#[derive(Serialize)]
struct JsonProfile {
    total_wall_ms: f64,
    root: Option<JsonProfileNode>,
    formatted_tree: String,
}

impl JsonProfile {
    fn from_exec(profile: &ExecutionProfile) -> Self {
        Self {
            total_wall_ms: profile.total_wall_ns as f64 / 1_000_000.0,
            root: profile.root.as_ref().map(JsonProfileNode::from_exec),
            formatted_tree: profile.format_tree(),
        }
    }
}

#[derive(Serialize)]
struct QueryReport {
    id: String,
    sql: String,
    warmup_ms: f64,
    runs_ms: Vec<f64>,
    median_ms: f64,
    mean_ms: f64,
    num_rows: usize,
    columns: Vec<String>,
    rows: Vec<Vec<serde_json::Value>>,
    truncated_rows: bool,
    optimized_logical_plan: String,
    physical_plan: String,
    profile: JsonProfile,
}

#[derive(Serialize)]
struct SsbReport {
    engine: String,
    sf: usize,
    threads: usize,
    morsel_size: usize,
    batch_size: usize,
    row_group_size: usize,
    data_dir: String,
    queries: Vec<QueryReport>,
}

fn scalar_to_json(v: &ScalarValue) -> serde_json::Value {
    match v {
        ScalarValue::Boolean(b) => serde_json::Value::Bool(*b),
        ScalarValue::Int32(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::Int8(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::Int16(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::UInt8(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::UInt16(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::UInt32(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::UInt64(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::Binary(_) => serde_json::Value::String(v.to_string()),
        ScalarValue::Int64(i) => serde_json::Value::Number((*i).into()),
        ScalarValue::Float32(f) => serde_json::Number::from_f64(*f as f64)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        ScalarValue::Float64(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        ScalarValue::Utf8(s) => serde_json::Value::String(s.clone()),
        ScalarValue::Variant(v) => {
            let s = v.to_json_string();
            serde_json::from_str(&s).unwrap_or(serde_json::Value::String(s))
        }
        ScalarValue::Decimal128(..) | ScalarValue::Date32(_) => {
            serde_json::Value::String(v.to_string())
        }
        ScalarValue::TimestampMicros(u) => serde_json::Value::Number((*u).into()),
        ScalarValue::Null(_) => serde_json::Value::Null,
        _ => serde_json::Value::String(v.to_string()),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IoBenchMode {
    Naive,
    Optimized,
    Both,
}

struct Args {
    sf: usize,
    threads: usize,
    data_dir: PathBuf,
    row_group_size: usize,
    morsel_size: usize,
    shards: usize,
    gen_only: bool,
    regen: bool,
    json_out: Option<PathBuf>,
    warmup: usize,
    runs: usize,
    query_filter: Option<Vec<String>>,
    object_store_sim: bool,
    ttfb_ms: f64,
    ttfb_jitter_ms: f64,
    stream_mbps: f64,
    nic_mbps: f64,
    io_concurrency: usize,
    prefetch_morsels: usize,
    coalesce_gap_kb: usize,
    stripe_mb: usize,
    io_mode: IoBenchMode,
}

fn parse_args() -> exn::Result<Args, BenchError> {
    let mut sf = 1usize;
    let mut threads = goose_ir::GlobalContext::current().available_parallelism();
    let mut data_dir: Option<PathBuf> = None;
    let mut row_group_size = 65_536usize;
    let mut morsel_size = 65_536usize;
    let mut shards: Option<usize> = None;
    let mut gen_only = false;
    let mut regen = false;
    let mut json_out: Option<PathBuf> = None;
    let mut warmup = 1usize;
    let mut runs = 3usize;
    let mut query_filter: Option<Vec<String>> = None;
    let mut object_store_sim = false;
    let mut ttfb_ms = 30.0f64;
    let mut ttfb_jitter_ms = 10.0f64;
    let mut stream_mbps = 80.0f64;
    let mut nic_mbps = 1250.0f64;
    let mut io_concurrency = 128usize;
    let mut prefetch_morsels = 128usize;
    let mut coalesce_gap_kb = 128usize;
    let mut stripe_mb = 4usize;
    let mut io_mode = IoBenchMode::Both;

    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--sf" => sf = parse_next_arg(&args, &mut i, "--sf")?,
            "--threads" => threads = parse_next_arg(&args, &mut i, "--threads")?,
            "--data-dir" => data_dir = Some(PathBuf::from(next_arg(&args, &mut i, "--data-dir")?)),
            "--row-group-size" => {
                row_group_size = parse_next_arg(&args, &mut i, "--row-group-size")?;
            }
            "--morsel-size" => morsel_size = parse_next_arg(&args, &mut i, "--morsel-size")?,
            "--shards" => shards = Some(parse_next_arg(&args, &mut i, "--shards")?),
            "--gen-only" => gen_only = true,
            "--regen" => regen = true,
            "--json-out" => json_out = Some(PathBuf::from(next_arg(&args, &mut i, "--json-out")?)),
            "--warmup" => warmup = parse_next_arg(&args, &mut i, "--warmup")?,
            "--runs" => runs = parse_next_arg(&args, &mut i, "--runs")?,
            "--query" => {
                let v = next_arg(&args, &mut i, "--query")?;
                query_filter = Some(v.split(',').map(|s| s.trim().to_string()).collect());
            }
            "--object-store-sim" => object_store_sim = true,
            "--ttfb-ms" => ttfb_ms = parse_next_arg(&args, &mut i, "--ttfb-ms")?,
            "--ttfb-jitter-ms" => {
                ttfb_jitter_ms = parse_next_arg(&args, &mut i, "--ttfb-jitter-ms")?;
            }
            "--stream-mbps" => stream_mbps = parse_next_arg(&args, &mut i, "--stream-mbps")?,
            "--nic-mbps" => nic_mbps = parse_next_arg(&args, &mut i, "--nic-mbps")?,
            "--io-concurrency" => {
                io_concurrency = parse_next_arg(&args, &mut i, "--io-concurrency")?;
            }
            "--prefetch-morsels" => {
                prefetch_morsels = parse_next_arg(&args, &mut i, "--prefetch-morsels")?;
            }
            "--coalesce-gap-kb" => {
                coalesce_gap_kb = parse_next_arg(&args, &mut i, "--coalesce-gap-kb")?;
            }
            "--stripe-mb" => stripe_mb = parse_next_arg(&args, &mut i, "--stripe-mb")?,
            "--io-mode" => {
                let v = next_arg(&args, &mut i, "--io-mode")?;
                io_mode = match v.to_ascii_lowercase().as_str() {
                    "naive" => IoBenchMode::Naive,
                    "optimized" => IoBenchMode::Optimized,
                    "both" => IoBenchMode::Both,
                    other => {
                        return Err(BenchError::internal(format!(
                            "Invalid --io-mode '{other}' (expected naive|optimized|both)"
                        ))
                        .into());
                    }
                };
            }
            other => return Err(BenchError::internal(format!("Unknown argument: {other}")).into()),
        }
        i += 1;
    }

    let resolved_dir = data_dir.unwrap_or_else(|| PathBuf::from(format!(".bench_data/ssb_sf{sf}")));
    let resolved_shards = shards.unwrap_or(if sf >= 50 { 16 } else { 1 }).max(1);
    Ok(Args {
        sf,
        threads,
        data_dir: resolved_dir,
        row_group_size,
        morsel_size,
        shards: resolved_shards,
        gen_only,
        regen,
        json_out,
        warmup,
        runs: runs.max(1),
        query_filter,
        object_store_sim,
        ttfb_ms,
        ttfb_jitter_ms,
        stream_mbps,
        nic_mbps,
        io_concurrency,
        prefetch_morsels,
        coalesce_gap_kb,
        stripe_mb,
        io_mode,
    })
}

#[derive(Serialize)]
struct ObjectStoreModeStats {
    median_ms: f64,
    runs_ms: Vec<f64>,
    get_requests: u64,
    bytes_requested: u64,
    bytes_transferred: u64,
    transferred_mb: f64,
    effective_mb_s: f64,
    coalesced_ranges: u64,
    striped_subrequests: u64,
    max_inflight: u64,
}

#[derive(Serialize)]
struct ObjectStoreQueryReport {
    id: String,
    rows: usize,
    exact_match: bool,
    naive: Option<ObjectStoreModeStats>,
    optimized: Option<ObjectStoreModeStats>,
    speedup: Option<f64>,
}

#[derive(Serialize)]
struct ObjectStoreSimReport {
    engine: String,
    sf: usize,
    threads: usize,
    morsel_size: usize,
    ttfb_ms: f64,
    ttfb_jitter_ms: f64,
    stream_mbps: f64,
    nic_mbps: f64,
    io_concurrency: usize,
    prefetch_morsels: usize,
    coalesce_gap_kb: usize,
    stripe_mb: usize,
    queries: Vec<ObjectStoreQueryReport>,
}

fn benchmark_session(ctx: &SessionContext) -> exn::Result<goose_dataframe::Session, BenchError> {
    goose_dataframe::Database::from_context(ctx.fork())
        .session(Default::default())
        .map_err(BenchError::from_dataframe)
}

fn collect_rows(
    session: &goose_dataframe::Session,
    sql: &str,
) -> exn::Result<Vec<Vec<ScalarValue>>, BenchError> {
    let stream = session
        .query(sql, &[])
        .map_err(BenchError::from_dataframe)?;
    let out_schema = Arc::new(stream.schema().clone());
    let (batches, _) = stream
        .collect_with_profile()
        .map_err(BenchError::from_dataframe)?;
    concat_batches_to_rows(out_schema, &batches).map_err(BenchError::from_vector)
}

fn run_single_mode(
    ctx: &SessionContext,
    store: &Arc<dyn ObjectStore>,
    sql: &str,
    warmup: usize,
    runs: usize,
) -> exn::Result<(ObjectStoreModeStats, Vec<Vec<ScalarValue>>), BenchError> {
    let session = benchmark_session(ctx)?;
    for _ in 0..warmup {
        let _ = collect_rows(&session, sql)?;
    }

    let mut samples: Vec<(f64, ObjectStoreMetricsSnapshot)> = Vec::with_capacity(runs);
    let mut last_rows = Vec::new();
    for r in 0..runs {
        if let Some(m) = store.metrics() {
            m.reset();
        }
        let t0 = Instant::now();
        let rows = collect_rows(&session, sql)?;
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let snap = store.metrics().map(|m| m.snapshot()).unwrap_or_default();
        samples.push((elapsed_ms, snap));
        if r == runs - 1 {
            last_rows = rows;
        }
    }

    let runs_ms: Vec<f64> = samples.iter().map(|(ms, _)| *ms).collect();
    samples.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    let (median_ms, snap) = samples[samples.len() / 2];
    let transferred_mb = snap.bytes_transferred as f64 / 1_000_000.0;
    let effective_mb_s = if median_ms > 0.0 {
        transferred_mb / (median_ms / 1000.0)
    } else {
        0.0
    };

    Ok((
        ObjectStoreModeStats {
            median_ms,
            runs_ms,
            get_requests: snap.get_requests,
            bytes_requested: snap.bytes_requested,
            bytes_transferred: snap.bytes_transferred,
            transferred_mb,
            effective_mb_s,
            coalesced_ranges: snap.coalesced_ranges,
            striped_subrequests: snap.striped_subrequests,
            max_inflight: snap.max_inflight,
        },
        last_rows,
    ))
}

fn run_object_store_sim_benchmark(
    args: &Args,
    paths: &SsbPaths,
    cfg: &ExecutionConfig,
) -> exn::Result<(), BenchError> {
    let sim_cfg = SimulatedObjectStoreConfig {
        ttfb_ms: args.ttfb_ms,
        ttfb_jitter_ms: args.ttfb_jitter_ms,
        p99_tail_ms: 0.0,
        p99_prob: 0.0,
        per_stream_mb_s: args.stream_mbps,
        total_bandwidth_mb_s: args.nic_mbps,
        max_concurrency: args.io_concurrency.max(1),
        enable_cache: false,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(SimulatedObjectStore::new(sim_cfg));

    let stripe_bytes = args.stripe_mb * 1024 * 1024;
    let coalesce = CoalesceOptions {
        max_gap_bytes: args.coalesce_gap_kb * 1024,
        max_coalesced_bytes: (8 * 1024 * 1024).max(stripe_bytes.saturating_mul(2)),
        stripe_size_bytes: stripe_bytes,
    };
    let naive_opts = ObjectStoreScanOptions {
        io_concurrency: args.io_concurrency,
        prefetch_morsels: args.prefetch_morsels,
        coalesce,
        mode: ObjectStoreScanMode::NaiveSerial,
        ..Default::default()
    };
    let opt_opts = ObjectStoreScanOptions {
        io_concurrency: args.io_concurrency,
        prefetch_morsels: args.prefetch_morsels,
        coalesce,
        mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        ..Default::default()
    };

    // Open local reference context for exact result verification
    let mut ctx_local = SessionContext::with_config(cfg.clone());
    ctx_local
        .register_parquet("ddate", paths.ddate.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx_local
        .register_parquet("customer", paths.customer.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx_local
        .register_parquet("supplier", paths.supplier.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx_local
        .register_parquet("part", paths.part.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx_local
        .register_parquet("lineorder", paths.lineorder.clone())
        .map_err(BenchError::from_dataframe)?;

    // Open all 5 object-store tables once (footer metadata cached across modes)
    let tables: [(&str, Vec<PathBuf>); 5] = [
        ("ddate", paths.ddate.clone()),
        ("customer", paths.customer.clone()),
        ("supplier", paths.supplier.clone()),
        ("part", paths.part.clone()),
        ("lineorder", paths.lineorder.clone()),
    ];
    let mut ctx_naive = SessionContext::with_config(cfg.clone());
    let mut ctx_opt = SessionContext::with_config(cfg.clone());
    for (name, p) in &tables {
        let base_src = ParquetTableSource::open_with_object_store(
            *name,
            p.clone(),
            Arc::clone(&store),
            opt_opts.clone(),
        )
        .map_err(BenchError::from_io)?;
        ctx_naive.register_table(
            *name,
            Arc::new(base_src.with_object_store_options(naive_opts.clone())),
        );
        ctx_opt.register_table(*name, Arc::new(base_src));
    }

    println!(
        "\n=== SSB SF={} Object-Storage Simulation (ttfb={:.1}±{:.1}ms, stream={:.0}MB/s, nic={:.0}MB/s, io_conc={}, prefetch={}, gap={}KB, stripe={}MB, threads={}) ===",
        args.sf,
        args.ttfb_ms,
        args.ttfb_jitter_ms,
        args.stream_mbps,
        args.nic_mbps,
        args.io_concurrency,
        args.prefetch_morsels,
        args.coalesce_gap_kb,
        args.stripe_mb,
        args.threads
    );
    println!(
        "{:<5} | {:>9} | {:>9} | {:>7} | {:>6} | {:>6} | {:>7} | {:>7} | {:>8} | {:>8} | {:>5} | {:>4}",
        "Query",
        "Naive ms",
        "Opt ms",
        "Speedup",
        "N-GETs",
        "O-GETs",
        "N-MB",
        "O-MB",
        "N-MB/s",
        "O-MB/s",
        "MaxIF",
        "Chk"
    );
    println!("{}", "-".repeat(114));

    let mut total_naive_ms = 0.0f64;
    let mut total_opt_ms = 0.0f64;
    let mut total_naive_gets = 0u64;
    let mut total_opt_gets = 0u64;
    let mut total_naive_bytes = 0u64;
    let mut total_opt_bytes = 0u64;
    let mut peak_inflight = 0u64;
    let mut exact_matches = 0usize;
    let mut total_queries = 0usize;
    let mut reports = Vec::new();

    for q in SSB_QUERIES {
        if let Some(filter) = &args.query_filter
            && !filter.iter().any(|f| f.eq_ignore_ascii_case(q.id))
        {
            continue;
        }
        total_queries += 1;

        let local_rows = collect_rows(&benchmark_session(&ctx_local)?, q.sql)?;
        let mut exact_ok = true;

        let naive_res = if matches!(args.io_mode, IoBenchMode::Naive | IoBenchMode::Both) {
            let (st, rows) = run_single_mode(&ctx_naive, &store, q.sql, args.warmup, args.runs)?;
            if rows != local_rows {
                exact_ok = false;
                eprintln!(
                    "MISMATCH on {} (Naive vs Local): naive {} rows vs local {} rows",
                    q.id,
                    rows.len(),
                    local_rows.len()
                );
            }
            Some(st)
        } else {
            None
        };

        let opt_res = if matches!(args.io_mode, IoBenchMode::Optimized | IoBenchMode::Both) {
            let (st, rows) = run_single_mode(&ctx_opt, &store, q.sql, args.warmup, args.runs)?;
            if rows != local_rows {
                exact_ok = false;
                eprintln!(
                    "MISMATCH on {} (Optimized vs Local): opt {} rows vs local {} rows",
                    q.id,
                    rows.len(),
                    local_rows.len()
                );
            }
            Some(st)
        } else {
            None
        };

        if exact_ok {
            exact_matches += 1;
        }

        let speedup = match (&naive_res, &opt_res) {
            (Some(n), Some(o)) if o.median_ms > 0.0 => Some(n.median_ms / o.median_ms),
            _ => None,
        };

        if let Some(n) = &naive_res {
            total_naive_ms += n.median_ms;
            total_naive_gets += n.get_requests;
            total_naive_bytes += n.bytes_transferred;
        }
        if let Some(o) = &opt_res {
            total_opt_ms += o.median_ms;
            total_opt_gets += o.get_requests;
            total_opt_bytes += o.bytes_transferred;
            peak_inflight = peak_inflight.max(o.max_inflight);
        }

        let fmt_opt_f = |v: Option<f64>, w: usize, p: usize| match v {
            Some(x) => format!("{x:>w$.p$}"),
            None => format!("{:>w$}", "-"),
        };
        let fmt_opt_u = |v: Option<u64>, w: usize| match v {
            Some(x) => format!("{x:>w$}"),
            None => format!("{:>w$}", "-"),
        };

        println!(
            "{:<5} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {:>4}",
            q.id,
            fmt_opt_f(naive_res.as_ref().map(|x| x.median_ms), 9, 1),
            fmt_opt_f(opt_res.as_ref().map(|x| x.median_ms), 9, 1),
            match speedup {
                Some(s) => format!("{s:>6.2}x"),
                None => format!("{:>7}", "-"),
            },
            fmt_opt_u(naive_res.as_ref().map(|x| x.get_requests), 6),
            fmt_opt_u(opt_res.as_ref().map(|x| x.get_requests), 6),
            fmt_opt_f(naive_res.as_ref().map(|x| x.transferred_mb), 7, 1),
            fmt_opt_f(opt_res.as_ref().map(|x| x.transferred_mb), 7, 1),
            fmt_opt_f(naive_res.as_ref().map(|x| x.effective_mb_s), 8, 1),
            fmt_opt_f(opt_res.as_ref().map(|x| x.effective_mb_s), 8, 1),
            fmt_opt_u(
                opt_res
                    .as_ref()
                    .or(naive_res.as_ref())
                    .map(|x| x.max_inflight),
                5
            ),
            if exact_ok { "OK" } else { "FAIL" },
        );

        reports.push(ObjectStoreQueryReport {
            id: q.id.to_string(),
            rows: local_rows.len(),
            exact_match: exact_ok,
            naive: naive_res,
            optimized: opt_res,
            speedup,
        });
    }

    println!("{}", "-".repeat(114));
    let total_naive_mb = total_naive_bytes as f64 / 1_000_000.0;
    let total_opt_mb = total_opt_bytes as f64 / 1_000_000.0;
    let total_naive_mb_s = if total_naive_ms > 0.0 {
        total_naive_mb / (total_naive_ms / 1000.0)
    } else {
        0.0
    };
    let total_opt_mb_s = if total_opt_ms > 0.0 {
        total_opt_mb / (total_opt_ms / 1000.0)
    } else {
        0.0
    };
    let total_speedup = if total_naive_ms > 0.0 && total_opt_ms > 0.0 {
        format!("{:>6.2}x", total_naive_ms / total_opt_ms)
    } else {
        format!("{:>7}", "-")
    };
    println!(
        "{:<5} | {:>9.1} | {:>9.1} | {} | {:>6} | {:>6} | {:>7.1} | {:>7.1} | {:>8.1} | {:>8.1} | {:>5} | {}/{}",
        "TOTAL",
        total_naive_ms,
        total_opt_ms,
        total_speedup,
        total_naive_gets,
        total_opt_gets,
        total_naive_mb,
        total_opt_mb,
        total_naive_mb_s,
        total_opt_mb_s,
        peak_inflight,
        exact_matches,
        total_queries,
    );

    if let Some(json_path) = &args.json_out {
        if let Some(parent) = json_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                BenchError::internal(format!("Failed to create parent {}: {e}", parent.display()))
            })?;
        }
        let report = ObjectStoreSimReport {
            engine: "Goose".to_string(),
            sf: args.sf,
            threads: args.threads,
            morsel_size: args.morsel_size,
            ttfb_ms: args.ttfb_ms,
            ttfb_jitter_ms: args.ttfb_jitter_ms,
            stream_mbps: args.stream_mbps,
            nic_mbps: args.nic_mbps,
            io_concurrency: args.io_concurrency,
            prefetch_morsels: args.prefetch_morsels,
            coalesce_gap_kb: args.coalesce_gap_kb,
            stripe_mb: args.stripe_mb,
            queries: reports,
        };
        let payload = serde_json::to_string_pretty(&report)
            .map_err(|e| BenchError::internal(format!("Failed to serialize report: {e}")))?;
        std::fs::write(json_path, payload).map_err(|e| {
            BenchError::internal(format!("Failed to write {}: {e}", json_path.display()))
        })?;
        println!(
            "Wrote object-store simulation JSON report to {}",
            json_path.display()
        );
    }

    if exact_matches != total_queries {
        return Err(BenchError::internal(format!(
            "Object-store simulation correctness mismatch: {exact_matches}/{total_queries} matched"
        ))
        .into());
    }
    Ok(())
}

fn main() -> exn::Result<(), BenchError> {
    let args = parse_args()?;
    let paths = ensure_ssb_dataset(
        &args.data_dir,
        args.sf,
        args.row_group_size,
        args.shards,
        args.threads,
        args.regen,
    )?;
    if args.gen_only {
        return Ok(());
    }

    let cfg = ExecutionConfig::default()
        .with_num_drivers(args.threads)
        .with_morsel_size(args.morsel_size)
        .with_batch_size(4_096);

    if args.object_store_sim {
        return run_object_store_sim_benchmark(&args, &paths, &cfg);
    }

    let t_open = Instant::now();
    let mut ctx = SessionContext::with_config(cfg.clone());
    ctx.register_parquet("ddate", paths.ddate.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("customer", paths.customer.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("supplier", paths.supplier.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("part", paths.part.clone())
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("lineorder", paths.lineorder.clone())
        .map_err(BenchError::from_dataframe)?;
    println!(
        "Opened 5 Parquet tables in {:.2} ms",
        t_open.elapsed().as_secs_f64() * 1000.0
    );

    println!(
        "Running SSB SF={} benchmark (threads={}, morsel_size={}, batch_size={}, warmup={}, runs={})",
        args.sf, args.threads, args.morsel_size, cfg.batch_size, args.warmup, args.runs
    );

    let session = goose_dataframe::Database::from_context(ctx.fork())
        .session(Default::default())
        .map_err(BenchError::from_dataframe)?;
    let mut reports = Vec::new();
    for q in SSB_QUERIES {
        if let Some(filter) = &args.query_filter
            && !filter.iter().any(|f| f.eq_ignore_ascii_case(q.id))
        {
            continue;
        }

        let logical = ctx
            .query_logical_plan(q.sql)
            .map_err(BenchError::from_dataframe)?;
        let optimized = ctx
            .optimize_logical(&logical)
            .map_err(BenchError::from_dataframe)?;
        let opt_plan = optimized.display_tree();
        let phys_plan = ctx
            .physical_query_plan(&logical)
            .map_err(BenchError::from_dataframe)?
            .display_tree();
        let out_schema = Arc::new(optimized.schema());
        let columns: Vec<String> = out_schema.fields.iter().map(|f| f.name.clone()).collect();

        let mut warmup_ms = 0.0;
        for w in 0..args.warmup {
            let t0 = Instant::now();
            let _ = session
                .query(q.sql, &[])
                .map_err(BenchError::from_dataframe)?
                .collect_with_profile()
                .map_err(BenchError::from_dataframe)?;
            if w == 0 {
                warmup_ms = t0.elapsed().as_secs_f64() * 1000.0;
            }
        }

        let mut runs_ms = Vec::with_capacity(args.runs);
        let mut captured_batches = Vec::new();
        let mut captured_profile = None;
        for r in 0..args.runs {
            let t0 = Instant::now();
            let (batches, profile) = session
                .query(q.sql, &[])
                .map_err(BenchError::from_dataframe)?
                .collect_with_profile()
                .map_err(BenchError::from_dataframe)?;
            let elapsed = t0.elapsed().as_secs_f64() * 1000.0;
            runs_ms.push(elapsed);
            if r == args.runs - 1 {
                captured_batches = batches;
                captured_profile = Some(profile);
            }
        }

        let mut sorted_times = runs_ms.clone();
        sorted_times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median_ms = sorted_times[sorted_times.len() / 2];
        let mean_ms = runs_ms.iter().sum::<f64>() / (runs_ms.len() as f64);

        let combined = RowVector::concat(Arc::clone(&out_schema), &captured_batches)
            .map_err(BenchError::from_vector)?;
        let num_rows = combined.num_rows;
        let max_rows = 2000usize;
        let take_rows = num_rows.min(max_rows);
        let mut rows_json = Vec::with_capacity(take_rows);
        for r in 0..take_rows {
            let row_vals = combined.get_row(r);
            rows_json.push(row_vals.iter().map(scalar_to_json).collect());
        }

        let prof = captured_profile.unwrap();
        println!(
            "  {:<5} | median {:>8.2} ms | warmup {:>8.2} ms | rows {:>4} | runs {:?}",
            q.id,
            median_ms,
            warmup_ms,
            num_rows,
            runs_ms
                .iter()
                .map(|x| format!("{x:.1}"))
                .collect::<Vec<_>>()
        );

        reports.push(QueryReport {
            id: q.id.to_string(),
            sql: q.sql.trim().to_string(),
            warmup_ms,
            runs_ms,
            median_ms,
            mean_ms,
            num_rows,
            columns,
            rows: rows_json,
            truncated_rows: num_rows > max_rows,
            optimized_logical_plan: opt_plan,
            physical_plan: phys_plan,
            profile: JsonProfile::from_exec(&prof),
        });
    }

    if let Some(json_path) = &args.json_out {
        if let Some(parent) = json_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                BenchError::internal(format!("Failed to create parent {}: {e}", parent.display()))
            })?;
        }
        let report = SsbReport {
            engine: "Goose".to_string(),
            sf: args.sf,
            threads: args.threads,
            morsel_size: args.morsel_size,
            batch_size: cfg.batch_size,
            row_group_size: args.row_group_size,
            data_dir: args.data_dir.display().to_string(),
            queries: reports,
        };
        let payload = serde_json::to_string_pretty(&report)
            .map_err(|e| BenchError::internal(format!("Failed to serialize report: {e}")))?;
        std::fs::write(json_path, payload).map_err(|e| {
            BenchError::internal(format!("Failed to write {}: {e}", json_path.display()))
        })?;
        println!("Wrote JSON report to {}", json_path.display());
    }

    Ok(())
}
