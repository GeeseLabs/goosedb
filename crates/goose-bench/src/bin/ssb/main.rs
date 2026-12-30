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
mod object_store;
mod queries;

use std::path::PathBuf;
use std::sync::Arc;

use dataset::ensure_ssb_dataset;
use fastant::Instant;
use goose_bench::BenchError;
use goose_bench::next_arg;
use goose_bench::parse_next_arg;
use goose_bench::stats::median_f64;
use goose_bench::write_json_pretty;
use goose_exec::ExecutionConfig;
use goose_exec::metrics::ExecutionProfile;
use goose_exec::metrics::ExecutionProfileNode;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_session::SessionContext;
use goose_vector::RowVector;
use object_store::run_object_store_sim_benchmark;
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
pub(crate) enum IoBenchMode {
    Naive,
    Optimized,
    Both,
}

pub(crate) struct Args {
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

fn parse_args(host: &GlobalContext) -> exn::Result<Args, BenchError> {
    let mut sf = 1usize;
    let mut threads = host.available_parallelism();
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

fn main() -> exn::Result<(), BenchError> {
    let host = GlobalContext::builder_from_host().build();
    let args = parse_args(&host)?;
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

    let cfg = ExecutionConfig::for_host(&host)
        .with_num_drivers(args.threads)
        .with_morsel_size(args.morsel_size)
        .with_batch_size(4_096);

    if args.object_store_sim {
        return run_object_store_sim_benchmark(&args, &paths, &cfg);
    }

    let t_open = Instant::now();
    let mut ctx = SessionContext::with_config(cfg.clone());
    paths.register(&mut ctx)?;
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

        let median_ms = median_f64(&runs_ms);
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
        write_json_pretty(json_path, &report)?;
        println!("Wrote JSON report to {}", json_path.display());
    }

    Ok(())
}
