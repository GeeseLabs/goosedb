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

use fastant::Instant;
use goose_bench::BenchError;
use goose_bench::ssb::SsbPaths;
use goose_bench::stats::median_f64;
use goose_bench::write_json_pretty;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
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
use serde::Serialize;

use super::Args;
use super::IoBenchMode;
use super::queries::SSB_QUERIES;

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
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    let median_ms = median_f64(&runs_ms);
    let snap = samples[samples.len() / 2].1;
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

pub(super) fn run_object_store_sim_benchmark(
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
    paths.register(&mut ctx_local)?;

    // Open all 5 object-store tables once (footer metadata cached across modes)
    let tables = paths.as_pairs();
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
        write_json_pretty(json_path, &report)?;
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
