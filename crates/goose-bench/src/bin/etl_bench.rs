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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_bench::BenchError;
use goose_bench::next_arg;
use goose_bench::parse_next_arg;
use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_io::CoalesceOptions;
use goose_io::IcebergTableSource;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanMode;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetEncodeReport;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use goose_io::SinkCommitSummary;
use goose_io::StreamingParquetWriter;
use goose_io::TableSource;
use goose_io::discover_parquet_files;
use goose_ir::ScalarValue;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::RowVector;
use serde::Serialize;

// =============================================================================
// RAII Temporary Output Cleanup + Peak RSS Helper
// =============================================================================

struct TempDirGuard {
    path: PathBuf,
    keep: bool,
}

impl TempDirGuard {
    fn new(path: PathBuf, keep: bool) -> exn::Result<Self, BenchError> {
        if path.exists() {
            std::fs::remove_dir_all(&path).map_err(|e| {
                BenchError::internal(format!(
                    "Failed to clean existing out dir {}: {e}",
                    path.display()
                ))
            })?;
        }
        std::fs::create_dir_all(&path).map_err(|e| {
            BenchError::internal(format!("Failed to create out dir {}: {e}", path.display()))
        })?;
        Ok(Self { path, keep })
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        if !self.keep && self.path.exists() {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

#[cfg(unix)]
#[repr(C)]
struct PosixRusage {
    ru_utime: [i64; 2],
    ru_stime: [i64; 2],
    ru_maxrss: i64,
    _rest: [i64; 13],
}

#[cfg(unix)]
unsafe extern "C" {
    fn getrusage(who: i32, usage: *mut PosixRusage) -> i32;
}

/// Returns process peak resident set size (RSS) in MiB via `getrusage(RUSAGE_SELF)`.
#[cfg(unix)]
fn peak_rss_mib() -> f64 {
    let mut usage = PosixRusage {
        ru_utime: [0; 2],
        ru_stime: [0; 2],
        ru_maxrss: 0,
        _rest: [0; 13],
    };
    // SAFETY: `usage` is a valid writable `rusage` struct for `RUSAGE_SELF` (0).
    let rc = unsafe { getrusage(0, &mut usage) };
    if rc != 0 || usage.ru_maxrss <= 0 {
        return 0.0;
    }
    #[cfg(target_os = "macos")]
    {
        usage.ru_maxrss as f64 / (1024.0 * 1024.0)
    }
    #[cfg(not(target_os = "macos"))]
    {
        usage.ru_maxrss as f64 / 1024.0
    }
}

#[cfg(not(unix))]
fn peak_rss_mib() -> f64 {
    0.0
}

// =============================================================================
// CLI Arguments
// =============================================================================

struct Args {
    sf: usize,
    data_dir: PathBuf,
    out_dir: PathBuf,
    threads: usize,
    morsel_size: usize,
    query_runs: usize,
    keep_out: bool,
    json_out: Option<PathBuf>,
}

fn parse_args() -> exn::Result<Args, BenchError> {
    let mut sf: usize = 1;
    let mut data_dir: Option<PathBuf> = None;
    let mut out_dir: Option<PathBuf> = None;
    let mut threads: usize = goose_ir::GlobalContext::current()
        .available_parallelism()
        .min(16);
    let mut morsel_size: usize = 65_536;
    let mut query_runs: usize = 3;
    let mut keep_out = false;
    let mut json_out: Option<PathBuf> = None;

    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < raw.len() {
        match raw[i].as_str() {
            "--sf" => sf = parse_next_arg(&raw, &mut i, "--sf")?,
            "--data-dir" => data_dir = Some(PathBuf::from(next_arg(&raw, &mut i, "--data-dir")?)),
            "--out-dir" => out_dir = Some(PathBuf::from(next_arg(&raw, &mut i, "--out-dir")?)),
            "--threads" => {
                threads = parse_next_arg::<usize>(&raw, &mut i, "--threads")?.max(1);
            }
            "--morsel-size" => {
                morsel_size = parse_next_arg::<usize>(&raw, &mut i, "--morsel-size")?.max(1024);
            }
            "--query-runs" => {
                query_runs = parse_next_arg::<usize>(&raw, &mut i, "--query-runs")?.max(1);
            }
            "--keep-out" => keep_out = true,
            "--json-out" => json_out = Some(PathBuf::from(next_arg(&raw, &mut i, "--json-out")?)),
            "--help" | "-h" => {
                println!(
                    "Usage: etl_bench [--sf 1|10] [--data-dir PATH] [--out-dir PATH] \
                     [--threads N] [--morsel-size N] [--query-runs N] [--keep-out] [--json-out PATH]"
                );
                std::process::exit(0);
            }
            other => return Err(BenchError::internal(format!("Unknown argument: {other}")).into()),
        }
        i += 1;
    }

    let data_dir = data_dir.unwrap_or_else(|| PathBuf::from(format!(".bench_data/ssb_sf{sf}")));
    let out_dir = out_dir.unwrap_or_else(|| {
        std::env::temp_dir().join(format!("goose_etl_bench_sf{sf}_{}", std::process::id()))
    });

    Ok(Args {
        sf,
        data_dir,
        out_dir,
        threads,
        morsel_size,
        query_runs,
        keep_out,
        json_out,
    })
}

// =============================================================================
// Dataset & Query Helpers
// =============================================================================

fn discover_table_files(data_dir: &Path, table: &str) -> exn::Result<Vec<PathBuf>, BenchError> {
    let single = data_dir.join(format!("{table}.parquet"));
    if single.exists() {
        return Ok(vec![single]);
    }
    let dir = data_dir.join(table);
    if dir.is_dir() {
        return discover_parquet_files(&dir).map_err(BenchError::from_io);
    }
    Err(BenchError::internal(format!(
        "Could not find {table}.parquet or {table}/ under {}",
        data_dir.display()
    ))
    .into())
}

fn open_ssb_context(
    data_dir: &Path,
    cfg: &ExecutionConfig,
) -> exn::Result<SessionContext, BenchError> {
    let mut ctx = SessionContext::with_config(cfg.clone());
    for tbl in ["ddate", "customer", "supplier", "part", "lineorder"] {
        let files = discover_table_files(data_dir, tbl)?;
        ctx.register_parquet(tbl, files)
            .map_err(BenchError::from_dataframe)?;
    }
    Ok(ctx)
}

fn dir_parquet_bytes_and_count(dir: &Path) -> exn::Result<(u64, usize), BenchError> {
    let files = discover_parquet_files(dir).map_err(BenchError::from_io)?;
    let mut total = 0u64;
    for f in &files {
        total += std::fs::metadata(f)
            .map_err(|e| BenchError::internal(format!("Stat error {}: {e}", f.display())))?
            .len();
    }
    Ok((total, files.len()))
}

fn rows_from_sql_output(out: SqlOutput) -> exn::Result<Vec<Vec<ScalarValue>>, BenchError> {
    match out {
        SqlOutput::Rows {
            batches, schema, ..
        } => goose_test_utils::fixtures::concat_batches_to_rows(Arc::new(schema), &batches)
            .map_err(BenchError::from_vector),
        SqlOutput::Explain(_) => Err(BenchError::invalid_sql("Unexpected EXPLAIN output").into()),
    }
}

fn run_query_median(
    ctx: &SessionContext,
    sql: &str,
    runs: usize,
) -> exn::Result<(f64, Vec<Vec<ScalarValue>>), BenchError> {
    let session = goose_dataframe::Database::from_context(ctx.fork())
        .session(Default::default())
        .map_err(BenchError::from_dataframe)?;
    let run = || session.query(sql, &[])?.into_sql_output();
    let _ = run().map_err(BenchError::from_dataframe)?;
    let mut times = Vec::with_capacity(runs);
    let mut last_rows = Vec::new();
    for r in 0..runs {
        let t0 = Instant::now();
        let out = run().map_err(BenchError::from_dataframe)?;
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        times.push(elapsed_ms);
        if r == runs - 1 {
            last_rows = rows_from_sql_output(out)?;
        }
    }
    times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median = times[times.len() / 2];
    Ok((median, last_rows))
}

// =============================================================================
// JSON Report Types
// =============================================================================

#[derive(Debug, Serialize)]
struct DownstreamQueryResult {
    id: String,
    median_ms: f64,
    speedup_vs_naive: f64,
    exact_match: bool,
    output_rows: usize,
}

#[derive(Debug, Serialize)]
struct ModeBenchResult {
    mode: String,
    write_ms: f64,
    rows_written: u64,
    files_written: u64,
    bytes_written: u64,
    size_mb: f64,
    ratio_vs_naive: f64,
    size_reduction_pct: f64,
    write_throughput_mb_s: f64,
    rows_per_sec: f64,
    peak_rss_mib: f64,
    downstream_queries: Vec<DownstreamQueryResult>,
    s3_dq1_ms: f64,
    s3_dq1_bytes: u64,
    sample_encode_report: Option<ParquetEncodeReport>,
}

#[derive(Debug, Serialize)]
struct WorkloadBReport {
    ctas_ms: f64,
    insert_append_ms: f64,
    iceberg_format_version: u8,
    snap1_id: i64,
    snap2_id: i64,
    next_row_id: i64,
    rows_1993: i64,
    revenue_1993: i64,
    rows_combined: i64,
    revenue_combined: i64,
    time_travel_snap1_exact: bool,
    v2_compat_format_version: u8,
    v2_compat_exact: bool,
}

#[derive(Debug, Serialize)]
struct WorkloadCReport {
    write_ms: f64,
    rows_written: u64,
    files_written: u64,
    bytes_written: u64,
    partition_dirs_found: Vec<String>,
    total_files: usize,
    pruned_files: usize,
    total_row_groups: usize,
    pruned_row_groups: usize,
    requery_ms: f64,
    exact_match: bool,
}

#[derive(Debug, Serialize)]
struct FullEtlBenchReport {
    sf: usize,
    threads: usize,
    morsel_size: usize,
    peak_rss_mib: f64,
    workload_a_modes: Vec<ModeBenchResult>,
    workload_b_iceberg: WorkloadBReport,
    workload_c_partitioned: WorkloadCReport,
}

// =============================================================================
// Workload A: Fact Table ETL + Enriched Join Materialization (Head-to-Head)
// =============================================================================

const WORKLOAD_A_SELECT: &str = "\
SELECT l.lo_orderkey, l.lo_orderdate, l.lo_partkey, l.lo_custkey, l.lo_suppkey, \
       l.lo_discount, l.lo_quantity, l.lo_revenue, l.lo_supplycost, \
       d.d_year, c.c_region, c.c_nation, p.p_mfgr, p.p_category, p.p_brand1 \
FROM lineorder l \
JOIN ddate d ON l.lo_orderdate = d.d_datekey \
JOIN customer c ON l.lo_custkey = c.c_custkey \
JOIN part p ON l.lo_partkey = p.p_partkey \
WHERE d.d_year IN (1993, 1994)";

const DOWNSTREAM_QUERIES: [(&str, &str); 3] = [
    (
        "DQ1_region_year_agg",
        "SELECT c_region, d_year, COUNT(*) AS cnt, SUM(lo_revenue) AS rev, SUM(lo_supplycost) AS cost \
         FROM etl_out \
         GROUP BY c_region, d_year \
         ORDER BY c_region, d_year",
    ),
    (
        "DQ2_selective_filter_agg",
        "SELECT p_category, c_nation, COUNT(*) AS cnt, SUM(lo_revenue) AS rev \
         FROM etl_out \
         WHERE c_region = 'ASIA' AND p_mfgr = 'MFGR#1' AND lo_discount BETWEEN 1 AND 3 \
         GROUP BY p_category, c_nation \
         ORDER BY p_category, c_nation",
    ),
    (
        "DQ3_key_range_qty_agg",
        "SELECT d_year, COUNT(*) AS cnt, SUM(lo_revenue) AS rev \
         FROM etl_out \
         WHERE lo_orderkey >= 1000000 AND lo_quantity < 25 \
         GROUP BY d_year \
         ORDER BY d_year",
    ),
];

/// Runs the Naive Fixed Parquet Writer baseline:
/// `rg = 65_536`, all dictionary enabled (ArrowWriter default), all `SNAPPY`, chunk stats,
/// sharded in parallel across `threads` writers for apples-to-apples multi-threaded comparison.
fn run_naive_baseline(
    ctx: &SessionContext,
    out_dir: &Path,
    threads: usize,
) -> exn::Result<(f64, u64, u64, u64), BenchError> {
    if out_dir.exists() {
        std::fs::remove_dir_all(out_dir)
            .map_err(|e| BenchError::internal(format!("Remove dir error: {e}")))?;
    }
    std::fs::create_dir_all(out_dir)
        .map_err(|e| BenchError::internal(format!("Create dir error: {e}")))?;

    let t0 = Instant::now();
    let out = ctx
        .fork()
        .execute_etl_sql(WORKLOAD_A_SELECT)
        .map_err(BenchError::from_dataframe)?;
    let (batches, schema) = match out {
        SqlOutput::Rows {
            batches, schema, ..
        } => (batches, schema),
        SqlOutput::Explain(_) => return Err(BenchError::invalid_sql("Unexpected EXPLAIN").into()),
    };

    let total_rows: u64 = batches.iter().map(|b| b.active_rows() as u64).sum();
    let shard_count = threads.max(1).min(batches.len().max(1));
    let mut buckets: Vec<Vec<RowVector>> = (0..shard_count).map(|_| Vec::new()).collect();
    for (idx, batch) in batches.into_iter().enumerate() {
        buckets[idx % shard_count].push(batch);
    }

    let schema_ref = &schema;
    let errors: Vec<exn::Result<(), BenchError>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(shard_count);
        for (shard_id, shard_batches) in buckets.into_iter().enumerate() {
            let file_path = out_dir.join(format!("part-naive-{shard_id:04}.parquet"));
            handles.push(s.spawn(move || -> exn::Result<(), BenchError> {
                let mut writer = StreamingParquetWriter::new(&file_path, schema_ref, 65_536)
                    .map_err(BenchError::from_io)?;
                for b in shard_batches {
                    writer.write_batch(&b).map_err(BenchError::from_io)?;
                }
                writer.finish().map_err(BenchError::from_io)
            }));
        }
        handles
            .into_iter()
            .map(|h| {
                h.join().map_err(|_| {
                    exn::Exn::new(BenchError::internal("Naive writer thread panicked"))
                })?
            })
            .collect()
    });
    for res in errors {
        res?;
    }

    let write_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (bytes, files) = dir_parquet_bytes_and_count(out_dir)?;
    Ok((write_ms, total_rows, files as u64, bytes))
}

fn run_adaptive_copy(
    ctx: &SessionContext,
    out_dir: &Path,
    profile_name: &str,
) -> exn::Result<(f64, SinkCommitSummary), BenchError> {
    let sql = format!(
        "COPY ({WORKLOAD_A_SELECT}) TO '{}' (FORMAT PARQUET, PROFILE '{profile_name}', OVERWRITE TRUE)",
        out_dir.display()
    );
    let t0 = Instant::now();
    let out = ctx
        .fork()
        .execute_etl_sql(&sql)
        .map_err(BenchError::from_dataframe)?;
    let write_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let summary = out.sink_summary().cloned().ok_or_else(|| {
        BenchError::internal(format!(
            "COPY profile '{profile_name}' did not attach sink_summary"
        ))
    })?;
    Ok((write_ms, summary))
}

fn print_encode_decisions(label: &str, report: &ParquetEncodeReport) {
    println!(
        "\n  Parquet Encoder Decisions [{label}] (profile={}, rg_rows={}, comp_ratio={:.2}x):",
        report.profile.as_str(),
        report.chosen_row_group_rows,
        report.compression_ratio,
    );
    println!(
        "  {:<15} {:<8} {:<20} {:<20} {:<13} {:>7}",
        "column", "type", "encoding", "fallback", "compression", "page_kb"
    );
    for dec in &report.columns {
        println!(
            "  {:<15} {:<8} {:<20} {:<20} {:<13} {:>7}",
            dec.column,
            dec.data_type,
            dec.encoding,
            dec.fallback_encoding,
            dec.compression,
            dec.data_page_size_limit / 1024,
        );
    }
}

fn run_s3_dq1_check(
    dir: &Path,
    cfg: &ExecutionConfig,
) -> exn::Result<(f64, u64, Vec<Vec<ScalarValue>>), BenchError> {
    let files = discover_parquet_files(dir).map_err(BenchError::from_io)?;
    let sim = Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 8.0,
        ttfb_jitter_ms: 0.0,
        p99_tail_ms: 0.0,
        p99_prob: 0.0,
        per_stream_mb_s: 120.0,
        total_bandwidth_mb_s: 1250.0,
        max_concurrency: 32,
        enable_cache: false,
    }));
    let store: Arc<dyn ObjectStore> = sim.clone();
    let opts = ObjectStoreScanOptions {
        io_concurrency: 16,
        prefetch_morsels: 8,
        coalesce: CoalesceOptions::default(),
        mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        ..Default::default()
    };
    let src = ParquetTableSource::open_with_object_store("etl_out", files, store, opts)
        .map_err(BenchError::from_io)?;
    let mut s3_ctx = SessionContext::with_config(cfg.clone());
    s3_ctx.register_table("etl_out", Arc::new(src));
    if let Some(m) = sim.metrics() {
        m.reset();
    }
    let t0 = Instant::now();
    let out = s3_ctx
        .execute_etl_sql(DOWNSTREAM_QUERIES[0].1)
        .map_err(BenchError::from_dataframe)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let bytes_read = sim
        .metrics()
        .map(|m| m.snapshot().bytes_transferred)
        .unwrap_or(0);
    let rows = rows_from_sql_output(out)?;
    Ok((elapsed_ms, bytes_read, rows))
}

fn run_workload_a(
    ctx: &SessionContext,
    cfg: &ExecutionConfig,
    base_out: &Path,
    threads: usize,
    query_runs: usize,
) -> exn::Result<Vec<ModeBenchResult>, BenchError> {
    println!("\n================================================================================");
    println!("WORKLOAD A: Enriched 4-Way Star-Schema ETL + Adaptive Parquet Encoder Comparison");
    println!("================================================================================");

    // Run Adaptive streaming profiles FIRST so Peak RSS reflects true streaming memory
    // BEFORE the Naive collect-then-write baseline materializes all rows in RAM!
    let profiles = [
        ("Adaptive Balanced [DEFAULT ZSTD(3)]", "balanced"),
        ("Adaptive FastQuery (SNAPPY)", "fast_query"),
        (
            "Adaptive CompactArchive (ZSTD(3)+DELTA/BSS)",
            "compact_archive",
        ),
    ];

    struct PendingMode {
        mode: String,
        write_ms: f64,
        rows_written: u64,
        files_written: u64,
        bytes_written: u64,
        peak_rss_mib: f64,
        dq_medians: Vec<(String, f64, Vec<Vec<ScalarValue>>)>,
        s3_dq1_ms: f64,
        s3_dq1_bytes: u64,
        sample_encode_report: Option<ParquetEncodeReport>,
    }

    let mut adaptive_runs: Vec<PendingMode> = Vec::new();
    for (label, prof_name) in profiles {
        let mode_dir = base_out.join(format!("workload_a_{prof_name}"));
        let (write_ms, summary) = run_adaptive_copy(ctx, &mode_dir, prof_name)?;
        let rss = peak_rss_mib();

        let mut read_ctx = SessionContext::with_config(cfg.clone());
        read_ctx
            .register_parquet_dir("etl_out", &mode_dir)
            .map_err(BenchError::from_dataframe)?;
        let mut dq_medians = Vec::new();
        for (qid, qsql) in DOWNSTREAM_QUERIES {
            let (med_ms, got_rows) = run_query_median(&read_ctx, qsql, query_runs)?;
            dq_medians.push((qid.to_string(), med_ms, got_rows));
        }
        drop(read_ctx);

        let (s3_ms, s3_bytes, s3_rows) = run_s3_dq1_check(&mode_dir, cfg)?;
        if s3_rows != dq_medians[0].2 {
            return Err(BenchError::internal(format!("S3 DQ1 mismatch for {label}")).into());
        }
        let _ = std::fs::remove_dir_all(&mode_dir);

        let sample_report = summary.encode_reports.first().cloned();
        if let Some(ref rep) = sample_report {
            print_encode_decisions(label, rep);
        }

        adaptive_runs.push(PendingMode {
            mode: label.to_string(),
            write_ms,
            rows_written: summary.rows_written,
            files_written: summary.files_written,
            bytes_written: summary.bytes_written,
            peak_rss_mib: rss,
            dq_medians,
            s3_dq1_ms: s3_ms,
            s3_dq1_bytes: s3_bytes,
            sample_encode_report: sample_report,
        });
    }

    // Now run Naive Fixed Baseline (materializes rows then writes rg=65536 all-dict SNAPPY)
    let naive_dir = base_out.join("workload_a_naive");
    let (naive_ms, naive_rows, naive_files, naive_bytes) =
        run_naive_baseline(ctx, &naive_dir, threads)?;
    let naive_rss = peak_rss_mib();
    let naive_mb = naive_bytes as f64 / (1024.0 * 1024.0);
    let naive_mb_s = naive_mb / (naive_ms / 1000.0).max(1e-6);

    let mut naive_read_ctx = SessionContext::with_config(cfg.clone());
    naive_read_ctx
        .register_parquet_dir("etl_out", &naive_dir)
        .map_err(BenchError::from_dataframe)?;
    let mut ground_truth: Vec<(String, f64, Vec<Vec<ScalarValue>>)> = Vec::new();
    let mut naive_dq_results = Vec::new();
    for (qid, qsql) in DOWNSTREAM_QUERIES {
        let (med_ms, rows) = run_query_median(&naive_read_ctx, qsql, query_runs)?;
        naive_dq_results.push(DownstreamQueryResult {
            id: qid.to_string(),
            median_ms: med_ms,
            speedup_vs_naive: 1.0,
            exact_match: true,
            output_rows: rows.len(),
        });
        ground_truth.push((qid.to_string(), med_ms, rows));
    }
    drop(naive_read_ctx);
    let (naive_s3_ms, naive_s3_bytes, naive_s3_rows) = run_s3_dq1_check(&naive_dir, cfg)?;
    if naive_s3_rows != ground_truth[0].2 {
        return Err(BenchError::internal("S3 DQ1 mismatch for Naive baseline").into());
    }
    let _ = std::fs::remove_dir_all(&naive_dir);

    let mut results = Vec::new();
    results.push(ModeBenchResult {
        mode: "Naive Fixed (rg=65536, all-dict, SNAPPY)".to_string(),
        write_ms: naive_ms,
        rows_written: naive_rows,
        files_written: naive_files,
        bytes_written: naive_bytes,
        size_mb: naive_mb,
        ratio_vs_naive: 1.0,
        size_reduction_pct: 0.0,
        write_throughput_mb_s: naive_mb_s,
        rows_per_sec: naive_rows as f64 / (naive_ms / 1000.0).max(1e-6),
        peak_rss_mib: naive_rss,
        downstream_queries: naive_dq_results,
        s3_dq1_ms: naive_s3_ms,
        s3_dq1_bytes: naive_s3_bytes,
        sample_encode_report: None,
    });

    for p in adaptive_runs {
        if p.rows_written != naive_rows {
            return Err(BenchError::internal(format!(
                "Row count mismatch for {}: expected {naive_rows}, got {}",
                p.mode, p.rows_written
            ))
            .into());
        }
        let size_mb = p.bytes_written as f64 / (1024.0 * 1024.0);
        let ratio_vs_naive = if p.bytes_written > 0 {
            naive_bytes as f64 / p.bytes_written as f64
        } else {
            1.0
        };
        let size_reduction_pct = if naive_bytes > 0 {
            (1.0 - (p.bytes_written as f64 / naive_bytes as f64)) * 100.0
        } else {
            0.0
        };
        let mb_s = size_mb / (p.write_ms / 1000.0).max(1e-6);

        let mut dq_results = Vec::new();
        for ((qid, med_ms, got_rows), (_, naive_q_ms, expected_rows)) in
            p.dq_medians.into_iter().zip(ground_truth.iter())
        {
            let exact = &got_rows == expected_rows;
            if !exact {
                return Err(BenchError::internal(format!(
                    "Downstream query {qid} mismatch for {}!\n  expected {} rows, got {} rows",
                    p.mode,
                    expected_rows.len(),
                    got_rows.len()
                ))
                .into());
            }
            dq_results.push(DownstreamQueryResult {
                id: qid,
                median_ms: med_ms,
                speedup_vs_naive: naive_q_ms / med_ms.max(1e-6),
                exact_match: exact,
                output_rows: got_rows.len(),
            });
        }

        results.push(ModeBenchResult {
            mode: p.mode,
            write_ms: p.write_ms,
            rows_written: p.rows_written,
            files_written: p.files_written,
            bytes_written: p.bytes_written,
            size_mb,
            ratio_vs_naive,
            size_reduction_pct,
            write_throughput_mb_s: mb_s,
            rows_per_sec: p.rows_written as f64 / (p.write_ms / 1000.0).max(1e-6),
            peak_rss_mib: p.peak_rss_mib,
            downstream_queries: dq_results,
            s3_dq1_ms: p.s3_dq1_ms,
            s3_dq1_bytes: p.s3_dq1_bytes,
            sample_encode_report: p.sample_encode_report,
        });
    }

    // Print concise head-to-head comparison table
    println!(
        "\n  Head-to-Head Write, Storage & Streaming RSS Summary ({naive_rows} enriched rows):"
    );
    println!(
        "  {:<44} {:>9} {:>9} {:>8} {:>9} {:>9} {:>8}",
        "Mode", "Write ms", "Size MB", "vsNaive", "Out MB/s", "M rows/s", "RSS MiB"
    );
    println!("  {}", "-".repeat(102));
    for r in &results {
        println!(
            "  {:<44} {:>9.1} {:>9.2} {:>7.2}x {:>9.1} {:>9.2} {:>8.1}",
            r.mode,
            r.write_ms,
            r.size_mb,
            r.ratio_vs_naive,
            r.write_throughput_mb_s,
            r.rows_per_sec / 1_000_000.0,
            r.peak_rss_mib,
        );
    }

    println!("\n  Downstream Analytical Query Latency (100% exact match verified):");
    println!(
        "  {:<44} {:>12} {:>12} {:>12} {:>18}",
        "Mode", "DQ1 (ms/x)", "DQ2 (ms/x)", "DQ3 (ms/x)", "S3-DQ1 (ms / MB)"
    );
    println!("  {}", "-".repeat(104));
    for r in &results {
        let q0 = &r.downstream_queries[0];
        let q1 = &r.downstream_queries[1];
        let q2 = &r.downstream_queries[2];
        let s3_mb = r.s3_dq1_bytes as f64 / (1024.0 * 1024.0);
        println!(
            "  {:<44} {:>6.1}/{:>4.2}x {:>6.1}/{:>4.2}x {:>6.1}/{:>4.2}x {:>7.1}ms / {:>5.1}MB",
            r.mode,
            q0.median_ms,
            q0.speedup_vs_naive,
            q1.median_ms,
            q1.speedup_vs_naive,
            q2.median_ms,
            q2.speedup_vs_naive,
            r.s3_dq1_ms,
            s3_mb,
        );
    }

    Ok(results)
}

// =============================================================================
// Workload B: Iceberg v3 CTAS + Re-Query + INSERT APPEND + Time-Travel + v2 Compat
// =============================================================================

fn extract_count_and_sum(rows: &[Vec<ScalarValue>]) -> exn::Result<(i64, i64), BenchError> {
    if rows.len() != 1 || rows[0].len() < 2 {
        return Err(
            BenchError::internal(format!("Expected 1x2 count/sum row, got {rows:?}")).into(),
        );
    }
    let cnt = match rows[0][0] {
        ScalarValue::Int64(v) => v,
        ref other => {
            return Err(
                BenchError::internal(format!("Expected Int64 count, got {other:?}")).into(),
            );
        }
    };
    let rev = match rows[0][1] {
        ScalarValue::Int64(v) => v,
        ref other => {
            return Err(BenchError::internal(format!("Expected Int64 sum, got {other:?}")).into());
        }
    };
    Ok((cnt, rev))
}

fn run_workload_b(
    ctx: &mut SessionContext,
    base_out: &Path,
) -> exn::Result<WorkloadBReport, BenchError> {
    println!("\n================================================================================");
    println!("WORKLOAD B: Apache Iceberg v3 CTAS -> Query -> INSERT APPEND -> Time-Travel + v2");
    println!("================================================================================");

    // Ground truth from source tables for 1993 and 1994
    let gt_93 = extract_count_and_sum(&rows_from_sql_output(
        ctx.fork()
            .execute_etl_sql(
                "SELECT COUNT(*), SUM(l.lo_revenue) \
             FROM lineorder l JOIN ddate d ON l.lo_orderdate = d.d_datekey \
             WHERE d.d_year = 1993",
            )
            .map_err(BenchError::from_dataframe)?,
    )?)?;
    let gt_94 = extract_count_and_sum(&rows_from_sql_output(
        ctx.fork()
            .execute_etl_sql(
                "SELECT COUNT(*), SUM(l.lo_revenue) \
             FROM lineorder l JOIN ddate d ON l.lo_orderdate = d.d_datekey \
             WHERE d.d_year = 1994",
            )
            .map_err(BenchError::from_dataframe)?,
    )?)?;

    let ice_dir = base_out.join("workload_b_iceberg_v3");
    let ctas_sql = format!(
        "CREATE OR REPLACE TABLE fact_iceberg LOCATION '{}' WITH (FORMAT 'iceberg', PROFILE 'balanced') AS \
         SELECT l.lo_orderkey, l.lo_orderdate, l.lo_partkey, l.lo_custkey, \
                l.lo_revenue, l.lo_quantity, d.d_year, c.c_region \
         FROM lineorder l \
         JOIN ddate d ON l.lo_orderdate = d.d_datekey \
         JOIN customer c ON l.lo_custkey = c.c_custkey \
         WHERE d.d_year = 1993",
        ice_dir.display()
    );
    let t_ctas = Instant::now();
    let ctas_out = ctx
        .execute_etl_sql(&ctas_sql)
        .map_err(BenchError::from_dataframe)?;
    let ctas_ms = t_ctas.elapsed().as_secs_f64() * 1000.0;
    let ctas_sum = ctas_out
        .sink_summary()
        .cloned()
        .ok_or_else(|| BenchError::internal("CTAS missing sink_summary"))?;
    let fmt_v = ctas_sum.format_version.unwrap_or(0);
    if fmt_v != 3 {
        return Err(BenchError::internal(format!(
            "Expected default Iceberg format_version=3, got {fmt_v}"
        ))
        .into());
    }
    let snap1_id = ctas_sum
        .snapshot_id
        .ok_or_else(|| BenchError::internal("CTAS Iceberg missing snapshot_id"))?;

    // Immediate re-query on auto-registered `fact_iceberg`
    let q1 = extract_count_and_sum(&rows_from_sql_output(
        ctx.fork()
            .execute_etl_sql("SELECT COUNT(*), SUM(lo_revenue) FROM fact_iceberg")
            .map_err(BenchError::from_dataframe)?,
    )?)?;
    if q1 != gt_93 {
        return Err(BenchError::internal(format!(
            "Iceberg v3 CTAS re-query mismatch: expected {gt_93:?}, got {q1:?}"
        ))
        .into());
    }

    // INSERT INTO append for 1994 slice
    let insert_sql = "\
        INSERT INTO fact_iceberg \
        SELECT l.lo_orderkey, l.lo_orderdate, l.lo_partkey, l.lo_custkey, \
               l.lo_revenue, l.lo_quantity, d.d_year, c.c_region \
        FROM lineorder l \
        JOIN ddate d ON l.lo_orderdate = d.d_datekey \
        JOIN customer c ON l.lo_custkey = c.c_custkey \
        WHERE d.d_year = 1994";
    let t_ins = Instant::now();
    let ins_out = ctx
        .execute_etl_sql(insert_sql)
        .map_err(BenchError::from_dataframe)?;
    let insert_append_ms = t_ins.elapsed().as_secs_f64() * 1000.0;
    let ins_sum = ins_out
        .sink_summary()
        .cloned()
        .ok_or_else(|| BenchError::internal("INSERT INTO missing sink_summary"))?;
    let snap2_id = ins_sum
        .snapshot_id
        .ok_or_else(|| BenchError::internal("INSERT INTO Iceberg missing snapshot_id"))?;
    if snap2_id == snap1_id {
        return Err(
            BenchError::internal("INSERT INTO must create a new Iceberg snapshot_id").into(),
        );
    }

    // Re-query combined 1993 + 1994
    let q2 = extract_count_and_sum(&rows_from_sql_output(
        ctx.fork()
            .execute_etl_sql("SELECT COUNT(*), SUM(lo_revenue) FROM fact_iceberg")
            .map_err(BenchError::from_dataframe)?,
    )?)?;
    let expected_combined = (gt_93.0 + gt_94.0, gt_93.1 + gt_94.1);
    if q2 != expected_combined {
        return Err(BenchError::internal(format!(
            "Iceberg v3 post-APPEND mismatch: expected {expected_combined:?}, got {q2:?}"
        ))
        .into());
    }

    // Inspect v3 metadata & time-travel to snap1
    let latest_src =
        IcebergTableSource::open("fact_latest", &ice_dir, None).map_err(BenchError::from_io)?;
    if latest_src.format_version() != 3 {
        return Err(BenchError::internal(format!(
            "Expected latest IcebergTableSource format_version=3, got {}",
            latest_src.format_version()
        ))
        .into());
    }
    if latest_src.snapshots().len() != 2 {
        return Err(BenchError::internal(format!(
            "Expected 2 Iceberg snapshots after CTAS + APPEND, got {}",
            latest_src.snapshots().len()
        ))
        .into());
    }
    let next_row_id = latest_src
        .next_row_id()
        .ok_or_else(|| BenchError::internal("Iceberg v3 table missing next_row_id"))?;
    if next_row_id < expected_combined.0 {
        return Err(BenchError::internal(format!(
            "Iceberg v3 next_row_id ({next_row_id}) < total written rows ({})",
            expected_combined.0
        ))
        .into());
    }

    ctx.register_iceberg("fact_iceberg_snap1", &ice_dir, Some(snap1_id))
        .map_err(BenchError::from_dataframe)?;
    let tt_q = extract_count_and_sum(&rows_from_sql_output(
        ctx.fork()
            .execute_etl_sql("SELECT COUNT(*), SUM(lo_revenue) FROM fact_iceberg_snap1")
            .map_err(BenchError::from_dataframe)?,
    )?)?;
    let time_travel_snap1_exact = tt_q == gt_93;
    if !time_travel_snap1_exact {
        return Err(BenchError::internal(format!(
            "Iceberg v3 time-travel snap1 mismatch: expected {gt_93:?}, got {tt_q:?}"
        ))
        .into());
    }

    // Iceberg v2 backward-compatibility verification
    let ice_v2_dir = base_out.join("workload_b_iceberg_v2");
    let gt_95_sample = extract_count_and_sum(&rows_from_sql_output(
        ctx.fork()
            .execute_etl_sql(
                "SELECT COUNT(*), SUM(lo_revenue) FROM ( \
                 SELECT l.lo_orderkey, l.lo_revenue, d.d_year \
                 FROM lineorder l JOIN ddate d ON l.lo_orderdate = d.d_datekey \
                 WHERE d.d_year = 1995 LIMIT 50000 \
             ) t",
            )
            .map_err(BenchError::from_dataframe)?,
    )?)?;
    let v2_copy_sql = format!(
        "COPY (SELECT l.lo_orderkey, l.lo_revenue, d.d_year \
               FROM lineorder l JOIN ddate d ON l.lo_orderdate = d.d_datekey \
               WHERE d.d_year = 1995 LIMIT 50000) \
         TO '{}' (FORMAT ICEBERG, FORMAT_VERSION 2, PROFILE 'balanced', OVERWRITE TRUE)",
        ice_v2_dir.display()
    );
    let _ = ctx
        .fork()
        .execute_etl_sql(&v2_copy_sql)
        .map_err(BenchError::from_dataframe)?;
    let v2_src =
        IcebergTableSource::open("fact_v2", &ice_v2_dir, None).map_err(BenchError::from_io)?;
    let v2_fmt = v2_src.format_version() as u8;
    if v2_fmt != 2 {
        return Err(BenchError::internal(format!(
            "Expected Iceberg v2 format_version=2, got {v2_fmt}"
        ))
        .into());
    }
    ctx.register_iceberg("fact_v2", &ice_v2_dir, None)
        .map_err(BenchError::from_dataframe)?;
    let v2_q = extract_count_and_sum(&rows_from_sql_output(
        ctx.fork()
            .execute_etl_sql("SELECT COUNT(*), SUM(lo_revenue) FROM fact_v2")
            .map_err(BenchError::from_dataframe)?,
    )?)?;
    // LIMIT 50000 without ORDER BY can select any 50,000 rows from 1995 in parallel scan,
    // so check exact row count == 50_000 and positive revenue sum!
    let v2_compat_exact = v2_q.0 == gt_95_sample.0 && v2_q.1 > 0;
    if !v2_compat_exact {
        return Err(BenchError::internal(format!(
            "Iceberg v2 compat mismatch: expected {} rows, got {v2_q:?}",
            gt_95_sample.0
        ))
        .into());
    }

    println!(
        "  Iceberg v3 CTAS (1993):     {:.1} ms | rows={} | rev={} | snap1={snap1_id} | format_version=3",
        ctas_ms, q1.0, q1.1
    );
    println!(
        "  Iceberg v3 APPEND (1994):   {:.1} ms | combined_rows={} | rev={} | snap2={snap2_id} | next_row_id={next_row_id}",
        insert_append_ms, q2.0, q2.1
    );
    println!(
        "  Iceberg v3 Time-Travel:     snap1={snap1_id} returned exact 1993 slice ({} rows) [PASS]",
        tt_q.0
    );
    println!(
        "  Iceberg v2 Backward Compat: format_version={v2_fmt}, read back {} rows [PASS]",
        v2_q.0
    );

    let _ = std::fs::remove_dir_all(&ice_dir);
    let _ = std::fs::remove_dir_all(&ice_v2_dir);

    Ok(WorkloadBReport {
        ctas_ms,
        insert_append_ms,
        iceberg_format_version: fmt_v,
        snap1_id,
        snap2_id,
        next_row_id,
        rows_1993: q1.0,
        revenue_1993: q1.1,
        rows_combined: q2.0,
        revenue_combined: q2.1,
        time_travel_snap1_exact,
        v2_compat_format_version: v2_fmt,
        v2_compat_exact,
    })
}

// =============================================================================
// Workload C: Hive PARTITION BY (d_year) ETL + Partition Pruning Verification
// =============================================================================

fn run_workload_c(
    ctx: &mut SessionContext,
    base_out: &Path,
    query_runs: usize,
) -> exn::Result<WorkloadCReport, BenchError> {
    println!("\n================================================================================");
    println!("WORKLOAD C: Hive PARTITION BY (d_year) ETL + Partition Pruning Verification");
    println!("================================================================================");

    let gt_94 = extract_count_and_sum(&rows_from_sql_output(
        ctx.fork()
            .execute_etl_sql(
                "SELECT COUNT(*), SUM(l.lo_revenue) \
             FROM lineorder l JOIN ddate d ON l.lo_orderdate = d.d_datekey \
             WHERE d.d_year = 1994",
            )
            .map_err(BenchError::from_dataframe)?,
    )?)?;

    let part_dir = base_out.join("workload_c_hive_part");
    let copy_sql = format!(
        "COPY (SELECT l.lo_orderkey, l.lo_orderdate, l.lo_revenue, l.lo_discount, d.d_year, c.c_region \
               FROM lineorder l \
               JOIN ddate d ON l.lo_orderdate = d.d_datekey \
               JOIN customer c ON l.lo_custkey = c.c_custkey \
               WHERE d.d_year IN (1993, 1994, 1995)) \
         TO '{}' (FORMAT PARQUET, PROFILE 'balanced', OVERWRITE TRUE, PARTITION_BY (d_year))",
        part_dir.display()
    );
    let t0 = Instant::now();
    let out = ctx
        .fork()
        .execute_etl_sql(&copy_sql)
        .map_err(BenchError::from_dataframe)?;
    let write_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let summary = out
        .sink_summary()
        .cloned()
        .ok_or_else(|| BenchError::internal("Partitioned COPY missing sink_summary"))?;

    // Check Hive subdirs
    let mut part_dirs = Vec::new();
    for entry in std::fs::read_dir(&part_dir)
        .map_err(|e| BenchError::internal(format!("read_dir error: {e}")))?
    {
        let entry = entry.map_err(|e| BenchError::internal(format!("entry error: {e}")))?;
        if entry.path().is_dir() {
            part_dirs.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    part_dirs.sort();
    if part_dirs != vec!["d_year=1993", "d_year=1994", "d_year=1995"] {
        return Err(BenchError::internal(format!(
            "Expected Hive subdirs [d_year=1993, d_year=1994, d_year=1995], got {part_dirs:?}"
        ))
        .into());
    }

    // Direct pruning stats check via ParquetTableSource
    let all_files = discover_parquet_files(&part_dir).map_err(BenchError::from_io)?;
    let src = ParquetTableSource::open("part_fact", all_files).map_err(BenchError::from_io)?;
    let (_, scan_stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[col("d_year").eq(lit(1994_i32))],
            65_536,
        ))
        .map_err(BenchError::from_io)?;
    if scan_stats.pruned_files == 0 || scan_stats.pruned_row_groups == 0 {
        return Err(BenchError::internal(format!(
            "Expected partition pruning on d_year=1994, got {scan_stats:?}"
        ))
        .into());
    }

    // End-to-end SQL re-query on partitioned directory
    ctx.register_parquet_dir("part_fact", &part_dir)
        .map_err(BenchError::from_dataframe)?;
    let (requery_ms, rows) = run_query_median(
        ctx,
        "SELECT COUNT(*), SUM(lo_revenue) FROM part_fact WHERE d_year = 1994",
        query_runs,
    )?;
    let got_94 = extract_count_and_sum(&rows)?;
    let exact_match = got_94 == gt_94;
    if !exact_match {
        return Err(BenchError::internal(format!(
            "Partitioned re-query mismatch: expected {gt_94:?}, got {got_94:?}"
        ))
        .into());
    }

    let pruned_pct =
        (scan_stats.pruned_files as f64 / scan_stats.total_files.max(1) as f64) * 100.0;
    println!(
        "  Hive PARTITION BY (d_year): {:.1} ms | rows={} | files={} | size={:.2} MB",
        write_ms,
        summary.rows_written,
        summary.files_written,
        summary.bytes_written as f64 / (1024.0 * 1024.0)
    );
    println!("  Partition dirs created:     {:?}", part_dirs);
    println!(
        "  Partition pruning (d_year=1994): pruned {}/{} files ({:.1}%), {}/{} RGs | requery {:.2} ms | exact={} [PASS]",
        scan_stats.pruned_files,
        scan_stats.total_files,
        pruned_pct,
        scan_stats.pruned_row_groups,
        scan_stats.total_row_groups,
        requery_ms,
        exact_match
    );

    let _ = std::fs::remove_dir_all(&part_dir);

    Ok(WorkloadCReport {
        write_ms,
        rows_written: summary.rows_written,
        files_written: summary.files_written,
        bytes_written: summary.bytes_written,
        partition_dirs_found: part_dirs,
        total_files: scan_stats.total_files,
        pruned_files: scan_stats.pruned_files,
        total_row_groups: scan_stats.total_row_groups,
        pruned_row_groups: scan_stats.pruned_row_groups,
        requery_ms,
        exact_match,
    })
}

// =============================================================================
// Main
// =============================================================================

fn main() -> exn::Result<(), BenchError> {
    let args = parse_args()?;
    let guard = TempDirGuard::new(args.out_dir.clone(), args.keep_out)?;

    let cfg = ExecutionConfig::default()
        .with_num_drivers(args.threads)
        .with_morsel_size(args.morsel_size)
        .with_batch_size(4_096);

    println!(
        "Goose ETL Sink & Adaptive Parquet Encoder Benchmark (SF={}, threads={}, morsel_size={}, data_dir={})",
        args.sf,
        args.threads,
        args.morsel_size,
        args.data_dir.display()
    );

    let mut ctx = open_ssb_context(&args.data_dir, &cfg)?;

    let workload_a = run_workload_a(&ctx, &cfg, &guard.path, args.threads, args.query_runs)?;
    let workload_b = run_workload_b(&mut ctx, &guard.path)?;
    let workload_c = run_workload_c(&mut ctx, &guard.path, args.query_runs)?;

    let final_rss = peak_rss_mib();
    println!("\n================================================================================");
    println!(
        "ALL ETL WORKLOADS PASSED (SF={}) | Peak RSS: {:.1} MiB | Temp dir cleanup: {}",
        args.sf,
        final_rss,
        if args.keep_out {
            "kept"
        } else {
            "auto-cleaned"
        }
    );
    println!("================================================================================");

    if let Some(json_path) = &args.json_out {
        if let Some(parent) = json_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| {
                BenchError::internal(format!("Failed to create dir {}: {e}", parent.display()))
            })?;
        }
        let report = FullEtlBenchReport {
            sf: args.sf,
            threads: args.threads,
            morsel_size: args.morsel_size,
            peak_rss_mib: final_rss,
            workload_a_modes: workload_a,
            workload_b_iceberg: workload_b,
            workload_c_partitioned: workload_c,
        };
        let payload = serde_json::to_string_pretty(&report)
            .map_err(|e| BenchError::internal(format!("Failed to serialize JSON report: {e}")))?;
        std::fs::write(json_path, payload).map_err(|e| {
            BenchError::internal(format!("Failed to write {}: {e}", json_path.display()))
        })?;
        println!("Wrote ETL benchmark JSON report to {}", json_path.display());
    }

    Ok(())
}
