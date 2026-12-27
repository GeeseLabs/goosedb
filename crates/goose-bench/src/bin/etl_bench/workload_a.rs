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

//! Workload A: Fact Table ETL + Enriched Join Materialization (Head-to-Head).

use std::path::Path;
use std::sync::Arc;

use fastant::Instant;
use goose_bench::BenchError;
use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_io::CoalesceOptions;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanMode;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetEncodeReport;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use goose_io::SinkCommitSummary;
use goose_io::StreamingParquetWriter;
use goose_io::discover_parquet_files;
use goose_ir::ScalarValue;
use goose_vector::RowVector;
use serde::Serialize;

use super::dir_parquet_bytes_and_count;
use super::peak_rss_mib;
use super::rows_from_sql_output;
use super::run_query_median;

#[derive(Debug, Serialize)]
pub(super) struct DownstreamQueryResult {
    pub(super) id: String,
    pub(super) median_ms: f64,
    pub(super) speedup_vs_naive: f64,
    pub(super) exact_match: bool,
    pub(super) output_rows: usize,
}

#[derive(Debug, Serialize)]
pub(super) struct ModeBenchResult {
    pub(super) mode: String,
    pub(super) write_ms: f64,
    pub(super) rows_written: u64,
    pub(super) files_written: u64,
    pub(super) bytes_written: u64,
    pub(super) size_mb: f64,
    pub(super) ratio_vs_naive: f64,
    pub(super) size_reduction_pct: f64,
    pub(super) write_throughput_mb_s: f64,
    pub(super) rows_per_sec: f64,
    pub(super) peak_rss_mib: f64,
    pub(super) downstream_queries: Vec<DownstreamQueryResult>,
    pub(super) s3_dq1_ms: f64,
    pub(super) s3_dq1_bytes: u64,
    pub(super) sample_encode_report: Option<ParquetEncodeReport>,
}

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
        "COPY ({WORKLOAD_A_SELECT}) TO '{}' WITH (FORMAT PARQUET, PROFILE '{profile_name}', OVERWRITE TRUE)",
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

pub(super) fn run_workload_a(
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
