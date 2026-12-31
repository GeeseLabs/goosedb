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

mod workload_a;
mod workload_b;
mod workload_c;

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_bench::BenchError;
use goose_bench::next_arg;
use goose_bench::parse_next_arg;
use goose_bench::ssb::open_ssb_context;
use goose_bench::stats::median_f64;
use goose_bench::write_json_pretty;
use goose_exec::ExecutionConfig;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_lakehouse::discover_parquet_files;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use serde::Serialize;
use workload_a::ModeBenchResult;
use workload_a::run_workload_a;
use workload_b::WorkloadBReport;
use workload_b::run_workload_b;
use workload_c::WorkloadCReport;
use workload_c::run_workload_c;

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

fn parse_args(host: &GlobalContext) -> exn::Result<Args, BenchError> {
    let mut sf: usize = 1;
    let mut data_dir: Option<PathBuf> = None;
    let mut out_dir: Option<PathBuf> = None;
    let mut threads: usize = host.available_parallelism().min(16);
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
// Shared Dataset & Query Helpers
// =============================================================================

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
    let median = median_f64(&times);
    Ok((median, last_rows))
}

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

fn main() -> exn::Result<(), BenchError> {
    let host = GlobalContext::builder_from_host().build();
    let args = parse_args(&host)?;
    let guard = TempDirGuard::new(args.out_dir.clone(), args.keep_out)?;

    let cfg = ExecutionConfig::for_host(&host)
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
        let report = FullEtlBenchReport {
            sf: args.sf,
            threads: args.threads,
            morsel_size: args.morsel_size,
            peak_rss_mib: final_rss,
            workload_a_modes: workload_a,
            workload_b_iceberg: workload_b,
            workload_c_partitioned: workload_c,
        };
        write_json_pretty(json_path, &report)?;
        println!("Wrote ETL benchmark JSON report to {}", json_path.display());
    }

    Ok(())
}
