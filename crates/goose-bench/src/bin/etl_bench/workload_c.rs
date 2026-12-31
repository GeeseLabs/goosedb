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

//! Workload C: Hive PARTITION BY (d_year) ETL + Partition Pruning Verification.

use std::path::Path;

use fastant::Instant;
use goose_bench::BenchError;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::discover_parquet_files;
use goose_session::SessionContext;
use serde::Serialize;

use crate::extract_count_and_sum;
use crate::rows_from_sql_output;
use crate::run_query_median;

#[derive(Debug, Serialize)]
pub(crate) struct WorkloadCReport {
    pub(crate) write_ms: f64,
    pub(crate) rows_written: u64,
    pub(crate) files_written: u64,
    pub(crate) bytes_written: u64,
    pub(crate) partition_dirs_found: Vec<String>,
    pub(crate) total_files: usize,
    pub(crate) pruned_files: usize,
    pub(crate) total_row_groups: usize,
    pub(crate) pruned_row_groups: usize,
    pub(crate) requery_ms: f64,
    pub(crate) exact_match: bool,
}

pub(crate) fn run_workload_c(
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
         TO '{}' WITH (FORMAT PARQUET, PROFILE 'balanced', OVERWRITE TRUE, PARTITION_BY (d_year))",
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
