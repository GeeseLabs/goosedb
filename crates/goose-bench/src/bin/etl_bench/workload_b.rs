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

//! Workload B: Iceberg v3 CTAS + Re-Query + INSERT APPEND + Time-Travel + v2 Compat.

use std::path::Path;

use fastant::Instant;
use goose_bench::BenchError;
use goose_lakehouse::IcebergTableSource;
use goose_session::SessionContext;
use serde::Serialize;

use crate::extract_count_and_sum;
use crate::rows_from_sql_output;

#[derive(Debug, Serialize)]
pub(crate) struct WorkloadBReport {
    pub(crate) ctas_ms: f64,
    pub(crate) insert_append_ms: f64,
    pub(crate) iceberg_format_version: u8,
    pub(crate) snap1_id: i64,
    pub(crate) snap2_id: i64,
    pub(crate) next_row_id: i64,
    pub(crate) rows_1993: i64,
    pub(crate) revenue_1993: i64,
    pub(crate) rows_combined: i64,
    pub(crate) revenue_combined: i64,
    pub(crate) time_travel_snap1_exact: bool,
    pub(crate) v2_compat_format_version: u8,
    pub(crate) v2_compat_exact: bool,
}

pub(crate) fn run_workload_b(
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
         TO '{}' WITH (FORMAT ICEBERG, FORMAT_VERSION 2, PROFILE 'balanced', OVERWRITE TRUE)",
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
