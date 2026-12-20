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

//! Compare planning with and without pre-plan filter sampling on local Parquet.
//!
//! ```text
//! micro-sample gen <dir> <fact-rows> <tpch-sf>
//! micro-sample run <dir> synthetic|tpch [reps] [query numbers...]
//! ```
//!
//! Each query runs in a fresh session per mode so sampling is measured cold.
//! The report prints one JSON object per query and mode.
use std::error::Error;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_io::workspace::TrustPosture;
use goose_ir::ScalarValue;
use goose_test_utils::comparison::canonical_text;
use serde_json::json;

type Res<T> = Result<T, Box<dyn Error>>;

const SYNTHETIC_TABLES: [&str; 3] = ["f", "g", "d"];

/// Fact `f`: `a`/`b` are the same `i % 100` under a bijection and `x`/`y`/`z`
/// all equal `i % 10`, so conjunctions over them are fully correlated. `gk`
/// fans out 250 ways into `g`; `dk` and `g.dk` reference the dimension `d`.
fn synthetic_sql(dir: &Path, fact_rows: u64) -> Vec<String> {
    let fact = format!(
        "COPY (SELECT i AS id, i % 100 AS a, (i % 100) * 7 % 100 AS b, i % 10 AS x, \
         i % 10 AS y, i % 10 AS z, i % 4000 AS gk, (i * 7) % 100000 AS dk, \
         'item-' || CAST(i % 1000 AS VARCHAR) AS s FROM range(0, {fact_rows}) t(i)) TO '{}'",
        dir.join("f.parquet").display()
    );
    let bridge = format!(
        "COPY (SELECT j AS id, j % 4000 AS gk, CAST(floor(j / 10) AS BIGINT) % 100000 AS dk FROM range(0, 1000000) t(j)) TO '{}'",
        dir.join("g.parquet").display()
    );
    let dim = format!(
        "COPY (SELECT k AS id, k % 100 AS flag, 'name-' || CAST(k AS VARCHAR) AS name \
         FROM range(0, 100000) t(k)) TO '{}'",
        dir.join("d.parquet").display()
    );
    vec![fact, bridge, dim]
}

/// Single-table probes measure scan estimates; joins measure plan choice.
const SYNTHETIC_QUERIES: [(&str, &str); 9] = [
    ("probe_corr2", "SELECT * FROM f WHERE a = 3 AND b = 21"),
    ("probe_anti2", "SELECT * FROM f WHERE a = 3 AND b = 22"),
    (
        "probe_corr3",
        "SELECT * FROM f WHERE x = 3 AND y = 3 AND z = 3",
    ),
    ("probe_like", "SELECT * FROM f WHERE s LIKE '%-42%'"),
    ("probe_expr", "SELECT * FROM f WHERE a + b = 24"),
    (
        "chain_fanout",
        "SELECT COUNT(*), SUM(d.flag) FROM f JOIN g ON f.gk = g.gk JOIN d ON g.dk = d.id \
         WHERE f.a = 3 AND f.b = 21 AND d.flag < 20",
    ),
    (
        "build_side",
        "SELECT COUNT(*), SUM(LENGTH(f.s)), MAX(d.name) FROM f JOIN d ON f.dk = d.id \
         WHERE f.x = 3 AND f.y = 3 AND f.z = 3",
    ),
    (
        "star_3way",
        "SELECT d.flag, COUNT(*) FROM f JOIN d ON f.dk = d.id JOIN g ON g.dk = d.id \
         WHERE f.x = 3 AND f.y = 3 AND f.z = 3 AND g.gk < 400 GROUP BY d.flag ORDER BY d.flag",
    ),
    (
        "anti_join",
        "SELECT COUNT(*) FROM f JOIN g ON f.gk = g.gk JOIN d ON f.dk = d.id \
         WHERE f.a = 3 AND f.b = 22 AND d.flag < 50",
    ),
];

fn session(dir: &Path, tables: &[&str]) -> Res<SessionContext> {
    let mut ctx = SessionContext::with_config(ExecutionConfig::default());
    for table in tables {
        ctx.register_parquet_dir(*table, dir.join(format!("{table}.parquet")))?;
    }
    Ok(ctx)
}

fn checksum(batches: &[goose_vector::RowVector]) -> (usize, String) {
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch.compact();
        for row in 0..batch.num_rows {
            let cells: Vec<String> = (0..batch.columns.len())
                .map(|c| match batch.column(c).get_scalar(row) {
                    // Lossless: a float that changes with the plan changes the checksum.
                    float @ (ScalarValue::Float64(_) | ScalarValue::Float32(_)) => {
                        format!("{}::{}", canonical_text(&float), float.data_type())
                    }
                    other => format!("{other:?}"),
                })
                .collect();
            rows.push(cells.join("|"));
        }
    }
    rows.sort_unstable();
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in rows.join("\n").bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    (rows.len(), format!("{hash:016x}"))
}

/// Physical plan shape without estimates, so only operator and input order differ.
fn plan_shape(ctx: &mut SessionContext, sql: &str) -> Res<String> {
    let SqlOutput::Explain(text) = ctx.execute_etl_sql(&format!("EXPLAIN {sql}"))? else {
        return Err("EXPLAIN returned rows".into());
    };
    let mut shape = String::with_capacity(text.len());
    for c in text.chars() {
        match (c.is_ascii_digit() || c == '.', shape.ends_with('#')) {
            (true, true) => {}
            (true, false) => shape.push('#'),
            (false, _) => shape.push(c),
        }
    }
    Ok(shape)
}

fn measure(dir: &Path, tables: &[&str], name: &str, sql: &str, reps: usize) -> Res<()> {
    let mut out = std::io::stdout().lock();
    for sampling in [false, true] {
        let mut ctx = session(dir, tables)?;
        let samples = if sampling {
            ctx.collect_filter_samples_for_sql(sql)?
        } else {
            Vec::new()
        };
        let start = fastant::Instant::now();
        let plan = ctx.query_logical_plan(sql)?;
        let estimated_rows =
            goose_ir::stats::cardinality::estimate_cardinality(&plan, Some(&ctx)).est_rows;
        let _ = ctx.physical_query_plan(&plan)?;
        let plan_ms = start.elapsed().as_secs_f64() * 1e3;
        let sample_ms: f64 = samples.iter().map(|s| s.elapsed_nanos as f64 / 1e6).sum();
        let shape = plan_shape(&mut ctx, sql)?;
        let (_, summary) = ctx.assess_join_estimates(sql, true)?;
        let SqlOutput::Explain(analyzed) =
            ctx.execute_etl_sql(&format!("EXPLAIN ANALYZE {sql}"))?
        else {
            return Err("EXPLAIN ANALYZE returned rows".into());
        };
        let mut walls = Vec::new();
        let mut peak = 0;
        let mut result = (0, String::new());
        for _ in 0..reps.max(1) {
            let start = fastant::Instant::now();
            let (batches, profile) = ctx.execute_logical_plan(plan.clone())?;
            walls.push(start.elapsed().as_secs_f64() * 1e3);
            peak = peak.max(profile.peak_memory_bytes);
            result = checksum(&batches);
        }
        walls.sort_by(f64::total_cmp);
        let summary = summary.unwrap_or_default();
        let sampled: Vec<_> = samples
            .iter()
            .map(|s| {
                json!({"table": s.table, "predicate": s.predicate, "ms": s.elapsed_nanos as f64 / 1e6,
                       "source_rows": s.sample.source_rows, "surviving_rows": s.sample.surviving_rows,
                       "sampled_rows": s.sample.sampled_rows, "sampled_bytes": s.sample.sampled_bytes, "matched_rows": s.sample.matched_rows,
                       "fraction": s.sample.fraction})
            })
            .collect();
        serde_json::to_writer(
            &mut out,
            &json!({
                "query": name, "sampling": sampling, "plan_ms": plan_ms, "sample_ms": sample_ms,
                "samples": sampled, "root_estimate": estimated_rows, "rows": result.0,
                "checksum": result.1, "max_q_error": summary.max_q_error,
                "matched_operators": summary.matched, "wall_ms_median": walls[walls.len() / 2],
                "wall_ms_min": walls[0], "peak_memory_bytes": peak, "plan": shape,
                "analyzed": analyzed,
            }),
        )?;
        writeln!(out)?;
        out.flush()?;
    }
    Ok(())
}

fn generate(dir: &Path, fact_rows: u64, sf: &str) -> Res<()> {
    std::fs::create_dir_all(dir.join("synthetic"))?;
    std::fs::create_dir_all(dir.join("tpch"))?;
    let mut ctx = SessionContext::new();
    for sql in synthetic_sql(&dir.join("synthetic"), fact_rows) {
        ctx.execute_etl_sql(&sql)?;
    }
    ctx.apply_workspace_text(
        &format!(
            r#"[catalogs.gen]
type="sample"
dataset="tpch"
sf={sf}"#
        ),
        TrustPosture::TrustedHost,
    )?;
    for table in goose_sample::sample_dataset_tables("tpch")? {
        let path = dir.join("tpch").join(format!("{table}.parquet"));
        ctx.execute_etl_sql(&format!(
            "COPY (SELECT * FROM gen.{table}) TO '{}'",
            path.display()
        ))?;
    }
    Ok(())
}

fn main() -> Res<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["gen", dir, rows, sf] => generate(Path::new(dir), rows.parse()?, sf),
        ["run", dir, suite, rest @ ..] => {
            let reps = rest.first().map_or(Ok(3), |r| r.parse())?;
            let picked: Vec<i32> = rest.iter().skip(1).map(|q| q.parse()).collect::<Result<_, _>>()?;
            let dir = PathBuf::from(dir);
            if *suite == "synthetic" {
                for (name, sql) in SYNTHETIC_QUERIES {
                    measure(&dir.join("synthetic"), &SYNTHETIC_TABLES, name, sql, reps)?;
                }
                return Ok(());
            }
            let tables = goose_sample::sample_dataset_tables("tpch")?;
            let queries: Vec<i32> = if picked.is_empty() { (1..=22).collect() } else { picked };
            for q in queries {
                let sql = goose_sample::lookup_sample_query("tpch", q)?;
                measure(&dir.join("tpch"), tables, &format!("q{q:02}"), sql, reps)?;
            }
            Ok(())
        }
        _ => Err("usage: micro-sample gen <dir> <fact-rows> <tpch-sf> | run <dir> synthetic|tpch [reps] [queries...]".into()),
    }
}
