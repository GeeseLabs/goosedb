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

//! Running aggregates over one ordering key run as a prefix scan. Each query
//! must return the same rows, or the same error, as the generic frame
//! evaluation it replaces, on one and four drivers.

use std::sync::Arc;

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;

const ROWS: i64 = 20_000;

fn run(config: &ExecutionConfig, sql: &str) -> Result<Vec<Vec<ScalarValue>>, ErrorCode> {
    let db: Arc<Database> = Database::from_context(SessionContext::with_config(config.clone()));
    let (batches, _) = db
        .query(sql, &[])
        .and_then(|stream| stream.collect_with_profile())
        .map_err(|e| e.code)?;
    let mut rows = Vec::new();
    for batch in &batches {
        let dense = batch.compact();
        for r in 0..dense.num_rows {
            rows.push(dense.columns.iter().map(|c| c.get_scalar(r)).collect());
        }
    }
    Ok(rows)
}

/// `v` is unique and orders every result; `k` has duplicates and NULLs.
fn input() -> String {
    format!(
        "SELECT value AS v,
                CASE WHEN value % 13 = 0 THEN NULL ELSE value % 97 END AS k,
                CASE WHEN value % 11 = 0 THEN NULL ELSE value - 7000 END AS x,
                CAST(value % 1000 AS INT) AS i,
                CAST(value AS DOUBLE) * 0.5 AS f,
                CAST(value AS DECIMAL(12, 2)) / 4 AS d,
                value % 3 AS p,
                CASE WHEN value % 17 = 0 THEN NULL ELSE CAST(value AS UBIGINT) END AS u
         FROM generate_series(1, {ROWS}) t(value)"
    )
}

fn cases() -> Vec<String> {
    let t = input();
    let windows = [
        // The issue's shape: one unique key in input order, either direction.
        "SUM(v) OVER (ORDER BY v)",
        "SUM(v) OVER (ORDER BY v DESC)",
        "SUM(x) OVER (ORDER BY v)",
        // Peers share a RANGE frame; NULL keys sort as one peer group.
        "SUM(x) OVER (ORDER BY k)",
        "SUM(x) OVER (ORDER BY k DESC NULLS LAST)",
        "SUM(x) OVER (ORDER BY k NULLS FIRST)",
        "COUNT(x) OVER (ORDER BY k)",
        "COUNT(*) OVER (ORDER BY k)",
        "AVG(x) OVER (ORDER BY k)",
        // ROWS frames over a unique key.
        "SUM(x) OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        "COUNT(x) OVER (ORDER BY v DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        // Argument types.
        "SUM(i) OVER (ORDER BY v)",
        "SUM(u) OVER (ORDER BY k)",
        "SUM(u) OVER (ORDER BY v DESC)",
        "SUM(f) OVER (ORDER BY k)",
        "AVG(f) OVER (ORDER BY v)",
        "SUM(d) OVER (ORDER BY k)",
        "AVG(d) OVER (ORDER BY v DESC)",
        // Order keys other than the argument, and partitions.
        "SUM(v) OVER (ORDER BY i, v)",
        "SUM(v) OVER (ORDER BY f DESC)",
        "SUM(x) OVER (PARTITION BY p ORDER BY v)",
        "SUM(x) OVER (PARTITION BY p ORDER BY k)",
    ];
    let mut sql: Vec<String> = windows
        .iter()
        .map(|w| format!("SELECT v, {w} AS w FROM ({t}) ORDER BY v"))
        .collect();
    sql.push(format!(
        "SELECT v, SUM(x) OVER (ORDER BY k) AS a, COUNT(*) OVER (ORDER BY k) AS b,
                AVG(i) OVER (ORDER BY k) AS c
         FROM ({t}) ORDER BY v"
    ));
    sql.push(format!(
        "SELECT MAX(w), MIN(w) FROM (SELECT SUM(v) OVER (ORDER BY v) AS w FROM ({t}))"
    ));
    sql
}

/// Shuffled keys over at least the parallel radix threshold. `s` puts about 2,570
/// rows with keys 0..=256 in one radix bucket: more than the comparison-sort cutoff,
/// with a minimum and maximum that share their low byte.
fn shuffled_cases() -> Vec<String> {
    let t = "SELECT value AS v,
                    (value * 7919) % 40009 AS u,
                    CASE WHEN (value * 7919) % 40009 <= 2570 THEN (value * 7919) % 40009 % 257
                         ELSE 100258 + (value * 7919) % 19743 END AS s,
                    (value * 7919) % 40009 - 20000 AS x
             FROM generate_series(1, 40008) t(value)";
    [
        "SUM(x) OVER (ORDER BY u)",
        "SUM(x) OVER (ORDER BY u DESC)",
        "SUM(x) OVER (ORDER BY s)",
        "COUNT(*) OVER (ORDER BY s DESC)",
        "AVG(x) OVER (ORDER BY s ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        "ROW_NUMBER() OVER (ORDER BY u)",
        "RANK() OVER (ORDER BY s)",
        "MIN(x) OVER (ORDER BY s)",
    ]
    .iter()
    .map(|w| format!("SELECT v, {w} AS w FROM ({t}) ORDER BY v"))
    .collect()
}

#[test]
fn prefix_scan_matches_generic_frames() {
    check(&cases(), &[(1, 1024), (4, 64)]);
}

#[test]
fn prefix_sum_overflow() {
    let sql = format!(
        "SELECT v, SUM(v + 9223372036854000000) OVER (ORDER BY v) AS w FROM ({}) ORDER BY v",
        input()
    );
    for (drivers, batch) in [(1, 1024), (4, 64)] {
        let config = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(batch);
        assert_eq!(run(&config, &sql).unwrap_err(), ErrorCode::Overflow);
        let generic = config
            .with_disabled_fast_paths(FastPathSet::default().with(FastPath::WindowPrefixScan));
        assert_eq!(run(&generic, &sql).unwrap_err(), ErrorCode::Overflow);
    }
}

#[test]
fn parallel_radix_sort_matches_comparison_sort() {
    check(&shuffled_cases(), &[(4, 1024), (8, 4096)]);
}

fn check(queries: &[String], configs: &[(usize, usize)]) {
    for &(drivers, batch_size) in configs {
        let prefix = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(batch_size);
        let generic = prefix
            .clone()
            .with_disabled_fast_paths(FastPathSet::default().with(FastPath::WindowPrefixScan));
        for sql in queries {
            let expected = run(&generic, sql);
            let actual = run(&prefix, sql);
            match (&expected, &actual) {
                (Ok(e), Ok(a)) => {
                    assert_eq!(e.len(), a.len(), "row count, drivers={drivers}: {sql}");
                    for (row, (e, a)) in e.iter().zip(a).enumerate() {
                        assert_eq!(e, a, "row {row}, drivers={drivers}: {sql}");
                    }
                }
                _ => panic!("drivers={drivers}: {sql}\ngeneric: {expected:?}\nprefix: {actual:?}"),
            }
        }
        assert!(
            prefix
                .fast_paths
                .selections()
                .count(FastPath::WindowPrefixScan)
                > 0,
            "the prefix scan never ran with {drivers} drivers"
        );
        assert_eq!(
            generic
                .fast_paths
                .selections()
                .count(FastPath::WindowPrefixScan),
            0
        );
    }
}
