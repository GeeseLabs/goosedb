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

//! Single-key decomposable `DISTINCT` aggregates over many distinct keys are
//! planned as a grouping on the key followed by plain aggregation. Results must
//! match the per-driver distinct sets they replace.

use std::collections::HashSet;

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_ir::ScalarValue;

const ROWS: i64 = 300_000;
const KEYS: i64 = 100_000;

fn collect_rows(config: &ExecutionConfig, sql: &str) -> Vec<Vec<ScalarValue>> {
    let db = Database::from_context(SessionContext::with_config(config.clone()));
    let (batches, _) = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"))
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("collect failed ({sql}): {e}"));
    batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| {
                    dense
                        .columns
                        .iter()
                        .map(|col| col.get_scalar(row))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn count(config: &ExecutionConfig, sql: &str) -> ScalarValue {
    let rows = collect_rows(config, sql);
    assert_eq!(rows.len(), 1, "one row expected for {sql}");
    assert_eq!(rows[0].len(), 1, "one column expected for {sql}");
    rows.into_iter().next().unwrap().into_iter().next().unwrap()
}

fn assert_scalars_match(actual: &[Vec<ScalarValue>], expected: &[Vec<ScalarValue>], ctx: &str) {
    assert_eq!(actual.len(), expected.len(), "row count mismatch ({ctx})");
    for (r, (a_row, e_row)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            a_row.len(),
            e_row.len(),
            "col count mismatch at row {r} ({ctx})"
        );
        for (c, (a, e)) in a_row.iter().zip(e_row.iter()).enumerate() {
            match (a, e) {
                (ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
                    let tol = 1e-9 * y.abs().max(1.0);
                    assert!(
                        (x - y).abs() <= tol,
                        "float mismatch at ({r},{c}): {x} vs {y} ({ctx})"
                    );
                }
                _ => assert_eq!(a, e, "value mismatch at ({r},{c}) ({ctx})"),
            }
        }
    }
}

#[test]
fn ungrouped_count_distinct_matches_distinct_sets() {
    let nullable = format!(
        "SELECT COUNT(DISTINCT v) FROM (
            SELECT CASE WHEN value % 7 = 0 THEN NULL ELSE value % {KEYS} END AS v
            FROM generate_series(1, {ROWS}) t(value)
        )"
    );
    let expected_nullable = (1..=ROWS)
        .filter(|v| v % 7 != 0)
        .map(|v| v % KEYS)
        .collect::<HashSet<_>>()
        .len() as i64;
    let empty = format!(
        "SELECT COUNT(DISTINCT value) FROM generate_series(1, {ROWS}) t(value) WHERE value < 0"
    );
    // (query, expected count, whether the estimate selects the grouped plan)
    let cases = [
        (nullable.as_str(), expected_nullable, true),
        (empty.as_str(), 0, true),
        (
            "SELECT COUNT(DISTINCT value) FROM generate_series(1, 300000) t(value)",
            ROWS,
            true,
        ),
        (
            "SELECT COUNT(DISTINCT value) FROM generate_series(1, 1000) t(value)",
            1000,
            false,
        ),
    ];
    for drivers in [1, 4] {
        let rewritten = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(1024);
        let generic = rewritten
            .clone()
            .with_disabled_fast_paths(FastPathSet::default().with(FastPath::AggPairCount));
        for (sql, expected, rewritten_plan) in cases {
            for config in [&rewritten, &generic] {
                let before = config.fast_paths.selections();
                assert_eq!(
                    count(config, sql),
                    ScalarValue::Int64(expected),
                    "drivers={drivers} sql={sql}"
                );
                let selected = config
                    .fast_paths
                    .selections()
                    .since(&before)
                    .contains(FastPath::AggPairCount);
                assert_eq!(
                    selected,
                    rewritten_plan && std::ptr::eq(config, &rewritten),
                    "drivers={drivers} sql={sql}"
                );
            }
        }
    }
}

#[test]
fn decomposable_distinct_aggregates_match_distinct_sets() {
    let sum_nullable = format!(
        "SELECT SUM(DISTINCT v) FROM (
            SELECT CASE WHEN value % 7 = 0 THEN NULL ELSE value % {KEYS} END AS v
            FROM generate_series(1, {ROWS}) t(value)
        )"
    );
    let sum_all_null = format!(
        "SELECT SUM(DISTINCT v), COUNT(DISTINCT v), AVG(DISTINCT v) FROM (
            SELECT CASE WHEN value < 0 THEN value ELSE NULL END AS v
            FROM generate_series(1, {ROWS}) t(value)
        )"
    );
    let sum_empty = format!(
        "SELECT SUM(DISTINCT value), AVG(DISTINCT value), STDDEV_SAMP(DISTINCT value)
         FROM generate_series(1, {ROWS}) t(value) WHERE value < 0"
    );
    let multi_same_key = format!(
        "SELECT COUNT(DISTINCT v), SUM(DISTINCT v), AVG(DISTINCT v), STDDEV_SAMP(DISTINCT v) FROM (
            SELECT value % {KEYS} AS v FROM generate_series(1, {ROWS}) t(value)
        )"
    );
    let filtered = format!(
        "SELECT SUM(DISTINCT value) FILTER (WHERE value % 3 = 0),
                COUNT(DISTINCT value) FILTER (WHERE value % 3 = 0)
         FROM generate_series(1, {ROWS}) t(value)"
    );
    let filtered_all_false = format!(
        "SELECT SUM(DISTINCT value) FILTER (WHERE value < 0)
         FROM generate_series(1, {ROWS}) t(value)"
    );
    let expr_key =
        format!("SELECT SUM(DISTINCT value + 1) FROM generate_series(1, {ROWS}) t(value)");
    let grouped_high_ndv = format!(
        "SELECT g, SUM(DISTINCT v), AVG(DISTINCT v) FROM (
            SELECT CASE WHEN value % 5 = 0 THEN NULL ELSE value % 4 END AS g,
                   CASE WHEN value % 4 = 3 THEN NULL ELSE value % {KEYS} END AS v
            FROM generate_series(1, {ROWS}) t(value)
        ) GROUP BY g ORDER BY g NULLS LAST"
    );
    let small_sum = "SELECT SUM(DISTINCT value) FROM generate_series(1, 1000) t(value)";
    let small_grouped_count = "SELECT value % 4 AS g, COUNT(DISTINCT value) FROM generate_series(1, 300000) t(value) GROUP BY value % 4 ORDER BY g";

    let cases = [
        (sum_nullable.as_str(), true),
        (sum_all_null.as_str(), true),
        (sum_empty.as_str(), true),
        (multi_same_key.as_str(), true),
        (filtered.as_str(), true),
        (filtered_all_false.as_str(), true),
        (expr_key.as_str(), true),
        (grouped_high_ndv.as_str(), true),
        (small_sum, false),
        (small_grouped_count, false),
    ];

    for drivers in [1, 4] {
        let rewritten = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(1024);
        let generic = rewritten
            .clone()
            .with_disabled_fast_paths(FastPathSet::default().with(FastPath::AggPairCount));
        for (sql, expect_selected) in cases {
            let before_rw = rewritten.fast_paths.selections();
            let actual = collect_rows(&rewritten, sql);
            let selected_rw = rewritten
                .fast_paths
                .selections()
                .since(&before_rw)
                .contains(FastPath::AggPairCount);
            assert_eq!(
                selected_rw, expect_selected,
                "selection mismatch drivers={drivers} sql={sql}"
            );

            let before_gen = generic.fast_paths.selections();
            let expected = collect_rows(&generic, sql);
            let selected_gen = generic
                .fast_paths
                .selections()
                .since(&before_gen)
                .contains(FastPath::AggPairCount);
            assert!(!selected_gen, "generic must not select AggPairCount");

            assert_scalars_match(&actual, &expected, &format!("drivers={drivers} sql={sql}"));
        }
    }
}
