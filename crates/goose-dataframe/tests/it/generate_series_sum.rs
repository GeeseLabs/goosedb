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

//! Focused coverage for the `generate_series` table source and the ungrouped
//! `SUM(int64)` accumulator it feeds. Every assertion runs the same SQL through
//! the DataFrame API so the range fill and the signed 128-bit sum are exercised
//! exactly as the engine executes them.

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;

fn collect(config: &ExecutionConfig, sql: &str) -> Result<Vec<ScalarValue>, (ErrorCode, String)> {
    let db = Database::from_context(SessionContext::with_config(config.clone()));
    let (batches, _) = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("query build failed ({sql}): {e}"))
        .collect_with_profile()
        .map_err(|e| (e.code, e.message.clone()))?;
    let mut rows = Vec::new();
    for batch in &batches {
        let dense = batch.compact();
        for r in 0..dense.num_rows {
            rows.push(
                (0..dense.columns.len())
                    .map(|c| dense.columns[c].get_scalar(r))
                    .collect(),
            );
        }
    }
    assert_eq!(rows.len(), 1, "expected exactly one row for {sql}");
    Ok(rows.pop().unwrap())
}

fn scalar(config: &ExecutionConfig, sql: &str) -> ScalarValue {
    let row = collect(config, sql).unwrap_or_else(|(code, msg)| panic!("{sql}: {code:?} {msg}"));
    assert_eq!(row.len(), 1, "expected one column for {sql}");
    row.into_iter().next().unwrap()
}

fn overflow(config: &ExecutionConfig, sql: &str) {
    let (code, msg) = collect(config, sql).expect_err("expected overflow for {sql}");
    assert_eq!(code, ErrorCode::Overflow, "{sql}: {msg}");
}

fn configs() -> Vec<ExecutionConfig> {
    vec![
        ExecutionConfig::default().with_num_drivers(1),
        ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(257)
            .with_morsel_size(1024),
    ]
}

#[test]
fn generate_series_positive_negative_and_skipped_steps() {
    for cfg in &configs() {
        assert_eq!(
            scalar(
                cfg,
                "SELECT SUM(value) FROM generate_series(1, 10000) t(value)"
            ),
            ScalarValue::Int64(50_005_000),
        );
        assert_eq!(
            scalar(
                cfg,
                "SELECT SUM(value) FROM generate_series(10000, 1, -1) t(value)"
            ),
            ScalarValue::Int64(50_005_000),
        );
        // 1 + 4 + 7 + ... + 10000 with 3334 terms.
        assert_eq!(
            scalar(
                cfg,
                "SELECT SUM(value) FROM generate_series(1, 10000, 3) t(value)"
            ),
            ScalarValue::Int64(16_671_667),
        );
        assert_eq!(
            scalar(
                cfg,
                "SELECT SUM(value) FROM generate_series(10000, 1, -3) t(value)"
            ),
            ScalarValue::Int64(16_671_667),
        );
    }
}

#[test]
fn generate_series_empty_and_single_element() {
    for cfg in &configs() {
        assert_eq!(
            scalar(cfg, "SELECT SUM(value) FROM generate_series(1, 0) t(value)"),
            ScalarValue::Null(goose_ir::DataType::Int64),
        );
        assert_eq!(
            scalar(cfg, "SELECT SUM(value) FROM generate_series(5, 5) t(value)"),
            ScalarValue::Int64(5),
        );
        assert_eq!(
            scalar(
                cfg,
                "SELECT COUNT(value) FROM generate_series(5, 4) t(value)"
            ),
            ScalarValue::Int64(0),
        );
    }
}

#[test]
fn generate_series_boundaries_near_i64_limits() {
    for cfg in &configs() {
        assert_eq!(
            scalar(
                cfg,
                "SELECT COUNT(value) FROM generate_series(9223372036854775800, 9223372036854775807) t(value)"
            ),
            ScalarValue::Int64(8),
        );
        let row = collect(
            cfg,
            "SELECT MIN(value), MAX(value) FROM generate_series(-9223372036854775808, -9223372036854775800) t(value)",
        )
        .unwrap();
        assert_eq!(
            row,
            vec![
                ScalarValue::Int64(i64::MIN),
                ScalarValue::Int64(-9_223_372_036_854_775_800),
            ]
        );
        // A negative-step inclusive series crossing the sign boundary stays exact.
        assert_eq!(
            scalar(
                cfg,
                "SELECT SUM(value) FROM generate_series(5, -5, -1) t(value)"
            ),
            ScalarValue::Int64(0),
        );
    }
}

#[test]
fn generate_series_multi_driver_matches_serial() {
    let sql = "SELECT SUM(value), COUNT(value), MIN(value), MAX(value) FROM generate_series(1, 300000) t(value)";
    let expected = vec![
        ScalarValue::Int64(45_000_150_000),
        ScalarValue::Int64(300_000),
        ScalarValue::Int64(1),
        ScalarValue::Int64(300_000),
    ];
    let serial = ExecutionConfig::default().with_num_drivers(1);
    let parallel = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(1024)
        .with_morsel_size(4096);
    assert_eq!(collect(&serial, sql).unwrap(), expected);
    assert_eq!(collect(&parallel, sql).unwrap(), expected);
}

#[test]
fn sum_int64_skips_nulls() {
    // Every third value is NULL; the reference skips those rows.
    let sql = "SELECT SUM(CASE WHEN value % 3 = 0 THEN NULL ELSE value END) \
               FROM generate_series(1, 9999) t(value)";
    let expected: i64 = (1..=9999).filter(|v| v % 3 != 0).sum();
    for cfg in &configs() {
        assert_eq!(scalar(cfg, sql), ScalarValue::Int64(expected));
    }
}

#[test]
fn sum_int64_selection_vector() {
    let sql = "SELECT SUM(value) FROM generate_series(1, 100000) t(value) WHERE value % 7 = 0";
    let expected: i64 = (1..=100_000).filter(|v| v % 7 == 0).sum();
    for cfg in &configs() {
        assert_eq!(scalar(cfg, sql), ScalarValue::Int64(expected));
    }
}

#[test]
fn sum_int64_overflow_errors_but_wraparound_stays_exact() {
    for cfg in &configs() {
        // The running total exceeds i64::MAX even though each term is in range.
        overflow(
            cfg,
            "SELECT SUM(value) FROM generate_series(9223372036854775806, 9223372036854775807) t(value)",
        );
        overflow(
            cfg,
            "SELECT SUM(value) FROM generate_series(-9223372036854775808, -9223372036854775806) t(value)",
        );
        // A two-element series spanning half the signed range and a three-value
        // VALUES input spanning almost the whole signed range stay exact without
        // tripping the finalize overflow check.
        assert_eq!(
            scalar(
                cfg,
                "SELECT SUM(value) FROM generate_series(-4611686018427387903, 4611686018427387902, 9223372036854775805) t(value)"
            ),
            ScalarValue::Int64(-1),
        );
        assert_eq!(
            scalar(
                cfg,
                "SELECT SUM(value) FROM (VALUES (9223372036854775807), (-9223372036854775808)) t(value)"
            ),
            ScalarValue::Int64(-1),
        );
    }
}

#[test]
fn sum_int64_multi_batch_and_tiny_morsels() {
    let sql = "SELECT SUM(value) FROM generate_series(-500000, 500000) t(value)";
    for cfg in &[
        ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(64),
        ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(1)
            .with_morsel_size(3),
    ] {
        assert_eq!(scalar(cfg, sql), ScalarValue::Int64(0));
    }
}
