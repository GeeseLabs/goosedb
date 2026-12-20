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

use goose_io::IcebergTableMetadata;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;

use crate::prelude::*;
use crate::test_dir::TestDir;

fn current_snapshot_id(table_dir: &Path) -> i64 {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver: u64 = hint.trim().parse().unwrap();
    let path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    IcebergTableMetadata::load_from_file(&path)
        .unwrap()
        .current_snapshot_id
        .unwrap()
}

fn query_single_i64(ctx: &mut SessionContext, sql: &str) -> i64 {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected query rows");
    };
    let mut vals = Vec::new();
    for batch in batches {
        let col = batch.column(0);
        for row in 0..batch.num_rows {
            match col.get_scalar(row) {
                ScalarValue::Int64(v) => vals.push(v),
                ScalarValue::Decimal128(v, _, 0) => vals.push(v as i64),
                other => panic!("expected integer scalar, got {other:?}"),
            }
        }
    }
    assert_eq!(vals.len(), 1, "expected 1 row from {sql}, got {vals:?}");
    vals[0]
}

#[test]
fn sql_iceberg_diff_end_to_end_and_pure_replace() {
    let dir = TestDir::new("iceberg_diff_sql");
    let tbl_dir = dir.path().join("events");
    let loc = tbl_dir.to_string_lossy().replace('\'', "''");
    let mut ctx = SessionContext::new();

    // S1: 2 rows (sum = 30)
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE events (id BIGINT, val BIGINT) USING ICEBERG LOCATION '{loc}'; \
         INSERT INTO events VALUES (1, 10), (2, 20)"
    ))
    .unwrap();
    let s1 = current_snapshot_id(&tbl_dir);

    // S2: append 2 rows (sum = 100)
    ctx.execute_etl_sql("INSERT INTO events VALUES (3, 30), (4, 40)")
        .unwrap();
    let s2 = current_snapshot_id(&tbl_dir);

    // S3: overwrite with 2 rows (sum = 120)
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 2::BIGINT AS id, 20::BIGINT AS val UNION ALL SELECT 5::BIGINT, 100::BIGINT) \
         TO '{loc}' (FORMAT ICEBERG, MODE 'overwrite')"
    ))
    .unwrap();
    let s3 = current_snapshot_id(&tbl_dir);

    // 1. Initial load via positional NULL -> S1.
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!("SELECT SUM(val * _weight) FROM iceberg_diff('{loc}', NULL, {s1})")
        ),
        30
    );

    // 2. Named args S1 -> S2 (delta = +70).
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!(
                "SELECT SUM(val * _weight) FROM iceberg_diff('{loc}', from_snapshot_id => {s1}, to_snapshot_id => {s2})"
            )
        ),
        70
    );

    // 3. Omitted to_snapshot_id defaults to current snapshot (S3): delta from S1 = 120 - 30 = +90.
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!("SELECT SUM(val * _weight) FROM iceberg_diff('{loc}', {s1})")
        ),
        90
    );

    // 4. Filter pushdown on `_weight` (added rows only between S2 and S3 -> 20 + 100 = 120).
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!("SELECT SUM(val) FROM iceberg_diff('{loc}', {s2}, {s3}) WHERE _weight = 1")
        ),
        120
    );
    // Deleted rows only between S2 and S3 -> 10 + 20 + 30 + 40 = 100.
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!("SELECT SUM(val) FROM iceberg_diff('{loc}', {s2}, {s3}) WHERE _weight = -1")
        ),
        100
    );

    // 5. Append one more file then run OPTIMIZE TABLE (creates a pure replace snapshot S5).
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 6::BIGINT AS id, 50::BIGINT AS val) TO '{loc}' (FORMAT ICEBERG, MODE 'append')"
    ))
    .unwrap();
    let s4 = current_snapshot_id(&tbl_dir);
    ctx.execute_etl_sql(&format!("OPTIMIZE TABLE '{loc}'"))
        .unwrap();
    let s5 = current_snapshot_id(&tbl_dir);
    assert_ne!(s5, s4);

    // Pure replace S4 -> S5 emits 0 rows.
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!("SELECT COUNT(*) FROM iceberg_diff('{loc}', {s4}, {s5})")
        ),
        0
    );
    // Mixed S3 -> S5 (append + replace) preserves exact delta (+50).
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!("SELECT SUM(val * _weight) FROM iceberg_diff('{loc}', {s3}, {s5})")
        ),
        50
    );

    // 6. Compound synthetic + data column predicates (`_weight`, `_file LIKE`, `_pos`) + LIMIT.
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!(
                "SELECT id FROM iceberg_diff('{loc}', {s2}, {s3}) \
                 WHERE _weight = -1 AND id > 2 ORDER BY id LIMIT 1"
            )
        ),
        3
    );
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!(
                "SELECT COUNT(*) FROM (\
                   SELECT id FROM iceberg_diff('{loc}', {s2}, {s3}) \
                   WHERE _file LIKE '%.parquet' AND _pos >= 1 LIMIT 2\
                 ) t"
            )
        ),
        2
    );

    // 7. Identical snapshots (`from == to`) return 0 rows cleanly.
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!("SELECT COUNT(*) FROM iceberg_diff('{loc}', {s2}, {s2})")
        ),
        0
    );

    // 8. Empty Iceberg table (zero snapshots): `from => NULL` returns 0 rows; non-NULL `from`
    // fails closed with InvalidSql.
    let empty_dir = dir.path().join("empty_events");
    let empty_loc = empty_dir.to_string_lossy().replace('\'', "''");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE empty_events (id BIGINT, val BIGINT) USING ICEBERG LOCATION '{empty_loc}'"
    ))
    .unwrap();
    assert_eq!(
        query_single_i64(
            &mut ctx,
            &format!("SELECT COUNT(*) FROM iceberg_diff('{empty_loc}', NULL)")
        ),
        0
    );
    let empty_err = ctx
        .execute_etl_sql(&format!("SELECT * FROM iceberg_diff('{empty_loc}', 12345)"))
        .unwrap_err();
    assert_eq!(empty_err.code, ErrorCode::InvalidSql);

    // 9. Negative SQL validation: reversed snapshots, negative snapshot ID, unknown arg.
    for bad_sql in [
        format!("SELECT * FROM iceberg_diff('{loc}', {s2}, {s1})"),
        format!("SELECT * FROM iceberg_diff('{loc}', -1, {s1})"),
        format!("SELECT * FROM iceberg_diff('{loc}', bogus => 1)"),
    ] {
        let err = ctx.execute_etl_sql(&bad_sql).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::InvalidSql,
            "expected error for {bad_sql}"
        );
    }
}
