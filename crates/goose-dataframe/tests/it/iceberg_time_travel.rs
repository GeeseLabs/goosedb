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
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_io::IcebergTableMetadata;
use goose_io::iceberg::expire_snapshots;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;

use crate::prelude::*;
use crate::test_dir::TestDir;

// 2026-01-01T00:00:00.000Z in UTC epoch milliseconds.
const BASE_TS_MS: u64 = 1_767_225_600_000;
const TS1_MS: u64 = BASE_TS_MS + 10_000; // 2026-01-01T00:00:10.000Z
const TS2_MS: u64 = BASE_TS_MS + 20_000; // 2026-01-01T00:00:20.000Z
const TS3_MS: u64 = BASE_TS_MS + 30_000; // 2026-01-01T00:00:30.000Z

fn fixed_ctx(ts_ms: u64) -> SessionContext {
    let global = GlobalContext::builder_from_host()
        .fixed_time(UNIX_EPOCH + Duration::from_millis(ts_ms))
        .build();
    SessionContext::new().with_global_context(global)
}

fn load_local_metadata(table_dir: &Path) -> IcebergTableMetadata {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver: u64 = hint.trim().parse().unwrap();
    let path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    IcebergTableMetadata::load_from_file(&path).unwrap()
}

fn query_pairs(ctx: &mut SessionContext, sql: &str) -> Vec<(i64, i64)> {
    let SqlOutput::Rows { batches, .. } = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|e| panic!("query failed:\nSQL: {sql}\nERR: {e}"))
    else {
        panic!("expected query rows for {sql}");
    };
    let mut rows = Vec::new();
    for batch in batches {
        let c0 = batch.column(0);
        let c1 = batch.column(1);
        for row in 0..batch.num_rows {
            let ScalarValue::Int64(a) = c0.get_scalar(row) else {
                panic!("expected Int64 col 0 in {sql}");
            };
            let ScalarValue::Int64(b) = c1.get_scalar(row) else {
                panic!("expected Int64 col 1 in {sql}");
            };
            rows.push((a, b));
        }
    }
    rows.sort_unstable();
    rows
}

#[test]
fn local_iceberg_for_version_and_timestamp_as_of_boundaries_and_expiry() {
    let dir = TestDir::new("iceberg_time_travel_local");
    let tbl_dir = dir.path().join("events");
    let loc = tbl_dir.to_string_lossy().replace('\'', "''");

    // S1 @ 2026-01-01T00:00:10.000Z: {(1, 10), (2, 20)}
    {
        let mut c1 = fixed_ctx(TS1_MS);
        c1.execute_etl_sql(&format!(
            "COPY (SELECT 1::BIGINT AS id, 10::BIGINT AS val UNION ALL SELECT 2::BIGINT, 20::BIGINT) \
             TO '{loc}' (FORMAT ICEBERG, MODE 'overwrite')"
        ))
        .unwrap();
    }
    let meta1 = load_local_metadata(&tbl_dir);
    let s1 = meta1.current_snapshot_id.unwrap();
    assert_eq!(
        meta1
            .resolve_snapshot(Some(s1))
            .unwrap()
            .unwrap()
            .timestamp_ms,
        TS1_MS as i64
    );

    // S2 @ 2026-01-01T00:00:20.000Z: {(1, 10), (2, 20), (3, 30)}
    {
        let mut c2 = fixed_ctx(TS2_MS);
        c2.execute_etl_sql(&format!(
            "COPY (SELECT 3::BIGINT AS id, 30::BIGINT AS val) \
             TO '{loc}' (FORMAT ICEBERG, MODE 'append')"
        ))
        .unwrap();
    }
    let meta2 = load_local_metadata(&tbl_dir);
    let s2 = meta2.current_snapshot_id.unwrap();
    assert_ne!(s2, s1);
    assert_eq!(
        meta2
            .resolve_snapshot(Some(s2))
            .unwrap()
            .unwrap()
            .timestamp_ms,
        TS2_MS as i64
    );

    // S3 @ 2026-01-01T00:00:30.000Z: overwrite -> {(1, 100), (4, 40)}
    {
        let mut c3 = fixed_ctx(TS3_MS);
        c3.execute_etl_sql(&format!(
            "COPY (SELECT 1::BIGINT AS id, 100::BIGINT AS val UNION ALL SELECT 4::BIGINT, 40::BIGINT) \
             TO '{loc}' (FORMAT ICEBERG, MODE 'overwrite')"
        ))
        .unwrap();
    }
    let meta3 = load_local_metadata(&tbl_dir);
    let s3 = meta3.current_snapshot_id.unwrap();
    assert_ne!(s3, s2);
    assert_eq!(
        meta3
            .resolve_snapshot(Some(s3))
            .unwrap()
            .unwrap()
            .timestamp_ms,
        TS3_MS as i64
    );

    let mut ctx = fixed_ctx(TS3_MS + 60_000); // statement time = 2026-01-01T00:01:30.000Z
    ctx.register_iceberg("events", &tbl_dir, None).unwrap();

    let rows_s1 = vec![(1, 10), (2, 20)];
    let rows_s2 = vec![(1, 10), (2, 20), (3, 30)];
    let rows_s3 = vec![(1, 100), (4, 40)];

    // 1. FOR VERSION AS OF & bare VERSION AS OF (named table, constant expression, path,
    //    read_iceberg).
    for (sql, expected) in [
        (
            format!("SELECT id, val FROM events FOR VERSION AS OF {s1}"),
            &rows_s1,
        ),
        (
            format!("SELECT id, val FROM events VERSION AS OF {s1}"),
            &rows_s1,
        ),
        (
            format!("SELECT id, val FROM events FOR VERSION AS OF ({s2} + 0)"),
            &rows_s2,
        ),
        (
            format!("SELECT id, val FROM events FOR VERSION AS OF {s3} AS latest"),
            &rows_s3,
        ),
        (
            format!("SELECT id, val FROM '{loc}' FOR VERSION AS OF {s1}"),
            &rows_s1,
        ),
        (
            format!("SELECT id, val FROM read_iceberg('{loc}') FOR VERSION AS OF {s2}"),
            &rows_s2,
        ),
    ] {
        assert_eq!(query_pairs(&mut ctx, &sql), *expected, "mismatch for {sql}");
    }

    // 2. FOR TIMESTAMP AS OF: exact commit boundaries, sub-millisecond boundary, between commits,
    //    timezone offset, arithmetic expression, CAST, CURRENT_TIMESTAMP, path, read_iceberg.
    for (sql, expected) in [
        // Exact commit boundaries.
        (
            "SELECT id, val FROM events FOR TIMESTAMP AS OF '2026-01-01T00:00:10.000Z'".to_owned(),
            &rows_s1,
        ),
        (
            "SELECT id, val FROM events FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:20'".to_owned(),
            &rows_s2,
        ),
        (
            "SELECT id, val FROM events TIMESTAMP AS OF TIMESTAMPTZ '2026-01-01T08:00:30+08:00'".to_owned(),
            &rows_s3,
        ),
        // Sub-millisecond boundary around S2 (00:00:20.000): 1us before -> S1, +500us -> S2.
        (
            "SELECT id, val FROM events FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:19.999999'".to_owned(),
            &rows_s1,
        ),
        (
            "SELECT id, val FROM events FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:20.000500'".to_owned(),
            &rows_s2,
        ),
        // Between commits: S1..S2 -> S1; S2..S3 -> S2; after S3 -> S3.
        (
            "SELECT id, val FROM events FOR TIMESTAMP AS OF '2026-01-01 00:00:15'".to_owned(),
            &rows_s1,
        ),
        (
            "SELECT id, val FROM events FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:20' + INTERVAL 5 SECOND".to_owned(),
            &rows_s2,
        ),
        (
            "SELECT id, val FROM events FOR TIMESTAMP AS OF CAST('2026-01-01 00:00:25' AS TIMESTAMP)".to_owned(),
            &rows_s2,
        ),
        (
            "SELECT id, val FROM events FOR TIMESTAMP AS OF CURRENT_TIMESTAMP - INTERVAL 45 SECOND".to_owned(),
            &rows_s3,
        ),
        (
            format!("SELECT id, val FROM '{loc}' FOR TIMESTAMP AS OF '2026-01-01T00:00:15Z'"),
            &rows_s1,
        ),
        (
            format!("SELECT id, val FROM read_iceberg('{loc}') FOR TIMESTAMP AS OF '2026-01-01T00:00:25Z'"),
            &rows_s2,
        ),
    ] {
        assert_eq!(query_pairs(&mut ctx, &sql), *expected, "mismatch for {sql}");
    }

    // 3. Self-join combining two distinct time-travel snapshots of the same table.
    assert_eq!(
        query_pairs(
            &mut ctx,
            &format!(
                "SELECT a.val, b.val \
                 FROM events FOR VERSION AS OF {s1} AS a \
                 JOIN events FOR TIMESTAMP AS OF '2026-01-01T00:00:35Z' AS b ON a.id = b.id"
            )
        ),
        vec![(10, 100)]
    );

    // 4. Timestamp before earliest snapshot fails closed.
    let before_err = ctx
        .execute_etl_sql("SELECT * FROM events FOR TIMESTAMP AS OF '2026-01-01T00:00:09.999Z'")
        .unwrap_err();
    assert_eq!(before_err.code, ErrorCode::InvalidSql);

    // 5. Expire S1 and S2 (retain only S3) and verify fail-closed for both VERSION and TIMESTAMP.
    let report = expire_snapshots(&tbl_dir, 1, Some(TS3_MS as i64)).unwrap();
    assert_eq!(report.snapshots_expired, 2);
    ctx.register_iceberg("events", &tbl_dir, None).unwrap();

    assert!(
        ctx.execute_etl_sql(&format!("SELECT * FROM events FOR VERSION AS OF {s1}"))
            .is_err(),
        "expired snapshot ID must fail closed"
    );
    assert!(
        ctx.execute_etl_sql(&format!("SELECT * FROM events FOR VERSION AS OF {s2}"))
            .is_err(),
        "expired snapshot ID must fail closed"
    );
    assert!(
        ctx.execute_etl_sql("SELECT * FROM events FOR TIMESTAMP AS OF '2026-01-01T00:00:15Z'")
            .is_err(),
        "timestamp before earliest retained snapshot after expiry must fail closed"
    );
    assert!(
        ctx.execute_etl_sql("SELECT * FROM events FOR TIMESTAMP AS OF '2026-01-01T00:00:20Z'")
            .is_err(),
        "exact timestamp of expired snapshot must fail closed"
    );
    // Retained S3 still works via both VERSION and TIMESTAMP.
    assert_eq!(
        query_pairs(
            &mut ctx,
            &format!("SELECT id, val FROM events FOR VERSION AS OF {s3}")
        ),
        rows_s3
    );
    assert_eq!(
        query_pairs(
            &mut ctx,
            "SELECT id, val FROM events FOR TIMESTAMP AS OF '2026-01-01T00:00:30Z'"
        ),
        rows_s3
    );

    // 6. Invalid time-travel expressions and non-Iceberg targets fail closed with InvalidSql.
    for bad_sql in [
        "SELECT * FROM events FOR VERSION AS OF -1".to_owned(),
        "SELECT * FROM events FOR VERSION AS OF NULL".to_owned(),
        "SELECT * FROM events FOR VERSION AS OF 'not-an-id'".to_owned(),
        "SELECT * FROM events FOR TIMESTAMP AS OF NULL".to_owned(),
        "SELECT * FROM events FOR TIMESTAMP AS OF 12345".to_owned(),
        "SELECT * FROM events FOR TIMESTAMP AS OF 'not-a-timestamp'".to_owned(),
        format!("SELECT * FROM read_iceberg('{loc}', snapshot_id => {s3}) FOR VERSION AS OF {s3}"),
        "WITH c AS (SELECT 1 AS x) SELECT * FROM c FOR VERSION AS OF 1".to_owned(),
        "SELECT * FROM range(3) FOR TIMESTAMP AS OF '2026-01-01T00:00:30Z'".to_owned(),
    ] {
        let err = ctx.execute_etl_sql(&bad_sql).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::InvalidSql,
            "expected InvalidSql for {bad_sql}, got {err}"
        );
    }
}

#[test]
fn metadata_snapshot_log_rollback_and_expired_entry_fail_closed() {
    let dir = TestDir::new("iceberg_snapshot_log_rollback");
    let meta_path = dir.path().join("v1.metadata.json");
    // Simulate: S1@1000 -> S2@2000 -> rollback to S1@3000, with S2 later expired from snapshots.
    std::fs::write(
        &meta_path,
        r#"{
          "format-version": 2,
          "table-uuid": "u",
          "location": "/tmp/t",
          "last-sequence-number": 2,
          "last-updated-ms": 3000,
          "last-column-id": 1,
          "current-schema-id": 0,
          "schemas": [{ "schema-id": 0, "type": "struct", "fields": [] }],
          "default-spec-id": 0,
          "partition-specs": [{ "spec-id": 0, "fields": [] }],
          "properties": {},
          "current-snapshot-id": 1,
          "snapshots": [
            {
              "snapshot-id": 1,
              "sequence-number": 1,
              "timestamp-ms": 1000,
              "manifest-list": "metadata/snap-1.avro",
              "schema-id": 0,
              "summary": {}
            }
          ],
          "snapshot-log": [
            { "timestamp-ms": 1000, "snapshot-id": 1 },
            { "timestamp-ms": 2000, "snapshot-id": 2 },
            { "timestamp-ms": 3000, "snapshot-id": 1 }
          ]
        }"#,
    )
    .unwrap();
    let meta = IcebergTableMetadata::load_from_file(&meta_path).unwrap();

    // At 1000..1999 -> S1 (retained).
    assert_eq!(
        meta.resolve_snapshot_as_of_timestamp_ms(1000)
            .unwrap()
            .snapshot_id,
        1
    );
    assert_eq!(
        meta.resolve_snapshot_as_of_timestamp_ms(1500)
            .unwrap()
            .snapshot_id,
        1
    );
    // At 2000..2999 -> S2 was active in snapshot-log, but S2 is expired -> MUST fail closed!
    assert!(meta.resolve_snapshot_as_of_timestamp_ms(2000).is_err());
    assert!(meta.resolve_snapshot_as_of_timestamp_ms(2500).is_err());
    // At 3000+ -> rollback restored S1 (retained) -> resolves cleanly to S1!
    assert_eq!(
        meta.resolve_snapshot_as_of_timestamp_ms(3000)
            .unwrap()
            .snapshot_id,
        1
    );
    // Before first entry -> fail closed.
    assert!(meta.resolve_snapshot_as_of_timestamp_ms(999).is_err());
}
