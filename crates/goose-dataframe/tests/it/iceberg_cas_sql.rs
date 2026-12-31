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

use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_lakehouse::IcebergTableMetadata;

use crate::prelude::*;
use crate::test_dir::TestDir;

fn load_local_metadata(table_dir: &Path) -> IcebergTableMetadata {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver: u64 = hint.trim().parse().unwrap();
    let path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    IcebergTableMetadata::load_from_file(&path).unwrap()
}

fn query_i64s(ctx: &mut SessionContext, sql: &str) -> Vec<i64> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected query rows");
    };
    let mut out = Vec::new();
    for batch in batches {
        let col = batch.column(0);
        for row in 0..batch.num_rows {
            match col.get_scalar(row) {
                ScalarValue::Int64(v) => out.push(v),
                other => panic!("expected Int64, got {other:?}"),
            }
        }
    }
    out.sort_unstable();
    out
}

#[test]
fn sql_copy_and_ctas_iceberg_cas_and_custom_summary() {
    let dir = TestDir::new("iceberg_cas_sql");
    let tbl_dir = dir.path().join("events");
    let loc = tbl_dir.to_string_lossy().replace('\'', "''");
    let mut ctx = SessionContext::new();

    // 1. COPY initial commit with EXPECTED_SNAPSHOT_ID NULL and dotted summary key.
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 1::BIGINT AS id UNION ALL SELECT 2::BIGINT) TO '{loc}' WITH \
         (FORMAT ICEBERG, OVERWRITE TRUE, EXPECTED_SNAPSHOT_ID NULL, 'summary.watermark.src' '10')"
    ))
    .unwrap();
    let meta1 = load_local_metadata(&tbl_dir);
    let s1 = meta1.current_snapshot_id.unwrap();
    let snap1 = meta1.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap1.summary.get("watermark.src").map(String::as_str),
        Some("10")
    );

    ctx.register_iceberg("events", &tbl_dir, None).unwrap();

    // 2. INSERT append with matching EXPECTED_SNAPSHOT_ID + both quoted and unquoted summary.*
    //    keys.
    ctx.execute_etl_sql(&format!(
        "INSERT INTO events \
         WITH (EXPECTED_SNAPSHOT_ID = {s1}, 'summary.epoch' = '2', 'summary.watermark.src' = '20') \
         SELECT 3::BIGINT AS id"
    ))
    .unwrap();
    let meta2 = load_local_metadata(&tbl_dir);
    let s2 = meta2.current_snapshot_id.unwrap();
    assert_ne!(s2, s1);
    let snap2 = meta2.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(snap2.summary.get("epoch").map(String::as_str), Some("2"));
    assert_eq!(
        snap2.summary.get("watermark.src").map(String::as_str),
        Some("20")
    );
    assert_eq!(
        query_i64s(&mut ctx, &format!("SELECT id FROM read_iceberg('{loc}')")),
        vec![1, 2, 3]
    );

    // 3. Stale INSERT with s1 fails with CasConflict and leaves s2 untouched.
    let stale_err = ctx
        .execute_etl_sql(&format!(
            "INSERT INTO events \
             WITH (EXPECTED_SNAPSHOT_ID = {s1}, 'summary.watermark.src' = '30') \
             SELECT 4::BIGINT AS id"
        ))
        .unwrap_err();
    assert_eq!(stale_err.code, ErrorCode::CasConflict);
    assert_eq!(load_local_metadata(&tbl_dir).current_snapshot_id, Some(s2));

    // 4. 0-row INSERT advances snapshot & summary atomically without losing rows.
    ctx.execute_etl_sql(&format!(
        "INSERT INTO events \
         WITH (EXPECTED_SNAPSHOT_ID = {s2}, 'summary.watermark.src' = '25') \
         SELECT 1::BIGINT AS id WHERE 1 = 0"
    ))
    .unwrap();
    let meta3 = load_local_metadata(&tbl_dir);
    let s3 = meta3.current_snapshot_id.unwrap();
    assert_ne!(s3, s2);
    let snap3 = meta3.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap3.summary.get("watermark.src").map(String::as_str),
        Some("25")
    );
    assert_eq!(
        query_i64s(&mut ctx, &format!("SELECT id FROM read_iceberg('{loc}')")),
        vec![1, 2, 3]
    );

    // 5. CREATE OR REPLACE TABLE ... USING ICEBERG WITH (...) AS SELECT enforces CAS + summary.
    ctx.execute_etl_sql(&format!(
        "CREATE OR REPLACE TABLE events USING ICEBERG LOCATION '{loc}' \
         WITH (expected_snapshot_id = {s3}, 'summary.watermark.src' = '99') \
         AS SELECT 42::BIGINT AS id"
    ))
    .unwrap();
    let meta4 = load_local_metadata(&tbl_dir);
    let s4 = meta4.current_snapshot_id.unwrap();
    assert_ne!(s4, s3);
    let snap4 = meta4.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap4.summary.get("watermark.src").map(String::as_str),
        Some("99")
    );
    assert_eq!(query_i64s(&mut ctx, "SELECT id FROM events"), vec![42]);

    // 6. Stale CREATE OR REPLACE TABLE ... AS SELECT with s3 fails with CasConflict.
    let ctas_stale = ctx
        .execute_etl_sql(&format!(
            "CREATE OR REPLACE TABLE events USING ICEBERG LOCATION '{loc}' \
             WITH (expected_snapshot_id = {s3}, 'summary.watermark.src' = '100') \
             AS SELECT 99::BIGINT AS id"
        ))
        .unwrap_err();
    assert_eq!(ctas_stale.code, ErrorCode::CasConflict);
    assert_eq!(query_i64s(&mut ctx, "SELECT id FROM events"), vec![42]);
}

#[test]
fn sql_rejects_invalid_cas_and_summary_options() {
    let dir = TestDir::new("iceberg_cas_sql_invalid");
    let pq_dir = dir.path().join("pq");
    let ice_dir = dir.path().join("ice");
    let pq_loc = pq_dir.to_string_lossy().replace('\'', "''");
    let ice_loc = ice_dir.to_string_lossy().replace('\'', "''");
    let mut ctx = SessionContext::new();

    for sql in [
        format!(
            "COPY (SELECT 1 AS id) TO '{pq_loc}' WITH (FORMAT PARQUET, EXPECTED_SNAPSHOT_ID NULL)"
        ),
        format!("COPY (SELECT 1 AS id) TO '{pq_loc}' WITH (FORMAT PARQUET, 'summary.k' 'v')"),
        format!(
            "COPY (SELECT 1 AS id) TO '{ice_loc}' WITH (FORMAT ICEBERG, 'summary.operation' 'overwrite')"
        ),
        format!(
            "COPY (SELECT 1 AS id) TO '{ice_loc}' WITH (FORMAT ICEBERG, 'summary.total-records' '0')"
        ),
        format!("COPY (SELECT 1 AS id) TO '{ice_loc}' WITH (FORMAT ICEBERG, 'summary.' 'v')"),
        format!(
            "CREATE TABLE empty_ice (id BIGINT) USING ICEBERG LOCATION '{ice_loc}' WITH ('summary.k' = 'v')"
        ),
    ] {
        let err = ctx.execute_etl_sql(&sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "SQL should fail: {sql}");
    }
}

#[test]
fn insert_snapshot_guard_and_replace_properties() {
    let dir = TestDir::new("insert_guard");
    let path = dir.path().join("events");
    let loc = path.display();
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!("CREATE TABLE events (id BIGINT, v BIGINT) USING ICEBERG LOCATION '{loc}' WITH ('keep'='a','change'='b','gone'='c')")).unwrap();
    let insert = "INSERT INTO events (id,v) WITH ('expected_snapshot_id'='0','summary.run'='ok') SELECT 1::BIGINT, 2::BIGINT";
    ctx.execute_etl_sql(insert).unwrap();
    let old = load_local_metadata(&path);
    assert_eq!(
        old.resolve_snapshot(None).unwrap().unwrap().summary["run"],
        "ok"
    );
    assert_eq!(
        ctx.execute_etl_sql(insert).unwrap_err().code,
        ErrorCode::CasConflict
    );
    assert_eq!(
        old.current_snapshot_id,
        load_local_metadata(&path).current_snapshot_id
    );
    ctx.execute_etl_sql(&format!("CREATE OR REPLACE TABLE events (v VARCHAR, id BIGINT, added BIGINT) USING ICEBERG LOCATION '{loc}' WITH ('change'='new','gone'=NULL)")).unwrap();
    let new = load_local_metadata(&path);
    assert_eq!(new.properties["keep"], "a");
    assert_eq!(new.properties["change"], "new");
    assert!(!new.properties.contains_key("gone"));
    let fields = &new.current_schema().unwrap().fields;
    assert_eq!(fields[1].id, old.current_schema().unwrap().fields[0].id);
    assert!(fields[0].id > old.last_column_id);
    assert!(fields[2].id > fields[0].id);
    ctx.execute_etl_sql(&format!("CREATE OR REPLACE TABLE events USING ICEBERG LOCATION '{loc}' WITH ('keep'='updated','change'=NULL) AS SELECT 4::BIGINT AS id")).unwrap();
    let replaced = load_local_metadata(&path);
    assert_eq!(replaced.properties["keep"], "updated");
    assert!(!replaced.properties.contains_key("change"));
    assert_eq!(ctx.execute_etl_sql(&format!("CREATE OR REPLACE TABLE absent (id BIGINT) USING ICEBERG LOCATION '{loc}_missing' WITH ('key'=NULL)")).unwrap_err().code,ErrorCode::InvalidSql);
}
