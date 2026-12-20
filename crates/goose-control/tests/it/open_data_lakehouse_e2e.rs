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

//! End-to-end verification tests for remote S3 lakehouse DDL/compaction, glob/Hive pruning,
//! and streaming CSV/JSONL scans.
//! 1. Full read/write Mock S3 SigV4 remote warehouse: `CREATE TABLE`, `SHOW TABLES`, `DESCRIBE`,
//!    `INSERT INTO`, conditional `If-None-Match: *` CAS conflict + bounded retry + artifact
//!    cleanup, `CTAS`, `CTAS IF NOT EXISTS`, remote `compact_iceberg_table`, `discover_location`,
//!    and `DROP TABLE ... PURGE`.
//! 2. Globbing (`*` / `**`), virtual Hive partition columns with zero data page reads on pruned
//!    partitions, streaming multi-stripe CSV/JSONL scans, and one-line `COPY ... TO 's3://...'
//!    (FORMAT ICEBERG)` ETL.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_io::OpenDalObjectStore;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::parquet_fixture::batch_from_columns;

#[path = "../../../goose-test-utils/tests/it/iceberg_partitions.rs"]
mod iceberg_partitions;

const EXPECTED_AK: &str = "open-data-ak";
const EXPECTED_SK: &str = "open-data-sk";
const EXPECTED_TOKEN: &str = "open-data-session-token";
const BUCKET: &str = "test-bucket";

pub(super) fn s3_credentials(endpoint: SocketAddr, prefix: &str) -> StorageCredentials {
    let mut props = HashMap::new();
    props.insert("s3.endpoint".into(), format!("http://{endpoint}"));
    props.insert("s3.region".into(), "us-east-1".into());
    props.insert("s3.access-key-id".into(), EXPECTED_AK.into());
    props.insert("s3.secret-access-key".into(), EXPECTED_SK.into());
    props.insert("s3.session-token".into(), EXPECTED_TOKEN.into());
    props.insert("s3.path-style-access".into(), "true".into());
    StorageCredentials::from_properties(prefix, props).unwrap()
}

#[test]
fn embedded_coordinator_resolves_relative_copy_outputs_before_routing() {
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "test".into(),
        ..Default::default()
    });
    let plan = control
        .explain_sql("COPY (SELECT 1 AS value) TO 'relative/out.parquet' (FORMAT PARQUET)")
        .unwrap();
    let absolute = std::path::absolute("relative/out.parquet").unwrap();
    assert!(
        plan.logical_plan.contains(absolute.to_str().unwrap()),
        "{}",
        plan.logical_plan
    );
}

#[tokio::test]
async fn anonymous_copy_preserves_remote_iceberg_storage() {
    let s3 = Arc::new(MockS3Server::default());
    let (addr, shutdown, task) = common::mock_s3::start(
        Arc::clone(&s3),
        "bucket",
        Some((EXPECTED_AK, EXPECTED_TOKEN)),
    )
    .await;
    tokio::task::spawn_blocking(move || {
        let bucket = "s3://bucket";
        let events = "s3://bucket/lake/events";
        let data = "s3://bucket/lake/events/data";
        let extra = "s3://bucket/lake/events/extra";
        let session =
            |prefix| SessionContext::new().with_storage_credentials(s3_credentials(addr, prefix));
        session(bucket)
            .execute_etl_sql(&format!(
                "CREATE TABLE events USING ICEBERG LOCATION '{events}' AS SELECT 42 AS id"
            ))
            .unwrap();
        let before = s3.objects.read().unwrap().clone();
        let puts = s3.put_requests.load(Ordering::SeqCst);
        let deletes = s3.delete_requests.load(Ordering::SeqCst);
        let conflict = ErrorCode::CasConflict;
        let nested = ErrorCode::InvalidSql;
        for (prefix, target, options, expected) in [
            (bucket, events, "PARQUET, OVERWRITE true", conflict),
            (bucket, events, "CSV, OVERWRITE true", conflict),
            (bucket, events, "JSONL, OVERWRITE true", conflict),
            (bucket, events, "PARQUET, MODE APPEND", conflict),
            (bucket, events, "CSV, MODE APPEND", conflict),
            (bucket, events, "JSONL, MODE APPEND", conflict),
            (bucket, data, "PARQUET, OVERWRITE true", nested),
            (data, data, "PARQUET, OVERWRITE true", nested),
            (bucket, data, "PARQUET, OVERWRITE false", nested),
            (bucket, data, "PARQUET, MODE APPEND", nested),
            (extra, extra, "PARQUET, MODE APPEND", nested),
            (extra, extra, "PARQUET, OVERWRITE false", nested),
        ] {
            let sql = format!("COPY (SELECT 99 AS id) TO '{target}' (FORMAT {options})");
            let error = session(prefix).execute_etl_sql(&sql).unwrap_err();
            assert_eq!(error.code, expected, "{prefix}, {sql}: {error}");
            assert_eq!(s3.put_requests.load(Ordering::SeqCst), puts);
            assert_eq!(s3.delete_requests.load(Ordering::SeqCst), deletes);
            assert_eq!(*s3.objects.read().unwrap(), before);
            let SqlOutput::Rows { batches, .. } = session(bucket)
                .execute_etl_sql(&format!("SELECT id FROM read_iceberg('{events}')"))
                .unwrap()
            else {
                panic!("expected rows")
            };
            assert_eq!(batches[0].get_row(0), vec![ScalarValue::Int64(42)]);
        }
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test]
async fn anonymous_text_overwrite_preserves_nested_remote_tables() {
    let s3 = Arc::new(MockS3Server::default());
    let (addr, shutdown, task) = common::mock_s3::start(
        Arc::clone(&s3),
        "bucket",
        Some((EXPECTED_AK, EXPECTED_TOKEN)),
    )
    .await;
    tokio::task::spawn_blocking(move || {
        for format in ["CSV", "JSONL"] {
            let key = format!("lake/sales/orders.{}", format.to_ascii_lowercase());
            s3.insert(&key, b"prior data".to_vec());
            let before = s3.objects.read().unwrap().clone();
            let sql = format!(
                "COPY (SELECT 99 AS id) TO 's3://bucket/lake' (FORMAT {format}, OVERWRITE true)"
            );
            let error = SessionContext::new()
                .with_storage_credentials(s3_credentials(addr, "s3://bucket"))
                .execute_etl_sql(&sql)
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::CasConflict, "{sql}: {error}");
            assert_eq!(s3.put_requests.load(Ordering::SeqCst), 0);
            assert_eq!(s3.delete_requests.load(Ordering::SeqCst), 0);
            assert_eq!(*s3.objects.read().unwrap(), before);
            s3.objects.write().unwrap().remove(&key);
        }
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test]
async fn iceberg_partition_transforms_round_trip_on_object_storage() {
    let s3 = Arc::new(MockS3Server::new(Default::default()));
    let (addr, shutdown, server) =
        common::mock_s3::start(s3, BUCKET, Some((EXPECTED_AK, EXPECTED_TOKEN))).await;
    let bucket = format!("s3://{BUCKET}");
    let root = format!("{bucket}/transforms");
    let credentials = s3_credentials(addr, &bucket);
    tokio::task::spawn_blocking(move || iceberg_partitions::check_transforms(&root, credentials))
        .await
        .unwrap();
    shutdown.request_shutdown();
    server.await.unwrap();
}

#[tokio::test]
async fn mock_s3_remote_warehouse_full_lifecycle_cas_retry_compaction_and_purge() {
    let s3 = Arc::new(MockS3Server::new(Default::default()));
    let (s3_addr, s3_shutdown, s3_task) =
        common::mock_s3::start(Arc::clone(&s3), BUCKET, Some((EXPECTED_AK, EXPECTED_TOKEN))).await;
    let warehouse = format!("s3://{BUCKET}/lake");
    let creds = s3_credentials(s3_addr, &format!("s3://{BUCKET}"));

    // Verify direct OpenDAL write_if_not_exists returns CasConflict on existing S3 key.
    let od = OpenDalObjectStore::from_uri(&warehouse, creds.clone()).unwrap();
    let probe_key = format!("s3://{BUCKET}/cas-probe.txt");
    od.write_if_not_exists(&probe_key, b"v1".to_vec())
        .await
        .unwrap();
    let cas_err = od
        .write_if_not_exists(&probe_key, b"v2".to_vec())
        .await
        .unwrap_err();
    assert_eq!(cas_err.code, ErrorCode::CasConflict);
    od.delete_object(&probe_key).await.unwrap();

    let s3_bg = Arc::clone(&s3);
    let warehouse_bg = warehouse.clone();
    let creds_bg = creds.clone();
    tokio::task::spawn_blocking(move || {
        let control = ControlPlane::new(ControlPlaneConfig {
            mode: "test".into(),
            num_threads: 2,
            warehouse_location: Some(warehouse_bg.clone()),
            default_storage_credentials: creds_bg.clone(),
            ..Default::default()
        });

        // 1. Empty CREATE TABLE defaults to Iceberg v3 under warehouse_location.
        control
            .execute_sql(
                "CREATE TABLE events (id INT NOT NULL, region VARCHAR, dt DATE) PARTITIONED BY (dt)",
                Some(10),
            )
            .unwrap();

        // 2. SHOW TABLES + DESCRIBE + SHOW COLUMNS.
        let show = control.execute_sql("SHOW TABLES", Some(10)).unwrap();
        assert_eq!(show.total_rows, 1);
        assert_eq!(show.rows[0][0], json!("events"));
        assert_eq!(show.rows[0][1], json!("iceberg"));
        assert_eq!(show.rows[0][2], json!(format!("{warehouse_bg}/events")));

        let desc = control.execute_sql("DESCRIBE events", Some(10)).unwrap();
        assert_eq!(desc.total_rows, 3);
        assert_eq!(desc.rows[0][0], json!("id"));
        assert_eq!(desc.rows[0][2], json!(false)); // NOT NULL
        assert_eq!(desc.rows[0][3], json!(false));
        assert_eq!(desc.rows[2][0], json!("dt"));
        assert_eq!(desc.rows[2][3], json!(true)); // partition_key

        let show_cols = control
            .execute_sql("SHOW COLUMNS FROM events", Some(10))
            .unwrap();
        assert_eq!(show_cols.rows, desc.rows);

        // 3. Empty table is immediately queryable with 0 rows.
        let empty_cnt = control
            .execute_sql("SELECT COUNT(*) AS c FROM events", Some(10))
            .unwrap();
        assert_eq!(empty_cnt.rows[0][0], json!(0));

        // 4. First INSERT writes v2.metadata.json to Mock S3.
        control
            .execute_sql(
                "INSERT INTO events WITH ('expected_snapshot_id'='0') VALUES (1, 'us', DATE '2026-11-24'), (2, 'eu', DATE '2026-11-25')",
                Some(10),
            )
            .unwrap();
        let after_ins1 = control
            .execute_sql("SELECT SUM(id), COUNT(*) FROM events", Some(10))
            .unwrap();
        assert_eq!(after_ins1.rows[0][0], json!(3));
        assert_eq!(after_ins1.rows[0][1], json!(2));

        // 5. Inject a one-shot 412 CAS conflict on v3.metadata.json (cloning v2 as a valid
        //    competing metadata version) and verify bounded retry commits v4.metadata.json
        //    and cleans up abandoned conflict artifacts.
        let v2_bytes = s3_bg
            .objects
            .read()
            .unwrap()
            .get("lake/events/metadata/v2.metadata.json")
            .cloned()
            .expect("v2.metadata.json should exist on Mock S3");
        *s3_bg.cas_inject_once.write().unwrap() = Some((
            "lake/events/metadata/v3.metadata.json".to_string(),
            v2_bytes.clone(),
        ));
        let expected=serde_json::from_slice::<serde_json::Value>(&v2_bytes).unwrap()["current-snapshot-id"].as_i64().unwrap();
        let conflict=control.execute_sql(&format!("INSERT INTO events WITH ('expected_snapshot_id'='{expected}') VALUES (3, 'ap', DATE '2026-11-25')"),Some(10)).unwrap_err();
        assert_eq!(conflict.code,ErrorCode::CasConflict);
        assert_eq!(s3_bg.cas_conflicts_injected.load(Ordering::Relaxed),1);
        assert!(!s3_bg.objects.read().unwrap().contains_key("lake/events/metadata/v4.metadata.json"));
        // Reset the one-shot competing commit for the unguarded retry below.
        s3_bg.objects.write().unwrap().remove("lake/events/metadata/v3.metadata.json");
        *s3_bg.cas_inject_once.write().unwrap()=Some(("lake/events/metadata/v3.metadata.json".into(),v2_bytes));

        let keys_before_cas = s3_bg.keys_with_prefix("lake/events/data/").len();
        control
            .execute_sql(
                "INSERT INTO events VALUES (3, 'ap', DATE '2026-11-25')",
                Some(10),
            )
            .unwrap();
        assert_eq!(s3_bg.cas_conflicts_injected.load(Ordering::Relaxed), 2);
        assert!(s3_bg
            .objects
            .read()
            .unwrap()
            .contains_key("lake/events/metadata/v4.metadata.json"));
        // Abandoned attempt's data file was cleaned up, leaving only 1 new data file.
        let keys_after_cas = s3_bg.keys_with_prefix("lake/events/data/").len();
        assert_eq!(keys_after_cas, keys_before_cas + 1);

        // 6. Add another small batch, then compact the remote S3 Iceberg table.
        control
            .execute_sql(
                "INSERT INTO events VALUES (4, 'us', DATE '2026-11-25')",
                Some(10),
            )
            .unwrap();
        let compact_rep = control
            .execute_sql("OPTIMIZE TABLE events (FORCE true)", Some(1))
            .unwrap();
        assert_eq!(compact_rep.rows[0][1], json!("iceberg"));
        let after_compact = control
            .execute_sql("SELECT SUM(id), COUNT(*) FROM events", Some(10))
            .unwrap();
        assert_eq!(after_compact.rows[0][0], json!(10));
        assert_eq!(after_compact.rows[0][1], json!(4));

        // 7. CTAS IF NOT EXISTS skips existing table; new CTAS creates a second Iceberg table.
        control
            .execute_sql(
                "CREATE ICEBERG TABLE IF NOT EXISTS events AS SELECT 999 AS id",
                Some(10),
            )
            .unwrap();
        let still_four = control
            .execute_sql("SELECT COUNT(*) FROM events", Some(10))
            .unwrap();
        assert_eq!(still_four.rows[0][0], json!(4));

        control
            .execute_sql(
                "CREATE ICEBERG TABLE summary AS SELECT region, COUNT(*) AS cnt FROM events GROUP BY region",
                Some(10),
            )
            .unwrap();

        // 8. Fresh ControlPlane discovers both tables from `s3://test-bucket/lake`.
        let control2 = ControlPlane::new(ControlPlaneConfig {
            mode: "test2".into(),
            num_threads: 2,
            warehouse_location: Some(warehouse_bg.clone()),
            default_storage_credentials: creds_bg.clone(),
            ..Default::default()
        });
        control2.reload_workspace(Some(&warehouse_bg), None).unwrap();
        assert_eq!(control2.catalog_view().tables.len(), 2);
        let control2 = control2.session_overlay();
        let sum_check = control2
            .execute_sql("SELECT SUM(cnt) FROM summary", Some(10))
            .unwrap();
        assert_eq!(sum_check.rows[0][0], json!(4));

        // 9. DROP TABLE ... PURGE unregisters and deletes remote S3 objects.
        assert!(!s3_bg.keys_with_prefix("lake/summary/").is_empty());
        control
            .execute_sql("DROP TABLE summary PURGE", Some(10))
            .unwrap();
        assert!(s3_bg.keys_with_prefix("lake/summary/").is_empty());
        assert!(control.catalog.get_table("summary").is_none());

        // DROP TABLE IF EXISTS succeeds on missing table; without IF EXISTS returns TableNotFound.
        control
            .execute_sql("DROP TABLE IF EXISTS does_not_exist", Some(10))
            .unwrap();
        let missing_err = control
            .execute_sql("DROP TABLE does_not_exist", Some(10))
            .unwrap_err();
        assert_eq!(missing_err.code, ErrorCode::TableNotFound);
    })
    .await
    .unwrap();

    s3_shutdown.request_shutdown();
    let _ = s3_task.await;
}

#[tokio::test]
async fn glob_hive_partition_pruning_skips_data_and_csv_jsonl_etl() {
    let s3 = Arc::new(MockS3Server::new(Default::default()));
    let (s3_addr, s3_shutdown, s3_task) =
        common::mock_s3::start(Arc::clone(&s3), BUCKET, Some((EXPECTED_AK, EXPECTED_TOKEN))).await;
    let creds = s3_credentials(s3_addr, &format!("s3://{BUCKET}"));

    // Prepare two local Parquet files and upload to Hive-partitioned S3 keys.
    let tmp = std::env::temp_dir().join(format!("goose_open_data_hive_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&tmp).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let b1 = batch_from_columns(
        &schema,
        &[&[ScalarValue::Int64(1)], &[ScalarValue::Int64(100)]],
        1,
    );
    let b2 = batch_from_columns(
        &schema,
        &[&[ScalarValue::Int64(2)], &[ScalarValue::Int64(250)]],
        1,
    );
    let p1 = tmp.join("p1.parquet");
    let p2 = tmp.join("p2.parquet");
    write_parquet_file(&p1, &schema, &[b1], 1024).unwrap();
    write_parquet_file(&p2, &schema, &[b2], 1024).unwrap();

    let key_day1 = "logs/dt=2026-11-24/region=us/part-0.parquet";
    let key_day2 = "logs/dt=2026-11-25/region=eu/part-0.parquet";
    // Verify both nonmatching partitions read only Parquet schema metadata.
    let key_day3 = "logs/dt=2026-11-26/region=ap/part-0.parquet";
    let first = std::fs::read(&p1).unwrap();
    let trailer = first.len() - 8;
    let footer =
        trailer - u32::from_le_bytes(first[trailer..trailer + 4].try_into().unwrap()) as usize;
    s3.insert(key_day1, first);
    s3.insert(key_day2, std::fs::read(&p2).unwrap());
    s3.insert(key_day3, std::fs::read(&p1).unwrap());

    // Local Hive-partitioned CSV (multiline quotes + "" escapes) and JSONL files.
    let csv_d1 = tmp.join("csv/dt=2026-11-24");
    let csv_d2 = tmp.join("csv/dt=2026-11-25");
    std::fs::create_dir_all(&csv_d1).unwrap();
    std::fs::create_dir_all(&csv_d2).unwrap();
    std::fs::write(
        csv_d1.join("a.csv"),
        "id,note\n1,\"hello \"\"world\"\"\nline2\"\n",
    )
    .unwrap();
    std::fs::write(csv_d2.join("b.csv"), "id,note\n2,\"plain, comma\"\n").unwrap();

    let jsonl_d1 = tmp.join("jsonl/dt=2026-11-24");
    let jsonl_d2 = tmp.join("jsonl/dt=2026-11-25");
    std::fs::create_dir_all(&jsonl_d1).unwrap();
    std::fs::create_dir_all(&jsonl_d2).unwrap();
    std::fs::write(
        jsonl_d1.join("a.jsonl"),
        "{\"id\": 10, \"amount\": 15}\n{\"id\": 11, \"amount\": 25.5, \"tag\": \"vip\"}\n",
    )
    .unwrap();
    std::fs::write(jsonl_d2.join("b.jsonl"), "{\"id\": 12, \"amount\": 9.5}\n").unwrap();

    let s3_bg = Arc::clone(&s3);
    let tmp_bg = tmp.clone();
    tokio::task::spawn_blocking(move || {
        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            mode: "test".into(),
            num_threads: 2,
            default_storage_credentials: creds.clone(),
            ..Default::default()
        });

        // A schema union reads each footer before Hive partition pruning.
        let res = control
            .execute_sql(
                &format!(
                    "SELECT id, val, region, dt FROM 's3://{BUCKET}/logs/**/*.parquet' WHERE dt = DATE '2026-11-25'"
                ),
                Some(10),
            )
            .unwrap();
        assert_eq!(res.total_rows, 1);
        assert_eq!(res.rows[0][0], json!(2));
        assert_eq!(res.rows[0][1], json!(250));
        assert_eq!(res.rows[0][2], json!("eu"));
        assert_eq!(res.rows[0][3], json!("2026-11-25"));
        for key in [key_day1, key_day3] {
            let ranges = s3_bg.get_ranges.read().unwrap();
            let mut count = 0;
            for (_, range) in ranges.iter().filter(|(k, _)| k == key) {
                let range = range.as_deref().expect("schema read must be ranged");
                let (start, _) = range.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
                assert!(start.parse::<usize>().unwrap() >= footer, "data read for pruned partition {key}: {range}");
                count += 1;
            }
            assert!(count > 0);
        }

        // 2. Local glob + Hive-partitioned CSV with multiline quoted strings.
        let csv_glob = format!("{}/csv/**/*.csv", tmp_bg.display());
        let csv_res = control
            .execute_sql(
                &format!("SELECT id, note, dt FROM '{csv_glob}' ORDER BY id"),
                Some(10),
            )
            .unwrap();
        assert_eq!(csv_res.total_rows, 2);
        assert_eq!(csv_res.rows[0][1], json!("hello \"world\"\nline2"));
        assert_eq!(csv_res.rows[0][2], json!("2026-11-24"));
        assert_eq!(csv_res.rows[1][1], json!("plain, comma"));
        assert_eq!(csv_res.rows[1][2], json!("2026-11-25"));

        // 3. One-line ETL: COPY JSONL glob -> remote S3 Iceberg table, then query back!
        let jsonl_glob = format!("{}/jsonl/**/*.jsonl", tmp_bg.display());
        let target_uri = format!("s3://{BUCKET}/etl_out");
        control
            .execute_sql(
                &format!(
                    "COPY (SELECT id, amount, dt FROM '{jsonl_glob}') TO '{target_uri}' (FORMAT ICEBERG)"
                ),
                Some(10),
            )
            .unwrap();
        control
            .catalog.register_iceberg_location("etl_out", &target_uri, None, creds)
            .unwrap();
        let etl_check = control
            .execute_sql("SELECT COUNT(*), SUM(amount) FROM etl_out", Some(10))
            .unwrap();
        assert_eq!(etl_check.rows[0][0], json!(3));
        assert_eq!(etl_check.rows[0][1], json!(50.0));
    })
    .await
    .unwrap();

    let _ = std::fs::remove_dir_all(&tmp);
    s3_shutdown.request_shutdown();
    let _ = s3_task.await;
}

#[tokio::test]
async fn safe_purge_no_tmp_fallback_and_s3_mount() {
    let s3 = Arc::new(MockS3Server::new(Default::default()));
    let (s3_addr, s3_shutdown, s3_task) =
        common::mock_s3::start(Arc::clone(&s3), BUCKET, Some((EXPECTED_AK, EXPECTED_TOKEN))).await;
    let creds = s3_credentials(s3_addr, &format!("s3://{BUCKET}"));

    // Populate shared prefix on Mock S3 with 2 CSVs + 1 sibling object, plus an Iceberg table.
    s3.insert("shared/a.csv", b"id\n1\n".to_vec());
    s3.insert("shared/b.csv", b"id\n2\n".to_vec());
    s3.insert("shared/keep_sibling.txt", b"do-not-delete".to_vec());

    // 1. ControlPlane without configured warehouse_dir/warehouse_location MUST reject CREATE TABLE
    //    without explicit LOCATION (no silent `/tmp/goose_warehouse` fallback).
    let no_wh_err = tokio::task::spawn_blocking(|| {
        let bare = ControlPlane::new(ControlPlaneConfig::default());
        bare.execute_sql("CREATE TABLE orphan_tbl (id INT)", Some(10))
            .unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(no_wh_err.code, ErrorCode::InvalidSql);

    // 2. Safe DROP TABLE ... PURGE on glob/multi-file registrations preserves sibling objects,
    //    rejects pinned snapshots & `.metadata.json` pointers, and honors per-table credentials.
    let s3_bg = Arc::clone(&s3);
    let creds_bg = creds.clone();
    tokio::task::spawn_blocking(move || {
        // Note: `default_storage_credentials` is intentionally EMPTY to verify per-table creds!
        let control = ControlPlane::new(ControlPlaneConfig {
            mode: "audit".into(),
            num_threads: 2,
            warehouse_location: Some(format!("s3://{BUCKET}/wh")),
            ..Default::default()
        });

        // Register glob CSV table with per-table credentials.
        control
            .catalog
            .register_text_locations(
                "glob_csv",
                vec![format!("s3://{BUCKET}/shared/*.csv")],
                creds_bg.clone(),
            )
            .unwrap();
        control
            .execute_sql("DROP TABLE glob_csv PURGE", Some(10))
            .unwrap();
        assert!(!s3_bg.objects.read().unwrap().contains_key("shared/a.csv"));
        assert!(!s3_bg.objects.read().unwrap().contains_key("shared/b.csv"));
        assert!(
            s3_bg
                .objects
                .read()
                .unwrap()
                .contains_key("shared/keep_sibling.txt"),
            "DROP TABLE ... PURGE on glob must never wipe sibling files in the shared parent prefix"
        );

        // Create a remote Iceberg table at `s3://test-bucket/wh/a+b` (literal `+` in table name!).
        let writer_ctrl = ControlPlane::new(ControlPlaneConfig {
            mode: "writer".into(),
            num_threads: 2,
            warehouse_location: Some(format!("s3://{BUCKET}/wh")),
            default_storage_credentials: creds_bg.clone(),
            ..Default::default()
        });
        writer_ctrl
            .execute_sql(
                &format!("CREATE TABLE \"a+b\" (id INT) LOCATION 's3://{BUCKET}/wh/a+b'"),
                Some(10),
            )
            .unwrap();
        writer_ctrl
            .execute_sql("INSERT INTO \"a+b\" VALUES (42)", Some(10))
            .unwrap();

        // Register the `.metadata.json` pointer directly -> PURGE must be rejected!
        let meta_uri = format!("s3://{BUCKET}/wh/a+b/metadata/v2.metadata.json");
        control
            .catalog
            .register_iceberg_location("meta_ptr", &meta_uri, None, creds_bg.clone())
            .unwrap();
        let ptr_err = control
            .execute_sql("DROP TABLE meta_ptr PURGE", Some(10))
            .unwrap_err();
        assert_eq!(ptr_err.code, ErrorCode::InvalidSql);
        assert!(
            s3_bg
                .objects
                .read()
                .unwrap()
                .contains_key("wh/a+b/metadata/v2.metadata.json")
        );

        // Register a pinned snapshot -> PURGE must be rejected!
        let snap_id = writer_ctrl
            .catalog
            .get_table("a+b")
            .unwrap()
            .snapshot_id
            .unwrap();
        control
            .catalog
            .register_iceberg_location(
                "pinned_tbl",
                &format!("s3://{BUCKET}/wh/a+b"),
                Some(snap_id),
                creds_bg,
            )
            .unwrap();
        let pin_err = control
            .execute_sql("DROP TABLE pinned_tbl PURGE", Some(10))
            .unwrap_err();
        assert_eq!(pin_err.code, ErrorCode::InvalidSql);
        assert!(
            s3_bg
                .objects
                .read()
                .unwrap()
                .contains_key("wh/a+b/metadata/v2.metadata.json")
        );
    })
    .await
    .unwrap();

    // The same remote warehouse can be mounted with the startup script.
    let mount_ctrl = ControlPlane::new(ControlPlaneConfig {
        default_storage_credentials: creds.clone(),
        ..Default::default()
    });
    mount_ctrl
        .reload_workspace(Some(&format!("s3://{BUCKET}/wh")), None)
        .unwrap();
    let catalog = tokio::task::spawn_blocking(move || mount_ctrl.catalog_view())
        .await
        .unwrap();
    assert!(catalog.tables.iter().any(|table| table.name == "main.a+b"));

    s3_shutdown.request_shutdown();
    let _ = s3_task.await;
}
