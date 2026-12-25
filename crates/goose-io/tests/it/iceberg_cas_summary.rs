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

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use goose_io::IcebergTableMetadata;
use goose_io::IcebergTableWriter;
use goose_io::SinkConfig;
use goose_io::SinkWriteMode;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::IcebergCommitMode;
use goose_io::iceberg::IcebergStagedFile;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::IcebergSnapshotPrecondition;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::common::TestDir;
use crate::remote_storage::mock_s3;
use crate::remote_storage::mock_s3::MockS3Server;

const BUCKET: &str = "cas-bucket";
const EXPECTED_AK: &str = "cas-access-key";
const EXPECTED_SK: &str = "cas-secret-key";

fn sample_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ])
}

fn stage_parquet(dir: &Path, name: &str, ids: &[i64], labels: &[&str]) -> IcebergStagedFile {
    let schema = sample_schema();
    let id_scalars: Vec<ScalarValue> = ids.iter().copied().map(ScalarValue::Int64).collect();
    let label_scalars: Vec<ScalarValue> = labels
        .iter()
        .map(|s| ScalarValue::Utf8((*s).to_owned()))
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &id_scalars).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &label_scalars).unwrap(),
        ],
    )
    .unwrap();
    let staged_path = dir.join(name);
    write_parquet_file(&staged_path, &schema, &[batch], 1024).unwrap();
    let rows_written = ids.len() as u64;
    let bytes_written = std::fs::metadata(&staged_path).unwrap().len();
    IcebergStagedFile {
        staged_path,
        relative_name: name.to_owned(),
        partition_values: HashMap::new(),
        rows_written,
        bytes_written,
        remote_uri: None,
        precomputed_stats: None,
    }
}

fn load_local_metadata(table_dir: &Path) -> IcebergTableMetadata {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver: u64 = hint.trim().parse().unwrap();
    let path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    IcebergTableMetadata::load_from_file(&path).unwrap()
}

fn s3_creds(s3_addr: SocketAddr) -> StorageCredentials {
    let mut cfg = HashMap::new();
    cfg.insert("s3.endpoint".into(), format!("http://{s3_addr}"));
    cfg.insert("s3.region".into(), "us-east-1".into());
    cfg.insert("s3.access-key-id".into(), EXPECTED_AK.into());
    cfg.insert("s3.secret-access-key".into(), EXPECTED_SK.into());
    cfg.insert("s3.path-style-access".into(), "true".into());
    StorageCredentials::from_properties(format!("s3://{BUCKET}"), cfg).unwrap()
}

#[test]
fn local_cas_expected_snapshot_match_and_conflict() {
    let dir = TestDir::new("iceberg_cas_local");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();

    // 1. Initial commit on non-existent table requires expected_snapshot_id = None.
    let f1 = stage_parquet(&staging, "part-1.parquet", &[1, 2], &["a", "b"]);
    let opts1 = SinkOptions::default()
        .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireEmpty)
        .with_iceberg_summary_property("my.checkpoint", "100")
        .with_iceberg_summary_property("my.source", "src-a");
    let res1 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f1],
        IcebergCommitMode::Overwrite,
        &opts1,
    )
    .unwrap();
    let meta1 = load_local_metadata(&table_dir);
    assert_eq!(meta1.current_snapshot_id, Some(res1.snapshot_id));
    let snap1 = meta1.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap1.summary.get("my.checkpoint").map(String::as_str),
        Some("100")
    );
    assert_eq!(
        snap1.summary.get("my.source").map(String::as_str),
        Some("src-a")
    );
    assert_eq!(
        snap1.summary.get("total-records").map(String::as_str),
        Some("2")
    );

    // 2. Stale expected_snapshot_id = None fails with CasConflict and preserves v1.
    let f_stale_none = stage_parquet(&staging, "part-stale-none.parquet", &[9], &["x"]);
    let err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f_stale_none],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireEmpty),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);
    assert_eq!(
        load_local_metadata(&table_dir).current_snapshot_id,
        Some(res1.snapshot_id)
    );

    // 3. Wrong snapshot ID fails with CasConflict.
    let f_wrong = stage_parquet(&staging, "part-wrong.parquet", &[9], &["x"]);
    let err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f_wrong],
        IcebergCommitMode::Append,
        &SinkOptions::default().with_iceberg_expected_snapshot(
            IcebergSnapshotPrecondition::RequireSnapshot(res1.snapshot_id + 999),
        ),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);

    // 4. Matching expected_snapshot_id appends and updates custom summary properties.
    let f2 = stage_parquet(&staging, "part-2.parquet", &[3, 4, 5], &["c", "d", "e"]);
    let opts2 = SinkOptions::default()
        .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(
            res1.snapshot_id,
        ))
        .with_iceberg_summary_property("my.checkpoint", "200");
    let res2 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f2],
        IcebergCommitMode::Append,
        &opts2,
    )
    .unwrap();
    let meta2 = load_local_metadata(&table_dir);
    assert_eq!(meta2.current_snapshot_id, Some(res2.snapshot_id));
    let snap2 = meta2.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(snap2.parent_snapshot_id, Some(res1.snapshot_id));
    assert_eq!(
        snap2.summary.get("my.checkpoint").map(String::as_str),
        Some("200")
    );
    assert_eq!(
        snap2.summary.get("total-records").map(String::as_str),
        Some("5")
    );

    // 5. Overwrite with stale s1 fails; matching s2 succeeds.
    let f_ov_stale = stage_parquet(&staging, "part-ov-stale.parquet", &[10], &["z"]);
    let err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f_ov_stale],
        IcebergCommitMode::Overwrite,
        &SinkOptions::default().with_iceberg_expected_snapshot(
            IcebergSnapshotPrecondition::RequireSnapshot(res1.snapshot_id),
        ),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);

    let f3 = stage_parquet(&staging, "part-3.parquet", &[10], &["z"]);
    let opts3 = SinkOptions::default()
        .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(
            res2.snapshot_id,
        ))
        .with_iceberg_summary_property("my.checkpoint", "300");
    let res3 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f3],
        IcebergCommitMode::Overwrite,
        &opts3,
    )
    .unwrap();
    let meta3 = load_local_metadata(&table_dir);
    assert_eq!(meta3.current_snapshot_id, Some(res3.snapshot_id));
    let snap3 = meta3.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap3.summary.get("my.checkpoint").map(String::as_str),
        Some("300")
    );
    assert_eq!(
        snap3.summary.get("total-records").map(String::as_str),
        Some("1")
    );
}

#[test]
fn local_zero_row_commit_advances_summary_under_cas() {
    let dir = TestDir::new("iceberg_cas_zero_row");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();

    let f1 = stage_parquet(&staging, "part-1.parquet", &[1, 2], &["a", "b"]);
    let res1 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f1],
        IcebergCommitMode::Overwrite,
        &SinkOptions::default()
            .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireEmpty)
            .with_iceberg_summary_property("watermark.v", "10"),
    )
    .unwrap();

    // 0-row append advances snapshot & summary atomically while preserving total-records.
    let res2 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(
                res1.snapshot_id,
            ))
            .with_iceberg_summary_property("watermark.v", "20"),
    )
    .unwrap();
    assert_ne!(res2.snapshot_id, res1.snapshot_id);
    assert!(res2.committed_files.is_empty());

    let meta2 = load_local_metadata(&table_dir);
    let snap2 = meta2.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(snap2.parent_snapshot_id, Some(res1.snapshot_id));
    assert_eq!(
        snap2.summary.get("added-data-files").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap2.summary.get("added-records").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap2.summary.get("total-records").map(String::as_str),
        Some("2")
    );
    assert_eq!(
        snap2.summary.get("watermark.v").map(String::as_str),
        Some("20")
    );

    // Replaying with stale s1 now fails with CasConflict.
    let err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(
                res1.snapshot_id,
            ))
            .with_iceberg_summary_property("watermark.v", "30"),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);
}

#[test]
fn rejects_reserved_and_invalid_summary_keys_and_empty_table_rules() {
    let dir = TestDir::new("iceberg_cas_validation");
    let table_dir = dir.path().join("tbl");
    let schema = sample_schema();

    for reserved in [
        "operation",
        "added-data-files",
        "added-records",
        "added-files-size",
        "total-data-files",
        "total-records",
        "total-files-size",
        "total-delete-files",
        "total-position-deletes",
        "total-equality-deletes",
    ] {
        let err = IcebergTableWriter::commit_parquet_files_with_options(
            &table_dir,
            &schema,
            &[],
            &[],
            IcebergCommitMode::Overwrite,
            &SinkOptions::default().with_iceberg_summary_property(reserved, "fake"),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "reserved key '{reserved}'");
    }

    for (bad_k, bad_v) in [
        ("", "v"),
        (" leading", "v"),
        ("bad\nkey", "v"),
        ("good.key", ""),
    ] {
        let err = IcebergTableWriter::commit_parquet_files_with_options(
            &table_dir,
            &schema,
            &[],
            &[],
            IcebergCommitMode::Overwrite,
            &SinkOptions::default().with_iceberg_summary_property(bad_k, bad_v),
        )
        .unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::InvalidSql,
            "bad ({bad_k:?}, {bad_v:?})"
        );
    }

    let neg_err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[],
        IcebergCommitMode::Overwrite,
        &SinkOptions::default()
            .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(-1)),
    )
    .unwrap_err();
    assert_eq!(neg_err.code, ErrorCode::InvalidSql);

    // Empty table creation rejects custom snapshot summary properties.
    let empty_summary_err = IcebergTableWriter::create_empty_table_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &SinkOptions::default().with_iceberg_summary_property("k", "v"),
        false,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_eq!(empty_summary_err.code, ErrorCode::InvalidSql);

    // Empty table creation enforces expected_snapshot_id.
    let empty_cas_err = IcebergTableWriter::create_empty_table_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &SinkOptions::default()
            .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(42)),
        false,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_eq!(empty_cas_err.code, ErrorCode::CasConflict);

    IcebergTableWriter::create_empty_table_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &SinkOptions::default()
            .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireEmpty),
        false,
        &StorageCredentials::default(),
    )
    .unwrap();
}

#[test]
fn sink_config_serde_roundtrips_expected_snapshot_and_summary() {
    for expected in [
        IcebergSnapshotPrecondition::Unchecked,
        IcebergSnapshotPrecondition::RequireEmpty,
        IcebergSnapshotPrecondition::RequireSnapshot(42),
    ] {
        let mut cfg = SinkConfig::new("/tmp/tbl");
        cfg.iceberg_expected_snapshot = expected;
        cfg.iceberg_summary_properties
            .insert("cursor.id".into(), "77".into());
        let json = serde_json::to_string(&cfg).unwrap();
        let decoded: SinkConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.iceberg_expected_snapshot, expected);
        assert_eq!(
            decoded
                .iceberg_summary_properties
                .get("cursor.id")
                .map(String::as_str),
            Some("77")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_s3_cas_precheck_and_no_blind_retry_on_conflict() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let state_bg = Arc::clone(&state);

    tokio::task::spawn_blocking(move || {
        let dir = TestDir::new("iceberg_cas_remote");
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).unwrap();
        let creds = s3_creds(addr);
        let schema = sample_schema();
        let location = format!("s3://{BUCKET}/cas-tbl");

        // 1. Initial remote commit with expected_snapshot_id = None + custom summary.
        let f1 = stage_parquet(&staging, "part-1.parquet", &[1, 2], &["a", "b"]);
        let res1 = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[f1],
            SinkWriteMode::Overwrite,
            &SinkOptions::default()
                .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireEmpty)
                .with_iceberg_summary_property("cursor.offset", "10"),
            &creds,
        )
        .unwrap();
        assert_eq!(res1.metadata_version, 1);

        let v1_bytes = state_bg
            .objects
            .read()
            .unwrap()
            .get("cas-tbl/metadata/v1.metadata.json")
            .cloned()
            .unwrap();
        let meta1: IcebergTableMetadata = serde_json::from_slice(&v1_bytes).unwrap();
        assert_eq!(
            meta1
                .resolve_snapshot(None)
                .unwrap()
                .unwrap()
                .summary
                .get("cursor.offset")
                .map(String::as_str),
            Some("10")
        );

        // 2. Stale expected_snapshot_id fails BEFORE uploading staged data files.
        let keys_before: usize = state_bg.objects.read().unwrap().len();
        let f_stale = stage_parquet(&staging, "part-stale.parquet", &[9], &["stale"]);
        let err = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[f_stale],
            SinkWriteMode::Append,
            &SinkOptions::default().with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(res1.snapshot_id + 7)),
            &creds,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::CasConflict);
        assert_eq!(
            state_bg.objects.read().unwrap().len(),
            keys_before,
            "stale CAS precondition must fail before uploading new data objects"
        );

        // 3. Matching expected_snapshot_id succeeds and persists updated summary.
        let f2 = stage_parquet(&staging, "part-2.parquet", &[3], &["c"]);
        let res2 = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[f2],
            SinkWriteMode::Append,
            &SinkOptions::default()
                .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(res1.snapshot_id))
                .with_iceberg_summary_property("cursor.offset", "20"),
            &creds,
        )
        .unwrap();
        assert_eq!(res2.metadata_version, 2);

        // 4. Simulate an in-flight concurrent commit race via MockS3Server::cas_inject_once:
        // our pre-check sees v2 (matching s2), uploads staged data, then the conditional PUT of
        // v3.metadata.json collides with a competing writer's v3. With explicit
        // expected_snapshot_id = Some(s2), the writer MUST NOT blindly retry Append onto v4;
        // it must fail with CasConflict and clean up all uncommitted objects.
        let v2_bytes = state_bg
            .objects
            .read()
            .unwrap()
            .get("cas-tbl/metadata/v2.metadata.json")
            .cloned()
            .unwrap();
        *state_bg.cas_inject_once.write().unwrap() =
            Some(("cas-tbl/metadata/v3.metadata.json".into(), v2_bytes));
        let keys_before_race: usize = state_bg.objects.read().unwrap().len();

        let f3 = stage_parquet(&staging, "part-3.parquet", &[4], &["d"]);
        let race_err = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[f3],
            SinkWriteMode::Append,
            &SinkOptions::default()
                .with_iceberg_expected_snapshot(IcebergSnapshotPrecondition::RequireSnapshot(res2.snapshot_id))
                .with_iceberg_summary_property("cursor.offset", "30"),
            &creds,
        )
        .unwrap_err();
        assert_eq!(race_err.code, ErrorCode::CasConflict);
        assert!(
            !state_bg
                .objects
                .read()
                .unwrap()
                .contains_key("cas-tbl/metadata/v4.metadata.json"),
            "explicit expected_snapshot_id must not retry onto v4 after v3 CAS conflict"
        );
        assert_eq!(
            state_bg.objects.read().unwrap().len(),
            keys_before_race + 1,
            "uncommitted remote data/manifest objects must be cleaned up on CAS conflict (only injected v3 remains)"
        );
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphan_scan_reads_each_shared_manifest_once() {
    let state = Arc::new(MockS3Server::default());
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let dir = TestDir::new("iceberg_orphans");
        let creds = s3_creds(addr);
        let location = format!("s3://{BUCKET}/history");
        for id in 0..8 {
            let file = stage_parquet(dir.path(), &format!("{id}.parquet"), &[id], &["row"]);
            // The last overwrite leaves the earlier data reachable only through history.
            let mode = if id == 0 || id == 7 {
                SinkWriteMode::Overwrite
            } else {
                SinkWriteMode::Append
            };
            IcebergTableWriter::commit_parquet_files_location_with_options(
                &location,
                &sample_schema(),
                &[],
                &[file],
                mode,
                &SinkOptions::default(),
                &creds,
            )
            .unwrap();
        }
        state.insert("history/data/orphan", vec![1]);
        state.clear_counts();
        let report = goose_io::iceberg::remove_orphan_files_location(
            &location,
            None,
            true,
            &creds,
            &goose_ir::WriteOriginWire::Adhoc,
        )
        .unwrap();
        let avro: Vec<_> = state
            .keys_with_prefix("history/metadata/")
            .into_iter()
            .filter(|key| key.ends_with(".avro"))
            .collect();
        assert_eq!(avro.len(), 16);
        let assert_once = || {
            let gets = state.snapshot_get_counts();
            for key in &avro {
                assert_eq!(gets.get(key), Some(&1), "{key}");
            }
        };
        assert_once();
        let data: Vec<_> = report
            .orphan_paths
            .into_iter()
            .filter(|path| path.contains("/data/"))
            .collect();
        assert_eq!(data, [format!("{location}/data/orphan")]);

        // The penultimate snapshot still uses the manifests of all six expired snapshots.
        state.clear_counts();
        let expiration = goose_io::iceberg::expire_snapshots_location(
            &location,
            2,
            None,
            &creds,
            &goose_ir::WriteOriginWire::Adhoc,
        )
        .unwrap();
        assert_eq!(expiration.snapshots_expired, 6);
        assert_once();
        assert_eq!(state.keys_with_prefix("history/data/").len(), 9);
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
}
