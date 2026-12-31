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

use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::CommitPrecondition;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::iceberg::IcebergCommitMode;
use goose_lakehouse::iceberg::IcebergStagedFile;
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

    // 0. Requiring a non-zero version on an empty / absent table formats human-readably.
    let f_nonempty_req = stage_parquet(&staging, "part-nonempty-req.parquet", &[1], &["a"]);
    let empty_err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f_nonempty_req],
        IcebergCommitMode::Overwrite,
        &SinkOptions::default().with_expected_version(CommitPrecondition::RequireVersion(42)),
    )
    .unwrap_err();
    assert_eq!(empty_err.code, ErrorCode::CasConflict);
    assert_eq!(
        empty_err.message,
        "CAS precondition failed: expected version 42, found empty table (version 0)"
    );

    // 1. Initial commit on non-existent table requires expected_snapshot_id = None.
    let f1 = stage_parquet(&staging, "part-1.parquet", &[1, 2], &["a", "b"]);
    let opts1 = SinkOptions::default()
        .with_expected_version(CommitPrecondition::RequireEmpty)
        .with_commit_property("my.checkpoint", "100")
        .with_commit_property("my.source", "src-a");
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
        &SinkOptions::default().with_expected_version(CommitPrecondition::RequireEmpty),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);
    assert_eq!(
        err.message,
        format!(
            "CAS precondition failed: expected empty table (version 0), found version {}",
            res1.snapshot_id
        )
    );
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
        &SinkOptions::default()
            .with_expected_version(CommitPrecondition::RequireVersion(res1.snapshot_id + 999)),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);
    assert_eq!(
        err.message,
        format!(
            "CAS precondition failed: expected version {}, found version {}",
            res1.snapshot_id + 999,
            res1.snapshot_id
        )
    );

    // 4. Matching expected_snapshot_id appends and updates custom summary properties.
    let f2 = stage_parquet(&staging, "part-2.parquet", &[3, 4, 5], &["c", "d", "e"]);
    let opts2 = SinkOptions::default()
        .with_expected_version(CommitPrecondition::RequireVersion(res1.snapshot_id))
        .with_commit_property("my.checkpoint", "200");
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
        &SinkOptions::default()
            .with_expected_version(CommitPrecondition::RequireVersion(res1.snapshot_id)),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);

    let f3 = stage_parquet(&staging, "part-3.parquet", &[10], &["z"]);
    let opts3 = SinkOptions::default()
        .with_expected_version(CommitPrecondition::RequireVersion(res2.snapshot_id))
        .with_commit_property("my.checkpoint", "300");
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
            .with_expected_version(CommitPrecondition::RequireEmpty)
            .with_commit_property("watermark.v", "10"),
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
            .with_expected_version(CommitPrecondition::RequireVersion(res1.snapshot_id))
            .with_commit_property("watermark.v", "20"),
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
            .with_expected_version(CommitPrecondition::RequireVersion(res1.snapshot_id))
            .with_commit_property("watermark.v", "30"),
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
            &SinkOptions::default().with_commit_property(reserved, "fake"),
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
            &SinkOptions::default().with_commit_property(bad_k, bad_v),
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
        &SinkOptions::default().with_expected_version(CommitPrecondition::RequireVersion(-1)),
    )
    .unwrap_err();
    assert_eq!(neg_err.code, ErrorCode::InvalidSql);

    // Empty table creation rejects custom snapshot summary properties.
    let empty_summary_err = IcebergTableWriter::create_empty_table_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &SinkOptions::default().with_commit_property("k", "v"),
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
        &SinkOptions::default().with_expected_version(CommitPrecondition::RequireVersion(42)),
        false,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_eq!(empty_cas_err.code, ErrorCode::CasConflict);

    IcebergTableWriter::create_empty_table_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &SinkOptions::default().with_expected_version(CommitPrecondition::RequireEmpty),
        false,
        &StorageCredentials::default(),
    )
    .unwrap();
}

#[test]
fn sink_config_serde_roundtrips_expected_snapshot_and_summary() {
    for expected in [
        CommitPrecondition::Unchecked,
        CommitPrecondition::RequireEmpty,
        CommitPrecondition::RequireVersion(42),
    ] {
        let mut cfg = SinkConfig::new("/tmp/tbl");
        cfg.expected_version = expected;
        cfg.commit_properties
            .insert("cursor.id".into(), "77".into());
        let json = serde_json::to_string(&cfg).unwrap();
        let decoded: SinkConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.expected_version, expected);
        assert_eq!(
            decoded
                .commit_properties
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
                .with_expected_version(CommitPrecondition::RequireEmpty)
                .with_commit_property("cursor.offset", "10"),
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
            &SinkOptions::default().with_expected_version(CommitPrecondition::RequireVersion(res1.snapshot_id + 7)),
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
                .with_expected_version(CommitPrecondition::RequireVersion(res1.snapshot_id))
                .with_commit_property("cursor.offset", "20"),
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
                .with_expected_version(CommitPrecondition::RequireVersion(res2.snapshot_id))
                .with_commit_property("cursor.offset", "30"),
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
        let report = goose_lakehouse::iceberg::remove_orphan_files_location(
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
        let expiration = goose_lakehouse::iceberg::expire_snapshots_location(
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

fn run_local_compaction(table_dir: &Path) -> goose_lakehouse::DataCompactionReport {
    let config = goose_lakehouse::DataCompactionConfig::default();
    let plan = goose_lakehouse::plan_data_compaction(table_dir, &config).unwrap();
    let run = goose_lakehouse::iceberg::compact::CompactionRun::start(table_dir, true)
        .unwrap()
        .unwrap();
    let outcomes = plan
        .groups
        .iter()
        .map(|group| {
            goose_lakehouse::execute_compaction_group(&goose_lakehouse::CompactionGroupTask {
                table_dir: plan.table_dir.clone(),
                table_location: plan.table_location.clone(),
                base_metadata_location: plan.base_metadata_location.clone(),
                storage_credentials: Vec::new(),
                base_snapshot_id: plan.base_snapshot_id,
                group_id: group.group_id,
                partition_spec_id: group.partition_spec_id,
                input_file_paths: group.input_file_paths.clone(),
                target_file_size_bytes: config.target_file_size_bytes,
                sort_by: config.sort_by.clone(),
                encoder: config.encoder.clone(),
                staging_dir: run.staging_dir().to_path_buf(),
                run_id: run.run_id().to_owned(),
                worker_id: 0,
            })
            .unwrap()
        })
        .collect();
    goose_lakehouse::commit_data_compaction(&plan, outcomes).unwrap()
}

fn read_table_ids(table_dir: &Path) -> Vec<i64> {
    use goose_io::TableSource as _;
    let source = goose_lakehouse::IcebergTableSource::open("tbl", table_dir, None).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut ids = Vec::new();
    for morsel in morsels {
        for batch in source.read_morsel(&morsel, 1024).unwrap() {
            for row in 0..batch.num_rows {
                if let ScalarValue::Int64(id) = batch.column(0).get_scalar(row) {
                    ids.push(id);
                }
            }
        }
    }
    ids.sort();
    ids
}

#[test]
fn compaction_and_manifest_rewrite_preserve_custom_summary_and_strip_stale_metrics() {
    let dir = TestDir::new("iceberg_compact_summary_preserve");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();

    let s1 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "p1.parquet", &[1, 2], &["a", "b"])],
        IcebergCommitMode::Overwrite,
        &SinkOptions::default()
            .with_commit_property("gooseflow.upstream_watermarks", "raw:10")
            .with_commit_property("gooseflow.refresh_mode", "full")
            .with_commit_property("custom.owner", "team-a"),
    )
    .unwrap();
    let _s2 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "p2.parquet", &[3, 4], &["c", "d"])],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_expected_version(CommitPrecondition::RequireVersion(s1.snapshot_id))
            .with_commit_property("gooseflow.upstream_watermarks", "raw:20")
            .with_commit_property("gooseflow.refresh_mode", "incremental")
            .with_commit_property("custom.owner", "team-a"),
    )
    .unwrap();

    // 1. Manifest rewrite preserves custom summary entries and strips stale append delta keys.
    let rw = goose_lakehouse::rewrite_manifests(&table_dir, 1 << 20).unwrap();
    assert!(rw.committed);
    let rw_meta = load_local_metadata(&table_dir);
    let rw_snap = rw_meta.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        rw_snap.summary.get("operation").map(String::as_str),
        Some("replace")
    );
    assert_eq!(
        rw_snap
            .summary
            .get("gooseflow.upstream_watermarks")
            .map(String::as_str),
        Some("raw:20")
    );
    assert_eq!(
        rw_snap
            .summary
            .get("gooseflow.refresh_mode")
            .map(String::as_str),
        Some("incremental")
    );
    assert_eq!(
        rw_snap.summary.get("custom.owner").map(String::as_str),
        Some("team-a")
    );
    assert_eq!(
        rw_snap.summary.get("total-records").map(String::as_str),
        Some("4")
    );
    assert!(!rw_snap.summary.contains_key("added-data-files"));
    assert!(!rw_snap.summary.contains_key("added-records"));
    assert!(!rw_snap.summary.contains_key("added-files-size"));
    assert!(!rw_snap.summary.contains_key("added-delete-files"));

    // 2. Data compaction (`OPTIMIZE`) preserves custom summary entries and freshly computes data
    //    compaction metrics without leaking `manifests-replaced` / `manifests-created`.
    let compacted = run_local_compaction(&table_dir);
    assert!(compacted.committed);
    assert_eq!(compacted.data_files_after, 1);
    let opt_meta = load_local_metadata(&table_dir);
    let opt_snap = opt_meta.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        opt_snap.summary.get("operation").map(String::as_str),
        Some("replace")
    );
    assert_eq!(
        opt_snap
            .summary
            .get("gooseflow.upstream_watermarks")
            .map(String::as_str),
        Some("raw:20")
    );
    assert_eq!(
        opt_snap
            .summary
            .get("gooseflow.refresh_mode")
            .map(String::as_str),
        Some("incremental")
    );
    assert_eq!(
        opt_snap.summary.get("custom.owner").map(String::as_str),
        Some("team-a")
    );
    assert_eq!(
        opt_snap.summary.get("total-data-files").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        opt_snap.summary.get("total-records").map(String::as_str),
        Some("4")
    );
    assert!(!opt_snap.summary.contains_key("manifests-replaced"));
    assert!(!opt_snap.summary.contains_key("manifests-created"));

    // 3. Rebased compaction inherits the latest head snapshot's custom watermarks, never the stale
    //    planned snapshot's watermarks.
    let _s3 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "p3.parquet", &[5], &["e"])],
        IcebergCommitMode::Append,
        &SinkOptions::default().with_commit_property("gooseflow.upstream_watermarks", "raw:30"),
    )
    .unwrap();
    let config = goose_lakehouse::DataCompactionConfig::default();
    let stale_plan = goose_lakehouse::plan_data_compaction(&table_dir, &config).unwrap();
    let run = goose_lakehouse::iceberg::compact::CompactionRun::start(&table_dir, true)
        .unwrap()
        .unwrap();
    let outcomes: Vec<_> = stale_plan
        .groups
        .iter()
        .map(|group| {
            goose_lakehouse::execute_compaction_group(&goose_lakehouse::CompactionGroupTask {
                table_dir: stale_plan.table_dir.clone(),
                table_location: stale_plan.table_location.clone(),
                base_metadata_location: stale_plan.base_metadata_location.clone(),
                storage_credentials: Vec::new(),
                base_snapshot_id: stale_plan.base_snapshot_id,
                group_id: group.group_id,
                partition_spec_id: group.partition_spec_id,
                input_file_paths: group.input_file_paths.clone(),
                target_file_size_bytes: config.target_file_size_bytes,
                sort_by: config.sort_by.clone(),
                encoder: config.encoder.clone(),
                staging_dir: run.staging_dir().to_path_buf(),
                run_id: run.run_id().to_owned(),
                worker_id: 0,
            })
            .unwrap()
        })
        .collect();
    // Concurrent append advances watermark raw:30 -> raw:40 before compaction commits.
    let _s4 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "p4.parquet", &[6], &["f"])],
        IcebergCommitMode::Append,
        &SinkOptions::default().with_commit_property("gooseflow.upstream_watermarks", "raw:40"),
    )
    .unwrap();
    let rebased = goose_lakehouse::commit_data_compaction(&stale_plan, outcomes).unwrap();
    assert!(rebased.committed);
    let rebased_meta = load_local_metadata(&table_dir);
    let rebased_snap = rebased_meta.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        rebased_snap
            .summary
            .get("gooseflow.upstream_watermarks")
            .map(String::as_str),
        Some("raw:40")
    );
    assert_eq!(read_table_ids(&table_dir), vec![1, 2, 3, 4, 5, 6]);
}

#[test]
fn logical_cas_expected_snapshot_allows_pure_replace_chains_and_rejects_mutations() {
    let dir = TestDir::new("iceberg_logical_cas_matrix");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();

    // Base state: two appends so both manifest rewrite and data compaction have work to do.
    let s1 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "a1.parquet", &[1, 2], &["a", "b"])],
        IcebergCommitMode::Overwrite,
        &SinkOptions::default().with_commit_property("gooseflow.upstream_watermarks", "src:1"),
    )
    .unwrap();
    let s2 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "a2.parquet", &[3, 4], &["c", "d"])],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_expected_version(CommitPrecondition::RequireVersion(s1.snapshot_id))
            .with_commit_property("gooseflow.upstream_watermarks", "src:2"),
    )
    .unwrap();

    // Multi-hop pure physical replace chain: s2 -> r1 (rewrite_manifests) -> r2 (OPTIMIZE).
    let r1 = goose_lakehouse::rewrite_manifests(&table_dir, 1 << 20).unwrap();
    assert!(r1.committed);
    let r2 = run_local_compaction(&table_dir);
    assert!(r2.committed);
    let r2_id = r2.new_snapshot_id.unwrap();
    assert_ne!(r2_id, s2.snapshot_id);

    // RequireEmpty must still reject a compacted non-empty table.
    let empty_err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "empty_err.parquet", &[99], &["x"])],
        IcebergCommitMode::Append,
        &SinkOptions::default().with_expected_version(CommitPrecondition::RequireEmpty),
    )
    .unwrap_err();
    assert_eq!(empty_err.code, ErrorCode::CasConflict);

    // Expected s1 has an intervening `append` (s2) -> must reject with CasConflict.
    let stale_append_err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "stale_s1.parquet", &[99], &["x"])],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_expected_version(CommitPrecondition::RequireVersion(s1.snapshot_id)),
    )
    .unwrap_err();
    assert_eq!(stale_append_err.code, ErrorCode::CasConflict);

    // Expected s2 has ONLY pure `replace` snapshots (r1, r2) with identical schema_id -> succeeds
    // cleanly against r2!
    let s3 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "a3.parquet", &[5], &["e"])],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_expected_version(CommitPrecondition::RequireVersion(s2.snapshot_id))
            .with_commit_property("gooseflow.upstream_watermarks", "src:3"),
    )
    .unwrap();
    let meta3 = load_local_metadata(&table_dir);
    let snap3 = meta3.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(snap3.parent_snapshot_id, Some(r2_id));
    assert_eq!(read_table_ids(&table_dir), vec![1, 2, 3, 4, 5]);

    // Compact s3 -> r3, then evolve schema via ALTER TABLE ADD COLUMN (bumps current_schema_id
    // without creating a new snapshot). Expected s3 MUST now fail with CasConflict!
    let r3 = run_local_compaction(&table_dir);
    assert!(r3.committed);
    let altered = goose_lakehouse::iceberg::writer::alter_table(
        table_dir.to_str().unwrap(),
        &goose_ir::TableChange::AddColumn {
            name: goose_ir::ColumnName {
                name: "extra".to_owned(),
                quoted: false,
            },
            ty: goose_ir::ColumnType {
                data_type: DataType::Int64,
                temporal: None,
            },
            comment: None,
            if_not_exists: false,
        },
        &SinkOptions::default(),
        &StorageCredentials::default(),
    )
    .unwrap();
    assert!(altered);
    let schema_err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "schema_err.parquet", &[6], &["f"])],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_expected_version(CommitPrecondition::RequireVersion(s3.snapshot_id)),
    )
    .unwrap_err();
    assert_eq!(schema_err.code, ErrorCode::CasConflict);

    // Negative boundary matrix on synthetic metadata mutations (delete, overwrite, schema_id
    // mismatch, replace adding deletes, expired ancestor, cycle, non-ancestor, missing schema_id).
    let cases = [
        "delete_op",
        "overwrite_op",
        "replace_schema_changed",
        "replace_adds_deletes",
        "expired_expected",
        "cyclic_parents",
        "non_ancestor",
        "missing_expected_schema_id",
    ];
    for case in cases {
        let case_dir = dir.path().join(format!("case_{case}"));
        let base = IcebergTableWriter::commit_parquet_files_with_options(
            &case_dir,
            &schema,
            &[],
            &[stage_parquet(
                &staging,
                &format!("{case}_0.parquet"),
                &[1],
                &["a"],
            )],
            IcebergCommitMode::Overwrite,
            &SinkOptions::default(),
        )
        .unwrap();
        let hint_path = case_dir.join("metadata/version-hint.text");
        let ver: u64 = std::fs::read_to_string(&hint_path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let meta_path = case_dir.join(format!("metadata/v{ver}.metadata.json"));
        let mut meta = IcebergTableMetadata::load_from_file(&meta_path).unwrap();
        let base_snap = meta.snapshots[0].clone();
        let mut child = base_snap.clone();
        child.snapshot_id = base_snap.snapshot_id + 100;
        child.parent_snapshot_id = Some(base_snap.snapshot_id);
        child.sequence_number = base_snap.sequence_number + 1;
        child.summary =
            std::collections::BTreeMap::from([("operation".to_owned(), "replace".to_owned())]);
        match case {
            "delete_op" => {
                child
                    .summary
                    .insert("operation".to_owned(), "delete".to_owned());
            }
            "overwrite_op" => {
                child
                    .summary
                    .insert("operation".to_owned(), "overwrite".to_owned());
            }
            "replace_schema_changed" => {
                child.schema_id = Some(99);
            }
            "replace_adds_deletes" => {
                child
                    .summary
                    .insert("added-delete-files".to_owned(), "1".to_owned());
            }
            "expired_expected" => {
                meta.snapshots.clear();
            }
            "cyclic_parents" => {
                let mut second = child.clone();
                second.snapshot_id = base_snap.snapshot_id + 200;
                second.parent_snapshot_id = Some(child.snapshot_id);
                child.parent_snapshot_id = Some(second.snapshot_id);
                meta.snapshots.push(second);
            }
            "non_ancestor" => {
                child.parent_snapshot_id = None;
            }
            "missing_expected_schema_id" => {
                meta.snapshots[0].schema_id = None;
            }
            _ => unreachable!(),
        }
        meta.current_snapshot_id = Some(child.snapshot_id);
        meta.last_sequence_number = child.sequence_number.try_into().unwrap();
        meta.snapshots.push(child);
        std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();

        let err = IcebergTableWriter::commit_parquet_files_with_options(
            &case_dir,
            &schema,
            &[],
            &[stage_parquet(
                &staging,
                &format!("{case}_1.parquet"),
                &[2],
                &["b"],
            )],
            IcebergCommitMode::Append,
            &SinkOptions::default()
                .with_expected_version(CommitPrecondition::RequireVersion(base.snapshot_id)),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::CasConflict, "case={case}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_cas_catalog_expected_snapshot_survives_compaction_and_rejects_append() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;

    tokio::task::spawn_blocking(move || {
        let dir = TestDir::new("iceberg_s3_cas_compaction_logical_cas");
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).unwrap();
        let creds = s3_creds(addr);
        let schema = sample_schema();
        let warehouse = format!("s3://{BUCKET}/wh-cas");
        let ns = vec!["flow".to_owned()];
        let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
            &warehouse,
            creds.clone(),
        )
        .unwrap();
        catalog.create_namespace(&ns, Default::default()).unwrap();
        let location =
            goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::default_location(
                &warehouse, &ns, "orders",
            )
            .unwrap();

        let bind = |replace| SinkOptions {
            iceberg_catalog: Some(Box::new(
                catalog
                    .bind_write(&ns, "orders", &location, replace)
                    .unwrap(),
            )),
            ..Default::default()
        };

        let s1 = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[stage_parquet(&staging, "c1.parquet", &[1, 2], &["a", "b"])],
            SinkWriteMode::Overwrite,
            &bind(false).with_commit_property("gooseflow.upstream_watermarks", "u:1"),
            &creds,
        )
        .unwrap();
        let s2 = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[stage_parquet(&staging, "c2.parquet", &[3, 4], &["c", "d"])],
            SinkWriteMode::Append,
            &bind(true)
                .with_expected_version(CommitPrecondition::RequireVersion(s1.snapshot_id))
                .with_commit_property("gooseflow.upstream_watermarks", "u:2"),
            &creds,
        )
        .unwrap();

        // Bind BEFORE compaction runs, then compact the catalog table.
        let bound_at_s2 = bind(true)
            .with_expected_version(CommitPrecondition::RequireVersion(s2.snapshot_id))
            .with_commit_property("gooseflow.upstream_watermarks", "u:3");

        let target = goose_lakehouse::iceberg::s3_cas_catalog::S3CasTableTarget {
            warehouse: warehouse.clone(),
            namespace: ns.clone(),
            name: "orders".to_owned(),
        };
        let cfg = goose_lakehouse::DataCompactionConfig::default();
        let plan = goose_lakehouse::iceberg::plan_data_compaction_catalog(
            &location, &target, &cfg, &creds,
        )
        .unwrap();
        let run_id = goose_io::new_run_id();
        let outcomes: Vec<_> = plan
            .groups
            .iter()
            .map(|group| {
                goose_lakehouse::execute_compaction_group_location(
                    &goose_lakehouse::CompactionGroupTask {
                        table_dir: plan.table_dir.clone(),
                        table_location: plan.table_location.clone(),
                        base_metadata_location: plan.base_metadata_location.clone(),
                        storage_credentials: Vec::new(),
                        base_snapshot_id: plan.base_snapshot_id,
                        group_id: group.group_id,
                        partition_spec_id: group.partition_spec_id,
                        input_file_paths: group.input_file_paths.clone(),
                        target_file_size_bytes: cfg.target_file_size_bytes,
                        sort_by: cfg.sort_by.clone(),
                        encoder: cfg.encoder.clone(),
                        staging_dir: goose_lakehouse::remote_compaction_staging_dir(&run_id),
                        run_id: run_id.clone(),
                        worker_id: 0,
                    },
                    &creds,
                )
                .unwrap()
            })
            .collect();
        let compacted = goose_lakehouse::iceberg::commit_data_compaction_catalog(
            &plan, &target, outcomes, &creds,
        )
        .unwrap();
        assert!(compacted.committed);
        let compacted_snap_id = compacted.new_snapshot_id.unwrap();

        // Compaction preserved watermark u:2 on the catalog table.
        let loaded_after_opt = catalog.load_table(&ns, "orders").unwrap().unwrap();
        assert_eq!(
            loaded_after_opt
                .metadata
                .current()
                .unwrap()
                .summary
                .get("gooseflow.upstream_watermarks")
                .map(String::as_str),
            Some("u:2")
        );

        // Incremental CAS commit bound at s2 succeeds cleanly against the compacted snapshot!
        let s3 = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[stage_parquet(&staging, "c3.parquet", &[5], &["e"])],
            SinkWriteMode::Append,
            &bound_at_s2,
            &creds,
        )
        .unwrap();
        let loaded_s3 = catalog.load_table(&ns, "orders").unwrap().unwrap();
        assert_eq!(
            loaded_s3.metadata.current().unwrap().parent_snapshot_id,
            Some(compacted_snap_id)
        );
        assert_eq!(
            loaded_s3
                .metadata
                .current()
                .unwrap()
                .summary
                .get("gooseflow.upstream_watermarks")
                .map(String::as_str),
            Some("u:3")
        );
        assert_ne!(s3.snapshot_id, compacted_snap_id);

        // Now retrying with stale expected s2 MUST fail because s3 was an `append`.
        let err = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[stage_parquet(&staging, "c4.parquet", &[6], &["f"])],
            SinkWriteMode::Append,
            &bind(true).with_expected_version(CommitPrecondition::RequireVersion(s2.snapshot_id)),
            &creds,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::CasConflict);
        assert_eq!(
            err.message,
            format!(
                "CAS precondition failed: expected version {}, found version {}",
                s2.snapshot_id, s3.snapshot_id
            )
        );
        // Also verify stale binding (bound_at_s2) against S3-CAS head s3 formats cleanly without
        // Some/None/Iceberg.
        let stale_bound_err = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[stage_parquet(&staging, "c5.parquet", &[7], &["g"])],
            SinkWriteMode::Append,
            &bound_at_s2,
            &creds,
        )
        .unwrap_err();
        assert_eq!(stale_bound_err.code, ErrorCode::CasConflict);
        assert_eq!(
            stale_bound_err.message,
            format!(
                "CAS precondition failed: expected version {}, found version {}",
                s2.snapshot_id, s3.snapshot_id
            )
        );
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[test]
fn local_idempotency_key_replay_cleans_staging_and_enforces_validation_and_ownership() {
    let dir = TestDir::new("iceberg_idempotency_local");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();

    // 1. Invalid idempotency tokens are rejected with InvalidSql.
    let too_long = "k".repeat(SinkOptions::MAX_IDEMPOTENCY_KEY_BYTES + 1);
    for bad in ["", " leading", "trailing ", "bad\nkey", too_long.as_str()] {
        let err = IcebergTableWriter::commit_parquet_files_with_options(
            &table_dir,
            &schema,
            &[],
            &[],
            IcebergCommitMode::Overwrite,
            &SinkOptions::default().with_idempotency_key(bad),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "bad={bad:?}");
    }

    // 2. Initial ErrorIfExists commit with idempotency key; replay succeeds idempotently and cleans
    //    up the uncommitted newly staged file instead of failing with AlreadyExists.
    let f1 = stage_parquet(&staging, "init.parquet", &[1, 2], &["a", "b"]);
    let opts1 = SinkOptions::default()
        .with_expected_version(CommitPrecondition::RequireEmpty)
        .with_idempotency_key("req-create-1")
        .with_table_property("goose.managed_by", "gooseflow")
        .with_write_origin(goose_ir::WriteOriginWire::Managed("gooseflow".into()));
    let r1 = IcebergTableWriter::commit_parquet_files_location_with_options(
        table_dir.to_str().unwrap(),
        &schema,
        &[],
        &[f1],
        SinkWriteMode::ErrorIfExists,
        &opts1,
        &StorageCredentials::default(),
    )
    .unwrap();

    // Unauthorized ad-hoc replay MUST still fail ownership check.
    let f_unauth = stage_parquet(&staging, "unauth.parquet", &[1, 2], &["a", "b"]);
    let unauth_err = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f_unauth],
        IcebergCommitMode::Append,
        &SinkOptions::default().with_idempotency_key("req-create-1"),
    )
    .unwrap_err();
    assert_eq!(unauth_err.code, ErrorCode::AccessDenied);

    let f1_replay = stage_parquet(&staging, "init-replay.parquet", &[1, 2], &["a", "b"]);
    let replay_path = f1_replay.staged_path.clone();
    let r1_replay = IcebergTableWriter::commit_parquet_files_location_with_options(
        table_dir.to_str().unwrap(),
        &schema,
        &[],
        &[f1_replay],
        SinkWriteMode::ErrorIfExists,
        &opts1,
        &StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(r1_replay.snapshot_id, r1.snapshot_id);
    assert_eq!(r1_replay.sequence_number, r1.sequence_number);
    assert!(r1_replay.committed_files.is_empty());
    assert!(
        !replay_path.exists(),
        "uncommitted newly staged file must be cleaned up on idempotent replay"
    );
    assert_eq!(read_table_ids(&table_dir), vec![1, 2]);

    // 3. Append with pre-commit expected_snapshot_id + idempotency key; replay after both another
    //    append and compaction still returns the exact original snapshot without double-appending.
    let managed_origin = goose_ir::WriteOriginWire::Managed("gooseflow".into());
    let opts2 = SinkOptions::default()
        .with_expected_version(CommitPrecondition::RequireVersion(r1.snapshot_id))
        .with_idempotency_key("req-app-2")
        .with_write_origin(managed_origin.clone());
    let r2 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[stage_parquet(&staging, "app2.parquet", &[3], &["c"])],
        IcebergCommitMode::Append,
        &opts2,
    )
    .unwrap();
    // Advance table with another append and 0-row commit.
    let r3 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_idempotency_key("req-zero-3")
            .with_write_origin(managed_origin.clone()),
    )
    .unwrap();
    let r3_replay = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_idempotency_key("req-zero-3")
            .with_write_origin(managed_origin),
    )
    .unwrap();
    assert_eq!(r3_replay.snapshot_id, r3.snapshot_id);

    // Late replay of req-app-2 with original pre-commit expected_snapshot_id=r1 succeeds cleanly.
    let f2_replay = stage_parquet(&staging, "app2-replay.parquet", &[3], &["c"]);
    let f2_replay_path = f2_replay.staged_path.clone();
    let r2_replay = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f2_replay],
        IcebergCommitMode::Append,
        &opts2,
    )
    .unwrap();
    assert_eq!(r2_replay.snapshot_id, r2.snapshot_id);
    assert_eq!(r2_replay.sequence_number, r2.sequence_number);
    assert!(!f2_replay_path.exists());
    assert_eq!(read_table_ids(&table_dir), vec![1, 2, 3]);
    assert_eq!(load_local_metadata(&table_dir).snapshots.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_and_s3_cas_idempotency_replay_and_concurrent_race_cleanup() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let state_bg = Arc::clone(&state);

    tokio::task::spawn_blocking(move || {
        let dir = TestDir::new("iceberg_idempotency_remote");
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).unwrap();
        let creds = s3_creds(addr);
        let schema = sample_schema();

        // 1. Standalone S3 table: worker pre-uploaded file replay cleans uncommitted remote file
        //    and preserves already-committed remote file.
        let location = format!("s3://{BUCKET}/idem-tbl");
        let store = goose_io::OpenDalObjectStore::with_credentials(creds.clone());
        let upload_worker = |name: &str, ids: &[i64], labels: &[&str]| -> IcebergStagedFile {
            let mut sf = stage_parquet(&staging, name, ids, labels);
            let bytes = std::fs::read(&sf.staged_path).unwrap();
            let stats = goose_lakehouse::test_utils::iceberg::writer::stats::compute_data_file_stats(
                &sf.staged_path,
                &schema,
                &goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write(
                    &schema,
                    &[1, 2],
                )
                .unwrap(),
            )
            .unwrap();
            let remote_uri = format!("{location}/data/worker-{name}");
            let st = store.clone();
            let uri = remote_uri.clone();
            goose_io::run_io(async move { st.write_all(&uri, bytes).await }).unwrap();
            sf.remote_uri = Some(remote_uri);
            sf.precomputed_stats = Some(stats);
            sf
        };

        let w1 = upload_worker("w1.parquet", &[10, 20], &["x", "y"]);
        let w1_key = w1
            .remote_uri
            .as_deref()
            .unwrap()
            .strip_prefix(&format!("s3://{BUCKET}/"))
            .unwrap()
            .to_owned();
        let opts_w1 = SinkOptions::default()
            .with_expected_version(CommitPrecondition::RequireEmpty)
            .with_idempotency_key("remote-worker-1");
        let committed = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            std::slice::from_ref(&w1),
            SinkWriteMode::ErrorIfExists,
            &opts_w1,
            &creds,
        )
        .unwrap();

        // Replay with a NEW uncommitted worker upload -> deletes new upload, keeps w1 intact!
        let w_dup = upload_worker("w1-dup.parquet", &[10, 20], &["x", "y"]);
        let w_dup_key = w_dup
            .remote_uri
            .as_deref()
            .unwrap()
            .strip_prefix(&format!("s3://{BUCKET}/"))
            .unwrap()
            .to_owned();
        assert!(state_bg.objects.read().unwrap().contains_key(&w_dup_key));
        let replayed = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[w_dup],
            SinkWriteMode::ErrorIfExists,
            &opts_w1,
            &creds,
        )
        .unwrap();
        assert_eq!(replayed.snapshot_id, committed.snapshot_id);
        assert!(
            !state_bg.objects.read().unwrap().contains_key(&w_dup_key),
            "uncommitted duplicate worker upload must be deleted on replay"
        );
        assert!(
            state_bg.objects.read().unwrap().contains_key(&w1_key),
            "committed worker file must remain intact"
        );

        // Replay re-passing the SAME committed worker URI -> MUST NOT delete w1_key!
        let replayed_same_uri = IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[w1],
            SinkWriteMode::Append,
            &opts_w1,
            &creds,
        )
        .unwrap();
        assert_eq!(replayed_same_uri.snapshot_id, committed.snapshot_id);
        assert!(
            state_bg.objects.read().unwrap().contains_key(&w1_key),
            "replaying with already-committed worker URI must not delete live data"
        );

        // 2. Concurrent racing retries with the SAME idempotency key over S3-CAS catalog converge
        //    to a single snapshot with zero orphan files (both create race and overwrite race).
        let warehouse = format!("s3://{BUCKET}/wh-idem");
        let ns = vec!["pipe".to_owned()];
        let catalog =
            goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(&warehouse, creds.clone())
                .unwrap();
        catalog.create_namespace(&ns, Default::default()).unwrap();
        let cat_loc = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::default_location(
            &warehouse, &ns, "events",
        )
        .unwrap();

        let binding = catalog.bind_write(&ns, "events", &cat_loc, false).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let results: Vec<_> = std::thread::scope(|s| {
            (0..2)
                .map(|i| {
                    let staging = &staging;
                    let schema = &schema;
                    let creds = &creds;
                    let cat_loc = &cat_loc;
                    let binding = binding.clone();
                    let barrier = &barrier;
                    s.spawn(move || {
                        let sf = stage_parquet(
                            staging,
                            &format!("race-create-{i}.parquet"),
                            &[100],
                            &["same"],
                        );
                        let opts = SinkOptions {
                            iceberg_catalog: Some(Box::new(binding)),
                            ..Default::default()
                        }
                        .with_idempotency_key("race-create-token");
                        barrier.wait();
                        IcebergTableWriter::commit_parquet_files_location_with_options(
                            cat_loc,
                            schema,
                            &[],
                            &[sf],
                            SinkWriteMode::ErrorIfExists,
                            &opts,
                            creds,
                        )
                        .unwrap()
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect()
        });
        assert_eq!(results[0].snapshot_id, results[1].snapshot_id);
        let loaded = catalog.load_table(&ns, "events").unwrap().unwrap();
        assert_eq!(loaded.metadata.snapshots().len(), 1);
        let data_prefix = format!(
            "{}/data/",
            cat_loc.strip_prefix(&format!("s3://{BUCKET}/")).unwrap()
        );
        assert_eq!(
            state_bg.keys_with_prefix(&data_prefix).len(),
            1,
            "losing concurrent idempotent create must clean up its uncommitted data file"
        );

        // 3. SinkConfig + prepare_remote_sink + commit_sink preflight allows ErrorIfExists and
        //    Overwrite replays with pre-commit expected_snapshot_id + matching
        //    `goose.idempotency_key` without double-appending, while rejecting mismatched keys.
        let sink_loc = format!("s3://{BUCKET}/idem-sink");
        let mut sink_cfg = SinkConfig::new(&sink_loc)
            .with_credentials(creds.clone())
            .with_expected_version(CommitPrecondition::RequireEmpty)
            .with_commit_property(SinkOptions::IDEMPOTENCY_KEY, "sink-idem-1");
        sink_cfg.format = goose_lakehouse::SinkFormat::Iceberg;
        sink_cfg.write_mode = SinkWriteMode::ErrorIfExists;
        let run_sink = |cfg: &SinkConfig, loc: &str, run_name: &str| {
            goose_lakehouse::sink::prepare_remote_sink(cfg, &schema)?;
            let stage_dir = goose_lakehouse::staging_dir_for_location(loc, run_name);
            let mut writer =
                goose_lakehouse::DriverSinkWriter::new(cfg.clone(), schema.clone(), stage_dir, 0, 0)?;
            let batch = RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(77)]).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("ok".into())])
                        .unwrap(),
                ],
            )
            .unwrap();
            writer.write_batch(&batch)?;
            let out = writer.finish()?;
            goose_lakehouse::commit_sink(cfg, &schema, vec![out])
        };
        let first_sink = run_sink(&sink_cfg, &sink_loc, "sink-run-1").unwrap();
        let replay_sink = run_sink(&sink_cfg, &sink_loc, "sink-run-2").unwrap();
        assert_eq!(replay_sink.snapshot_id, first_sink.snapshot_id);
        assert_eq!(replay_sink.files_written, 0);
        assert_eq!(
            state_bg.keys_with_prefix("idem-sink/data/").len(),
            1,
            "sink replay must clean up uncommitted second run upload"
        );
        // Different idempotency key on ErrorIfExists must still fail prepare_remote_sink.
        let mut other_key_cfg = SinkConfig::new(&sink_loc)
            .with_credentials(creds.clone())
            .with_commit_property(SinkOptions::IDEMPOTENCY_KEY, "sink-idem-2");
        other_key_cfg.format = goose_lakehouse::SinkFormat::Iceberg;
        other_key_cfg.write_mode = SinkWriteMode::ErrorIfExists;
        assert_eq!(
            goose_lakehouse::sink::prepare_remote_sink(&other_key_cfg, &schema)
                .unwrap_err()
                .code,
            ErrorCode::CasConflict
        );

        // Local SinkConfig ErrorIfExists replay also passes commit_sink cleanly.
        let local_sink_dir = dir.path().join("local-idem-sink");
        let mut local_cfg = SinkConfig::new(&local_sink_dir)
            .with_expected_version(CommitPrecondition::RequireEmpty)
            .with_commit_property(SinkOptions::IDEMPOTENCY_KEY, "local-sink-1");
        local_cfg.format = goose_lakehouse::SinkFormat::Iceberg;
        local_cfg.write_mode = SinkWriteMode::ErrorIfExists;
        let run_local_sink = |run_name: &str| {
            let stage_dir = goose_lakehouse::staging_dir_for(&local_sink_dir, run_name);
            let mut writer = goose_lakehouse::DriverSinkWriter::new(
                local_cfg.clone(),
                schema.clone(),
                &stage_dir,
                0,
                0,
            )
            .unwrap();
            let batch = RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(88)]).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("local".into())])
                        .unwrap(),
                ],
            )
            .unwrap();
            writer.write_batch(&batch).unwrap();
            let out = writer.finish().unwrap();
            goose_lakehouse::commit_sink(&local_cfg, &schema, vec![out]).unwrap()
        };
        let local_first = run_local_sink("l1");
        let local_replay = run_local_sink("l2");
        assert_eq!(local_replay.snapshot_id, local_first.snapshot_id);
        assert_eq!(local_replay.files_written, 0);
        assert_eq!(read_table_ids(&local_sink_dir), vec![88]);

        // 4. Preflight Overwrite on an S3-CAS catalog table with stale binding + matching
        //    idempotency key passes `preflight_existing_overwrite` and replays cleanly.
        let ov_binding = catalog.bind_write(&ns, "events", &cat_loc, true).unwrap();
        let mut ov_cfg = SinkConfig::new(&cat_loc)
            .with_credentials(creds.clone())
            .with_expected_version(CommitPrecondition::RequireEmpty)
            .with_commit_property(SinkOptions::IDEMPOTENCY_KEY, "race-create-token");
        ov_cfg.format = goose_lakehouse::SinkFormat::Iceberg;
        ov_cfg.write_mode = SinkWriteMode::Overwrite;
        ov_cfg.iceberg_catalog = Some(ov_binding);
        let ov_replay = run_sink(&ov_cfg, &cat_loc, "ov-replay-1").unwrap();
        assert_eq!(ov_replay.snapshot_id, Some(results[0].snapshot_id));
        assert_eq!(ov_replay.files_written, 0);
        assert_eq!(
            state_bg.keys_with_prefix(&data_prefix).len(),
            1,
            "overwrite idempotent replay must clean up its uncommitted staged file"
        );
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_commit_concurrent_compaction_retries_cleanly_while_concurrent_append_conflicts() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let state_bg = Arc::clone(&state);

    let dir = TestDir::new("iceberg_mid_commit_compaction_race");
    let staging = dir.path().join("staging");
    std::fs::create_dir_all(&staging).unwrap();
    let creds = s3_creds(addr);
    let schema = sample_schema();
    let warehouse = format!("s3://{BUCKET}/wh-mid-race");
    let ns = vec!["flow".to_owned()];
    let location = format!("{warehouse}/flow/orders");
    let pointer_key = "wh-mid-race/_catalog/tables/flow/orders.json";

    // Set up 2 small files so OPTIMIZE has a compaction group to commit.
    let s2_id = tokio::task::spawn_blocking({
        let staging = staging.clone();
        let schema = schema.clone();
        let creds = creds.clone();
        let warehouse = warehouse.clone();
        let ns = ns.clone();
        let location = location.clone();
        move || {
            let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                &warehouse,
                creds.clone(),
            )
            .unwrap();
            catalog.create_namespace(&ns, Default::default()).unwrap();
            let b1 = catalog.bind_write(&ns, "orders", &location, false).unwrap();
            let s1 = IcebergTableWriter::commit_parquet_files_location_with_options(
                &location,
                &schema,
                &[],
                &[stage_parquet(&staging, "m1.parquet", &[1, 2], &["a", "b"])],
                SinkWriteMode::Overwrite,
                &SinkOptions {
                    iceberg_catalog: Some(Box::new(b1)),
                    ..Default::default()
                }
                .with_commit_property("gooseflow.upstream_watermarks", "raw:1"),
                &creds,
            )
            .unwrap();
            let b2 = catalog.bind_write(&ns, "orders", &location, true).unwrap();
            let s2 = IcebergTableWriter::commit_parquet_files_location_with_options(
                &location,
                &schema,
                &[],
                &[stage_parquet(&staging, "m2.parquet", &[3, 4], &["c", "d"])],
                SinkWriteMode::Append,
                &SinkOptions {
                    iceberg_catalog: Some(Box::new(b2)),
                    ..Default::default()
                }
                .with_expected_version(CommitPrecondition::RequireVersion(s1.snapshot_id))
                .with_commit_property("gooseflow.upstream_watermarks", "raw:2"),
                &creds,
            )
            .unwrap();
            s2.snapshot_id
        }
    })
    .await
    .unwrap();

    // 1. Pause a pinned RequireVersion(s2) writer right at its S3-CAS pointer PUT; while paused,
    //    commit an OPTIMIZE pure `replace` compaction (`r1`). Releasing the writer must reload onto
    //    `r1` and commit cleanly instead of failing with CasConflict!
    let gate = state.pause_next("PUT", pointer_key);
    let writer_handle = tokio::task::spawn_blocking({
        let staging = staging.clone();
        let schema = schema.clone();
        let creds = creds.clone();
        let warehouse = warehouse.clone();
        let ns = ns.clone();
        let location = location.clone();
        move || {
            let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                &warehouse,
                creds.clone(),
            )
            .unwrap();
            let binding = catalog.bind_write(&ns, "orders", &location, true).unwrap();
            IcebergTableWriter::commit_parquet_files_location_with_options(
                &location,
                &schema,
                &[],
                &[stage_parquet(&staging, "m3.parquet", &[5], &["e"])],
                SinkWriteMode::Append,
                &SinkOptions {
                    iceberg_catalog: Some(Box::new(binding)),
                    ..Default::default()
                }
                .with_expected_version(CommitPrecondition::RequireVersion(s2_id))
                .with_commit_property("gooseflow.upstream_watermarks", "raw:3"),
                &creds,
            )
        }
    });

    gate.wait().await;

    let compacted_snap_id = tokio::task::spawn_blocking({
        let creds = creds.clone();
        let warehouse = warehouse.clone();
        let ns = ns.clone();
        let location = location.clone();
        move || {
            let target = goose_lakehouse::iceberg::s3_cas_catalog::S3CasTableTarget {
                warehouse,
                namespace: ns,
                name: "orders".to_owned(),
            };
            let cfg = goose_lakehouse::DataCompactionConfig::default();
            let plan = goose_lakehouse::iceberg::plan_data_compaction_catalog(
                &location, &target, &cfg, &creds,
            )
            .unwrap();
            let run_id = goose_io::new_run_id();
            let outcomes: Vec<_> = plan
                .groups
                .iter()
                .map(|group| {
                    goose_lakehouse::execute_compaction_group_location(
                        &goose_lakehouse::CompactionGroupTask {
                            table_dir: plan.table_dir.clone(),
                            table_location: plan.table_location.clone(),
                            base_metadata_location: plan.base_metadata_location.clone(),
                            storage_credentials: Vec::new(),
                            base_snapshot_id: plan.base_snapshot_id,
                            group_id: group.group_id,
                            partition_spec_id: group.partition_spec_id,
                            input_file_paths: group.input_file_paths.clone(),
                            target_file_size_bytes: cfg.target_file_size_bytes,
                            sort_by: cfg.sort_by.clone(),
                            encoder: cfg.encoder.clone(),
                            staging_dir: goose_lakehouse::remote_compaction_staging_dir(&run_id),
                            run_id: run_id.clone(),
                            worker_id: 0,
                        },
                        &creds,
                    )
                    .unwrap()
                })
                .collect();
            let report = goose_lakehouse::iceberg::commit_data_compaction_catalog(
                &plan, &target, outcomes, &creds,
            )
            .unwrap();
            assert!(report.committed);
            report.new_snapshot_id.unwrap()
        }
    })
    .await
    .unwrap();

    gate.release.set();
    let s3 = writer_handle.await.unwrap().unwrap();

    let s3_id = tokio::task::spawn_blocking({
        let creds = creds.clone();
        let warehouse = warehouse.clone();
        let ns = ns.clone();
        move || {
            let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                &warehouse, creds,
            )
            .unwrap();
            let loaded = catalog.load_table(&ns, "orders").unwrap().unwrap();
            let head = loaded.metadata.current().unwrap();
            assert_eq!(head.snapshot_id, s3.snapshot_id);
            assert_eq!(head.parent_snapshot_id, Some(compacted_snap_id));
            assert_eq!(
                head.summary
                    .get("gooseflow.upstream_watermarks")
                    .map(String::as_str),
                Some("raw:3")
            );
            s3.snapshot_id
        }
    })
    .await
    .unwrap();

    // 2. Contrast: pause a RequireVersion(s3) writer at its pointer PUT; while paused, commit a
    //    competing logical `Append` (`s4`). Releasing the writer MUST fail with CasConflict and
    //    clean up all uncommitted objects!
    let gate_append = state.pause_next("PUT", pointer_key);
    let losing_handle = tokio::task::spawn_blocking({
        let staging = staging.clone();
        let schema = schema.clone();
        let creds = creds.clone();
        let warehouse = warehouse.clone();
        let ns = ns.clone();
        let location = location.clone();
        move || {
            let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                &warehouse,
                creds.clone(),
            )
            .unwrap();
            let binding = catalog.bind_write(&ns, "orders", &location, true).unwrap();
            IcebergTableWriter::commit_parquet_files_location_with_options(
                &location,
                &schema,
                &[],
                &[stage_parquet(&staging, "m4_loser.parquet", &[99], &["z"])],
                SinkWriteMode::Append,
                &SinkOptions {
                    iceberg_catalog: Some(Box::new(binding)),
                    ..Default::default()
                }
                .with_expected_version(CommitPrecondition::RequireVersion(s3_id)),
                &creds,
            )
        }
    });

    gate_append.wait().await;

    let keys_after_winner = tokio::task::spawn_blocking({
        let staging = staging.clone();
        let schema = schema.clone();
        let creds = creds.clone();
        let warehouse = warehouse.clone();
        let ns = ns.clone();
        let location = location.clone();
        let state_bg = Arc::clone(&state_bg);
        move || {
            let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                &warehouse,
                creds.clone(),
            )
            .unwrap();
            let binding = catalog.bind_write(&ns, "orders", &location, true).unwrap();
            IcebergTableWriter::commit_parquet_files_location_with_options(
                &location,
                &schema,
                &[],
                &[stage_parquet(&staging, "m4_winner.parquet", &[6], &["f"])],
                SinkWriteMode::Append,
                &SinkOptions {
                    iceberg_catalog: Some(Box::new(binding)),
                    ..Default::default()
                }
                .with_expected_version(CommitPrecondition::RequireVersion(s3_id)),
                &creds,
            )
            .unwrap();
            state_bg.keys_with_prefix("wh-mid-race/flow/orders/data/")
        }
    })
    .await
    .unwrap();

    gate_append.release.set();
    let err = losing_handle.await.unwrap().unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);
    let data_keys_final = state_bg.keys_with_prefix("wh-mid-race/flow/orders/data/");
    assert!(
        !data_keys_final
            .iter()
            .any(|key| key.contains("m4_loser.parquet")),
        "losing writer must clean up uncommitted m4_loser.parquet; keys={data_keys_final:?}"
    );
    assert!(
        keys_after_winner
            .iter()
            .any(|key| key.contains("m4_winner.parquet"))
    );

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[test]
fn iceberg_health_watermarks_small_files_dv_compaction_and_reserved_guard() {
    use goose_iceberg_spec::HEALTH_SUMMARY_KEYS;
    use goose_iceberg_spec::SUMMARY_DELETE_ROW_RATIO;
    use goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY;
    use goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES;
    use goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES;
    use goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES;
    use goose_io::TableSource;
    use goose_lakehouse::CompactionGroupTask;
    use goose_lakehouse::DataCompactionConfig;
    use goose_lakehouse::IcebergTableSource;
    use goose_lakehouse::commit_data_compaction;
    use goose_lakehouse::execute_compaction_group;
    use goose_lakehouse::iceberg::IcebergDmlPolicy;
    use goose_lakehouse::iceberg::IcebergDmlRequest;
    use goose_lakehouse::iceberg::commit_iceberg_dml_location;
    use goose_lakehouse::iceberg::compact::CompactionRun;
    use goose_lakehouse::plan_data_compaction;
    use goose_lakehouse::rewrite_manifests;

    // 1. SSOT parity between `goose-ir` and `goose-iceberg-spec`.
    assert_eq!(SinkOptions::IDEMPOTENCY_KEY, SUMMARY_IDEMPOTENCY_KEY);
    for key in HEALTH_SUMMARY_KEYS {
        assert!(
            SinkOptions::is_reserved_commit_property_key(key),
            "missing reserved health key: {key}"
        );
        assert!(SinkOptions::validate_commit_property_entry(key, "0").is_err());
    }

    let dir = TestDir::new("iceberg_health_lifecycle");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();
    let loc = table_dir.to_string_lossy().into_owned();
    let creds = StorageCredentials::default();

    // Negative: user summary properties cannot overwrite any of the 4 canonical health keys.
    for key in HEALTH_SUMMARY_KEYS {
        let f = stage_parquet(&staging, &format!("bad_{key}.parquet"), &[1], &["a"]);
        let err = IcebergTableWriter::commit_parquet_files_with_options(
            &table_dir,
            &schema,
            &[],
            &[f],
            IcebergCommitMode::Overwrite,
            &SinkOptions::default().with_commit_property(key, "99"),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{key}: {}", err.message);
    }

    // 2. Append 4 small files (3 rows each = 12 rows total) with a custom gooseflow watermark.
    let mut last_snap = 0i64;
    for i in 0..4i64 {
        let f = stage_parquet(
            &staging,
            &format!("small_{i}.parquet"),
            &[i * 10, i * 10 + 1, i * 10 + 2],
            &["a", "b", "c"],
        );
        let opts = SinkOptions::default()
            .with_format_version(3)
            .with_commit_property("gooseflow.upstream_watermarks", "raw:4");
        let mode = if i == 0 {
            IcebergCommitMode::Overwrite
        } else {
            IcebergCommitMode::Append
        };
        let res = IcebergTableWriter::commit_parquet_files_with_options(
            &table_dir,
            &schema,
            &[],
            &[f],
            mode,
            &opts,
        )
        .unwrap();
        last_snap = res.snapshot_id;
    }

    let meta_after_appends = load_local_metadata(&table_dir);
    let snap_appends = meta_after_appends.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap_appends
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("4")
    );
    assert_eq!(
        snap_appends
            .summary
            .get(SUMMARY_PUFFIN_DV_FILES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap_appends
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.000000")
    );
    assert_eq!(
        snap_appends
            .summary
            .get(SUMMARY_UNCLUSTERED_BYTES)
            .map(String::as_str),
        Some("0")
    );

    // 3. Delete 3 of 12 rows via Puffin DV across 2 data files (ratio = 3 / 12 = 0.250000).
    let src = IcebergTableSource::open("t", &table_dir, None)
        .unwrap()
        .with_row_locator_columns("__file", "__pos")
        .unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut file_paths = std::collections::BTreeSet::new();
    for morsel in morsels {
        src.read_morsel_streaming(&morsel, 1024, 4 * 1024 * 1024, &mut |batch| {
            for r in 0..batch.num_rows {
                if let ScalarValue::Utf8(path) = batch.columns[2].get_scalar(r) {
                    file_paths.insert(path);
                }
            }
            Ok(true)
        })
        .unwrap();
    }
    let files: Vec<String> = file_paths.into_iter().collect();
    assert_eq!(files.len(), 4);

    let mut dml_req = IcebergDmlRequest::new(last_snap);
    dml_req.policy = IcebergDmlPolicy {
        cow_rewrite_ratio: 0.90,
    };
    dml_req
        .deleted_positions
        .insert(files[0].clone(), vec![0, 1]);
    dml_req.deleted_positions.insert(files[1].clone(), vec![0]);
    let dml = commit_iceberg_dml_location(&loc, dml_req, &creds).unwrap();
    assert!(dml.committed && dml.deleted_rows == 3 && dml.dv_files_written == 1);

    let meta_after_dv = load_local_metadata(&table_dir);
    let snap_dv = meta_after_dv.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap_dv
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("4")
    );
    assert_eq!(
        snap_dv
            .summary
            .get(SUMMARY_PUFFIN_DV_FILES)
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        snap_dv
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.250000")
    );
    assert_eq!(
        snap_dv
            .summary
            .get(SUMMARY_UNCLUSTERED_BYTES)
            .map(String::as_str),
        Some("0")
    );

    // 4. Subsequent append preserves puffin_dv_files, increments small_data_files, and recomputes
    //    delete_row_ratio (3 / 16 = 0.187500).
    let f5 = stage_parquet(
        &staging,
        "small_4.parquet",
        &[40, 41, 42, 43],
        &["d", "e", "f", "g"],
    );
    IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f5],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_format_version(3)
            .with_commit_property("gooseflow.upstream_watermarks", "raw:5"),
    )
    .unwrap();
    let meta_after_append5 = load_local_metadata(&table_dir);
    let snap_append5 = meta_after_append5.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap_append5
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("5")
    );
    assert_eq!(
        snap_append5
            .summary
            .get(SUMMARY_PUFFIN_DV_FILES)
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        snap_append5
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.187500")
    );

    // 5. OPTIMIZE compaction merges all 5 small files + Puffin DVs into 1 file: health watermarks
    //    MUST drop cleanly (never carry forward stale pre-compaction counts), while custom
    //    `gooseflow.*` summary keys still carry forward.
    let cfg = DataCompactionConfig {
        min_file_size_bytes: 64 << 20,
        target_file_size_bytes: 64 << 20,
        min_input_files: 2,
        ..Default::default()
    };
    let plan = plan_data_compaction(&table_dir, &cfg).unwrap();
    assert!(!plan.groups.is_empty());
    let run = CompactionRun::start(&table_dir, true).unwrap().unwrap();
    let outcomes: Vec<_> = plan
        .groups
        .iter()
        .map(|group| {
            execute_compaction_group(&CompactionGroupTask {
                table_dir: plan.table_dir.clone(),
                table_location: plan.table_location.clone(),
                base_metadata_location: plan.base_metadata_location.clone(),
                storage_credentials: vec![],
                base_snapshot_id: plan.base_snapshot_id,
                group_id: group.group_id,
                partition_spec_id: group.partition_spec_id,
                input_file_paths: group.input_file_paths.clone(),
                target_file_size_bytes: cfg.target_file_size_bytes,
                sort_by: cfg.sort_by.clone(),
                encoder: cfg.encoder.clone(),
                staging_dir: run.staging_dir().to_path_buf(),
                run_id: run.run_id().into(),
                worker_id: 0,
            })
            .unwrap()
        })
        .collect();
    let report = commit_data_compaction(&plan, outcomes).unwrap();
    assert!(report.committed);

    let meta_after_compact = load_local_metadata(&table_dir);
    let snap_compact = meta_after_compact.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap_compact
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        snap_compact
            .summary
            .get(SUMMARY_PUFFIN_DV_FILES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap_compact
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.000000")
    );
    assert_eq!(
        snap_compact
            .summary
            .get(SUMMARY_UNCLUSTERED_BYTES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap_compact
            .summary
            .get("gooseflow.upstream_watermarks")
            .map(String::as_str),
        Some("raw:5")
    );

    // 6. Append one more small file (creating a 2nd manifest) and verify `rewrite_manifests` emits
    //    freshly computed health watermarks while preserving custom keys.
    let f6 = stage_parquet(&staging, "small_5.parquet", &[50, 51], &["h", "i"]);
    IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f6],
        IcebergCommitMode::Append,
        &SinkOptions::default()
            .with_format_version(3)
            .with_commit_property("gooseflow.upstream_watermarks", "raw:6"),
    )
    .unwrap();
    let rm = rewrite_manifests(&table_dir, 1 << 20).unwrap();
    assert!(rm.committed);
    let meta_after_rm = load_local_metadata(&table_dir);
    let snap_rm = meta_after_rm.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        snap_rm
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("2")
    );
    assert_eq!(
        snap_rm
            .summary
            .get(SUMMARY_PUFFIN_DV_FILES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap_rm
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.000000")
    );
    assert_eq!(
        snap_rm
            .summary
            .get(SUMMARY_UNCLUSTERED_BYTES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap_rm
            .summary
            .get("gooseflow.upstream_watermarks")
            .map(String::as_str),
        Some("raw:6")
    );
}

#[test]
fn iceberg_health_watermarks_sorted_unclustered_ratio_rounding_and_legacy_backfill() {
    use goose_iceberg_spec::HEALTH_SUMMARY_KEYS;
    use goose_iceberg_spec::SUMMARY_DELETE_ROW_RATIO;
    use goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES;
    use goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES;
    use goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES;
    use goose_io::TableSource;
    use goose_lakehouse::CompactionGroupTask;
    use goose_lakehouse::DataCompactionConfig;
    use goose_lakehouse::IcebergTableSource;
    use goose_lakehouse::commit_data_compaction;
    use goose_lakehouse::execute_compaction_group;
    use goose_lakehouse::iceberg::IcebergDmlPolicy;
    use goose_lakehouse::iceberg::IcebergDmlRequest;
    use goose_lakehouse::iceberg::commit_iceberg_dml_location;
    use goose_lakehouse::iceberg::compact::CompactionRun;
    use goose_lakehouse::plan_data_compaction;

    let dir = TestDir::new("iceberg_health_sorted_backfill");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("sorted_tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();
    let creds = StorageCredentials::default();
    let loc = table_dir.to_string_lossy().into_owned();

    // 1. Create a sorted v3 table ordered by `id ASC`.
    let mut create_opts = SinkOptions::default().with_format_version(3);
    create_opts.sort_order.push(goose_ir::SinkSortField {
        name: "id".into(),
        asc: true,
        nulls_first: false,
    });
    IcebergTableWriter::create_empty_table_with_options(
        &loc,
        &schema,
        &[],
        &create_opts,
        false,
        &creds,
    )
    .unwrap();

    // First sorted file [1, 3, 5]: single file has 0 unclustered bytes.
    let f1 = stage_parquet(&staging, "s1.parquet", &[1, 3, 5], &["a", "b", "c"]);
    IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f1],
        IcebergCommitMode::Append,
        &SinkOptions::default().with_format_version(3),
    )
    .unwrap();
    let snap1 = load_local_metadata(&table_dir)
        .resolve_snapshot(None)
        .unwrap()
        .unwrap()
        .clone();
    assert_eq!(
        snap1
            .summary
            .get(SUMMARY_UNCLUSTERED_BYTES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap1
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("1")
    );

    // Append overlapping file [2, 4, 6]: unclustered bytes increases by added bytes.
    let f2 = stage_parquet(&staging, "s2.parquet", &[2, 4, 6], &["d", "e", "f"]);
    let f2_bytes = f2.bytes_written;
    let res2 = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f2],
        IcebergCommitMode::Append,
        &SinkOptions::default().with_format_version(3),
    )
    .unwrap();
    let snap2 = load_local_metadata(&table_dir)
        .resolve_snapshot(None)
        .unwrap()
        .unwrap()
        .clone();
    assert_eq!(
        snap2
            .summary
            .get(SUMMARY_UNCLUSTERED_BYTES)
            .map(String::as_str),
        Some(f2_bytes.to_string().as_str())
    );
    assert_eq!(
        snap2
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("2")
    );

    // 2. Half-up rounding check on delete_row_ratio (1 / 6 = 0.166667, 2 / 6 = 0.333333).
    let src = IcebergTableSource::open("t", &table_dir, None)
        .unwrap()
        .with_row_locator_columns("__file", "__pos")
        .unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut file_paths = std::collections::BTreeSet::new();
    for morsel in morsels {
        src.read_morsel_streaming(&morsel, 1024, 4 * 1024 * 1024, &mut |batch| {
            for r in 0..batch.num_rows {
                if let ScalarValue::Utf8(path) = batch.columns[2].get_scalar(r) {
                    file_paths.insert(path);
                }
            }
            Ok(true)
        })
        .unwrap();
    }
    let first_file = file_paths.into_iter().next().unwrap();
    let mut req1 = IcebergDmlRequest::new(res2.snapshot_id);
    req1.policy = IcebergDmlPolicy {
        cow_rewrite_ratio: 0.90,
    };
    req1.deleted_positions.insert(first_file.clone(), vec![0]);
    let d1 = commit_iceberg_dml_location(&loc, req1, &creds).unwrap();
    let snap_d1 = load_local_metadata(&table_dir)
        .resolve_snapshot(None)
        .unwrap()
        .unwrap()
        .clone();
    assert_eq!(
        snap_d1
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.166667")
    );
    // Exact recompute during DML detects both overlapping files [1,5] and [2,6].
    let unclustered_d1: u64 = snap_d1
        .summary
        .get(SUMMARY_UNCLUSTERED_BYTES)
        .unwrap()
        .parse()
        .unwrap();
    assert!(unclustered_d1 >= f2_bytes);

    let mut req2 = IcebergDmlRequest::new(d1.new_snapshot_id.unwrap());
    req2.policy = IcebergDmlPolicy {
        cow_rewrite_ratio: 0.90,
    };
    req2.deleted_positions.insert(first_file, vec![1]);
    commit_iceberg_dml_location(&loc, req2, &creds).unwrap();
    let snap_d2 = load_local_metadata(&table_dir)
        .resolve_snapshot(None)
        .unwrap()
        .unwrap()
        .clone();
    assert_eq!(
        snap_d2
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.333333")
    );

    // 3. Sorted compaction resolves both overlap and deletes -> unclustered_bytes drops to "0".
    let cfg = DataCompactionConfig {
        min_file_size_bytes: 64 << 20,
        target_file_size_bytes: 64 << 20,
        min_input_files: 2,
        sort_by: vec!["id".into()],
        ..Default::default()
    };
    let plan = plan_data_compaction(&table_dir, &cfg).unwrap();
    let run = CompactionRun::start(&table_dir, true).unwrap().unwrap();
    let outcomes: Vec<_> = plan
        .groups
        .iter()
        .map(|group| {
            execute_compaction_group(&CompactionGroupTask {
                table_dir: plan.table_dir.clone(),
                table_location: plan.table_location.clone(),
                base_metadata_location: plan.base_metadata_location.clone(),
                storage_credentials: vec![],
                base_snapshot_id: plan.base_snapshot_id,
                group_id: group.group_id,
                partition_spec_id: group.partition_spec_id,
                input_file_paths: group.input_file_paths.clone(),
                target_file_size_bytes: cfg.target_file_size_bytes,
                sort_by: cfg.sort_by.clone(),
                encoder: cfg.encoder.clone(),
                staging_dir: run.staging_dir().to_path_buf(),
                run_id: run.run_id().into(),
                worker_id: 0,
            })
            .unwrap()
        })
        .collect();
    assert!(commit_data_compaction(&plan, outcomes).unwrap().committed);
    let snap_sorted = load_local_metadata(&table_dir)
        .resolve_snapshot(None)
        .unwrap()
        .unwrap()
        .clone();
    assert_eq!(
        snap_sorted
            .summary
            .get(SUMMARY_UNCLUSTERED_BYTES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap_sorted
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        snap_sorted
            .summary
            .get(SUMMARY_PUFFIN_DV_FILES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap_sorted
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.000000")
    );

    // 4. Legacy/external snapshot missing all 4 `goose.*` health keys backfills accurately on the
    //    next append instead of silently resetting prior counts to 0.
    let hint_path = table_dir.join("metadata/version-hint.text");
    let ver: u64 = std::fs::read_to_string(&hint_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let meta_path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    let mut raw: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).unwrap();
    let current_id = raw["current-snapshot-id"].as_i64().unwrap();
    for snap in raw["snapshots"].as_array_mut().unwrap() {
        if snap["snapshot-id"].as_i64() == Some(current_id) {
            let obj = snap["summary"].as_object_mut().unwrap();
            for key in HEALTH_SUMMARY_KEYS {
                obj.remove(key);
            }
        }
    }
    std::fs::write(&meta_path, serde_json::to_string_pretty(&raw).unwrap()).unwrap();

    let f3 = stage_parquet(&staging, "s3.parquet", &[7, 8], &["g", "h"]);
    let f3_bytes = f3.bytes_written;
    IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f3],
        IcebergCommitMode::Append,
        &SinkOptions::default().with_format_version(3),
    )
    .unwrap();
    let snap_backfilled = load_local_metadata(&table_dir)
        .resolve_snapshot(None)
        .unwrap()
        .unwrap()
        .clone();
    assert_eq!(
        snap_backfilled
            .summary
            .get(SUMMARY_SMALL_DATA_FILES)
            .map(String::as_str),
        Some("2")
    );
    assert_eq!(
        snap_backfilled
            .summary
            .get(SUMMARY_PUFFIN_DV_FILES)
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        snap_backfilled
            .summary
            .get(SUMMARY_DELETE_ROW_RATIO)
            .map(String::as_str),
        Some("0.000000")
    );
    assert_eq!(
        snap_backfilled
            .summary
            .get(SUMMARY_UNCLUSTERED_BYTES)
            .map(String::as_str),
        Some(f3_bytes.to_string().as_str())
    );
}
