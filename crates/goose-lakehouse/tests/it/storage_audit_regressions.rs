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

use std::fs;
use std::path::Path;
use std::sync::Arc;

use goose_io::AvroTableSource;
use goose_io::DiskSpillRuntime;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::goose_db::GooseFile;
use goose_lakehouse::goose_db::GooseWriteOptions;
use goose_lakehouse::iceberg::IcebergCommitMode;
use goose_lakehouse::iceberg::IcebergStagedFile;
use goose_lakehouse::iceberg::expire_snapshots;
use goose_lakehouse::test_utils::iceberg::reader::deletes::partition_bucket_key;
use goose_lakehouse::test_utils::iceberg::writer::load_existing_metadata_version;
use goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write;
use goose_lakehouse::test_utils::iceberg::writer::stats::compute_data_file_stats;
use goose_lakehouse::test_utils::iceberg::writer::write_metadata_and_hint;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

use crate::remote_storage::mock_s3;

fn batch() -> RowVector {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    RowVector::new(
        Arc::new(schema),
        vec![Vector::new_constant(ScalarValue::Int64(1), 1)],
    )
    .unwrap()
}

#[test]
fn rollback_preserves_preexisting_data_and_delete_files() {
    let rows = batch();
    for name in ["part-00000.parquet", "deletes-00000.parquet"] {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        fs::create_dir(&data).unwrap();
        fs::write(data.join(name), b"original").unwrap();
        assert!(
            IcebergTableWriter::write_table(
                dir.path(),
                &rows.schema,
                std::slice::from_ref(&rows),
                None,
                128,
                &[(0, vec![0])]
            )
            .is_err()
        );
        assert_eq!(fs::read(data.join(name)).unwrap(), b"original");
        assert_eq!(fs::read_dir(data).unwrap().count(), 1);
    }
}

#[test]
fn failed_hint_rename_keeps_published_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let rows = batch();
    IcebergTableWriter::write_table(
        dir.path(),
        &rows.schema,
        std::slice::from_ref(&rows),
        None,
        128,
        &[],
    )
    .unwrap();
    let (_, _, metadata) = load_existing_metadata_version(dir.path()).unwrap().unwrap();
    let target = dir.path().join("other");
    fs::create_dir_all(target.join("version-hint.text")).unwrap();
    write_metadata_and_hint(&target, 2, &metadata, None).unwrap();
    assert!(target.join("v2.metadata.json").is_file());
}

fn stage(path: &Path, rows: &RowVector) -> IcebergStagedFile {
    goose_io::write_parquet_file(path, &rows.schema, std::slice::from_ref(rows), 128).unwrap();
    IcebergStagedFile {
        staged_path: path.to_owned(),
        relative_name: "part.parquet".into(),
        partition_values: Default::default(),
        rows_written: 1,
        bytes_written: path.metadata().unwrap().len(),
        remote_uri: None,
        precomputed_stats: None,
    }
}

#[test]
fn idless_columns_must_match_reader_ordinals() {
    let dir = tempfile::tempdir().unwrap();
    let rows = batch();
    let file = stage(&dir.path().join("part.parquet"), &rows);
    let nonpositional = iceberg_schema_for_write(&rows.schema, &[2]).unwrap();
    assert!(compute_data_file_stats(&file.staged_path, &rows.schema, &nonpositional).is_err());
}

fn append_snapshots(dir: &Path) -> std::path::PathBuf {
    let table = dir.join("table");
    let rows = batch();
    for _ in 0..3 {
        let file = stage(&dir.join("part.parquet"), &rows);
        IcebergTableWriter::commit_parquet_files(
            &table,
            &rows.schema,
            &[],
            &[file],
            IcebergCommitMode::Append,
            2,
        )
        .unwrap();
    }
    table
}

#[test]
fn rewriting_legacy_existing_entries_keeps_sequence_zero() {
    use goose_io::local_path_from_location;
    use goose_lakehouse::iceberg::manifest::read_manifest_file;
    use goose_lakehouse::iceberg::manifest::read_manifest_list;
    use goose_lakehouse::iceberg::manifest::write_manifest_file;

    let dir = tempfile::tempdir().unwrap();
    let table = append_snapshots(dir.path());
    let current = || load_existing_metadata_version(&table).unwrap().unwrap().2;
    let manifest = || {
        let meta = current();
        let list = &meta.resolve_snapshot(None).unwrap().unwrap().manifest_list;
        let files = read_manifest_list(&local_path_from_location(list).unwrap()).unwrap();
        local_path_from_location(&files[0].manifest_path).unwrap()
    };
    let path = manifest();
    let mut entries = read_manifest_file(&path).unwrap();
    entries[0].status = 0;
    entries[0].sequence_number = None;
    write_manifest_file(&path, current().current_schema().unwrap(), None, &entries).unwrap();
    assert!(
        goose_lakehouse::iceberg::rewrite_manifests(&table, 65536)
            .unwrap()
            .committed
    );
    let rewritten = read_manifest_file(&manifest()).unwrap();
    assert!(
        rewritten
            .iter()
            .any(|entry| entry.sequence_number == Some(0))
    );
}

#[test]
fn expiration_preserves_tag_but_cuts_history_at_gap() {
    let dir = tempfile::tempdir().unwrap();
    let table = append_snapshots(dir.path());
    let (_, path, mut meta) = load_existing_metadata_version(&table).unwrap().unwrap();
    let tag = meta.snapshots[0].snapshot_id;
    meta.extra.get_mut("refs").unwrap()["early"] = json!({"type":"tag","snapshot-id":tag});
    for (index, entry) in meta
        .extra
        .get_mut("snapshot-log")
        .unwrap()
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        entry["timestamp-ms"] = json!(index + 1);
        meta.snapshots[index].timestamp_ms = index as i64 + 1;
    }
    fs::write(path, serde_json::to_vec(&meta).unwrap()).unwrap();
    expire_snapshots(&table, 1, None).unwrap();
    let (_, _, meta) = load_existing_metadata_version(&table).unwrap().unwrap();
    assert!(meta.resolve_snapshot(Some(tag)).unwrap().is_some());
    assert!(meta.resolve_snapshot_as_of_timestamp_ms(2).is_err());
    assert!(meta.resolve_snapshot_as_of_timestamp_ms(3).is_ok());
}

#[test]
fn partition_keys_canonicalize_signed_zero_and_nan_across_promotion() {
    let key = |value| partition_bucket_key(0, &[("k".to_owned(), Some(value))].into());
    assert_eq!(
        key(ScalarValue::Float32(-0.0)),
        key(ScalarValue::Float64(0.0))
    );
    assert_eq!(
        key(ScalarValue::Float64(-0.0)),
        key(ScalarValue::Float32(0.0))
    );
    assert_eq!(
        key(ScalarValue::Float32(f32::NAN)),
        key(ScalarValue::Float64(-f64::NAN))
    );
}

#[cfg(unix)]
#[test]
fn spill_recovery_requires_marker_and_canonical_name() {
    let dir = tempfile::tempdir().unwrap();
    let live = DiskSpillRuntime::new(dir.path());
    let _file = live.create_disk_spill_file("run").unwrap();
    let orphan = dir
        .path()
        .join(format!(".goose-spill-{}", goose_io::new_run_id()));
    let unmarked = dir
        .path()
        .join(format!(".goose-spill-{}", goose_io::new_run_id()));
    let malformed = dir.path().join(".goose-spill-01-2-3");
    fs::create_dir(&unmarked).unwrap();
    for path in [&orphan, &malformed] {
        fs::create_dir(path).unwrap();
        for entry in fs::read_dir(live.query_dir()).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), path.join(entry.file_name())).unwrap();
        }
    }
    DiskSpillRuntime::reclaim_orphans(dir.path()).unwrap();
    assert!(live.query_dir().exists() && unmarked.exists() && malformed.exists());
    assert!(!orphan.exists());
}

#[test]
fn local_extension_checks_keep_literal_punctuation() {
    for name in ["a#1.csv", "a?1.parquet", "a#1.avro"] {
        assert!(goose_io::is_supported_data_extension(name));
    }
    assert!(!goose_io::is_supported_data_extension("a.csv#backup"));
    assert!(goose_io::is_supported_data_extension(
        "https://example.org/a.csv?download"
    ));
}

#[test]
fn scan_window_checks_the_largest_page() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("skew.goose");
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let values: Vec<_> = (0..4097_i64)
        .map(|n| ScalarValue::Int64(n.wrapping_mul(0x123456789abcdef)))
        .collect();
    let rows = RowVector::new(
        schema.clone(),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    GooseFile::write_batches(
        &path,
        &schema,
        &[rows],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let file =
        GooseFile::open_location(path.to_str().unwrap(), StorageCredentials::default()).unwrap();
    let source = file.open_table("skew");
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 8192))
        .unwrap();
    let mut cursor = source
        .open_morsel_cursor(&morsels[0], 1024, 24 * 1024)
        .unwrap()
        .unwrap();
    assert_eq!(
        cursor.poll_next_batch().err().unwrap().code,
        ErrorCode::MemoryLimitExceeded
    );
}

fn avro(path: &Path, fields: serde_json::Value) -> exn::Result<AvroTableSource, goose_io::IoError> {
    let schema = json!({"name":"Root","type":"record","fields":fields}).to_string();
    let mut data = b"Obj\x01\x02\x16avro.schema".to_vec();
    let mut length = schema.len() << 1;
    while length >= 128 {
        data.push(length as u8 | 128);
        length >>= 7;
    }
    data.push(length as u8);
    data.extend_from_slice(schema.as_bytes());
    data.extend([0; 17]);
    data.extend([2, 4, 2, 100]); // One row containing a one-byte decimal.
    data.extend([0; 16]);
    fs::write(path, data).unwrap();
    AvroTableSource::open_locations(
        "a",
        vec![path.display().to_string()],
        StorageCredentials::default(),
        false,
    )
}

#[test]
fn avro_bounds_expanded_records_and_decimal_coefficients() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.avro");
    let mut fields = vec![];
    for index in 0..21 {
        let prev = if index == 0 {
            "null".to_owned()
        } else {
            format!("R{}", index - 1)
        };
        fields.push(
            json!({"name":format!("f{index}"),"type":{"type":"record","name":format!("R{index}"),
            "fields":[{"name":"a","type":prev},{"name":"b","type":prev}]}}),
        );
    }
    assert!(avro(&path, json!(fields)).is_err());
    let decimal = |scale| json!([{"name":"v","type":{"type":"bytes","logicalType":"decimal","precision":2,"scale":scale}}]);
    assert!(avro(&path, decimal(-1)).is_err());
    let source = avro(&path, decimal(0)).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 16))
        .unwrap();
    assert!(source.read_morsel(&morsels[0], 16).is_err());
}

fn s3_credentials(addr: std::net::SocketAddr) -> StorageCredentials {
    StorageCredentials::from_properties(
        "s3://audit",
        [
            ("s3.endpoint".into(), format!("http://{addr}")),
            ("s3.access-key-id".into(), "fixture".into()),
            ("s3.secret-access-key".into(), "fixture".into()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.path-style-access".into(), "true".into()),
        ]
        .into(),
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conditional_replay_keeps_committed_worker_object() {
    let store = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(store.clone(), "audit", None).await;
    tokio::task::spawn_blocking(move || {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let _host_guard = host.enter();
        let credentials = s3_credentials(addr);
        let dir = tempfile::tempdir().unwrap();
        let rows = batch();
        let mut file = stage(&dir.path().join("part.parquet"), &rows);
        let key = "table/data/staged-run/part.parquet";
        store.insert(key, fs::read(&file.staged_path).unwrap());
        file.remote_uri = Some(format!("s3://audit/{key}"));
        let schema = iceberg_schema_for_write(&rows.schema, &[1]).unwrap();
        file.precomputed_stats =
            Some(compute_data_file_stats(&file.staged_path, &rows.schema, &schema).unwrap());
        let commit = || {
            IcebergTableWriter::commit_parquet_files_location_with_options(
                "s3://audit/table",
                &rows.schema,
                &[],
                std::slice::from_ref(&file),
                SinkWriteMode::Append,
                &SinkOptions::default()
                    .with_expected_version(goose_ir::CommitPrecondition::RequireEmpty),
                &credentials,
            )
        };
        commit().unwrap();
        assert_eq!(commit().unwrap_err().code, ErrorCode::CasConflict);
        assert!(store.objects.read().unwrap().contains_key(key));
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_cleanup_preserves_only_uncertain_uploads() {
    use goose_io::test_utils::global::IoGlobalContext;
    use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
    use goose_lakehouse::iceberg::s3_cas_catalog::S3CasTableTarget;
    use goose_lakehouse::iceberg::*;

    let store = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(store.clone(), "audit", None).await;
    tokio::task::spawn_blocking(move || {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let _host_guard = host.enter();
        let credentials = s3_credentials(addr);
        let target = S3CasTableTarget {
            warehouse: "s3://audit/warehouse".into(),
            namespace: vec!["ns".into()],
            name: "events".into(),
        };
        let location = "s3://audit/warehouse/ns/events";
        let dir = tempfile::tempdir().unwrap();
        let rows = batch();
        IcebergTableWriter::commit_parquet_files_location(
            location,
            &rows.schema,
            &[],
            &[stage(&dir.path().join("part.parquet"), &rows)],
            SinkWriteMode::Append,
            2,
            &credentials,
        )
        .unwrap();
        let catalog = S3CasCatalogAdapter::open(&target.warehouse, credentials.clone()).unwrap();
        catalog.ensure_namespace_path(&target.namespace).unwrap();
        catalog
            .register_table(&target.namespace, &target.name, location)
            .unwrap();
        let config = DataCompactionConfig {
            force_rewrite_all: true,
            ..Default::default()
        };
        let plan = plan_data_compaction_catalog(location, &target, &config, &credentials).unwrap();
        let group = &plan.groups[0];
        for uncertain in [false, true] {
            let run = goose_io::new_run_id();
            let worker = CompactionGroupTask {
                table_dir: plan.table_dir.clone(),
                table_location: plan.table_location.clone(),
                base_metadata_location: plan.base_metadata_location.clone(),
                storage_credentials: vec![],
                base_snapshot_id: plan.base_snapshot_id,
                group_id: group.group_id,
                partition_spec_id: group.partition_spec_id,
                input_file_paths: group.input_file_paths.clone(),
                target_file_size_bytes: config.target_file_size_bytes,
                sort_by: vec![],
                encoder: config.encoder.clone(),
                staging_dir: remote_compaction_staging_dir(&run),
                run_id: run.clone(),
                worker_id: 0,
            };
            let outcome = execute_compaction_group_location(&worker, &credentials).unwrap();
            let prefix = format!("{location}/data/compact-{}-{run}", plan.base_snapshot_id);
            let key = prefix.strip_prefix("s3://audit/").unwrap();
            let uploaded = store.keys_with_prefix(key);
            assert!(!uploaded.is_empty());
            let mut attempt = target.clone();
            if uncertain {
                // A successful pointer response without an ETag cannot confirm the CAS.
                store
                    .put_errors
                    .lock()
                    .push(("_catalog/tables/ns/events.json", Some("200 OK")));
            } else {
                // Loading a missing table fails before the manifest guard adopts the files.
                attempt.name = "missing".into();
            }
            let error =
                commit_data_compaction_catalog(&plan, &attempt, vec![outcome], &credentials)
                    .unwrap_err();
            if uncertain {
                assert!(store.put_errors.lock().is_empty(), "{error}");
                assert_ne!(error.code, ErrorCode::CasConflict);
            } else {
                assert_eq!(error.code, ErrorCode::TableNotFound);
                assert_eq!(store.keys_with_prefix(key), uploaded);
            }
            cleanup_aborted_remote_compaction(location, plan.base_snapshot_id, &run, &credentials);
            if uncertain {
                assert_eq!(store.keys_with_prefix(key), uploaded);
            } else {
                assert!(store.keys_with_prefix(key).is_empty());
            }
            assert!(!IoGlobalContext::of(&host).take_uncertain_uploads(&prefix));
        }
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    task.await.unwrap();
}
