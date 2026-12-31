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
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Barrier;

use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::PartitionConfig;
use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_ir::WriteOriginWire;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::plan::IcebergTemporalType;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::iceberg::compact::DataCompactionConfig;
use goose_lakehouse::iceberg::compact::expire_snapshots;
use goose_lakehouse::iceberg::compact::plan_data_compaction;
use goose_lakehouse::iceberg::compact::remove_orphan_files;
use goose_lakehouse::iceberg::compact::rewrite_manifests;
use goose_lakehouse::iceberg::compact::rewrite_manifests_location;
use goose_lakehouse::iceberg::manifest::DataFileEntry;
use goose_lakehouse::iceberg::manifest::ManifestEntry;
use goose_lakehouse::iceberg::manifest::read_manifest_file;
use goose_lakehouse::iceberg::manifest::write_manifest_file;
use goose_lakehouse::iceberg::metadata::IcebergField;
use goose_lakehouse::iceberg::metadata::IcebergSchema;
use goose_lakehouse::iceberg::metadata::IcebergTableMetadata;
use goose_lakehouse::iceberg::metadata::PartitionField;
use goose_lakehouse::iceberg::metadata::PartitionSpec;
use goose_lakehouse::iceberg::metadata::path_to_file_uri;
use goose_lakehouse::iceberg::writer::IcebergTableWriter;
use goose_lakehouse::sink::SinkWriteMode;
use goose_lakehouse::test_utils::iceberg::metadata::IcebergTableMetadataTestExt;
use goose_lakehouse::test_utils::iceberg::partition::MICROS_PER_DAY;
use goose_lakehouse::test_utils::iceberg::writer::CommitArtifacts;
use goose_lakehouse::test_utils::iceberg::writer::IcebergCommitMode;
use goose_lakehouse::test_utils::iceberg::writer::IcebergStagedFile;
use goose_lakehouse::test_utils::iceberg::writer::ParquetFooterStatsTestExt;
use goose_lakehouse::test_utils::iceberg::writer::allocate_snapshot_id_with;
use goose_lakehouse::test_utils::iceberg::writer::compute_partition_summaries;
use goose_lakehouse::test_utils::iceberg::writer::load_existing_metadata_version;
use goose_lakehouse::test_utils::iceberg::writer::prepare::new_empty_metadata;
use goose_lakehouse::test_utils::iceberg::writer::schema::resolve_iceberg_write_layout_location;
use goose_lakehouse::test_utils::iceberg::writer::stats::compute_data_file_stats;
use goose_lakehouse::test_utils::iceberg::writer::stats::validate_precomputed_footer_stats;
use goose_lakehouse::test_utils::iceberg::writer::write_metadata_and_hint;
use goose_vector::RowVector;
use goose_vector::Vector;
use parquet::data_type::Int32Type;
use parquet::data_type::Int64Type;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

#[test]
fn snapshot_id_rechecks_history_on_retry() {
    let mut meta: IcebergTableMetadata = serde_json::from_value(serde_json::json!({
        "format-version": 2, "table-uuid": "test", "location": "table",
        "last-updated-ms": 0, "last-column-id": 0, "current-schema-id": 0, "schemas": [],
        "snapshots": [{"snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 0,
            "manifest-list": "list", "summary": {"operation": "append"}}],
        "snapshot-log": [{"snapshot-id": 8, "timestamp-ms": 0}]
    }))
    .unwrap();
    let mut draws = [7, 8, 0, i64::MAX].into_iter();
    let id = allocate_snapshot_id_with(Some(&meta), None, || Ok(draws.next().unwrap())).unwrap();
    assert_eq!(id, i64::MAX);
    let retry = |meta: &IcebergTableMetadata| {
        allocate_snapshot_id_with(Some(meta), Some(id), || Ok(1)).unwrap()
    };
    assert_eq!(retry(&meta), id);
    meta.extra.get_mut("snapshot-log").unwrap()[0]["snapshot-id"] = id.into();
    assert_eq!(retry(&meta), 1);

    // Exhausting bounded draws on repeated collisions or non-positive IDs must error cleanly.
    let err = allocate_snapshot_id_with(Some(&meta), None, || Ok(7)).unwrap_err();
    assert!(
        err.to_string()
            .contains("unique positive Iceberg snapshot ID")
    );
    let err_zero = allocate_snapshot_id_with(None, None, || Ok(0)).unwrap_err();
    assert!(
        err_zero
            .to_string()
            .contains("unique positive Iceberg snapshot ID")
    );
}

fn check_concurrent_snapshots(location: &str, dir: &Path, creds: &StorageCredentials) {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let commit = |files: &[IcebergStagedFile], mode| {
        IcebergTableWriter::commit_parquet_files_location(
            location,
            &schema,
            &[],
            files,
            mode,
            3,
            creds,
        )
    };
    let race = |mode| {
        let stage = tempfile::tempdir().unwrap();
        let [a, b] = ["a.parquet", "b.parquet"].map(|name| {
            let staged_path = stage.path().join(name);
            write_parquet_file_with_field_ids(&staged_path, &schema, &[1], &[], 1024).unwrap();
            IcebergStagedFile {
                staged_path,
                relative_name: name.into(),
                partition_values: HashMap::new(),
                rows_written: 0,
                bytes_written: 0,
                remote_uri: None,
                precomputed_stats: None,
            }
        });
        let barrier = Barrier::new(2);
        let write = |file| {
            let files = [file];
            barrier.wait();
            match commit(&files, mode) {
                Ok(result) => result,
                Err(e) => {
                    assert_eq!(mode, SinkWriteMode::ErrorIfExists);
                    assert_eq!(e.code, goose_ir::ErrorCode::CasConflict);
                    commit(&files, SinkWriteMode::Append).unwrap()
                }
            }
        };
        let mut commits = std::thread::scope(|s| {
            let first = s.spawn(|| write(a));
            let second = write(b);
            [first.join().unwrap(), second]
        });
        commits.sort_by_key(|c| c.metadata_version);
        commits.map(|c| c.snapshot_id)
    };
    // The losing creator must retry as an append. Concurrent appends retry internally.
    let [first, retry] = race(SinkWriteMode::ErrorIfExists);
    let [third, fourth] = race(SinkWriteMode::Append);
    let rewrite =
        rewrite_manifests_location(location, 1 << 20, creds, &WriteOriginWire::Adhoc).unwrap();
    assert!(rewrite.committed);
    let overwrite = commit(&[], SinkWriteMode::Overwrite).unwrap();
    let ids = [
        first,
        retry,
        third,
        fourth,
        rewrite.new_snapshot_id.unwrap(),
        overwrite.snapshot_id,
    ];
    assert!(ids.iter().all(|&id| id > 0));
    assert_ne!(ids, [1, 2, 3, 4, 5, 6]);
    assert_eq!(HashSet::from(ids).len(), ids.len());
    for version in 1..=ids.len() {
        let path = dir.join(format!("metadata/v{version}.metadata.json"));
        let meta = IcebergTableMetadata::load_from_file(&path).unwrap();
        assert_eq!(meta.current_snapshot_id, Some(ids[version - 1]));
        assert_eq!(meta.snapshots.len(), version);
        let mut parent = None;
        for (i, snap) in meta.snapshots.iter().enumerate() {
            assert_eq!(snap.snapshot_id, ids[i]);
            assert_eq!(snap.parent_snapshot_id, parent);
            assert_eq!(meta.extra["snapshot-log"][i]["snapshot-id"], ids[i]);
            parent = Some(ids[i]);
        }
    }
}

#[test]
fn concurrent_local_appends_preserve_snapshot_ids() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("table");
    check_concurrent_snapshots(dir.to_str().unwrap(), &dir, &StorageCredentials::default());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_object_store_appends_preserve_snapshot_ids() {
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let config = s1::Config {
        bucket: "fixture-bucket".into(),
        root: root.path().to_owned(),
        min_part_size: s1::DEFAULT_MIN_PART_SIZE,
        faults: Default::default(),
    };
    let server = tokio::spawn(s1::serve(config, listener, Arc::new(s1::Stats::new())));
    let uri = "s3://fixture-bucket/table";
    let creds = StorageCredentials::from_properties(
        uri,
        HashMap::from([
            ("s3.endpoint".into(), endpoint),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.access-key-id".into(), "fixture".into()),
            ("s3.secret-access-key".into(), "fixture".into()),
        ]),
    )
    .unwrap();
    tokio::task::spawn_blocking(move || {
        check_concurrent_snapshots(uri, &root.path().join("table"), &creds);
    })
    .await
    .unwrap();
    server.abort();
}

#[test]
fn commit_artifacts_sync_walks_new_directories_up_to_the_table() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let table_dir = root.join("table");
    let nested = table_dir.join("data").join("snap-1-c").join("k=1");
    std::fs::create_dir_all(&nested).unwrap();
    let mut artifacts = CommitArtifacts::default();
    for path in [
        nested.join("part-0.parquet"),
        nested.join("part-1.parquet"),
        table_dir
            .join("data")
            .join("snap-1-c")
            .join("part-2.parquet"),
        table_dir.join("metadata-snap.avro"),
    ] {
        std::fs::write(&path, b"x").unwrap();
        artifacts.paths.push(path);
    }
    // An artifact outside the table directory syncs only its own parent.
    let outside = root.join("outside.tmp");
    std::fs::write(&outside, b"y").unwrap();
    artifacts.paths.push(outside);
    artifacts.sync(&table_dir).unwrap();
    // A missing artifact is reported instead of being treated as durable.
    artifacts.paths.push(nested.join("missing.parquet"));
    assert!(artifacts.sync(&table_dir).is_err());
    // Dropping uncommitted artifacts removes them.
    drop(artifacts);
    assert!(!nested.join("part-0.parquet").exists());
    std::fs::remove_dir_all(root).unwrap();
}

fn data_entry(partition: &[(&str, Option<ScalarValue>)]) -> ManifestEntry {
    ManifestEntry {
        status: 1,
        snapshot_id: Some(1),
        sequence_number: None,
        file_sequence_number: None,
        first_row_id: None,
        data_file: DataFileEntry {
            content: 0,
            file_path: "file:///table/data/part.parquet".into(),
            file_format: "PARQUET".into(),
            partition: partition
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect(),
            record_count: 1,
            file_size_in_bytes: 1,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

#[test]
fn partition_evolution_respects_ids_from_removed_specs() {
    let schema: IcebergSchema = serde_json::from_value(serde_json::json!({
        "schema-id": 0,
        "fields": [
            {"id": 1, "name": "a", "required": true, "type": "long"},
            {"id": 2, "name": "b", "required": true, "type": "long"}
        ]
    }))
    .unwrap();
    let original = goose_lakehouse::test_utils::iceberg::writer::schema::build_partition_spec(
        &schema,
        &["a".into()],
        &[],
        0,
    )
    .unwrap();
    assert_eq!(original.fields[0].field_id, 1000);
    let mut meta = new_empty_metadata(2, "table".into(), 0, schema.clone(), Some(original), 2);
    meta.extra.insert("last-partition-id".into(), 1010.into());
    let evolved =
        goose_lakehouse::test_utils::iceberg::writer::schema::evolve_overwrite_partition_spec(
            &mut meta,
            &schema,
            &["a".into(), "b".into()],
            &[],
            true,
        )
        .unwrap();
    assert_eq!(evolved.fields[0].field_id, 1000);
    assert_eq!(evolved.fields[1].field_id, 1011);
    assert_eq!(meta.last_partition_id().unwrap(), 1011);
}

#[test]
fn promoted_partition_values_use_the_current_manifest_and_summary_types() {
    use ScalarValue::*;

    let schema = goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write(
        &Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("reading", DataType::Float64, true),
            Field::new("amount", DataType::Decimal(18, 2), true),
            Field::new("d", DataType::Date32, true),
        ]),
        &[1, 2, 3, 4],
    )
    .unwrap();
    let spec: PartitionSpec = serde_json::from_value(serde_json::json!({
        "spec-id": 0,
        "fields": [
            {"source-id":1, "field-id":1000, "name":"part", "transform":"truncate[10]"},
            {"source-id":2, "field-id":1001, "name":"reading", "transform":"identity"},
            {"source-id":3, "field-id":1002, "name":"amount", "transform":"identity"},
            {"source-id":4, "field-id":1003, "name":"day", "transform":"day"}
        ]
    }))
    .unwrap();
    let entries = [
        data_entry(&[
            ("part", Some(Int32(100))),
            ("reading", Some(Float32(1.5))),
            ("amount", Some(Decimal128(125, 5, 2))),
            ("day", Some(Int32(7))),
        ]),
        data_entry(&[
            ("part", Some(Int64(-10))),
            ("reading", Some(Float64(-2.0))),
            ("amount", Some(Decimal128(-150, 18, 2))),
            ("day", Some(Date32(-1))),
        ]),
        data_entry(&[
            ("part", Some(Int64(200))),
            ("reading", None),
            ("amount", None),
            ("day", None),
        ]),
    ];
    let summaries = compute_partition_summaries(&schema, Some(&spec), &entries)
        .unwrap()
        .unwrap();
    assert_eq!(
        summaries[0].lower_bound,
        Some((-10_i64).to_le_bytes().to_vec())
    );
    assert_eq!(
        summaries[0].upper_bound,
        Some(200_i64.to_le_bytes().to_vec())
    );
    assert_eq!(
        summaries[1].lower_bound,
        Some((-2_f64).to_le_bytes().to_vec())
    );
    assert_eq!(
        summaries[1].upper_bound,
        Some(1.5_f64.to_le_bytes().to_vec())
    );
    assert_eq!(
        summaries[3].lower_bound,
        Some((-1_i32).to_le_bytes().to_vec())
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("promoted.avro");
    write_manifest_file(&path, &schema, Some(&spec), &entries).unwrap();
    let rewritten = read_manifest_file(&path).unwrap();
    let old = &rewritten[0].data_file.partition;
    assert_eq!(old["part"], Some(Int64(100)));
    assert_eq!(old["reading"], Some(Float64(1.5)));
    assert_eq!(old["amount"], Some(Decimal128(125, 18, 2)));
    assert_eq!(old["day"], Some(Date32(7)));
}

fn stage_scalar(dir: &Path, schema: &Schema, value: ScalarValue) -> IcebergStagedFile {
    let column = Vector::from_scalars(&schema.field(0).data_type, &[value]).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    stage_batch(dir, "part.parquet", &[1], &batch)
}

fn stage_batch(dir: &Path, name: &str, ids: &[i32], batch: &RowVector) -> IcebergStagedFile {
    let staged_path = dir.join(name);
    write_parquet_file_with_field_ids(
        &staged_path,
        &batch.schema,
        ids,
        std::slice::from_ref(batch),
        1024,
    )
    .unwrap();
    IcebergStagedFile {
        bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
        staged_path,
        relative_name: name.into(),
        partition_values: HashMap::new(),
        rows_written: batch.active_rows() as u64,
        remote_uri: None,
        precomputed_stats: None,
    }
}

fn v2_table(root: &Path) -> (PathBuf, Schema) {
    let table = root.join("legacy");
    let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    let file = stage_scalar(root, &schema, ScalarValue::Int32(42));
    IcebergTableWriter::commit_parquet_files(
        &table,
        &schema,
        &[],
        &[file],
        IcebergCommitMode::Overwrite,
        2,
    )
    .unwrap();
    (table, schema)
}

fn legacy_table(root: &Path) -> (PathBuf, Schema) {
    let (table, schema) = v2_table(root);
    // Keep the live snapshot but use the singular v1 schema and spec without a UUID.
    let (_, path, metadata) = load_existing_metadata_version(&table).unwrap().unwrap();
    let legacy = serde_json::json!({
        "format-version": 1, "location": metadata.location,
        "last-updated-ms": metadata.last_updated_ms, "last-column-id": 1,
        "schema": metadata.current_schema().unwrap(), "partition-spec": [],
        "current-snapshot-id": metadata.current_snapshot_id, "snapshots": metadata.snapshots
    });
    std::fs::write(path, legacy.to_string()).unwrap();
    (table, schema)
}

#[test]
fn v1_maintenance_rejects_live_tables_before_writing_artifacts() {
    let root = tempfile::tempdir().unwrap();
    let (table, _) = legacy_table(root.path());
    let source = IcebergTableSource::open("legacy", &table, None).unwrap();
    assert_eq!(source.try_data_files().unwrap()[0].record_count, 1);
    let artifacts = || {
        ["metadata", "data"]
            .into_iter()
            .flat_map(|dir| std::fs::read_dir(table.join(dir)).unwrap())
            .map(|entry| entry.unwrap().path())
            .collect::<HashSet<_>>()
    };
    let before = artifacts();
    let config = DataCompactionConfig {
        force_rewrite_all: true,
        ..Default::default()
    };
    for error in [
        plan_data_compaction(&table, &config).unwrap_err(),
        rewrite_manifests(&table, 1 << 20).unwrap_err(),
        expire_snapshots(&table, 1, None).unwrap_err(),
        remove_orphan_files(&table, None, false).unwrap_err(),
    ] {
        assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
        assert!(error.message.contains("found v1"), "{error}");
    }
    assert_eq!(artifacts(), before);
    let (version, _, metadata) = load_existing_metadata_version(&table).unwrap().unwrap();
    assert_eq!((version, metadata.format_version), (1, 1));
    assert_eq!(metadata.current_snapshot_id, source.current_snapshot_id());
}

#[test]
fn replacement_inherits_version_and_empty_replacement_clears_main() {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("table");
    let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    let commit = |options: &SinkOptions| {
        IcebergTableWriter::commit_parquet_files_with_options(
            &table,
            &schema,
            &[],
            &[],
            IcebergCommitMode::Overwrite,
            options,
        )
        .unwrap();
        load_existing_metadata_version(&table).unwrap().unwrap().2
    };
    commit(&SinkOptions::default().with_format_version(2));
    let before = commit(&SinkOptions::default());
    assert_eq!(before.format_version, 2);
    assert_eq!(
        before.extra["refs"]["main"]["snapshot-id"],
        before.current_snapshot_id.unwrap()
    );
    IcebergTableWriter::create_empty_table_with_options(
        table.to_str().unwrap(),
        &schema,
        &[],
        &SinkOptions::default(),
        true,
        &StorageCredentials::default(),
    )
    .unwrap();
    let (_, _, empty) = load_existing_metadata_version(&table).unwrap().unwrap();
    assert_eq!(empty.format_version, 2);
    assert_eq!(empty.current_snapshot_id, None);
    assert!(empty.extra["refs"].get("main").is_none());
    assert_eq!(empty.snapshots.len(), before.snapshots.len());
    assert_eq!(
        commit(&SinkOptions::default().with_format_version(3)).format_version,
        3
    );
}

#[test]
fn replacing_a_uuid_less_v1_table_persists_a_writable_identity() {
    for version in [2, 3] {
        let root = tempfile::tempdir().unwrap();
        let (table, schema) = legacy_table(root.path());
        let open = || IcebergTableSource::open("legacy", &table, None).unwrap();
        assert!(open().writable_options().unwrap().is_none());
        if version == 2 {
            IcebergTableWriter::create_empty_table_location(
                table.to_str().unwrap(),
                &schema,
                &[],
                version,
                true,
                &StorageCredentials::default(),
            )
            .unwrap();
        } else {
            let file = stage_scalar(root.path(), &schema, ScalarValue::Int32(7));
            IcebergTableWriter::commit_parquet_files(
                &table,
                &schema,
                &[],
                &[file],
                IcebergCommitMode::Overwrite,
                version,
            )
            .unwrap();
        }
        let (_, _, metadata) = load_existing_metadata_version(&table).unwrap().unwrap();
        assert_eq!(metadata.format_version, i32::from(version));
        assert_eq!(metadata.table_uuid.len(), 36);
        let options = open().write_options().unwrap();
        assert_eq!(
            options
                .iceberg_base_spec
                .as_ref()
                .map(|s| s.table_uuid.as_ref()),
            Some(metadata.table_uuid.as_str())
        );
    }
}

#[test]
fn promoted_wrapped_truncate_keeps_negative_rows_across_manifest_rewrite() {
    // A fixed-width producer subtracts the remainder from INT_MIN with wraparound.
    let wrapped = i32::MIN.wrapping_sub(i32::MIN.rem_euclid(10));
    assert_eq!(wrapped, 2_147_483_646);
    check_promoted_truncate_rewrite(
        10,
        i32::MIN,
        wrapped,
        3_000_000_000,
        col("id").lt(lit(0_i64)),
    );
}

#[test]
fn promoted_wide_truncate_keeps_positive_rows_across_manifest_rewrite() {
    // Adding the width to the remainder overflows and produces a negative key.
    check_promoted_truncate_rewrite(
        1_600_000_000,
        1_500_000_000,
        -1_600_000_000,
        -3_200_000_000,
        col("id").gt(lit(0_i64)),
    );
}

fn check_promoted_truncate_rewrite(width: u32, id: i32, wrapped: i32, other: i64, filter: Expr) {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("table");
    let options = SinkOptions {
        iceberg_partitions: vec![PartitionConfig {
            source_col: "id".into(),
            partition_field_name: "part".into(),
            transform: PartitionTransform::Truncate(width),
        }],
        ..SinkOptions::default().with_format_version(2)
    };
    let append = |value: ScalarValue, key| {
        let schema = Schema::new(vec![Field::new("id", value.data_type(), false)]);
        let mut file = stage_scalar(root.path(), &schema, value);
        file.partition_values.insert("part".into(), Some(key));
        IcebergTableWriter::commit_parquet_files_location_with_options(
            table.to_str().unwrap(),
            &schema,
            &[],
            &[file],
            SinkWriteMode::Append,
            &options,
            &StorageCredentials::default(),
        )
        .unwrap();
    };
    let (initial_val, valid_key) =
        match goose_lakehouse::test_utils::iceberg::partition::transform_value(
            PartitionTransform::Truncate(width),
            ScalarValue::Int32(id),
        ) {
            Ok(k) => (id, k),
            Err(_) => (0, ScalarValue::Int32(0)),
        };
    append(ScalarValue::Int32(initial_val), valid_key.clone());
    let (version, _, mut metadata) = load_existing_metadata_version(&table).unwrap().unwrap();
    if initial_val != id || valid_key != ScalarValue::Int32(wrapped) {
        // Rewrite the manifest (and data file if `id` overflows truncate) on disk to simulate
        // a legacy external producer that wrote the wrapped 32-bit truncate key before promotion.
        let snap = metadata.resolve_snapshot(None).unwrap().unwrap();
        let ml_path =
            goose_lakehouse::iceberg::metadata::resolve_iceberg_path(&table, &snap.manifest_list);
        let mut mlist = goose_lakehouse::iceberg::manifest::read_manifest_list(&ml_path).unwrap();
        let mf_path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path(
            &table,
            &mlist[0].manifest_path,
        );
        let mut entries = goose_lakehouse::iceberg::manifest::read_manifest_file(&mf_path).unwrap();
        if initial_val != id {
            let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
            let staged_real = stage_scalar(root.path(), &schema, ScalarValue::Int32(id));
            let data_path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path(
                &table,
                &entries[0].data_file.file_path,
            );
            std::fs::copy(&staged_real.staged_path, &data_path).unwrap();
            let stats =
                compute_data_file_stats(&data_path, &schema, metadata.current_schema().unwrap())
                    .unwrap();
            entries[0].data_file.file_size_in_bytes =
                std::fs::metadata(&data_path).unwrap().len() as i64;
            entries[0].data_file.lower_bounds = stats.lower_bounds_ref().clone();
            entries[0].data_file.upper_bounds = stats.upper_bounds_ref().clone();
        }
        entries[0]
            .data_file
            .partition
            .insert("part".into(), Some(ScalarValue::Int32(wrapped)));
        goose_lakehouse::iceberg::manifest::write_manifest_file_with_version(
            &mf_path,
            metadata.current_schema().unwrap(),
            metadata.active_partition_spec().unwrap(),
            &entries,
            2,
        )
        .unwrap();
        mlist[0].manifest_length = std::fs::metadata(&mf_path).unwrap().len() as i64;
        if let Some(summary) = mlist[0]
            .partitions
            .as_mut()
            .and_then(|parts| parts.first_mut())
        {
            let bound = wrapped.to_le_bytes().to_vec();
            summary.lower_bound = Some(bound.clone());
            summary.upper_bound = Some(bound);
        }
        let ml_bytes = goose_lakehouse::iceberg::manifest::write_manifest_list_to_bytes(
            &mlist,
            2,
            snap.snapshot_id,
            snap.parent_snapshot_id,
            snap.sequence_number.try_into().unwrap(),
        )
        .unwrap();
        std::fs::write(&ml_path, ml_bytes).unwrap();
    }
    let mut promoted = metadata.current_schema().unwrap().clone();
    promoted.schema_id += 1;
    promoted.fields[0].ty = "long".into();
    metadata.current_schema_id = promoted.schema_id;
    metadata.schemas.push(promoted);
    write_metadata_and_hint(&table.join("metadata"), version + 1, &metadata, None).unwrap();

    // Merge the wrapped key with a second manifest outside the int range.
    append(ScalarValue::Int64(other), ScalarValue::Int64(other));
    let filters = [filter];
    let check = |key| {
        let source = IcebergTableSource::open("t", &table, None).unwrap();
        assert!(
            source
                .try_data_files()
                .unwrap()
                .iter()
                .any(|file| file.partition["part"].as_ref() == Some(&key))
        );
        let (parts, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filters, 1024))
            .unwrap();
        assert_eq!(parts.len(), 1);
        let batches = source.read_morsel(&parts[0], 1024).unwrap();
        assert_eq!(
            batches[0].compact().get_row(0),
            [ScalarValue::Int64(i64::from(id))]
        );
    };
    check(ScalarValue::Int32(wrapped));
    assert!(rewrite_manifests(&table, 1 << 20).unwrap().committed);
    check(ScalarValue::Int64(i64::from(wrapped)));
}

#[test]
fn bound_commits_reject_purged_and_recreated_tables_with_the_same_spec() {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("table");
    let location = table.to_str().unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int32, true)]);
    let credentials = StorageCredentials::default();
    let create = || {
        IcebergTableWriter::create_empty_table_location(
            location,
            &schema,
            &[],
            2,
            false,
            &credentials,
        )
        .unwrap();
        IcebergTableSource::open("t", &table, None)
            .unwrap()
            .write_options()
            .unwrap()
    };
    let bound = create();
    assert_eq!(bound.iceberg_base_spec.as_ref().map(|s| s.spec_id), Some(0));
    let reject = |mode, partition_by: &[String], message: &str| {
        let err = IcebergTableWriter::commit_parquet_files_location_with_options(
            location,
            &schema,
            partition_by,
            &[],
            mode,
            &bound,
            &credentials,
        )
        .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::CasConflict);
        assert!(err.message.contains(message), "{err}");
    };
    let reject_replacement = |message: &str| {
        let err = IcebergTableWriter::create_empty_table_with_options(
            location,
            &schema,
            &[],
            &bound,
            true,
            &credentials,
        )
        .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::CasConflict);
        assert!(err.message.contains(message), "{err}");
    };
    reject(
        SinkWriteMode::Overwrite,
        &["id".into()],
        "partition columns do not match",
    );
    std::fs::remove_dir_all(&table).unwrap();
    reject_replacement("metadata is missing");
    for mode in [SinkWriteMode::Append, SinkWriteMode::Overwrite] {
        reject(mode, &[], "metadata is missing");
        assert!(!table.join("metadata").exists());
    }
    let replacement = create();
    assert_eq!(
        replacement.iceberg_base_spec.as_ref().map(|s| s.spec_id),
        Some(0)
    );
    assert_ne!(
        replacement
            .iceberg_base_spec
            .as_ref()
            .map(|s| &s.table_uuid),
        bound.iceberg_base_spec.as_ref().map(|s| &s.table_uuid)
    );
    reject_replacement("UUID changed");
    for mode in [SinkWriteMode::Append, SinkWriteMode::Overwrite] {
        reject(mode, &[], "UUID changed");
    }
    let (version, _, metadata) = load_existing_metadata_version(&table).unwrap().unwrap();
    assert_eq!(version, 1);
    assert!(metadata.current_snapshot_id.is_none());
}

#[test]
fn partition_summaries_report_nan_outside_bounds() {
    let schema = goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write(
        &Schema::new(vec![
            Field::new("reading", DataType::Float64, true),
            Field::new("station", DataType::Int64, true),
        ]),
        &[1, 2],
    )
    .unwrap();
    let spec = PartitionSpec {
        spec_id: 0,
        fields: ["reading", "station"]
            .iter()
            .zip(1..)
            .map(|(name, id)| PartitionField {
                source_id: Some(id),
                source_ids: None,
                field_id: 1000 + id,
                name: (*name).to_owned(),
                transform: "identity".into(),
            })
            .collect(),
    };
    let entries = [
        (Some(ScalarValue::Float64(1.5)), 3),
        (Some(ScalarValue::Float64(f64::NAN)), 7),
        (Some(ScalarValue::Float64(-2.0)), 5),
        (None, 4),
    ]
    .map(|(reading, station)| {
        data_entry(&[
            ("reading", reading),
            ("station", Some(ScalarValue::Int64(station))),
        ])
    });
    let summaries = compute_partition_summaries(&schema, Some(&spec), &entries)
        .unwrap()
        .unwrap();
    let reading = &summaries[0];
    assert!(reading.contains_null);
    assert_eq!(reading.contains_nan, Some(true));
    assert_eq!(reading.lower_bound, Some((-2.0f64).to_le_bytes().to_vec()));
    assert_eq!(reading.upper_bound, Some(1.5f64.to_le_bytes().to_vec()));
    let station = &summaries[1];
    assert!(!station.contains_null);
    assert_eq!(station.contains_nan, Some(false));
    assert_eq!(station.lower_bound, Some(3i64.to_le_bytes().to_vec()));
    assert_eq!(station.upper_bound, Some(7i64.to_le_bytes().to_vec()));

    let mut floats = schema.clone();
    floats.fields[1].ty = "float".into();
    for zeros in [[0.0, -0.0], [-0.0, 0.0]] {
        let entries = zeros.map(|v| {
            data_entry(&[
                ("reading", Some(ScalarValue::Float64(v))),
                ("station", Some(ScalarValue::Float32(v as f32))),
            ])
        });
        let bounds = compute_partition_summaries(&floats, Some(&spec), &entries)
            .unwrap()
            .unwrap();
        assert_eq!(
            bounds[0].lower_bound,
            Some((-0.0f64).to_le_bytes().to_vec())
        );
        assert_eq!(bounds[0].upper_bound, Some(0.0f64.to_le_bytes().to_vec()));
        assert_eq!(
            bounds[1].lower_bound,
            Some((-0.0f32).to_le_bytes().to_vec())
        );
        assert_eq!(bounds[1].upper_bound, Some(0.0f32.to_le_bytes().to_vec()));
    }

    let only_nan = [data_entry(&[(
        "reading",
        Some(ScalarValue::Float32(f32::NAN)),
    )])];
    let spec = PartitionSpec {
        spec_id: 0,
        fields: spec.fields[..1].to_vec(),
    };
    let summary = &compute_partition_summaries(&schema, Some(&spec), &only_nan)
        .unwrap()
        .unwrap()[0];
    assert_eq!(summary.contains_nan, Some(true));
    assert!(!summary.contains_null);
    assert_eq!(summary.lower_bound, None);
    assert_eq!(summary.upper_bound, None);
}

#[test]
fn bound_write_rejects_long_replaced_by_time_under_the_same_spec() {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("clocks");
    let location = table.to_str().unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("clock", DataType::Int64, true),
    ]);
    let partition_by = ["id".to_owned()];
    let credentials = StorageCredentials::default();
    let commit = |mode, options: &SinkOptions| {
        IcebergTableWriter::commit_parquet_files_location_with_options(
            location,
            &schema,
            &partition_by,
            &[],
            mode,
            options,
            &credentials,
        )
    };
    let bind = || {
        IcebergTableSource::open("clocks", &table, None)
            .unwrap()
            .write_options()
            .unwrap()
    };
    commit(SinkWriteMode::Overwrite, &SinkOptions::default()).unwrap();
    let stale = bind();
    assert!(stale.iceberg_temporal_columns.is_empty());
    let replacement = SinkOptions {
        iceberg_temporal_columns: [("clock".into(), IcebergTemporalType::Time)].into(),
        ..Default::default()
    };
    commit(SinkWriteMode::Overwrite, &replacement).unwrap();
    let current = bind();
    assert_eq!(current.iceberg_base_spec, stale.iceberg_base_spec);
    assert_eq!(
        current.iceberg_temporal_columns,
        replacement.iceberg_temporal_columns
    );
    let error = resolve_iceberg_write_layout_location(
        location,
        &schema,
        SinkWriteMode::Append,
        &credentials,
        None,
        &stale,
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::CasConflict);
    for mode in [SinkWriteMode::Append, SinkWriteMode::Overwrite] {
        let error = commit(mode, &stale).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::CasConflict);
        assert!(error.message.contains("temporal"), "{error}");
    }
    commit(SinkWriteMode::Append, &current).unwrap();
    commit(SinkWriteMode::Overwrite, &SinkOptions::default()).unwrap();
    let error = commit(SinkWriteMode::Append, &current).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::CasConflict);
    assert!(error.message.contains("temporal"), "{error}");
}

#[test]
fn worker_footer_stats_cannot_be_reused_after_a_temporal_type_change() {
    let root = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("clock", DataType::Int64, false)]);
    let file = stage_scalar(root.path(), &schema, ScalarValue::Int64(1));
    let mut target =
        goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write(
            &schema,
            &[1],
        )
        .unwrap();
    let stats = compute_data_file_stats(&file.staged_path, &schema, &target).unwrap();
    validate_precomputed_footer_stats(&stats, &target).unwrap();
    target.fields[0].ty = "time".into();
    let error = validate_precomputed_footer_stats(&stats, &target).unwrap_err();
    assert!(error.message.contains("temporal column types"), "{error}");
}

fn commit_staged_clock<T: parquet::data_type::DataType>(
    ty: Option<IcebergTemporalType>,
    annotation: &str,
    stats: EnabledStatistics,
    last: Option<T::T>,
) -> exn::Result<(), goose_io::IoError> {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("clocks");
    let dt = match ty {
        None | Some(IcebergTemporalType::Time) => DataType::Int64,
        Some(_) => DataType::TimestampMicros,
    };
    let schema = Schema::new(vec![Field::new("clock", dt, true)]);
    let mut options = SinkOptions::default();
    if let Some(ty) = ty {
        options.iceberg_temporal_columns.insert("clock".into(), ty);
    }
    IcebergTableWriter::create_empty_table_with_options(
        table.to_str().unwrap(),
        &schema,
        &[],
        &options,
        false,
        &StorageCredentials::default(),
    )
    .unwrap();
    let staged_path = root.path().join("staged.parquet");
    let message = parse_message_type(&format!(
        "message root {{ OPTIONAL {} clock {annotation} = 1; }}",
        T::get_physical_type()
    ))
    .unwrap();
    let props = WriterProperties::builder()
        .set_statistics_enabled(stats)
        .build();
    let mut writer = SerializedFileWriter::new(
        std::fs::File::create(&staged_path).unwrap(),
        Arc::new(message),
        Arc::new(props),
    )
    .unwrap();
    for value in [Some(T::T::default()), last] {
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let levels = [i16::from(value.is_some())];
        column
            .typed::<T>()
            .write_batch(value.as_slice(), Some(&levels), None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
    }
    writer.close().unwrap();
    let file = IcebergStagedFile {
        bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
        staged_path: staged_path.clone(),
        relative_name: "part.parquet".into(),
        partition_values: HashMap::new(),
        rows_written: 2,
        remote_uri: None,
        precomputed_stats: None,
    };
    let result = IcebergTableWriter::commit_parquet_files(
        &table,
        &schema,
        &[],
        &[file],
        IcebergCommitMode::Append,
        3,
    );
    if result.is_err() {
        assert!(staged_path.exists());
        let (version, _, metadata) = load_existing_metadata_version(&table).unwrap().unwrap();
        assert_eq!(version, 1);
        assert!(metadata.current_snapshot_id.is_none());
    }
    result.map(|_| ())
}

#[test]
fn staged_bigint_rejects_legacy_parquet_temporal_annotations() {
    let stats = EnabledStatistics::Chunk;
    let error =
        commit_staged_clock::<Int32Type>(None, "(TIME_MILLIS)", stats, Some(1)).unwrap_err();
    assert!(error.message.contains("logical type"), "{error}");
    assert!(error.message.contains("TIME_MILLIS"), "{error}");
    for annotation in ["TIME_MICROS", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS"] {
        let error =
            commit_staged_clock::<Int64Type>(None, &format!("({annotation})"), stats, Some(1))
                .unwrap_err();
        assert!(error.message.contains("logical type"), "{error}");
        assert!(error.message.contains(annotation), "{error}");
    }
}

#[test]
fn staged_parquet_requires_matching_temporal_annotations() {
    use IcebergTemporalType::*;

    for (ty, annotation) in [
        (Time, ""),
        (Time, "(TIME_MICROS)"),
        (Time, "(TIME(MICROS,true))"),
        (Time, "(TIME(NANOS,false))"),
        (Timestamp, "(TIMESTAMP_MICROS)"),
        (Timestamp, "(TIMESTAMP(MICROS,true))"),
        (Timestamptz, "(TIMESTAMP_MILLIS)"),
        (Timestamptz, "(TIMESTAMP(MICROS,false))"),
        (Timestamp, "(TIMESTAMP(MILLIS,false))"),
    ] {
        let error = commit_staged_clock::<Int64Type>(
            Some(ty),
            annotation,
            EnabledStatistics::Chunk,
            Some(1),
        )
        .unwrap_err();
        assert!(
            error.message.contains("logical type"),
            "{ty:?} {annotation}: {error}"
        );
    }
}

#[test]
fn staged_time_requires_valid_bounds_in_every_non_null_row_group() {
    let commit = |stats, last| {
        commit_staged_clock::<Int64Type>(
            Some(IcebergTemporalType::Time),
            "(TIME(MICROS,false))",
            stats,
            last,
        )
    };
    for (stats, last) in [
        (EnabledStatistics::Chunk, -1),
        (EnabledStatistics::Chunk, MICROS_PER_DAY),
        (EnabledStatistics::None, 1),
    ] {
        let error = commit(stats, Some(last)).unwrap_err();
        assert!(error.message.contains("within one day"), "{error}");
    }
    commit(EnabledStatistics::Chunk, Some(MICROS_PER_DAY - 1)).unwrap();
    commit(EnabledStatistics::Chunk, None).unwrap();
}

#[test]
fn writes_inherit_temporal_types_and_append_rejects_conflicting_hints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("clocks");
    let location = path.to_str().unwrap();
    let schema = Schema::new(vec![
        Field::new("clock", DataType::Int64, true),
        Field::new("instant", DataType::TimestampMicros, true),
        Field::new("local_ts", DataType::TimestampMicros, true),
    ]);
    let declared = SinkOptions {
        iceberg_temporal_columns: [
            ("clock".into(), IcebergTemporalType::Time),
            ("instant".into(), IcebergTemporalType::Timestamptz),
        ]
        .into(),
        ..Default::default()
    };
    let credentials = StorageCredentials::default();
    IcebergTableWriter::create_empty_table_with_options(
        location,
        &schema,
        &[],
        &declared,
        false,
        &credentials,
    )
    .unwrap();
    let resolve = |options: &SinkOptions| {
        resolve_iceberg_write_layout_location(
            location,
            &schema,
            SinkWriteMode::Append,
            &credentials,
            None,
            options,
        )
    };
    let mut options = SinkOptions::default();
    let (ice, _) = resolve(&options).unwrap();
    assert_eq!(ice.fields[0].ty.as_primitive(), Some("time"));
    assert_eq!(ice.fields[1].ty.as_primitive(), Some("timestamptz"));
    assert_eq!(ice.fields[2].ty.as_primitive(), Some("timestamp"));
    let (overwrite, _) = resolve_iceberg_write_layout_location(
        location,
        &schema,
        SinkWriteMode::Overwrite,
        &credentials,
        None,
        &options,
    )
    .unwrap();
    for i in [1, 2] {
        assert_eq!(
            overwrite.fields[i].ty.as_primitive(),
            ice.fields[i].ty.as_primitive()
        );
        assert_eq!(overwrite.fields[i].id, ice.fields[i].id);
    }
    options
        .iceberg_temporal_columns
        .insert("local_ts".into(), IcebergTemporalType::Timestamptz);
    assert!(resolve(&options).is_err());
}

/// The overwrite schema and the field IDs embedded in staged files must agree. A nested
/// column reads as Variant, but its ID belongs to the nested type, so rewriting it as
/// `variant` assigns a new ID even though the IR layout is unchanged.
#[test]
fn overwrite_assigns_new_id_to_nested_column_rewritten_as_variant() {
    let structure = serde_json::json!({
        "type": "struct",
        "fields": [{"id": 3, "name": "a", "required": false, "type": "long"}],
    });
    let list = serde_json::json!({
        "type": "list", "element-id": 3, "element": "long", "element-required": false,
    });
    let map = serde_json::json!({
        "type": "map", "key-id": 3, "key": "string",
        "value-id": 4, "value": "long", "value-required": false,
    });
    check_nested_column_writes(structure, 3, r#"{"a":1}"#);
    check_nested_column_writes(list, 3, "[1]");
    check_nested_column_writes(map, 4, r#"{"a":1}"#);
}

fn check_nested_column_writes(nested: serde_json::Value, last_id: i32, json: &str) {
    let root = tempfile::tempdir().unwrap();
    let table_dir = root.path().join("table");
    std::fs::create_dir_all(table_dir.join("metadata")).unwrap();
    let field = |id, name: &str, field_type| IcebergField {
        doc: None,
        id,
        name: name.to_owned(),
        required: false,
        ty: serde_json::from_value(field_type).unwrap(),
        initial_default: serde_json::Value::Null,
        write_default: serde_json::Value::Null,
    };
    let mut prior = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            field(1, "id", serde_json::json!("long")),
            field(2, "payload", nested),
        ],
    };
    prior.fields[0].initial_default = serde_json::json!(1);
    prior.fields[0].write_default = serde_json::json!(2);
    let metadata = new_empty_metadata(
        2,
        path_to_file_uri(&table_dir).unwrap(),
        0,
        prior,
        Some(PartitionSpec {
            spec_id: 0,
            fields: Vec::new(),
        }),
        last_id,
    );
    write_metadata_and_hint(&table_dir.join("metadata"), 1, &metadata, None).unwrap();

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("payload", DataType::Variant, true),
    ]);
    let payload = goose_ir::variant::parse_json(json).unwrap();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap(),
            Vector::from_scalars(&DataType::Variant, &[ScalarValue::Variant(payload)]).unwrap(),
        ],
    )
    .unwrap();
    let location = table_dir.to_str().unwrap();
    let credentials = StorageCredentials::default();
    let resolve = |mode, options: &SinkOptions| {
        resolve_iceberg_write_layout_location(location, &schema, mode, &credentials, None, options)
    };
    let bound = IcebergTableSource::open("t", &table_dir, None)
        .unwrap()
        .write_options()
        .unwrap();
    let incompatible = stage_batch(root.path(), "nested.parquet", &[1, 2], &batch);
    for mode in [SinkWriteMode::Append, SinkWriteMode::Overwrite] {
        // Bound Parquet writes inherit the table's nested IcebergSchema (typed Parquet sink),
        // while `.goose` format continues to reject nested schemas fail-closed.
        let (inherited, format) = resolve(mode, &bound).unwrap();
        assert_eq!(
            format,
            goose_lakehouse::iceberg::metadata::IcebergDataFormat::Parquet
        );
        assert_eq!(inherited.fields.len(), 2);
        assert!(inherited.fields[1].ty.as_primitive().is_none());
        let goose_err = resolve_iceberg_write_layout_location(
            location,
            &schema,
            mode,
            &credentials,
            Some(goose_lakehouse::iceberg::metadata::IcebergDataFormat::Goose),
            &bound,
        )
        .unwrap_err();
        assert_eq!(goose_err.code, goose_ir::ErrorCode::InvalidSql);
        assert!(
            goose_err
                .message
                .contains("nested Iceberg column 'payload'"),
            "{goose_err}"
        );
        // A flat Variant-as-string Parquet file staged with only top-level field IDs must still
        // be rejected when committing against the nested schema.
        let error = IcebergTableWriter::commit_parquet_files_location_with_options(
            location,
            &schema,
            &[],
            std::slice::from_ref(&incompatible),
            mode,
            &bound,
            &credentials,
        )
        .unwrap_err();
        assert!(
            matches!(
                error.code,
                goose_ir::ErrorCode::Internal | goose_ir::ErrorCode::DataCorruption
            ),
            "{error}"
        );
        assert!(incompatible.staged_path.exists());
        let (version, _, unchanged) = load_existing_metadata_version(&table_dir).unwrap().unwrap();
        assert_eq!(version, 1);
        assert!(unchanged.current_snapshot_id.is_none());
    }

    let (resolved, _) = resolve(SinkWriteMode::Overwrite, &SinkOptions::default()).unwrap();
    let field_ids: Vec<_> = resolved.fields.iter().map(|f| f.id).collect();
    assert_eq!(field_ids, [1, last_id + 1]);
    let staged = stage_batch(root.path(), "staged.parquet", &field_ids, &batch);
    let result = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[staged],
        IcebergCommitMode::Overwrite,
        2,
    )
    .unwrap();
    assert_eq!(result.metadata_version, 2);

    let (_, _, committed) = load_existing_metadata_version(&table_dir).unwrap().unwrap();
    let current = committed.current_schema().unwrap();
    assert_eq!(current.fields[0].initial_default, serde_json::json!(1));
    assert_eq!(current.fields[0].write_default, serde_json::json!(2));
    let fields: Vec<_> = current
        .fields
        .iter()
        .map(|f| (f.id, f.ty.as_primitive()))
        .collect();
    assert_eq!(fields, [(1, Some("long")), (last_id + 1, Some("variant"))]);
    assert_eq!(committed.last_column_id, last_id + 1);
}

#[test]
fn overwrite_rejects_redundant_partition_transforms_with_distinct_names() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("redundant_part");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let initial_options = SinkOptions {
        iceberg_partitions: vec![goose_ir::PartitionConfig {
            source_col: "id".into(),
            partition_field_name: "a".into(),
            transform: goose_ir::PartitionTransform::Bucket(8),
        }],
        ..Default::default()
    };
    let mut staged = stage_scalar(dir.path(), &schema, ScalarValue::Int64(7));
    let bucket_val = goose_lakehouse::test_utils::iceberg::partition::transform_value(
        goose_ir::PartitionTransform::Bucket(8),
        ScalarValue::Int64(7),
    )
    .unwrap();
    staged.partition_values.insert("a".into(), Some(bucket_val));
    IcebergTableWriter::commit_parquet_files_location_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &[staged],
        SinkWriteMode::Overwrite,
        &initial_options,
        &StorageCredentials::default(),
    )
    .unwrap();
    use goose_io::TableSource;
    let opened = IcebergTableSource::open("redundant_part", &table_dir, None).unwrap();
    let eq_filter = goose_ir::col("id").eq(goose_ir::lit(7_i64));
    let (planned, _) = opened
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            std::slice::from_ref(&eq_filter),
            1024,
        ))
        .unwrap();
    assert_eq!(planned.len(), 1);
    let batches = opened.read_morsel(&planned[0], 1024).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows, 1);
    assert_eq!(batches[0].get_row(0), vec![ScalarValue::Int64(7)]);
    assert_eq!(opened.try_data_files().unwrap().len(), 1);

    let duplicate_options = SinkOptions {
        iceberg_partitions: vec![
            goose_ir::PartitionConfig {
                source_col: "id".into(),
                partition_field_name: "a".into(),
                transform: goose_ir::PartitionTransform::Bucket(8),
            },
            goose_ir::PartitionConfig {
                source_col: "id".into(),
                partition_field_name: "b".into(),
                transform: goose_ir::PartitionTransform::Bucket(8),
            },
        ],
        ..Default::default()
    };
    let second = stage_scalar(dir.path(), &schema, ScalarValue::Int64(9));
    let error = IcebergTableWriter::commit_parquet_files_location_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &[second],
        SinkWriteMode::Overwrite,
        &duplicate_options,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    assert!(
        error.message.contains("Duplicate partition transform"),
        "{error}"
    );
    let (_, _, metadata) = load_existing_metadata_version(&table_dir).unwrap().unwrap();
    assert_eq!(metadata.partition_specs.len(), 1);
    assert_eq!(metadata.partition_specs[0].fields.len(), 1);
}

#[test]
fn v1_metadata_normalizes_missing_field_ids_in_partition_specs_array() {
    let dir = tempfile::tempdir().unwrap();
    let meta_path = dir.path().join("v1.metadata.json");
    let raw = serde_json::json!({
        "format-version": 1,
        "location": "file:///tmp/v1-specs",
        "last-updated-ms": 0,
        "last-column-id": 2,
        "schema": {
            "type": "struct",
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "d", "required": false, "type": "date"}
            ]
        },
        "default-spec-id": 0,
        "partition-specs": [
            {
                "spec-id": 0,
                "fields": [
                    {"source-id": 1, "name": "id", "transform": "identity"},
                    {"source-id": 2, "name": "d_day", "transform": "day"}
                ]
            }
        ]
    })
    .to_string();
    std::fs::write(&meta_path, raw).unwrap();
    let meta = IcebergTableMetadata::load_from_file(&meta_path).unwrap();
    assert_eq!(meta.partition_specs.len(), 1);
    let ids: Vec<_> = meta.partition_specs[0]
        .fields
        .iter()
        .map(|f| f.field_id)
        .collect();
    assert_eq!(ids, [1000, 1001]);
}

#[test]
fn commit_rejects_missing_staged_partition_value() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("missing_part");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let options = SinkOptions {
        iceberg_partitions: vec![goose_ir::PartitionConfig {
            source_col: "id".into(),
            partition_field_name: "a".into(),
            transform: goose_ir::PartitionTransform::Bucket(8),
        }],
        ..Default::default()
    };
    let staged = stage_scalar(dir.path(), &schema, ScalarValue::Int64(7));
    let error = IcebergTableWriter::commit_parquet_files_location_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &[staged],
        SinkWriteMode::Overwrite,
        &options,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    assert!(
        error.message.contains("Missing Iceberg partition value"),
        "{error}"
    );
}

#[test]
fn small_appends_merge_without_reassigning_files() {
    let root = tempfile::tempdir().unwrap();
    let (table, schema) = v2_table(root.path());
    for i in 1..31 {
        let file = stage_scalar(root.path(), &schema, ScalarValue::Int32(i));
        IcebergTableWriter::commit_parquet_files(
            &table,
            &schema,
            &[],
            &[file],
            IcebergCommitMode::Append,
            2,
        )
        .unwrap();
    }
    let (_, _, meta) = load_existing_metadata_version(&table).unwrap().unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(snap.summary["added-data-files"], "1");
    assert_eq!(snap.summary["total-data-files"], "31");
    let path = |s| goose_lakehouse::iceberg::metadata::resolve_iceberg_path(&table, s);
    let list =
        goose_lakehouse::iceberg::manifest::read_manifest_list(&path(&snap.manifest_list)).unwrap();
    assert_eq!(list.len(), 1);
    let m = &list[0];
    assert_eq!(
        (
            m.added_files_count,
            m.existing_files_count,
            m.min_sequence_number
        ),
        (Some(1), Some(30), 1)
    );
    let mut entries = read_manifest_file(&path(&m.manifest_path)).unwrap();
    entries.sort_by_key(|e| e.sequence_number);
    assert_eq!(entries.len(), 31);
    for (entry, snapshot) in entries.iter().zip(&meta.snapshots) {
        assert_eq!(
            entry.status,
            i32::from(snapshot.snapshot_id == snap.snapshot_id)
        );
        assert_eq!(entry.snapshot_id, Some(snapshot.snapshot_id));
        assert_eq!(
            entry.sequence_number,
            Some(snapshot.sequence_number.try_into().unwrap())
        );
        assert_eq!(entry.file_sequence_number, entry.sequence_number);
    }
}

#[test]
fn v3_append_assigns_inherited_v2_row_ids() {
    let root = tempfile::tempdir().unwrap();
    let (table, schema) = v2_table(root.path());
    let (_, path, mut meta) = load_existing_metadata_version(&table).unwrap().unwrap();
    meta.format_version = 3;
    meta.next_row_id = Some(0);
    std::fs::write(path, serde_json::to_vec(&meta).unwrap()).unwrap();
    let file = stage_scalar(root.path(), &schema, ScalarValue::Int32(99));
    IcebergTableWriter::commit_parquet_files(
        &table,
        &schema,
        &[],
        &[file],
        IcebergCommitMode::Append,
        3,
    )
    .unwrap();
    let (_, _, meta) = load_existing_metadata_version(&table).unwrap().unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location(
        &table,
        Some(&meta.location),
        &snap.manifest_list,
    );
    let manifests = goose_lakehouse::iceberg::manifest::read_manifest_list(&path).unwrap();
    assert_eq!(manifests.len(), 2);
    assert_eq!(manifests[0].first_row_id, Some(0));
    assert_eq!(manifests[1].first_row_id, Some(1));
    assert_eq!(snap.first_row_id, Some(0));
    assert_eq!(snap.added_rows, Some(2));
    assert_eq!(snap.summary["added-records"], "1");
    assert_eq!(meta.next_row_id, Some(2));
}

#[test]
fn v1_append_reconstructs_missing_manifest_file_and_row_counts() {
    let root = tempfile::tempdir().unwrap();
    let (table, schema) = legacy_table(root.path());
    let (_, meta_path, mut metadata) = load_existing_metadata_version(&table).unwrap().unwrap();
    // Rewrite the v1 manifest list without optional file/row counters and strip snapshot totals.
    let snap = metadata.snapshots.first_mut().unwrap();
    snap.summary.remove("total-data-files");
    snap.summary.remove("total-records");
    let ml_path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location(
        &table,
        Some(&metadata.location),
        &snap.manifest_list,
    );
    let prior = goose_lakehouse::iceberg::manifest::read_manifest_list(&ml_path).unwrap();
    assert_eq!(prior.len(), 1);
    let v1_schema = r#"{
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string"},
            {"name": "manifest_length", "type": "long"},
            {"name": "partition_spec_id", "type": "int"}
        ]
    }"#;
    let mut body = Vec::new();
    super::test_ocf::write_avro_bytes(&mut body, prior[0].manifest_path.as_bytes());
    super::test_ocf::write_varint(&mut body, prior[0].manifest_length);
    super::test_ocf::write_varint(&mut body, i64::from(prior[0].partition_spec_id));
    let raw_v1_list = super::test_ocf::write_test_ocf(v1_schema, &[], 1, &body);
    std::fs::write(&ml_path, raw_v1_list).unwrap();
    let legacy = serde_json::json!({
        "format-version": 1,
        "table-uuid": "11111111-2222-3333-4444-555555555555",
        "location": metadata.location,
        "last-updated-ms": metadata.last_updated_ms,
        "last-column-id": 1,
        "schema": metadata.current_schema().unwrap(),
        "partition-spec": [],
        "current-snapshot-id": metadata.current_snapshot_id,
        "snapshots": metadata.snapshots
    });
    std::fs::write(&meta_path, legacy.to_string()).unwrap();

    let next_file = stage_scalar(root.path(), &schema, ScalarValue::Int32(99));
    IcebergTableWriter::commit_parquet_files(
        &table,
        &schema,
        &[],
        &[next_file],
        IcebergCommitMode::Append,
        2,
    )
    .unwrap();

    let (_, _, upgraded) = load_existing_metadata_version(&table).unwrap().unwrap();
    assert_eq!(upgraded.format_version, 2);
    let cur = upgraded.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(
        cur.summary.get("total-data-files").map(String::as_str),
        Some("2")
    );
    assert_eq!(
        cur.summary.get("total-records").map(String::as_str),
        Some("2")
    );
    let new_ml_path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location(
        &table,
        Some(&upgraded.location),
        &cur.manifest_list,
    );
    let entries = goose_lakehouse::iceberg::manifest::read_manifest_list(&new_ml_path).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].added_files_count, Some(1));
    assert_eq!(entries[0].existing_files_count, Some(0));
    assert_eq!(entries[0].deleted_files_count, Some(0));
    assert_eq!(entries[0].added_rows_count, Some(1));
    assert_eq!(entries[0].existing_rows_count, Some(0));
    assert_eq!(entries[0].deleted_rows_count, Some(0));
}

#[test]
fn commit_preserves_all_staged_files_when_any_partition_map_is_missing_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("preserve_staged");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let options = SinkOptions {
        iceberg_partitions: vec![goose_ir::PartitionConfig {
            source_col: "id".into(),
            partition_field_name: "a".into(),
            transform: goose_ir::PartitionTransform::Bucket(8),
        }],
        ..Default::default()
    };
    let mut first = stage_scalar(dir.path(), &schema, ScalarValue::Int64(7));
    first.relative_name = "first.parquet".into();
    let first_path = dir.path().join("first.parquet");
    std::fs::rename(&first.staged_path, &first_path).unwrap();
    first.staged_path = first_path.clone();
    let bucket_val = goose_lakehouse::test_utils::iceberg::partition::transform_value(
        goose_ir::PartitionTransform::Bucket(8),
        ScalarValue::Int64(7),
    )
    .unwrap();
    first.partition_values.insert("a".into(), Some(bucket_val));

    let second = stage_scalar(dir.path(), &schema, ScalarValue::Int64(9));
    let second_path = second.staged_path.clone();

    let error = IcebergTableWriter::commit_parquet_files_location_with_options(
        &table_dir.to_string_lossy(),
        &schema,
        &[],
        &[first, second],
        SinkWriteMode::Overwrite,
        &options,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    assert!(
        first_path.exists(),
        "first staged file must remain untouched on rejected multi-file commit"
    );
    assert!(
        second_path.exists(),
        "second staged file must remain untouched on rejected multi-file commit"
    );
}

#[test]
fn v1_append_reconstructs_missing_deleted_rows_count_when_deleted_files_present() {
    let root = tempfile::tempdir().unwrap();
    let (table, schema) = legacy_table(root.path());
    let (_, meta_path, metadata) = load_existing_metadata_version(&table).unwrap().unwrap();
    let snap = metadata.snapshots.first().unwrap();
    let ml_path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location(
        &table,
        Some(&metadata.location),
        &snap.manifest_list,
    );
    let prior = goose_lakehouse::iceberg::manifest::read_manifest_list(&ml_path).unwrap();
    let manifest_path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location(
        &table,
        Some(&metadata.location),
        &prior[0].manifest_path,
    );
    let mut manifest_entries =
        goose_lakehouse::iceberg::manifest::read_manifest_file(&manifest_path).unwrap();
    let mut deleted_entry = manifest_entries[0].clone();
    deleted_entry.status = 2;
    deleted_entry.data_file.record_count = 5;
    manifest_entries.push(deleted_entry);
    let rewritten_manifest = goose_lakehouse::iceberg::manifest::write_manifest_file_to_bytes(
        metadata.current_schema().unwrap(),
        None,
        &manifest_entries,
        1,
    )
    .unwrap();
    let manifest_len = rewritten_manifest.len() as i64;
    std::fs::write(&manifest_path, rewritten_manifest).unwrap();

    // Write a v1 manifest list with all counters present EXCEPT `deleted_rows_count`.
    let v1_schema = r#"{
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string"},
            {"name": "manifest_length", "type": "long"},
            {"name": "partition_spec_id", "type": "int"},
            {"name": "added_files_count", "type": "int"},
            {"name": "existing_files_count", "type": "int"},
            {"name": "deleted_files_count", "type": "int"},
            {"name": "added_rows_count", "type": "long"},
            {"name": "existing_rows_count", "type": "long"}
        ]
    }"#;
    let mut body = Vec::new();
    super::test_ocf::write_avro_bytes(&mut body, prior[0].manifest_path.as_bytes());
    super::test_ocf::write_varint(&mut body, manifest_len);
    super::test_ocf::write_varint(&mut body, i64::from(prior[0].partition_spec_id));
    super::test_ocf::write_varint(&mut body, 1);
    super::test_ocf::write_varint(&mut body, 0);
    super::test_ocf::write_varint(&mut body, 1);
    super::test_ocf::write_varint(&mut body, 1);
    super::test_ocf::write_varint(&mut body, 0);
    std::fs::write(
        &ml_path,
        super::test_ocf::write_test_ocf(v1_schema, &[], 1, &body),
    )
    .unwrap();
    let legacy = serde_json::json!({
        "format-version": 1,
        "table-uuid": "11111111-2222-3333-4444-555555555555",
        "location": metadata.location,
        "last-updated-ms": metadata.last_updated_ms,
        "last-column-id": 1,
        "schema": metadata.current_schema().unwrap(),
        "partition-spec": [],
        "current-snapshot-id": metadata.current_snapshot_id,
        "snapshots": metadata.snapshots
    });
    std::fs::write(&meta_path, legacy.to_string()).unwrap();

    let next_file = stage_scalar(root.path(), &schema, ScalarValue::Int32(99));
    IcebergTableWriter::commit_parquet_files(
        &table,
        &schema,
        &[],
        &[next_file],
        IcebergCommitMode::Append,
        2,
    )
    .unwrap();

    let (_, _, upgraded) = load_existing_metadata_version(&table).unwrap().unwrap();
    let cur = upgraded.resolve_snapshot(None).unwrap().unwrap();
    let new_ml_path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location(
        &table,
        Some(&upgraded.location),
        &cur.manifest_list,
    );
    let entries = goose_lakehouse::iceberg::manifest::read_manifest_list(&new_ml_path).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].deleted_files_count, Some(1));
    assert_eq!(entries[0].deleted_rows_count, Some(5));
}

#[test]
fn spec_schema_numbers_fields_from_one_and_keeps_nullability() {
    use goose_lakehouse::iceberg::writer::ir_schema_to_iceberg_spec_schema;

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("price", DataType::Decimal(10, 2), true),
        Field::new("at", DataType::TimestampMicros, false),
        Field::new("day", DataType::Date32, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("payload", DataType::Variant, true),
    ]);
    let converted = ir_schema_to_iceberg_spec_schema(&schema).unwrap();
    assert_eq!(converted.schema_id, 0);
    assert!(converted.identifier_field_ids.is_empty());
    let fields: Vec<_> = converted
        .fields
        .iter()
        .map(|f| (f.id, f.name.as_str(), f.ty.as_str(), f.required))
        .collect();
    assert_eq!(
        fields,
        [
            (1, "id", "long", true),
            (2, "name", "string", false),
            (3, "price", "decimal(10,2)", false),
            (4, "at", "timestamp", true),
            (5, "day", "date", false),
            (6, "flag", "boolean", false),
            (7, "payload", "variant", false),
        ]
    );

    for unsupported in [DataType::UInt32, DataType::UInt64] {
        let schema = Schema::new(vec![Field::new("v", unsupported, true)]);
        assert_eq!(
            ir_schema_to_iceberg_spec_schema(&schema).unwrap_err().code,
            goose_ir::ErrorCode::InvalidSql
        );
    }
}

#[test]
fn metadata_log_respects_previous_versions_max() {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("tbl");
    let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    let mut opts = goose_ir::SinkOptions::default().with_format_version(3);
    opts.table_properties.insert(
        "write.metadata.previous-versions-max".into(),
        Some("2".into()),
    );
    let first = stage_scalar(root.path(), &schema, ScalarValue::Int32(1));
    IcebergTableWriter::commit_parquet_files_with_options(
        &table,
        &schema,
        &[],
        &[first],
        IcebergCommitMode::Overwrite,
        &opts,
    )
    .unwrap();
    for i in 2..=6 {
        let staged = stage_scalar(root.path(), &schema, ScalarValue::Int32(i));
        IcebergTableWriter::commit_parquet_files_with_options(
            &table,
            &schema,
            &[],
            &[staged],
            IcebergCommitMode::Append,
            &goose_ir::SinkOptions::default().with_format_version(3),
        )
        .unwrap();
    }
    let (_, _, meta) = load_existing_metadata_version(&table).unwrap().unwrap();
    let log = meta
        .extra
        .get("metadata-log")
        .and_then(|v| v.as_array())
        .expect("metadata-log array");
    assert_eq!(
        log.len(),
        2,
        "metadata-log should cap at previous-versions-max=2"
    );
    assert!(
        log[0]["metadata-file"]
            .as_str()
            .unwrap()
            .ends_with("v4.metadata.json")
    );
    assert!(
        log[1]["metadata-file"]
            .as_str()
            .unwrap()
            .ends_with("v5.metadata.json")
    );
}
