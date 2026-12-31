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

use std::sync::Arc;

use goose_io::AdaptiveEncoderConfig;
use goose_io::AdaptiveParquetWriter;
use goose_io::TableSource;
use goose_io::new_run_id;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::DriverSinkOutcome;
use goose_lakehouse::DriverSinkWriter;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::SinkFormat;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::commit_sink;
use goose_lakehouse::discover_parquet_files;
use goose_lakehouse::staging_dir_for;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::common::TestDir;

fn batch(name: &str, data_type: DataType, values: &[ScalarValue]) -> RowVector {
    RowVector::new(
        Arc::new(Schema::new(vec![Field::new(name, data_type.clone(), true)])),
        vec![Vector::from_scalars(&data_type, values).unwrap()],
    )
    .unwrap()
}

fn stage(config: &SinkConfig, batch: &RowVector) -> DriverSinkOutcome {
    let dir = staging_dir_for(&config.target_path, &new_run_id());
    let mut writer =
        DriverSinkWriter::new(config.clone(), (*batch.schema).clone(), dir, 0, 0).unwrap();
    writer.write_batch(batch).unwrap();
    writer.finish().unwrap()
}

fn write(config: &SinkConfig, batch: &RowVector) -> goose_lakehouse::SinkCommitSummary {
    commit_sink(config, &batch.schema, vec![stage(config, batch)]).unwrap()
}

#[test]
fn parquet_hive_paths_preserve_empty_null_and_unicode_partitions() {
    let root = TestDir::new("etl-hardening");
    let mut config = SinkConfig::new(root.join("table"));
    config.partition_by = vec!["region/name".into()];
    let data = batch(
        "region/name",
        DataType::Utf8,
        &[
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8(String::new()),
            ScalarValue::Utf8("__HIVE_DEFAULT_PARTITION__".into()),
            ScalarValue::Utf8("..".into()),
            ScalarValue::Utf8("東京/東".into()),
        ],
    );
    let committed = write(&config, &data);
    assert_eq!(committed.rows_written, 5);
    assert_eq!(committed.files_written, 5);
    for name in [
        "region%2Fname=__HIVE_DEFAULT_PARTITION__",
        "region%2Fname=",
        "region%2Fname=%5F_HIVE_DEFAULT_PARTITION__",
        "region%2Fname=..",
        "region%2Fname=%E6%9D%B1%E4%BA%AC%2F%E6%9D%B1",
    ] {
        assert!(config.target_path.join(name).is_dir(), "{name}");
    }
}

#[test]
fn failed_append_leaves_the_existing_directory_intact() {
    let root = TestDir::new("etl-hardening");
    let mut config = SinkConfig::new(root.join("table"));
    config.partition_by = vec!["region".into()];
    let initial = batch("region", DataType::Utf8, &[ScalarValue::Utf8("old".into())]);
    let first = write(&config, &initial);
    let blocked = config.target_path.join("region=z");
    std::fs::write(&blocked, b"existing file").unwrap();

    config.write_mode = SinkWriteMode::Append;
    let append = batch(
        "region",
        DataType::Utf8,
        &[ScalarValue::Utf8("a".into()), ScalarValue::Utf8("z".into())],
    );
    let staged = stage(&config, &append);
    let staging_dir = staged.staging_dir.clone();
    assert!(commit_sink(&config, &append.schema, vec![staged]).is_err());
    assert_eq!(
        discover_parquet_files(&config.target_path).unwrap(),
        first.output_files
    );
    assert_eq!(std::fs::read(blocked).unwrap(), b"existing file");
    assert!(!config.target_path.join("region=a").exists());
    assert!(!staging_dir.exists());

    let incompatible = batch("region", DataType::Int64, &[ScalarValue::Int64(1)]);
    let outcome = stage(&config, &incompatible);
    let error = commit_sink(&config, &incompatible.schema, vec![outcome]).unwrap_err();
    assert!(error.message.contains("schema"), "{error}");
    assert_eq!(
        discover_parquet_files(&config.target_path).unwrap(),
        first.output_files
    );
}

#[test]
fn concurrent_error_if_exists_commits_have_one_winner() {
    let root = TestDir::new("etl-hardening");
    for path in ["directory", "single.parquet"] {
        let mut config = SinkConfig::new(root.join(path));
        config.write_mode = SinkWriteMode::ErrorIfExists;
        let data = batch("x", DataType::Int64, &[ScalarValue::Int64(1)]);
        let first = stage(&config, &data);
        let second = stage(&config, &data);
        let (a, b) = std::thread::scope(|scope| {
            let a = scope.spawn(|| commit_sink(&config, &data.schema, vec![first]));
            let b = scope.spawn(|| commit_sink(&config, &data.schema, vec![second]));
            (a.join().unwrap(), b.join().unwrap())
        });
        assert_ne!(a.is_ok(), b.is_ok());
        assert_eq!(
            discover_parquet_files(&config.target_path).unwrap().len(),
            1
        );
    }
}

#[test]
fn iceberg_overwrite_keeps_historical_schema_and_resets_partition_spec() {
    let root = TestDir::new("etl-hardening");
    let mut config = SinkConfig::new(root.join("iceberg"));
    config.format = SinkFormat::Iceberg;
    config.partition_by = vec!["old_key".into()];
    let initial = batch("old_key", DataType::Int64, &[ScalarValue::Int64(9)]);
    let first = write(&config, &initial);

    let replacement = batch("tag", DataType::Utf8, &[ScalarValue::Utf8("fresh".into())]);
    config.partition_by.clear();
    let replaced = write(&config, &replacement);
    config.write_mode = SinkWriteMode::Append;
    write(&config, &replacement);
    let historical =
        IcebergTableSource::open("old", &config.target_path, first.snapshot_id).unwrap();
    assert_eq!(historical.schema(), initial.schema.as_ref());
    let (morsels, _) = historical
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 16))
        .unwrap();
    let rows = historical.read_morsel(&morsels[0], 16).unwrap();
    assert_eq!(rows[0].get_row(0), vec![ScalarValue::Int64(9)]);

    let current = IcebergTableSource::open("new", &config.target_path, None).unwrap();
    assert_eq!(current.schema(), replacement.schema.as_ref());
    assert_eq!(
        current.estimated_row_count(),
        Some(goose_ir::stats::Estimate::Upper {
            limit: 2,
            source: goose_ir::stats::Provenance::IcebergSummary
        })
    );
    assert_eq!(current.snapshots()[1].parent_snapshot_id, first.snapshot_id);
    assert_eq!(
        current.snapshots()[2].parent_snapshot_id,
        replaced.snapshot_id
    );
    assert_eq!(current.next_row_id(), Some(3));
}

#[test]
fn failed_iceberg_metadata_publish_removes_unpublished_files() {
    let root = TestDir::new("etl-hardening");
    let mut config = SinkConfig::new(root.join("iceberg"));
    config.format = SinkFormat::Iceberg;
    let data = batch("k", DataType::Int64, &[ScalarValue::Int64(7)]);
    let initial = write(&config, &data);
    let meta_dir = config.target_path.join("metadata");
    // Occupy the publication path without advertising a new metadata file to readers.
    let occupied = meta_dir.join("v2.metadata.json");
    std::fs::create_dir(&occupied).unwrap();
    std::fs::write(occupied.join("sentinel"), b"untouched").unwrap();

    config.write_mode = SinkWriteMode::Append;
    let staged = stage(&config, &data);
    let dir = staged.staging_dir.clone();
    assert!(commit_sink(&config, &data.schema, vec![staged]).is_err());
    let source = IcebergTableSource::open("retained", &config.target_path, None).unwrap();
    assert_eq!(source.current_snapshot_id(), initial.snapshot_id);
    assert_eq!(
        source
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(1)
    );
    assert_eq!(
        discover_parquet_files(&config.target_path.join("data")).unwrap(),
        initial.output_files
    );
    assert_eq!(
        std::fs::read(occupied.join("sentinel")).unwrap(),
        b"untouched"
    );
    assert!(!dir.exists());
}

#[test]
fn schema_driven_writer_rejects_type_mismatch_and_writes_the_entire_batch() {
    let root = TestDir::new("etl-hardening");
    let path = root.join("sample.parquet");
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let data = batch(
        "k",
        DataType::Int64,
        &(0..256).map(ScalarValue::Int64).collect::<Vec<_>>(),
    );
    let mut writer =
        AdaptiveParquetWriter::new(&path, &schema, AdaptiveEncoderConfig::default()).unwrap();
    let wrong_type = batch("k", DataType::Int32, &[ScalarValue::Int32(1)]);
    assert!(writer.write_batch(&wrong_type).is_err());
    writer.write_batch(&data).unwrap();
    let result = writer.finish().unwrap();
    assert_eq!(result.rows_written, 256);
    assert_eq!(result.encode_report.sample_rows_analyzed, 256);
    assert_eq!(result.encode_report.column_profiles[0].ndv_sample, 256);
}

#[test]
fn empty_iceberg_snapshot_has_a_readable_manifest_list() {
    let root = TestDir::new("etl-hardening");
    let mut config = SinkConfig::new(root.join("empty_iceberg"));
    config.format = SinkFormat::Iceberg;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let result = commit_sink(&config, &schema, vec![]).unwrap();
    assert_eq!(result.rows_written, 0);
    assert_eq!(result.files_written, 0);
    let empty = IcebergTableSource::open("empty", &config.target_path, None).unwrap();
    assert_eq!(
        empty
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(0)
    );
    assert_eq!(empty.next_row_id(), Some(0));
}

#[test]
fn iceberg_append_rejects_dangling_default_spec_id() {
    let root = TestDir::new("etl-hardening");
    let mut config = SinkConfig::new(root.join("dangling_spec"));
    config.format = SinkFormat::Iceberg;
    let data = batch("k", DataType::Int64, &[ScalarValue::Int64(7)]);
    let initial = write(&config, &data);

    let meta_dir = config.target_path.join("metadata");
    let v1_path = meta_dir.join("v1.metadata.json");
    let orig_meta: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&v1_path).unwrap()).unwrap();

    // Stage before corrupting metadata so we exercise commit_sink directly as well.
    config.write_mode = SinkWriteMode::Append;
    let staged_append = stage(&config, &data);
    let staged_overwrite = stage(&config, &data);
    let staged_empty = stage(&config, &data);
    let staged_missing_default = stage(&config, &data);

    let mut dangling = orig_meta.clone();
    dangling["default-spec-id"] = serde_json::json!(77);
    std::fs::write(&v1_path, serde_json::to_vec_pretty(&dangling).unwrap()).unwrap();

    let err = commit_sink(&config, &data.schema, vec![staged_append]).unwrap_err();
    assert!(
        err.message.contains("default-spec-id 77"),
        "unexpected error: {err}"
    );
    assert!(!meta_dir.join("v2.metadata.json").exists());

    config.write_mode = SinkWriteMode::Overwrite;
    let err = commit_sink(&config, &data.schema, vec![staged_overwrite]).unwrap_err();
    assert!(
        err.message.contains("default-spec-id 77"),
        "unexpected error: {err}"
    );
    assert!(!meta_dir.join("v2.metadata.json").exists());

    let mut empty_specs = orig_meta.clone();
    empty_specs["default-spec-id"] = serde_json::json!(0);
    empty_specs["partition-specs"] = serde_json::json!([]);
    std::fs::write(&v1_path, serde_json::to_vec_pretty(&empty_specs).unwrap()).unwrap();
    config.write_mode = SinkWriteMode::Append;
    assert!(commit_sink(&config, &data.schema, vec![staged_empty]).is_err());
    assert!(!meta_dir.join("v2.metadata.json").exists());

    let mut missing_default = orig_meta.clone();
    missing_default
        .as_object_mut()
        .unwrap()
        .remove("default-spec-id");
    std::fs::write(
        &v1_path,
        serde_json::to_vec_pretty(&missing_default).unwrap(),
    )
    .unwrap();
    assert!(commit_sink(&config, &data.schema, vec![staged_missing_default]).is_err());
    assert!(!meta_dir.join("v2.metadata.json").exists());

    // Duplicate JSON keys (e.g. repeated current-snapshot-id) must still fail deserialization.
    let raw_orig = serde_json::to_string(&orig_meta).unwrap();
    let dup_json = format!(
        "{},\"current-snapshot-id\":null}}",
        raw_orig.trim_end_matches('}')
    );
    std::fs::write(&v1_path, dup_json).unwrap();
    let err = IcebergTableSource::open("dup_key", &config.target_path, None)
        .err()
        .expect("duplicate JSON keys must fail metadata load");
    assert!(
        err.message.contains("duplicate field"),
        "unexpected error: {err}"
    );

    let _ = initial;
}

#[test]
fn iceberg_replace_keeps_next_row_id_and_append_preserves_delete_summaries() {
    use goose_io::new_run_id;
    use goose_lakehouse::CompactionGroupTask;
    use goose_lakehouse::DataCompactionConfig;
    use goose_lakehouse::commit_data_compaction;
    use goose_lakehouse::execute_compaction_group;
    use goose_lakehouse::plan_data_compaction;
    use goose_lakehouse::rewrite_manifests;
    use goose_lakehouse::staging_dir_for;

    let root = TestDir::new("etl-hardening");
    let table_dir = root.join("v3_replace");
    let mut config = SinkConfig::new(table_dir.clone());
    config.format = SinkFormat::Iceberg;

    let b1 = batch(
        "k",
        DataType::Int64,
        &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
    );
    let b2 = batch(
        "k",
        DataType::Int64,
        &[ScalarValue::Int64(3), ScalarValue::Int64(4)],
    );
    write(&config, &b1);
    config.write_mode = SinkWriteMode::Append;
    write(&config, &b2);

    let before = IcebergTableSource::open("t", &table_dir, None).unwrap();
    assert_eq!(before.next_row_id(), Some(4));

    // rewrite_manifests (replace snapshot, EXISTING entries only) must not inflate next_row_id,
    // must record added_rows = 0, and must keep a non-null first_row_id on v3 data manifests.
    let rw = rewrite_manifests(&table_dir, 1).unwrap();
    assert!(rw.committed);
    let after_rw = IcebergTableSource::open("t", &table_dir, None).unwrap();
    assert_eq!(after_rw.next_row_id(), Some(4));
    let rw_hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let rw_ver: u64 = rw_hint.trim().parse().unwrap();
    let rw_meta: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(table_dir.join(format!("metadata/v{rw_ver}.metadata.json")))
            .unwrap(),
    )
    .unwrap();
    let rw_snap = rw_meta["snapshots"].as_array().unwrap().last().unwrap();
    assert_eq!(rw_snap["summary"]["operation"], "replace");
    assert_eq!(rw_snap["added-rows"], serde_json::json!(0));

    // Data compaction (replace snapshot with newly ADDED compacted file of 4 rows) must advance
    // next_row_id by added_rows (4 -> 8) so future appends never collide on row IDs.
    let cfg = DataCompactionConfig {
        min_input_files: 2,
        target_file_size_bytes: 16 * 1024 * 1024,
        ..Default::default()
    };
    let plan = plan_data_compaction(&table_dir, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let g = &plan.groups[0];
    let run_id = new_run_id();
    let task = CompactionGroupTask {
        table_dir: table_dir.clone(),
        table_location: None,
        base_metadata_location: None,
        storage_credentials: Vec::new(),
        base_snapshot_id: plan.base_snapshot_id,
        group_id: g.group_id,
        partition_spec_id: g.partition_spec_id,
        input_file_paths: g.input_file_paths.clone(),
        target_file_size_bytes: cfg.target_file_size_bytes,
        sort_by: vec![],
        encoder: cfg.encoder.clone(),
        staging_dir: staging_dir_for(&table_dir, &run_id),
        run_id,
        worker_id: 0,
    };
    let outcome = execute_compaction_group(&task).unwrap();
    let report = commit_data_compaction(&plan, vec![outcome]).unwrap();
    assert!(report.committed);
    let after_compact = IcebergTableSource::open("t", &table_dir, None).unwrap();
    assert_eq!(after_compact.next_row_id(), Some(8));

    // Verify latest metadata snapshot JSON has added-rows == 4 and first-row-id == 4.
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver: u64 = hint.trim().parse().unwrap();
    let meta_path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    let mut meta: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).unwrap();
    let latest_snap = meta["snapshots"].as_array().unwrap().last().unwrap();
    assert_eq!(latest_snap["summary"]["operation"], "replace");
    assert_eq!(latest_snap["first-row-id"], serde_json::json!(4));
    assert_eq!(latest_snap["added-rows"], serde_json::json!(4));

    // Seed delete-summary counters on the latest snapshot, then Append and verify counters are
    // preserved.
    let last_mut = meta["snapshots"]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap();
    last_mut["summary"]["total-delete-files"] = serde_json::json!("2");
    last_mut["summary"]["total-position-deletes"] = serde_json::json!("5");
    last_mut["summary"]["total-equality-deletes"] = serde_json::json!("1");
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();

    write(
        &config,
        &batch("k", DataType::Int64, &[ScalarValue::Int64(5)]),
    );
    let new_hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let new_ver: u64 = new_hint.trim().parse().unwrap();
    let new_meta: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(table_dir.join(format!("metadata/v{new_ver}.metadata.json")))
            .unwrap(),
    )
    .unwrap();
    let app_snap = new_meta["snapshots"].as_array().unwrap().last().unwrap();
    assert_eq!(app_snap["summary"]["operation"], "append");
    assert_eq!(app_snap["summary"]["total-delete-files"], "2");
    assert_eq!(app_snap["summary"]["total-position-deletes"], "5");
    assert_eq!(app_snap["summary"]["total-equality-deletes"], "1");
}

mod sink;
