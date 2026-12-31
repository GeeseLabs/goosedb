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

use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::CompactionGroupTask;
use goose_lakehouse::DataCompactionConfig;
use goose_lakehouse::DriverSinkWriter;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::SinkFormat;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::commit_data_compaction;
use goose_lakehouse::commit_sink;
use goose_lakehouse::execute_compaction_group;
use goose_lakehouse::iceberg::compact::CompactionRun;
use goose_lakehouse::plan_data_compaction;
use goose_lakehouse::staging_dir_for;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

use crate::common::TestDir;

fn compact(
    plan: &goose_lakehouse::iceberg::DataCompactionPlan,
    config: &DataCompactionConfig,
) -> goose_lakehouse::iceberg::DataCompactionReport {
    let run = CompactionRun::start(std::path::Path::new(&plan.table_dir), true)
        .unwrap()
        .unwrap();
    let outcomes = plan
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
                target_file_size_bytes: config.target_file_size_bytes,
                sort_by: config.sort_by.clone(),
                encoder: config.encoder.clone(),
                staging_dir: run.staging_dir().to_path_buf(),
                run_id: run.run_id().into(),
                worker_id: 0,
            })
            .unwrap()
        })
        .collect();
    commit_data_compaction(plan, outcomes).unwrap()
}

fn make_sales_batch(schema: &Arc<Schema>, start_id: i32, count: usize) -> RowVector {
    let regions = ["us", "eu", "ap"];
    let ids: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Int32(start_id + i as i32))
        .collect();
    let regs: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Utf8(regions[i % regions.len()].into()))
        .collect();
    let amts: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Float64(((start_id as usize + i) * 10) as f64 + 0.5))
        .collect();
    RowVector::new(
        Arc::clone(schema),
        vec![
            Vector::from_scalars(&DataType::Int32, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &regs).unwrap(),
            Vector::from_scalars(&DataType::Float64, &amts).unwrap(),
        ],
    )
    .unwrap()
}

fn append_iceberg_batch(
    table_dir: &std::path::Path,
    schema: &Arc<Schema>,
    batch: &RowVector,
    mode: SinkWriteMode,
    run: &str,
) {
    let mut cfg = SinkConfig::new(table_dir);
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = mode;
    cfg.partition_by = vec!["region".into()];
    let staging = staging_dir_for(table_dir, run);
    let mut w = DriverSinkWriter::new(cfg.clone(), (**schema).clone(), &staging, 0, 0).unwrap();
    w.write_batch(batch).unwrap();
    let out = w.finish().unwrap();
    commit_sink(&cfg, schema, vec![out]).unwrap();
}

#[test]
fn compaction_reclaims_staging_only_after_the_last_worker_releases_it() {
    let temp = TestDir::new("staging-ownership");
    let table = temp.join("table");
    std::fs::create_dir_all(table.join("metadata")).unwrap();
    let coordinator = CompactionRun::start(&table, true).unwrap().unwrap();
    let staging = coordinator.staging_dir().to_owned();
    let staged_file = staging.join("unfinished.parquet");
    std::fs::write(&staged_file, b"partial").unwrap();
    assert!(CompactionRun::start(&table, false).unwrap().is_none());
    assert!(staged_file.is_file());

    let worker = std::fs::File::open(staging.join(".run-lock")).unwrap();
    worker.lock_shared().unwrap();
    drop(coordinator);
    assert!(CompactionRun::start(&table, false).unwrap().is_none());
    assert!(staged_file.is_file());

    drop(worker);
    assert!(CompactionRun::start(&table, false).unwrap().is_none());
    assert!(!staging.exists());
    std::fs::remove_dir_all(temp).unwrap();
}

#[test]
fn compaction_absorbs_v3_deletion_vectors_and_rejects_concurrent_snapshot_conflicts() {
    let dir = TestDir::new("dv-and-occ");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(30),
                    ScalarValue::Int32(10),
                    ScalarValue::Int32(20),
                    ScalarValue::Int32(40),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("thirty".into()),
                    ScalarValue::Utf8("ten".into()),
                    ScalarValue::Utf8("twenty".into()),
                    ScalarValue::Utf8("forty".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    // Write Iceberg v3 table with a Puffin Deletion Vector deleting row 0 (`id=30`) and row 2
    // (`id=20`)
    IcebergTableWriter::write_table_v3(
        &dir,
        &schema,
        std::slice::from_ref(&batch),
        None,
        1024,
        &[(0, vec![0, 2])],
    )
    .unwrap();

    let (_, path) = goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version(
        &dir.join("metadata"),
    )
    .unwrap();
    let mut meta = goose_lakehouse::IcebergTableMetadata::load_from_file(&path).unwrap();
    let id = meta.current_schema().unwrap().fields[0].id;
    meta.extra.insert("default-sort-order-id".into(), json!(2));
    meta.extra.insert(
        "sort-orders".into(),
        json!([{"order-id":2,"fields":[
            {"source-id":id,"transform":"identity","direction":"desc","null-order":"nulls-last"}
        ]}]),
    );
    std::fs::write(path, serde_json::to_vec(&meta).unwrap()).unwrap();
    let inherited = plan_data_compaction(&dir, &DataCompactionConfig::default())
        .unwrap()
        .order;
    assert_eq!(inherited.columns, ["id"]);
    assert_eq!(inherited.directions, [(true, true)]);

    // 1. Test OCC rebase: plan on snapshot 1, append snapshot 2 concurrently, then try to commit
    let cfg = DataCompactionConfig {
        sort_by: vec!["id".into()],
        ..Default::default()
    };
    let stale_plan = plan_data_compaction(&dir, &cfg).unwrap();
    assert!(stale_plan.base_snapshot_id > 0);
    assert_eq!(stale_plan.groups.len(), 1);
    assert!(stale_plan.groups[0].has_deletes);

    let staging = staging_dir_for(&dir, "occ_test");
    let stale_task = CompactionGroupTask {
        table_dir: dir.path().to_path_buf(),
        table_location: None,
        base_metadata_location: None,
        storage_credentials: Vec::new(),
        base_snapshot_id: stale_plan.base_snapshot_id,
        group_id: 0,
        partition_spec_id: stale_plan.groups[0].partition_spec_id,
        input_file_paths: stale_plan.groups[0].input_file_paths.clone(),
        target_file_size_bytes: cfg.target_file_size_bytes,
        sort_by: cfg.sort_by.clone(),
        encoder: cfg.encoder.clone(),
        staging_dir: staging.clone(),
        run_id: "occ_test".into(),
        worker_id: 0,
    };
    let mut mismatched = stale_task.clone();
    mismatched.run_id = "different_run".into();
    assert!(execute_compaction_group(&mismatched).is_err());
    assert!(!staging.exists());
    let stale_outcome = execute_compaction_group(&stale_task).unwrap();

    // Concurrent append advances snapshot 1 -> 2
    let extra = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(5)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("five".into())]).unwrap(),
        ],
    )
    .unwrap();
    let mut sink_cfg = SinkConfig::new(dir.path());
    sink_cfg.format = SinkFormat::Iceberg;
    sink_cfg.write_mode = SinkWriteMode::Append;
    let s2 = staging_dir_for(&dir, "concurrent_snap2");
    let mut sw = DriverSinkWriter::new(sink_cfg.clone(), (*schema).clone(), &s2, 0, 0).unwrap();
    sw.write_batch(&extra).unwrap();
    let so = sw.finish().unwrap();
    commit_sink(&sink_cfg, &schema, vec![so]).unwrap();

    // Repack the original and appended manifests before rewriting data. Existing
    // file IDs must be explicit so regrouping cannot change either file's range.
    let rewritten = goose_lakehouse::rewrite_manifests(&dir, 1 << 20).unwrap();
    assert!(rewritten.committed);
    let meta = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&dir).unwrap();
    use goose_lakehouse::iceberg::manifest::read_manifest_file;
    use goose_lakehouse::iceberg::manifest::read_manifest_list;
    use goose_lakehouse::iceberg::metadata::resolve_iceberg_path;
    let root = meta.resolve_snapshot(None).unwrap().unwrap();
    let mut starts = Vec::new();
    for manifest in read_manifest_list(&resolve_iceberg_path(&dir, &root.manifest_list)).unwrap() {
        let entries =
            read_manifest_file(&resolve_iceberg_path(&dir, &manifest.manifest_path)).unwrap();
        if manifest.content == 1 {
            assert!(manifest.first_row_id.is_none());
            assert!(entries.iter().all(|entry| entry.first_row_id.is_none()));
        } else {
            assert!(entries.iter().all(|entry| entry.status == 0));
            starts.extend(entries.into_iter().map(|e| e.first_row_id.unwrap()));
        }
    }
    starts.sort();
    assert_eq!(starts, [0, 4]);

    let rebased = commit_data_compaction(&stale_plan, vec![stale_outcome]).unwrap();
    assert_eq!(rebased.data_files_after, 2);
    assert_eq!(rebased.delete_files_absorbed, 1);
    assert_eq!(rebased.rows_rewritten, 2);
    assert!(!staging.exists());

    // 2. Merge both files and sort by id.
    let config = DataCompactionConfig {
        sort_by: vec!["id".into()],
        ..Default::default()
    };
    let plan = goose_lakehouse::plan_data_compaction(&dir, &config).unwrap();
    let d = compact(&plan, &config);
    assert!(d.committed);
    let id = d.new_snapshot_id.unwrap();
    assert!(id > 0);
    assert!(!meta.snapshots.iter().any(|s| s.snapshot_id == id));
    assert_eq!(d.data_files_before, 2);
    assert_eq!(d.data_files_after, 1);
    assert_eq!(d.delete_files_before, 0);
    assert_eq!(d.delete_files_after, 0);
    assert_eq!(d.delete_files_absorbed, 0);
    assert_eq!(d.rows_rewritten, 3);

    // Read compacted table: rows MUST be strictly sorted `[5, 10, 40]` with 0 delete files!
    let src = IcebergTableSource::open("after_dv", &dir, None).unwrap();
    assert_eq!(src.delete_file_count(), 0);
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut ids = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, 1024).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                ids.push(c.column(0).get_scalar(r));
            }
        }
    }
    assert_eq!(
        ids,
        vec![
            ScalarValue::Int32(5),
            ScalarValue::Int32(10),
            ScalarValue::Int32(40),
        ]
    );

    for pass in 0..2 {
        if pass == 1 {
            let config = DataCompactionConfig {
                force_rewrite_all: true,
                sort_by: vec!["id".into()],
                ..Default::default()
            };
            let plan = goose_lakehouse::plan_data_compaction(&dir, &config).unwrap();
            let report = compact(&plan, &config);
            assert!(report.committed);
        }
        let src = IcebergTableSource::open("user", &dir, None).unwrap();
        assert_eq!(src.schema(), schema.as_ref());
        let paths = src
            .data_files()
            .iter()
            .map(|df| resolve_iceberg_path(&dir, &df.file_path))
            .collect();
        let physical = goose_io::ParquetTableSource::open("physical", paths).unwrap();
        let row_id = physical.schema().index_of("_row_id").unwrap();
        let updated = physical
            .schema()
            .index_of("_last_updated_sequence_number")
            .unwrap();
        let mut lineage = Vec::new();
        for m in physical
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
            .unwrap()
            .0
        {
            for b in physical.read_morsel(&m, 1).unwrap() {
                for row in 0..b.num_rows {
                    lineage.push((
                        b.column(0).get_scalar(row),
                        b.column(row_id).get_scalar(row),
                        b.column(updated).get_scalar(row),
                    ));
                }
            }
        }
        let expected = [(5, 4, 2), (10, 1, 1), (40, 3, 1)].map(|(key, id, seq)| {
            (
                ScalarValue::Int32(key),
                ScalarValue::Int64(id),
                ScalarValue::Int64(seq),
            )
        });
        assert_eq!(lineage, expected);
    }

    // 3. Concurrent rewrite/delete of the planned input file MUST reject stale commit with
    //    CasConflict and clean up its staging directory without dropping data.
    let conflict_cfg = DataCompactionConfig {
        force_rewrite_all: true,
        sort_by: vec!["id".into()],
        ..Default::default()
    };
    let conflict_plan = goose_lakehouse::plan_data_compaction(&dir, &conflict_cfg).unwrap();
    assert_eq!(conflict_plan.groups.len(), 1);
    let conflict_staging = staging_dir_for(&dir, "occ_conflict");
    let conflict_outcome = execute_compaction_group(&CompactionGroupTask {
        table_dir: dir.path().to_path_buf(),
        table_location: None,
        base_metadata_location: None,
        storage_credentials: Vec::new(),
        base_snapshot_id: conflict_plan.base_snapshot_id,
        group_id: conflict_plan.groups[0].group_id,
        partition_spec_id: conflict_plan.groups[0].partition_spec_id,
        input_file_paths: conflict_plan.groups[0].input_file_paths.clone(),
        target_file_size_bytes: conflict_cfg.target_file_size_bytes,
        sort_by: conflict_cfg.sort_by.clone(),
        encoder: conflict_cfg.encoder.clone(),
        staging_dir: conflict_staging.clone(),
        run_id: "occ_conflict".into(),
        worker_id: 0,
    })
    .unwrap();
    assert!(conflict_staging.exists());
    assert!(compact(&conflict_plan, &conflict_cfg).committed);
    let err = commit_data_compaction(&conflict_plan, vec![conflict_outcome]).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::CasConflict);
    assert!(err.message.contains("conflict"), "unexpected error: {err}");
    assert!(
        !conflict_staging.exists(),
        "staging dir should be cleaned up on OCC conflict"
    );
}

#[test]
fn garbage_collection_requires_readable_references_and_preserves_statistics() {
    use goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version;
    use goose_lakehouse::iceberg::metadata::path_to_file_uri;
    use goose_lakehouse::iceberg::metadata::resolve_iceberg_path;
    let dir = TestDir::new("gc");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    for i in 0..3 {
        append_iceberg_batch(
            &dir,
            &schema,
            &make_sales_batch(&schema, i * 30, 30),
            if i == 0 {
                SinkWriteMode::Overwrite
            } else {
                SinkWriteMode::Append
            },
            &format!("gc_{i}"),
        );
    }
    let (version, path) = find_latest_metadata_file_with_version(&dir.join("metadata")).unwrap();
    let mut metadata = goose_lakehouse::IcebergTableMetadata::load_from_file(&path).unwrap();
    // Snapshots committed in the same millisecond are ordered by sequence number.
    for snapshot in &mut metadata.snapshots {
        snapshot.timestamp_ms = metadata.last_updated_ms;
    }
    let stats = dir.join("metadata/column-stats.puffin");
    std::fs::write(&stats, b"statistics").unwrap();
    metadata.extra.insert(
        "statistics".into(),
        json!([{
            "snapshot-id": metadata.current_snapshot_id,
            "statistics-path": path_to_file_uri(&stats).unwrap()
        }]),
    );
    metadata.extra.get_mut("refs").unwrap()["audit"] = json!({
        "type": "branch",
        "snapshot-id": metadata.snapshots[1].snapshot_id,
        "min-snapshots-to-keep": 2
    });
    std::fs::write(&path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let orphan = dir.join("data/unreferenced");
    std::fs::write(&orphan, b"not a table file").unwrap();
    std::fs::File::open(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let mut implicit = metadata.clone();
    implicit.extra.remove("refs");
    implicit
        .properties
        .insert("gc.enabled".into(), "FaLsE".into());
    std::fs::write(&path, serde_json::to_vec(&implicit).unwrap()).unwrap();
    for err in [
        goose_lakehouse::expire_snapshots(&dir, 1, None).unwrap_err(),
        goose_lakehouse::remove_orphan_files(&dir, None, false).unwrap_err(),
    ] {
        assert!(err.message.contains("gc.enabled"), "{err}");
    }
    assert!(orphan.exists());
    implicit.properties.remove("gc.enabled");
    implicit
        .properties
        .insert("history.expire.min-snapshots-to-keep".into(), "3".into());
    std::fs::write(&path, serde_json::to_vec(&implicit).unwrap()).unwrap();
    assert_eq!(
        goose_lakehouse::expire_snapshots(&dir, 1, None)
            .unwrap()
            .snapshots_after,
        3
    );
    std::fs::write(&path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let current = resolve_iceberg_path(
        &dir,
        &metadata
            .resolve_snapshot(None)
            .unwrap()
            .unwrap()
            .manifest_list,
    );
    let original = std::fs::read(&current).unwrap();
    std::fs::write(&current, b"incomplete").unwrap();
    assert!(goose_lakehouse::remove_orphan_files(&dir, None, false).is_err());
    assert!(orphan.exists());
    std::fs::write(&current, original).unwrap();
    assert_eq!(
        goose_lakehouse::expire_snapshots(&dir, 1, None)
            .unwrap()
            .snapshots_after,
        3
    );
    assert_eq!(
        find_latest_metadata_file_with_version(&dir.join("metadata"))
            .unwrap()
            .0,
        version
    );
    assert_eq!(
        goose_lakehouse::remove_orphan_files(&dir, None, false)
            .unwrap()
            .orphan_files_deleted,
        1
    );
    assert!(stats.exists());
    // Expiration changes the metadata version while preserving the current snapshot.
    metadata
        .extra
        .get_mut("refs")
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("audit");
    std::fs::write(&path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let plan = plan_data_compaction(&dir, &DataCompactionConfig::default()).unwrap();
    assert!(!plan.groups.is_empty());
    assert_eq!(
        goose_lakehouse::expire_snapshots(&dir, 1, None)
            .unwrap()
            .snapshots_after,
        1
    );
    let mut subset = plan.clone();
    subset.groups.truncate(1);
    assert!(compact(&subset, &DataCompactionConfig::default()).committed);
    let report = compact(&plan, &DataCompactionConfig::default());
    assert_eq!(report.conflicted_groups, [subset.groups[0].group_id]);
    assert_eq!(report.groups_compacted, plan.groups.len() - 1);
    assert_eq!(
        goose_lakehouse::expire_snapshots(&dir, 1, None)
            .unwrap()
            .snapshots_after,
        1
    );
    let expired_staging = staging_dir_for(&dir, "gc_expired_base");
    std::fs::create_dir_all(&expired_staging).unwrap();
    let expired_outcome = goose_lakehouse::CompactionGroupOutcome {
        group_id: subset.groups[0].group_id,
        staging_dir: expired_staging.clone(),
        outputs: Vec::new(),
        rows_written: 0,
        bytes_written: 0,
        worker_id: 0,
        elapsed_ms: 0.0,
    };
    let expired_err = commit_data_compaction(&subset, vec![expired_outcome]).unwrap_err();
    assert_eq!(expired_err.code, goose_ir::ErrorCode::CasConflict);
    assert!(
        expired_err.message.contains("compaction conflict"),
        "unexpected error: {expired_err}"
    );
    assert!(!expired_staging.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

fn resolve_local_uri(table_dir: &std::path::Path, raw: &str) -> std::path::PathBuf {
    let no_scheme = raw.strip_prefix("file://").unwrap_or(raw);
    let trimmed = no_scheme
        .strip_prefix(&format!("{}/", table_dir.to_string_lossy()))
        .unwrap_or(no_scheme);
    let p = std::path::Path::new(trimmed);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        table_dir.join(p)
    }
}

fn validate_table_with_spec(table_dir: &std::path::Path) {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver = hint.trim();
    let meta_path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    let meta_bytes = std::fs::read(&meta_path).unwrap();
    let table = goose_iceberg_spec::TableMetadata::parse(&meta_bytes).unwrap();
    let snap = table.current().unwrap();
    let ml_bytes = std::fs::read(resolve_local_uri(table_dir, &snap.manifest_list)).unwrap();
    let mlist = goose_iceberg_spec::manifest::decode_list(snap, &ml_bytes).unwrap();
    let manifest_bytes: std::collections::BTreeMap<String, Vec<u8>> = mlist
        .iter()
        .map(|m| {
            let b = std::fs::read(resolve_local_uri(table_dir, &m.manifest_path)).unwrap();
            (m.manifest_path.clone(), b)
        })
        .collect();
    let decoded =
        goose_iceberg_spec::manifest::decode(&table, snap, &ml_bytes, &manifest_bytes).unwrap();
    assert!(!decoded.is_empty());
}

fn append_batch_with_partitions(
    table_dir: &std::path::Path,
    schema: &Arc<Schema>,
    batch: &RowVector,
    partitions: Vec<goose_ir::PartitionConfig>,
    run: &str,
) {
    let mut cfg = SinkConfig::new(table_dir);
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = SinkWriteMode::Append;
    cfg.iceberg_partitions = partitions;
    let staging = staging_dir_for(table_dir, run);
    let mut w = DriverSinkWriter::new(cfg.clone(), (**schema).clone(), &staging, 0, 0).unwrap();
    w.write_batch(batch).unwrap();
    let out = w.finish().unwrap();
    commit_sink(&cfg, schema, vec![out]).unwrap();
}

fn append_batch_with_spec(
    table_dir: &std::path::Path,
    schema: &Arc<Schema>,
    batch: &RowVector,
    run: &str,
) {
    append_batch_with_partitions(table_dir, schema, batch, Vec::new(), run);
}

fn upgrade_v2_table_to_v3(table_dir: &std::path::Path) {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver = hint.trim();
    let meta_path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    let mut doc: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&meta_path).unwrap()).unwrap();
    doc["format-version"] = json!(3);
    doc["next-row-id"] = json!(0);
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
}

fn create_v2_two_file_table(table_dir: &std::path::Path) -> Arc<Schema> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    IcebergTableWriter::create_empty_table_location(
        table_dir.to_str().unwrap(),
        &schema,
        &[],
        2,
        false,
        &goose_io::credentials::StorageCredentials::default(),
    )
    .unwrap();
    for (i, (start, count)) in [(1, 3), (10, 4)].into_iter().enumerate() {
        append_batch_with_spec(
            table_dir,
            &schema,
            &make_sales_batch(&schema, start, count),
            &format!("v2_init_{i}"),
        );
    }
    schema
}

#[test]
fn v2_to_v3_upgrade_row_lineage_no_collision_across_rewrite_dml_and_optimize() {
    // 1. `rewrite_manifests` on an upgraded v2->v3 table spanning 2 partition specs (3 manifests ->
    //    2 manifests).
    let dir_rw = TestDir::new("v2_v3_rewrite");
    let tbl_rw = dir_rw.path().join("tbl");
    let schema = create_v2_two_file_table(&tbl_rw);
    goose_lakehouse::iceberg::writer::alter_table(
        tbl_rw.to_str().unwrap(),
        &goose_ir::TableChange::AddPartitionField {
            column: goose_ir::ColumnName {
                name: "region".into(),
                quoted: false,
            },
            transform: goose_ir::PartitionTransform::Identity,
            name: None,
        },
        &goose_ir::SinkOptions::default(),
        &goose_io::credentials::StorageCredentials::default(),
    )
    .unwrap();
    append_batch_with_partitions(
        &tbl_rw,
        &schema,
        &make_sales_batch(&schema, 50, 5),
        vec![goose_ir::PartitionConfig {
            source_col: "region".into(),
            partition_field_name: "region".into(),
            transform: goose_ir::PartitionTransform::Identity,
        }],
        "v2_spec1",
    );
    upgrade_v2_table_to_v3(&tbl_rw);

    let rw_report = goose_lakehouse::rewrite_manifests(&tbl_rw, 1 << 20).unwrap();
    assert!(rw_report.committed);
    assert_eq!(rw_report.manifests_after, 2);
    let meta_rw = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl_rw).unwrap();
    assert_eq!(meta_rw.next_row_id, Some(12));
    let snap_rw = meta_rw.resolve_snapshot(None).unwrap().unwrap();
    assert_eq!(snap_rw.first_row_id, Some(0));
    assert_eq!(snap_rw.added_rows, Some(12));
    validate_table_with_spec(&tbl_rw);

    // Subsequent append after rewrite_manifests must allocate starting at 12 without colliding.
    append_batch_with_partitions(
        &tbl_rw,
        &schema,
        &make_sales_batch(&schema, 100, 2),
        vec![goose_ir::PartitionConfig {
            source_col: "region".into(),
            partition_field_name: "region".into(),
            transform: goose_ir::PartitionTransform::Identity,
        }],
        "v3_post_rw",
    );
    let meta_rw2 = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl_rw).unwrap();
    assert_eq!(meta_rw2.next_row_id, Some(14));
    validate_table_with_spec(&tbl_rw);

    // 2. Puffin DV row-level DML directly on an upgraded v2->v3 table + subsequent append.
    let dir_dml = TestDir::new("v2_v3_dml");
    let tbl_dml = dir_dml.path().join("tbl");
    let _ = create_v2_two_file_table(&tbl_dml);
    upgrade_v2_table_to_v3(&tbl_dml);
    let meta_pre = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl_dml).unwrap();
    let base_snap = meta_pre.current_snapshot_id.unwrap();
    let snap_pre = meta_pre.resolve_snapshot(Some(base_snap)).unwrap().unwrap();
    let ml_pre = goose_lakehouse::iceberg::manifest::read_manifest_list(&resolve_local_uri(
        &tbl_dml,
        &snap_pre.manifest_list,
    ))
    .unwrap();
    let entries_pre = goose_lakehouse::iceberg::manifest::read_manifest_file(&resolve_local_uri(
        &tbl_dml,
        &ml_pre[0].manifest_path,
    ))
    .unwrap();
    let target_fp = entries_pre[0].data_file.file_path.clone();
    let mut req = goose_lakehouse::iceberg::IcebergDmlRequest::new(base_snap);
    req.policy.cow_rewrite_ratio = 1.0; // Force sparse Puffin DV so all 7 v2 rows stay EXISTING.
    req.deleted_positions.insert(target_fp.clone(), vec![0]);
    let dml_report = goose_lakehouse::iceberg::commit_iceberg_dml_location(
        tbl_dml.to_str().unwrap(),
        req,
        &goose_io::credentials::StorageCredentials::default(),
    )
    .unwrap();
    assert!(
        dml_report.committed
            && dml_report.deleted_rows == 1
            && dml_report.dv_files_written == 1
            && dml_report.cow_files_rewritten == 0
    );
    let meta_dml = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl_dml).unwrap();
    assert_eq!(meta_dml.next_row_id, Some(7));
    validate_table_with_spec(&tbl_dml);

    append_batch_with_spec(
        &tbl_dml,
        &schema,
        &make_sales_batch(&schema, 200, 2),
        "v3_post_dml",
    );
    let meta_dml2 = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl_dml).unwrap();
    assert_eq!(meta_dml2.next_row_id, Some(9));
    validate_table_with_spec(&tbl_dml);

    // 2b. CoW Parquet rewrite DML directly on an upgraded v2->v3 table (1/3 = 33% >= 20%):
    // 4 untouched EXISTING rows + 2 new CoW ADDED rows = 6 allocated row IDs.
    let dir_cow = TestDir::new("v2_v3_dml_cow");
    let tbl_cow = dir_cow.path().join("tbl");
    let _ = create_v2_two_file_table(&tbl_cow);
    upgrade_v2_table_to_v3(&tbl_cow);
    let meta_cow_pre =
        goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl_cow).unwrap();
    let base_cow = meta_cow_pre.current_snapshot_id.unwrap();
    let snap_cow = meta_cow_pre
        .resolve_snapshot(Some(base_cow))
        .unwrap()
        .unwrap();
    let ml_cow = goose_lakehouse::iceberg::manifest::read_manifest_list(&resolve_local_uri(
        &tbl_cow,
        &snap_cow.manifest_list,
    ))
    .unwrap();
    let entries_cow = goose_lakehouse::iceberg::manifest::read_manifest_file(&resolve_local_uri(
        &tbl_cow,
        &ml_cow[0].manifest_path,
    ))
    .unwrap();
    let mut cow_req = goose_lakehouse::iceberg::IcebergDmlRequest::new(base_cow);
    cow_req
        .deleted_positions
        .insert(entries_cow[0].data_file.file_path.clone(), vec![0]);
    let cow_report = goose_lakehouse::iceberg::commit_iceberg_dml_location(
        tbl_cow.to_str().unwrap(),
        cow_req,
        &goose_io::credentials::StorageCredentials::default(),
    )
    .unwrap();
    assert!(cow_report.committed && cow_report.cow_files_rewritten == 1);
    let meta_cow = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl_cow).unwrap();
    assert_eq!(meta_cow.next_row_id, Some(6));
    validate_table_with_spec(&tbl_cow);

    // 3. `OPTIMIZE` on an upgraded v2->v3 table with both untouched EXISTING and compacted ADDED
    //    files.
    let dir_opt = TestDir::new("v2_v3_optimize");
    let tbl_opt = dir_opt.path().join("tbl");
    let _ = create_v2_two_file_table(&tbl_opt);
    // Add one larger file (200 rows) that remains untouched while the two tiny files compact.
    append_batch_with_spec(
        &tbl_opt,
        &schema,
        &make_sales_batch(&schema, 1000, 200),
        "v2_big",
    );
    upgrade_v2_table_to_v3(&tbl_opt);

    let cfg = DataCompactionConfig {
        min_file_size_bytes: 2_000,
        target_file_size_bytes: 1 << 20,
        min_input_files: 2,
        ..Default::default()
    };
    let plan = plan_data_compaction(&tbl_opt, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let opt_report = compact(&plan, &cfg);
    assert!(opt_report.committed);
    let meta_opt = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl_opt).unwrap();
    assert_eq!(meta_opt.next_row_id, Some(207));
    validate_table_with_spec(&tbl_opt);
}

#[test]
fn partition_evolution_drop_column_allows_rewrite_compaction_and_dml() {
    let dir = TestDir::new("part_evol_drop_col");
    let tbl = dir.path().join("tbl");
    let creds = goose_io::credentials::StorageCredentials::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("region-code", DataType::Utf8, true),
        Field::new("ts", DataType::TimestampMicros, true),
    ]));
    IcebergTableWriter::create_empty_table_location(
        tbl.to_str().unwrap(),
        &schema,
        &["region-code".to_owned()],
        3,
        false,
        &creds,
    )
    .unwrap();
    goose_lakehouse::iceberg::writer::alter_table(
        tbl.to_str().unwrap(),
        &goose_ir::TableChange::AddPartitionField {
            column: goose_ir::ColumnName {
                name: "ts".into(),
                quoted: false,
            },
            transform: goose_ir::PartitionTransform::Day,
            name: None,
        },
        &goose_ir::SinkOptions::default(),
        &creds,
    )
    .unwrap();

    let batch = |start: i32| {
        RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::from_scalars(
                    &DataType::Int32,
                    &[ScalarValue::Int32(start), ScalarValue::Int32(start + 1)],
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("us-east".into()),
                        ScalarValue::Utf8("us-east".into()),
                    ],
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::TimestampMicros,
                    &[
                        ScalarValue::TimestampMicros(1_700_000_000_000_000),
                        ScalarValue::TimestampMicros(1_700_000_000_000_000),
                    ],
                )
                .unwrap(),
            ],
        )
        .unwrap()
    };
    let initial_partitions = vec![
        goose_ir::PartitionConfig {
            source_col: "region-code".into(),
            partition_field_name: "region-code".into(),
            transform: goose_ir::PartitionTransform::Identity,
        },
        goose_ir::PartitionConfig {
            source_col: "ts".into(),
            partition_field_name: "ts_day".into(),
            transform: goose_ir::PartitionTransform::Day,
        },
    ];
    for (i, start) in [1, 10].into_iter().enumerate() {
        append_batch_with_partitions(
            &tbl,
            &schema,
            &batch(start),
            initial_partitions.clone(),
            &format!("part_init_{i}"),
        );
    }

    // Evolve partition spec to unpartitioned and DROP both historical partition columns.
    for change in [
        goose_ir::TableChange::DropPartitionField(goose_ir::ColumnName {
            name: "region-code".into(),
            quoted: false,
        }),
        goose_ir::TableChange::DropPartitionField(goose_ir::ColumnName {
            name: "ts_day".into(),
            quoted: false,
        }),
        goose_ir::TableChange::DropColumn {
            name: goose_ir::ColumnName {
                name: "region-code".into(),
                quoted: false,
            },
            if_exists: false,
        },
        goose_ir::TableChange::DropColumn {
            name: goose_ir::ColumnName {
                name: "ts".into(),
                quoted: false,
            },
            if_exists: false,
        },
    ] {
        assert!(
            goose_lakehouse::iceberg::writer::alter_table(
                tbl.to_str().unwrap(),
                &change,
                &goose_ir::SinkOptions::default(),
                &creds,
            )
            .unwrap()
        );
    }

    // 1. REWRITE MANIFESTS must succeed on old-spec files whose source columns were dropped.
    let rw = goose_lakehouse::rewrite_manifests(&tbl, 1 << 20).unwrap();
    assert!(rw.committed);
    validate_table_with_spec(&tbl);

    // 2. Puffin DV row-level DELETE must succeed on old-spec files after DROP COLUMN.
    let meta = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl).unwrap();
    let snap_id = meta.current_snapshot_id.unwrap();
    let snap = meta.resolve_snapshot(Some(snap_id)).unwrap().unwrap();
    let ml = goose_lakehouse::iceberg::manifest::read_manifest_list(&resolve_local_uri(
        &tbl,
        &snap.manifest_list,
    ))
    .unwrap();
    let entries = goose_lakehouse::iceberg::manifest::read_manifest_file(&resolve_local_uri(
        &tbl,
        &ml[0].manifest_path,
    ))
    .unwrap();
    let mut req = goose_lakehouse::iceberg::IcebergDmlRequest::new(snap_id);
    req.deleted_positions
        .insert(entries[0].data_file.file_path.clone(), vec![0]);
    let dml =
        goose_lakehouse::iceberg::commit_iceberg_dml_location(tbl.to_str().unwrap(), req, &creds)
            .unwrap();
    assert!(dml.committed && dml.deleted_rows == 1);
    validate_table_with_spec(&tbl);

    // 3. OPTIMIZE (compaction) must succeed on old-spec files after DROP COLUMN + DV delete.
    let cfg = DataCompactionConfig {
        min_file_size_bytes: 1 << 20,
        target_file_size_bytes: 1 << 20,
        min_input_files: 2,
        ..Default::default()
    };
    let plan = plan_data_compaction(&tbl, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let rep = compact(&plan, &cfg);
    assert!(rep.committed);
    validate_table_with_spec(&tbl);
}

#[test]
fn compaction_rebase_rejects_non_ancestor_snapshot_after_rollback() {
    let dir = TestDir::new("iceberg_compact_rollback");
    let tbl = dir.path().join("tbl");
    let schema = Arc::new(Schema::new(vec![
        Field::non_null("id", DataType::Int32),
        Field::non_null("region", DataType::Utf8),
        Field::non_null("amount", DataType::Float64),
    ]));
    // Snapshot 1: one file.
    append_iceberg_batch(
        &tbl,
        &schema,
        &make_sales_batch(&schema, 0, 6),
        SinkWriteMode::Overwrite,
        "rollback-run-1",
    );
    let meta1 = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&tbl).unwrap();
    let snap1 = meta1.current_snapshot_id.unwrap();

    // Snapshot 2: append second batch so compaction plans 2 -> 1 against `snap2`.
    append_iceberg_batch(
        &tbl,
        &schema,
        &make_sales_batch(&schema, 6, 6),
        SinkWriteMode::Append,
        "rollback-run-2",
    );

    let cfg = DataCompactionConfig {
        min_file_size_bytes: 1 << 20,
        target_file_size_bytes: 1 << 20,
        min_input_files: 2,
        ..Default::default()
    };
    let plan = plan_data_compaction(&tbl, &cfg).unwrap();
    assert!(!plan.groups.is_empty());
    assert_ne!(plan.base_snapshot_id, snap1);
    let run = CompactionRun::start(&tbl, true).unwrap().unwrap();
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

    // Simulate a rollback to `snap1` while `snap2` remains retained in `metadata.snapshots`.
    let (latest_ver, latest_path) =
        goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version(
            &tbl.join("metadata"),
        )
        .unwrap();
    let mut rolled_back: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&latest_path).unwrap()).unwrap();
    rolled_back["current-snapshot-id"] = json!(snap1);
    let next_ver = latest_ver + 1;
    let next_meta = tbl
        .join("metadata")
        .join(format!("v{next_ver}.metadata.json"));
    std::fs::write(
        &next_meta,
        serde_json::to_string_pretty(&rolled_back).unwrap(),
    )
    .unwrap();
    std::fs::write(tbl.join("metadata/version-hint.text"), next_ver.to_string()).unwrap();

    let err = commit_data_compaction(&plan, outcomes).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::CasConflict);
    assert!(
        err.message.contains("not an ancestor"),
        "expected non-ancestor conflict, got: {}",
        err.message
    );
}
