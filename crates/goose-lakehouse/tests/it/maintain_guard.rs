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

use std::collections::HashSet;
use std::sync::Arc;

use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
use goose_lakehouse::CompactionGroupTask;
use goose_lakehouse::DataCompactionConfig;
use goose_lakehouse::DriverSinkWriter;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::SinkFormat;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::commit_data_compaction;
use goose_lakehouse::commit_sink;
use goose_lakehouse::execute_compaction_group;
use goose_lakehouse::expire_snapshots;
use goose_lakehouse::iceberg::IcebergTableMetadata;
use goose_lakehouse::iceberg::IcebergTableWriter;
use goose_lakehouse::iceberg::compact::CatalogTableTarget;
use goose_lakehouse::iceberg::compact::CompactionRun;
use goose_lakehouse::iceberg::compact::RowsetDigest;
use goose_lakehouse::iceberg::compact::expire_snapshots_catalog;
use goose_lakehouse::iceberg::compact::validate_maintain_commit_operation;
use goose_lakehouse::iceberg::compact::validate_replace_rowset_equivalence;
use goose_lakehouse::iceberg::compact::validate_snapshot_gc_transition;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasTableTarget;
use goose_lakehouse::plan_data_compaction;
use goose_lakehouse::staging_dir_for;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

use crate::common::TestDir;

fn make_batch(rows: &[(i32, &str, f64)]) -> RowVector {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let ids: Vec<ScalarValue> = rows
        .iter()
        .map(|(id, _, _)| ScalarValue::Int32(*id))
        .collect();
    let regs: Vec<ScalarValue> = rows
        .iter()
        .map(|(_, r, _)| ScalarValue::Utf8((*r).to_owned()))
        .collect();
    let amts: Vec<ScalarValue> = rows
        .iter()
        .map(|(_, _, a)| ScalarValue::Float64(*a))
        .collect();
    RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int32, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &regs).unwrap(),
            Vector::from_scalars(&DataType::Float64, &amts).unwrap(),
        ],
    )
    .unwrap()
}

fn load_latest_meta(table_dir: &std::path::Path) -> IcebergTableMetadata {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver = hint.trim();
    IcebergTableMetadata::load_from_file(&table_dir.join(format!("metadata/v{ver}.metadata.json")))
        .unwrap()
}

fn append_batch(table_dir: &std::path::Path, batch: &RowVector, mode: SinkWriteMode, run: &str) {
    let mut cfg = SinkConfig::new(table_dir);
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = mode;
    let staging = staging_dir_for(table_dir, run);
    let schema = Arc::clone(&batch.schema);
    let mut w = DriverSinkWriter::new(cfg.clone(), (*schema).clone(), &staging, 0, 0).unwrap();
    w.write_batch(batch).unwrap();
    let out = w.finish().unwrap();
    commit_sink(&cfg, &schema, vec![out]).unwrap();
}

#[test]
fn rowset_digest_is_order_independent_and_detects_add_delete_duplicate_and_cell_tamper() {
    let a = make_batch(&[(1, "us", 10.5), (2, "eu", 20.0), (2, "eu", 20.0)]);
    let reordered = make_batch(&[(2, "eu", 20.0), (1, "us", 10.5), (2, "eu", 20.0)]);
    let tampered_same_count = make_batch(&[(1, "us", 10.5), (2, "eu", 20.0), (2, "eu", 99.0)]);
    let dropped_dup = make_batch(&[(1, "us", 10.5), (2, "eu", 20.0)]);
    let extra_dup = make_batch(&[
        (1, "us", 10.5),
        (2, "eu", 20.0),
        (2, "eu", 20.0),
        (2, "eu", 20.0),
    ]);
    let nan_a = make_batch(&[(1, "us", f64::from_bits(0x7ff8_0000_0000_0001))]);
    let nan_b = make_batch(&[(1, "us", f64::from_bits(0x7ff8_0000_0000_0002))]);

    let digest = |b: &RowVector| {
        let mut d = RowsetDigest::default();
        d.update_batch(b);
        d
    };
    let d_a = digest(&a);
    let d_reordered = digest(&reordered);
    assert_eq!(d_a, d_reordered);
    assert!(validate_replace_rowset_equivalence(d_a, d_reordered, "reorder").is_ok());

    // Canonical NaN normalization treats distinct quiet-NaN payloads identically.
    assert_eq!(digest(&nan_a), digest(&nan_b));

    // Same row count with 1 mutated cell, dropped duplicate, or added duplicate all fail.
    for (label, candidate) in [
        ("cell_tamper", &tampered_same_count),
        ("dropped_dup", &dropped_dup),
        ("extra_dup", &extra_dup),
    ] {
        let err = validate_replace_rowset_equivalence(d_a, digest(candidate), label).unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{label}");
    }

    // Distinct CSPRNG commit keys produce distinct digests (defeating offline Wagner k-tree).
    let k1 = RowsetDigest::random_key().unwrap();
    let k2 = RowsetDigest::random_key().unwrap();
    assert_ne!(k1, k2);
    let mut dk1 = RowsetDigest::new_keyed(k1);
    let mut dk2 = RowsetDigest::new_keyed(k2);
    dk1.update_batch(&a);
    dk2.update_batch(&a);
    assert_ne!(dk1, dk2);
    assert_eq!(
        validate_replace_rowset_equivalence(dk1, dk2, "key-mismatch")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
}

#[test]
fn maintain_commit_operation_and_snapshot_gc_reject_illegal_transitions() {
    assert!(validate_maintain_commit_operation("replace").is_ok());
    for forbidden in ["append", "overwrite", "delete", "REPLACE", ""] {
        let err = validate_maintain_commit_operation(forbidden).unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{forbidden}");
    }

    let temp = TestDir::new("maintain-gc-guard");
    let table = temp.join("tbl");
    append_batch(
        &table,
        &make_batch(&[(1, "us", 1.0)]),
        SinkWriteMode::Overwrite,
        "r1",
    );
    append_batch(
        &table,
        &make_batch(&[(2, "eu", 2.0)]),
        SinkWriteMode::Append,
        "r2",
    );
    append_batch(
        &table,
        &make_batch(&[(3, "ap", 3.0)]),
        SinkWriteMode::Append,
        "r3",
    );

    let mut before = load_latest_meta(&table);
    let snap0 = before.snapshots[0].snapshot_id;
    let snap1 = before.snapshots[1].snapshot_id;
    let current = before.current_snapshot_id.unwrap();
    before.extra.insert(
        "refs".to_owned(),
        json!({ "audit-tag": { "snapshot-id": snap0, "type": "tag" } }),
    );

    let kept: HashSet<&str> = ["data/live.parquet"].into_iter().collect();
    let del_ok: HashSet<&str> = ["data/old.parquet"].into_iter().collect();
    let del_overlap: HashSet<&str> = ["data/live.parquet"].into_iter().collect();

    // Legal expiration removing only unreferenced snap1 succeeds.
    let mut after_ok = before.clone();
    after_ok.snapshots.retain(|s| s.snapshot_id != snap1);
    assert!(validate_snapshot_gc_transition(&before, &after_ok, &kept, &del_ok).is_ok());

    // Live file overlap rejected.
    assert_eq!(
        validate_snapshot_gc_transition(&before, &after_ok, &kept, &del_overlap)
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // Expiring a tag-referenced snapshot rejected.
    let mut after_drop_ref = before.clone();
    after_drop_ref.snapshots.retain(|s| s.snapshot_id != snap0);
    assert_eq!(
        validate_snapshot_gc_transition(&before, &after_drop_ref, &kept, &del_ok)
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // Changing current-snapshot-id rejected.
    let mut after_move_head = after_ok.clone();
    after_move_head.current_snapshot_id = Some(snap0);
    assert_eq!(
        validate_snapshot_gc_transition(&before, &after_move_head, &kept, &del_ok)
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // Expiring current snapshot rejected.
    let mut after_drop_head = before.clone();
    after_drop_head
        .snapshots
        .retain(|s| s.snapshot_id != current);
    assert_eq!(
        validate_snapshot_gc_transition(&before, &after_drop_head, &kept, &del_ok)
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // Mutating schema content, retained snapshot manifest_list, or properties is rejected.
    let mut after_bad_schema = after_ok.clone();
    after_bad_schema.schemas[0].fields[0].name = "tampered_col".to_owned();
    assert_eq!(
        validate_snapshot_gc_transition(&before, &after_bad_schema, &kept, &del_ok)
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    let mut after_bad_snap = after_ok.clone();
    after_bad_snap.snapshots[0].manifest_list = "metadata/tampered-list.avro".to_owned();
    assert_eq!(
        validate_snapshot_gc_transition(&before, &after_bad_snap, &kept, &del_ok)
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    let mut after_bad_prop = after_ok.clone();
    after_bad_prop
        .properties
        .insert("tampered".to_owned(), "1".to_owned());
    assert_eq!(
        validate_snapshot_gc_transition(&before, &after_bad_prop, &kept, &del_ok)
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // Real expire_snapshots passes the integrated GC transition guard cleanly on shared appends.
    let gc = expire_snapshots(&table, 1, Some(i64::MAX)).unwrap();
    assert_eq!(gc.snapshots_expired, 2);

    // Remote / Catalog backend (S3CasCatalogAdapter) with shared manifests across 2 appends
    // MUST also pass expire_snapshots without false overlap failures.
    let cat_root = temp.join("warehouse");
    let cat_tbl = cat_root.join("default/t_gc");
    append_batch(
        &cat_tbl,
        &make_batch(&[(1, "us", 1.0)]),
        SinkWriteMode::Overwrite,
        "c1",
    );
    append_batch(
        &cat_tbl,
        &make_batch(&[(2, "eu", 2.0)]),
        SinkWriteMode::Append,
        "c2",
    );
    let catalog =
        S3CasCatalogAdapter::open(&cat_root.to_string_lossy(), StorageCredentials::default())
            .unwrap();
    catalog
        .register_table(&["default".to_owned()], "t_gc", &cat_tbl.to_string_lossy())
        .unwrap();
    let target = CatalogTableTarget::S3Cas(S3CasTableTarget {
        warehouse: cat_root.to_string_lossy().into_owned(),
        namespace: vec!["default".to_owned()],
        name: "t_gc".to_owned(),
    });
    let cat_gc = expire_snapshots_catalog(
        &cat_tbl.to_string_lossy(),
        &target,
        1,
        Some(i64::MAX),
        &StorageCredentials::default(),
        &WriteOriginWire::Adhoc,
    )
    .unwrap();
    assert_eq!(cat_gc.snapshots_expired, 1);
}

#[test]
fn commit_data_compaction_verifies_rowset_equivalence_and_rejects_same_count_tamper() {
    let temp = TestDir::new("maintain-commit-guard");
    let table = temp.join("tbl");
    append_batch(
        &table,
        &make_batch(&[(3, "ap", 30.0), (1, "us", 10.0)]),
        SinkWriteMode::Overwrite,
        "w1",
    );
    append_batch(
        &table,
        &make_batch(&[(2, "eu", 20.0), (4, "us", 40.0)]),
        SinkWriteMode::Append,
        "w2",
    );

    let cfg = DataCompactionConfig {
        verify_rowset_equivalence: true,
        sort_by: vec!["id".to_owned()],
        ..Default::default()
    };

    let plan = plan_data_compaction(&table, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let base_snap = plan.base_snapshot_id;

    // 1. Tamper the compacted output file with the EXACT SAME row count (4 == 4) and schema but an
    //    altered financial amount (10.0 -> 99999.0). Commit MUST fail with AccessDenied.
    let run_bad = CompactionRun::start(&table, true).unwrap().unwrap();
    let group = &plan.groups[0];
    let bad_outcome = execute_compaction_group(&CompactionGroupTask {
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
        staging_dir: run_bad.staging_dir().to_path_buf(),
        run_id: run_bad.run_id().into(),
        worker_id: 0,
    })
    .unwrap();
    let tampered = make_batch(&[
        (1, "us", 99999.0),
        (2, "eu", 20.0),
        (3, "ap", 30.0),
        (4, "us", 40.0),
    ]);
    let tampered_schema = Arc::clone(&tampered.schema);
    write_parquet_file_with_field_ids(
        &bad_outcome.outputs[0].staged_path,
        &tampered_schema,
        &[1, 2, 3],
        &[tampered],
        4096,
    )
    .unwrap();
    let err = commit_data_compaction(&plan, vec![bad_outcome]).unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{}", err.message);
    assert!(err.message.contains("equivalence"), "{}", err.message);
    drop(run_bad);

    // Table head snapshot MUST remain unchanged after rejected tamper.
    let meta_after_reject = load_latest_meta(&table);
    assert_eq!(meta_after_reject.current_snapshot_id, Some(base_snap));

    // 2. Legitimate sorted compaction (reordered rows, identical multiset) commits cleanly.
    let run_ok = CompactionRun::start(&table, true).unwrap().unwrap();
    let ok_outcome = execute_compaction_group(&CompactionGroupTask {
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
        staging_dir: run_ok.staging_dir().to_path_buf(),
        run_id: run_ok.run_id().into(),
        worker_id: 0,
    })
    .unwrap();
    let report = commit_data_compaction(&plan, vec![ok_outcome]).unwrap();
    assert!(report.committed);
    assert_eq!(report.files_rewritten, 2);
    assert_eq!(report.files_created, 1);
    assert_eq!(report.rows_rewritten, 4);
}

#[test]
fn v2_upgraded_to_v3_compaction_passes_rowset_equivalence_and_validates_row_ids() {
    let temp = TestDir::new("maintain-v2-v3-upgrade");
    let table = temp.join("tbl");
    let b1 = make_batch(&[(3, "ap", 30.0), (1, "us", 10.0)]);
    let b2 = make_batch(&[(2, "eu", 20.0), (4, "us", 40.0)]);
    IcebergTableWriter::create_empty_table_location(
        table.to_str().unwrap(),
        &b1.schema,
        &[],
        2,
        false,
        &StorageCredentials::default(),
    )
    .unwrap();
    append_batch(&table, &b1, SinkWriteMode::Append, "v2_a");
    append_batch(&table, &b2, SinkWriteMode::Append, "v2_b");

    // Upgrade metadata v2 -> v3 while existing data manifests still carry first_row_id = None.
    let hint = std::fs::read_to_string(table.join("metadata/version-hint.text")).unwrap();
    let meta_path = table.join(format!("metadata/v{}.metadata.json", hint.trim()));
    let mut doc: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&meta_path).unwrap()).unwrap();
    doc["format-version"] = json!(3);
    doc["next-row-id"] = json!(0);
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();

    let cfg = DataCompactionConfig {
        verify_rowset_equivalence: true,
        min_input_files: 2,
        ..Default::default()
    };
    let plan = plan_data_compaction(&table, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let group = &plan.groups[0];

    // 1. A malicious worker injecting duplicate physical `_row_id` values ([0,0,0,0]) into a
    //    pre-upgrade v2->v3 compaction output MUST be rejected with AccessDenied.
    let run_bad = CompactionRun::start(&table, true).unwrap().unwrap();
    let bad_outcome = execute_compaction_group(&CompactionGroupTask {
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
        staging_dir: run_bad.staging_dir().to_path_buf(),
        run_id: run_bad.run_id().into(),
        worker_id: 0,
    })
    .unwrap();
    let forged_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("_row_id", DataType::Int64, true),
        Field::new("_last_updated_sequence_number", DataType::Int64, true),
    ]));
    let forged_batch = RowVector::new(
        Arc::clone(&forged_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(3),
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(2),
                    ScalarValue::Int32(4),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("ap".into()),
                    ScalarValue::Utf8("us".into()),
                    ScalarValue::Utf8("eu".into()),
                    ScalarValue::Utf8("us".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(30.0),
                    ScalarValue::Float64(10.0),
                    ScalarValue::Float64(20.0),
                    ScalarValue::Float64(40.0),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(0),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(2),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    write_parquet_file_with_field_ids(
        &bad_outcome.outputs[0].staged_path,
        &forged_schema,
        &[1, 2, 3, 2147483540, 2147483539],
        &[forged_batch],
        4096,
    )
    .unwrap();
    let forged_err = commit_data_compaction(&plan, vec![bad_outcome]).unwrap_err();
    assert_eq!(forged_err.code, ErrorCode::AccessDenied, "{forged_err}");
    drop(run_bad);

    // 2. Legitimate v2->v3 compaction passes cleanly and allocates monotonic next_row_id = 4.
    let run = CompactionRun::start(&table, true).unwrap().unwrap();
    let outcome = execute_compaction_group(&CompactionGroupTask {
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
    .unwrap();
    let report = commit_data_compaction(&plan, vec![outcome]).unwrap();
    assert!(report.committed);
    assert_eq!(report.rows_rewritten, 4);
    let after = load_latest_meta(&table);
    assert_eq!(after.next_row_id, Some(4));
}
