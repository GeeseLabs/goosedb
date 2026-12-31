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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use goose_io::LocationPolicy;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::policy::LocationGrant;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
use goose_lakehouse::IcebergCloneRequest;
use goose_lakehouse::IcebergSnapshotSelector;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::PartitionConfig;
use goose_lakehouse::PartitionTransform;
use goose_lakehouse::clone_iceberg_table;
use goose_lakehouse::iceberg::IcebergCommitMode;
use goose_lakehouse::iceberg::IcebergDmlPolicy;
use goose_lakehouse::iceberg::IcebergDmlRequest;
use goose_lakehouse::iceberg::IcebergStagedFile;
use goose_lakehouse::iceberg::commit_iceberg_dml_location;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasTableTarget;
use goose_vector::RowVector;
use goose_vector::Vector;

fn test_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("val", DataType::Int64, false),
    ])
}

fn make_batch(rows: &[(i64, &str, i64)]) -> RowVector {
    let schema = Arc::new(test_schema());
    let ids: Vec<ScalarValue> = rows
        .iter()
        .map(|(id, _, _)| ScalarValue::Int64(*id))
        .collect();
    let regions: Vec<ScalarValue> = rows
        .iter()
        .map(|(_, r, _)| ScalarValue::Utf8((*r).into()))
        .collect();
    let vals: Vec<ScalarValue> = rows
        .iter()
        .map(|(_, _, v)| ScalarValue::Int64(*v))
        .collect();
    RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &regions).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap()
}

fn append_partitioned_rows(
    table_dir: &Path,
    stage_dir: &Path,
    file_name: &str,
    region: &str,
    rows: &[(i64, &str, i64)],
) {
    let schema = test_schema();
    let staged_path = stage_dir.join(file_name);
    let batch = make_batch(rows);
    write_parquet_file_with_field_ids(&staged_path, &schema, &[1, 2, 3], &[batch], 64).unwrap();
    let bytes_written = std::fs::metadata(&staged_path).unwrap().len();
    let mut part = HashMap::new();
    part.insert("region".to_owned(), Some(ScalarValue::Utf8(region.into())));
    let staged = IcebergStagedFile {
        staged_path,
        relative_name: file_name.to_owned(),
        partition_values: part,
        rows_written: rows.len() as u64,
        bytes_written,
        remote_uri: None,
        precomputed_stats: None,
    };
    IcebergTableWriter::commit_parquet_files(
        table_dir,
        &schema,
        &["region".to_owned()],
        &[staged],
        IcebergCommitMode::Append,
        3,
    )
    .unwrap();
}

fn read_all_rows(src: &IcebergTableSource) -> Vec<(i64, String, i64)> {
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut out = Vec::new();
    for m in morsels {
        for batch in src.read_morsel(&m, 1024).unwrap() {
            let b = batch.compact();
            for r in 0..b.num_rows {
                let ScalarValue::Int64(id) = b.columns[0].get_scalar(r) else {
                    panic!("expected id i64");
                };
                let ScalarValue::Utf8(region) = b.columns[1].get_scalar(r) else {
                    panic!("expected region utf8");
                };
                let ScalarValue::Int64(val) = b.columns[2].get_scalar(r) else {
                    panic!("expected val i64");
                };
                out.push((id, region, val));
            }
        }
    }
    out.sort_unstable();
    out
}

fn count_files_recursively(dir: &Path) -> usize {
    if !dir.exists() {
        return 0;
    }
    let mut total = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            total += count_files_recursively(&path);
        } else {
            total += 1;
        }
    }
    total
}

#[test]
fn branch_and_tag_selectors_and_zero_copy_clone_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let src_dir = dir.path().join("src_table");
    let dst_dir = dir.path().join("dst_clone");
    let branch_dst_dir = dir.path().join("dst_branch_clone");
    let stage_dir = dir.path().join("stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    let creds = StorageCredentials::default();
    let schema = test_schema();
    let partition = PartitionConfig {
        source_col: "region".to_owned(),
        partition_field_name: "region".to_owned(),
        transform: PartitionTransform::Identity,
    };

    // 1. Write snapshot 1 (3 rows, partitioned by region) to Iceberg v3 table.
    IcebergTableWriter::write_table_v3(
        &src_dir,
        &schema,
        &[make_batch(&[(1, "us", 10), (2, "us", 20), (3, "eu", 30)])],
        Some(partition),
        1024,
        &[],
    )
    .unwrap();
    let snap1 = IcebergTableMetadata::load_from_table_dir(&src_dir)
        .unwrap()
        .current_snapshot_id
        .unwrap();

    // 2. Append snapshot 2 (2 more rows in eu/apac) and commit a Puffin DV deleting id=2.
    append_partitioned_rows(&src_dir, &stage_dir, "eu2.parquet", "eu", &[(4, "eu", 40)]);
    append_partitioned_rows(
        &src_dir,
        &stage_dir,
        "apac2.parquet",
        "apac",
        &[(5, "apac", 50)],
    );

    let live =
        IcebergTableSource::open_location("src", &src_dir.to_string_lossy(), None, creds.clone())
            .unwrap();
    let base_snap = live.current_snapshot_id().unwrap();
    let located = live.with_row_locator_columns("__f", "__p").unwrap();
    let (morsels, _) = located
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut del_pos: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for m in morsels {
        for batch in located.read_morsel(&m, 1024).unwrap() {
            let b = batch.compact();
            for r in 0..b.num_rows {
                if b.columns[0].get_scalar(r) == ScalarValue::Int64(2) {
                    let ScalarValue::Utf8(fp) = b.columns[3].get_scalar(r) else {
                        panic!("expected file path");
                    };
                    let ScalarValue::Int64(pos) = b.columns[4].get_scalar(r) else {
                        panic!("expected pos");
                    };
                    del_pos.entry(fp).or_default().push(pos as u64);
                }
            }
        }
    }
    let dml_report = commit_iceberg_dml_location(
        &src_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: del_pos,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap();
    let snap_head = dml_report.new_snapshot_id.unwrap();
    assert_eq!(dml_report.dv_files_written, 1);

    // 3. Inject named Iceberg branch `audit` -> snap1 and tag `release_v1` -> snap1 into metadata.
    let meta_path = src_dir.join("metadata").join("v4.metadata.json");
    let mut meta_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).unwrap();
    meta_json["refs"] = serde_json::json!({
        "main": { "snapshot-id": snap_head, "type": "branch" },
        "audit": { "snapshot-id": snap1, "type": "branch" },
        "release_v1": { "snapshot-id": snap1, "type": "tag" },
    });
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta_json).unwrap()).unwrap();

    // 4. Verify Branch & Tag time travel + mismatch/missing rejections.
    let src_now =
        IcebergTableSource::open_location("src", &src_dir.to_string_lossy(), None, creds.clone())
            .unwrap();
    assert_eq!(
        read_all_rows(&src_now.at_branch("src", "audit").unwrap()),
        vec![
            (1, "us".into(), 10),
            (2, "us".into(), 20),
            (3, "eu".into(), 30),
        ]
    );
    assert_eq!(
        read_all_rows(&src_now.at_tag("src", "release_v1").unwrap()),
        vec![
            (1, "us".into(), 10),
            (2, "us".into(), 20),
            (3, "eu".into(), 30),
        ]
    );
    assert_eq!(
        read_all_rows(&src_now.at_branch("src", "main").unwrap()),
        vec![
            (1, "us".into(), 10),
            (3, "eu".into(), 30),
            (4, "eu".into(), 40),
            (5, "apac".into(), 50),
        ]
    );
    assert_eq!(
        src_now.at_branch("src", "release_v1").err().unwrap().code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        src_now.at_tag("src", "audit").err().unwrap().code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        src_now.at_branch("src", "nonexistent").err().unwrap().code,
        ErrorCode::InvalidSql
    );

    // 5. Zero-copy CLONE at current snapshot (with Puffin DV!) -> 0 data bytes copied into
    //    dst/data.
    let report = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap();
    assert_eq!(report.source_snapshot_id, Some(snap_head));
    assert!(report.target_snapshot_id.is_some());
    assert!(report.cloned_data_files >= 3);
    assert_eq!(report.cloned_delete_files, 1);
    assert_eq!(count_files_recursively(&dst_dir.join("data")), 0);

    let dst_meta = IcebergTableMetadata::load_from_table_dir(&dst_dir).unwrap();
    let src_meta = IcebergTableMetadata::load_from_table_dir(&src_dir).unwrap();
    assert_ne!(dst_meta.table_uuid, src_meta.table_uuid);
    let dst_src =
        IcebergTableSource::open_location("dst", &dst_dir.to_string_lossy(), None, creds.clone())
            .unwrap();
    assert_eq!(
        read_all_rows(&dst_src),
        vec![
            (1, "us".into(), 10),
            (3, "eu".into(), 30),
            (4, "eu".into(), 40),
            (5, "apac".into(), 50),
        ]
    );

    // 6. Zero-copy CLONE at named branch `audit` (historical snap1, before DV & snap2).
    let branch_report = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &branch_dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            selector: IcebergSnapshotSelector::Branch("audit".into()),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(branch_report.source_snapshot_id, Some(snap1));
    assert_eq!(branch_report.cloned_delete_files, 0);
    assert_eq!(count_files_recursively(&branch_dst_dir.join("data")), 0);
    let branch_src = IcebergTableSource::open_location(
        "branch_dst",
        &branch_dst_dir.to_string_lossy(),
        None,
        creds.clone(),
    )
    .unwrap();
    assert_eq!(
        read_all_rows(&branch_src),
        vec![
            (1, "us".into(), 10),
            (2, "us".into(), 20),
            (3, "eu".into(), 30),
        ]
    );

    // 7. Bidirectional isolation: append to src does not affect dst; append to dst does not affect
    //    src.
    append_partitioned_rows(
        &src_dir,
        &stage_dir,
        "src99.parquet",
        "us",
        &[(99, "us", 990)],
    );
    append_partitioned_rows(
        &dst_dir,
        &stage_dir,
        "dst88.parquet",
        "eu",
        &[(88, "eu", 880)],
    );

    let src_after =
        IcebergTableSource::open_location("src", &src_dir.to_string_lossy(), None, creds.clone())
            .unwrap();
    let dst_after =
        IcebergTableSource::open_location("dst", &dst_dir.to_string_lossy(), None, creds.clone())
            .unwrap();
    assert!(read_all_rows(&src_after).iter().any(|r| r.0 == 99));
    assert!(!read_all_rows(&src_after).iter().any(|r| r.0 == 88));
    assert!(read_all_rows(&dst_after).iter().any(|r| r.0 == 88));
    assert!(!read_all_rows(&dst_after).iter().any(|r| r.0 == 99));
    assert!(count_files_recursively(&dst_dir.join("data")) >= 1);
}

#[test]
fn clone_enforces_replace_ownership_self_clone_and_location_policy() {
    let dir = tempfile::tempdir().unwrap();
    let src_dir = dir.path().join("src");
    let dst_dir = dir.path().join("dst");
    let creds = StorageCredentials::default();
    let schema = test_schema();

    IcebergTableWriter::write_table_v3(
        &src_dir,
        &schema,
        &[make_batch(&[(1, "us", 10)])],
        None,
        1024,
        &[],
    )
    .unwrap();

    // Self-clone rejected.
    let self_err = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &src_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap_err();
    assert_eq!(self_err.code, ErrorCode::InvalidSql);

    // Remote destination referencing local source rejected.
    let remote_err = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        "s3://bucket/remote-clone",
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap_err();
    assert_eq!(remote_err.code, ErrorCode::AccessDenied);

    let read_only = StorageCredentials::default().with_location_policy(
        LocationPolicy::confined(Vec::new()).with_grants(vec![
            LocationGrant::parse(&format!("r:{}", src_dir.display())).unwrap(),
        ]),
    );
    let err = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &read_only,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert!(!dst_dir.exists());

    // Initial clone owned by `pipeline-a`.
    clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            write_origin: WriteOriginWire::Managed("pipeline-a".into()),
            ..Default::default()
        },
    )
    .unwrap();

    // Non-replace clone over existing destination fails closed.
    let exists_err = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap_err();
    assert_eq!(exists_err.code, ErrorCode::InvalidSql);

    // Replace by foreign owner fails ownership fence.
    let owner_err = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            replace: true,
            write_origin: WriteOriginWire::Adhoc,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(owner_err.code, ErrorCode::AccessDenied);

    // Replace by matching owner succeeds and bumps metadata to v2.
    let replaced = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            replace: true,
            write_origin: WriteOriginWire::Managed("pipeline-a".into()),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(replaced.metadata_location.ends_with("v2.metadata.json"));

    // Confined destination that cannot read src fails closed without creating dst.
    let sandbox = dir.path().join("sandbox");
    let confined_dst = sandbox.join("confined_dst");
    std::fs::create_dir_all(&sandbox).unwrap();
    let dst_only_creds =
        StorageCredentials::default().with_location_policy(LocationPolicy::confined(vec![sandbox]));
    let policy_err = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &confined_dst.to_string_lossy(),
        &dst_only_creds,
        IcebergCloneRequest::default(),
    )
    .unwrap_err();
    assert_eq!(policy_err.code, ErrorCode::AccessDenied);

    // Overlapping ancestor/descendant and metadata-file self-clone rejected.
    let child_err = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &src_dir.join("nested_clone").to_string_lossy(),
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap_err();
    assert_eq!(child_err.code, ErrorCode::InvalidSql);

    let meta_file_self_err = clone_iceberg_table(
        &src_dir
            .join("metadata")
            .join("v1.metadata.json")
            .to_string_lossy(),
        None,
        &creds,
        &src_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap_err();
    assert_eq!(meta_file_self_err.code, ErrorCode::InvalidSql);

    // WriteOriginWire::Override preserves existing goose.managed_by property and monotonic fields.
    let before_override = IcebergTableMetadata::load_from_table_dir(&dst_dir).unwrap();
    clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            replace: true,
            write_origin: WriteOriginWire::Override,
            ..Default::default()
        },
    )
    .unwrap();
    let after_override = IcebergTableMetadata::load_from_table_dir(&dst_dir).unwrap();
    assert_eq!(
        after_override
            .properties
            .get("goose.managed_by")
            .map(String::as_str),
        Some("pipeline-a")
    );
    assert!(after_override.last_sequence_number > before_override.last_sequence_number);
    assert!(after_override.next_row_id.unwrap_or(0) >= before_override.next_row_id.unwrap_or(0));
    assert_eq!(
        after_override.snapshots.len(),
        before_override.snapshots.len() + 1
    );
}

#[test]
fn clone_directory_catalog_validates_spec_and_preserves_current_schema_evolution() {
    let dir = tempfile::tempdir().unwrap();
    let wh = dir.path().join("warehouse");
    let src_dir = wh.join("src");
    let dst_dir = wh.join("dst_cat");
    let creds = StorageCredentials::default();
    let schema = test_schema();

    IcebergTableWriter::write_table_v3(
        &src_dir,
        &schema,
        &[make_batch(&[(1, "us", 10), (2, "eu", 20)])],
        None,
        1024,
        &[],
    )
    .unwrap();

    // Pure-metadata schema evolution (new schema-id=1 with extra column, no new snapshot).
    let meta_path = src_dir.join("metadata").join("v1.metadata.json");
    let mut meta_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).unwrap();
    meta_json["current-schema-id"] = serde_json::json!(1);
    meta_json["last-column-id"] = serde_json::json!(4);
    meta_json["schemas"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "type": "struct",
            "schema-id": 1,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "region", "required": true, "type": "string"},
                {"id": 3, "name": "val", "required": true, "type": "long"},
                {"id": 4, "name": "extra_note", "required": false, "type": "string"},
            ]
        }));
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta_json).unwrap()).unwrap();

    // Directory / S3Cas catalog clone must pass full goose-iceberg-spec + AllocationHistory checks.
    let cat_target = goose_ir::plan::IcebergCatalogWrite {
        kind: goose_ir::plan::IcebergCatalogKind::Directory,
        warehouse: wh.to_string_lossy().into_owned(),
        namespace: vec!["analytics".into()],
        name: "dst_cat".into(),
        base: None,
    };
    let report = clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            target_catalog: Some(cat_target),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(report.target_snapshot_id.is_some());
    assert_eq!(count_files_recursively(&dst_dir.join("data")), 0);

    let meta_path1 = report
        .metadata_location
        .strip_prefix("file://")
        .unwrap_or(&report.metadata_location);
    let dst_meta = IcebergTableMetadata::load_from_file(Path::new(meta_path1)).unwrap();
    assert_eq!(dst_meta.current_schema_id, 1);
    assert_eq!(dst_meta.current_schema().unwrap().fields.len(), 4);
    assert_eq!(
        dst_meta.current_schema().unwrap().fields[3].name,
        "extra_note"
    );

    // Replacing catalog table with different schema monotonically advances schema-id and validates!
    let src2_dir = wh.join("src2");
    let schema2 = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]);
    let batch2 = RowVector::new(
        Arc::new(schema2.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("ok".into())]).unwrap(),
        ],
    )
    .unwrap();
    IcebergTableWriter::write_table_v3(&src2_dir, &schema2, &[batch2], None, 1024, &[]).unwrap();

    let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        &wh.to_string_lossy(),
        creds.clone(),
    )
    .unwrap();
    let loaded_prev = catalog
        .load_table(&["analytics".to_owned()], "dst_cat")
        .unwrap()
        .unwrap();
    let replace_target = goose_ir::plan::IcebergCatalogWrite {
        kind: goose_ir::plan::IcebergCatalogKind::Directory,
        warehouse: wh.to_string_lossy().into_owned(),
        namespace: vec!["analytics".into()],
        name: "dst_cat".into(),
        base: Some((loaded_prev.etag, loaded_prev.pointer.metadata_location)),
    };
    let rep2 = clone_iceberg_table(
        &src2_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            replace: true,
            target_catalog: Some(replace_target),
            ..Default::default()
        },
    )
    .unwrap();
    let meta_path2 = rep2
        .metadata_location
        .strip_prefix("file://")
        .unwrap_or(&rep2.metadata_location);
    let dst_meta2 = IcebergTableMetadata::load_from_file(Path::new(meta_path2)).unwrap();
    assert!(dst_meta2.current_schema_id > dst_meta.current_schema_id);
    assert_eq!(dst_meta2.current_schema().unwrap().fields[0].name, "k");

    // Re-cloning the exact same live source onto the catalog table (`replace: true`) preserves
    // EXISTING file allocations + parent_snapshot_id without tripping AllocationHistory.
    let loaded_prev2 = catalog
        .load_table(&["analytics".to_owned()], "dst_cat")
        .unwrap()
        .unwrap();
    let recloned = clone_iceberg_table(
        &src2_dir.to_string_lossy(),
        None,
        &creds,
        &dst_dir.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            replace: true,
            target_catalog: Some(goose_ir::plan::IcebergCatalogWrite {
                kind: goose_ir::plan::IcebergCatalogKind::Directory,
                warehouse: wh.to_string_lossy().into_owned(),
                namespace: vec!["analytics".into()],
                name: "dst_cat".into(),
                base: Some((loaded_prev2.etag, loaded_prev2.pointer.metadata_location)),
            }),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(recloned.target_snapshot_id.is_some());

    // A catalog source must publish its pin through the authoritative pointer.
    let target = S3CasTableTarget {
        warehouse: wh.to_string_lossy().into_owned(),
        namespace: vec!["analytics".into()],
        name: "dst_cat".into(),
    };
    let child = wh.join("child");
    let location = dst_dir.to_string_lossy();
    let snapshot = rep2.target_snapshot_id.unwrap();
    clone_iceberg_table(
        &location,
        Some((&target).into()),
        &creds,
        &child.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            selector: IcebergSnapshotSelector::SnapshotId(snapshot),
            ..Default::default()
        },
    )
    .unwrap();
    let origin = WriteOriginWire::Override;
    let gc = goose_lakehouse::iceberg::expire_snapshots_catalog(
        &location,
        &target,
        1,
        Some(i64::MAX),
        &creds,
        &origin,
    )
    .unwrap();
    assert_eq!(gc.snapshots_after, 2);
    goose_lakehouse::iceberg::remove_orphan_files_catalog(
        &location,
        &target,
        Some(0),
        false,
        &creds,
        &origin,
    )
    .unwrap();
    let uuid = IcebergTableMetadata::load_from_table_dir(&child)
        .unwrap()
        .table_uuid;
    let pinned = catalog
        .load_table(&target.namespace, &target.name)
        .unwrap()
        .unwrap();
    let tag = &pinned.metadata.json()["refs"][format!("goose-clone-{uuid}")];
    assert_eq!(tag["type"], "tag");
    assert_eq!(tag["snapshot-id"], snapshot);

    // Replacing a clone updates its active pin and preserves the prior snapshot under a history
    // tag.
    let next_snap = recloned.target_snapshot_id.unwrap();
    clone_iceberg_table(
        &location,
        Some((&target).into()),
        &creds,
        &child.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            selector: IcebergSnapshotSelector::SnapshotId(next_snap),
            replace: true,
            ..Default::default()
        },
    )
    .unwrap();
    let repinned = catalog
        .load_table(&target.namespace, &target.name)
        .unwrap()
        .unwrap();
    let refs = &repinned.metadata.json()["refs"];
    assert_eq!(
        refs[format!("goose-clone-{uuid}")]["snapshot-id"],
        next_snap
    );
    assert_eq!(
        refs[format!("goose-clone-{uuid}-{snapshot}")]["snapshot-id"],
        snapshot
    );

    // Historical snapshot clone excludes future evolved schemas (validating via
    // TableMetadata::parse).
    let snap1 = IcebergTableMetadata::load_from_table_dir(&src_dir)
        .unwrap()
        .current_snapshot_id
        .unwrap();
    let hist_dst = wh.join("hist_clone");
    clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &hist_dst.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            selector: IcebergSnapshotSelector::SnapshotId(snap1),
            ..Default::default()
        },
    )
    .unwrap();
    let hist_meta = IcebergTableMetadata::load_from_table_dir(&hist_dst).unwrap();
    assert_eq!(hist_meta.current_schema_id, 0);
    assert_eq!(hist_meta.schemas.len(), 1);

    // Local source metadata spoofing a remote `location` fails closed with AccessDenied.
    let spoof_dir = wh.join("spoof_src");
    IcebergTableWriter::write_table_v3(&spoof_dir, &schema2, &[], None, 1024, &[]).unwrap();
    let spoof_meta_path = spoof_dir.join("metadata").join("v1.metadata.json");
    let mut spoof_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&spoof_meta_path).unwrap()).unwrap();
    spoof_json["location"] = serde_json::json!("s3://spoofed-bucket/table");
    std::fs::write(
        &spoof_meta_path,
        serde_json::to_vec_pretty(&spoof_json).unwrap(),
    )
    .unwrap();
    let spoof_err = clone_iceberg_table(
        &spoof_dir.to_string_lossy(),
        None,
        &creds,
        &wh.join("spoof_dst").to_string_lossy(),
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap_err();
    assert_eq!(spoof_err.code, ErrorCode::AccessDenied);

    // Replacing a non-empty destination with an empty source table publishes an empty
    // overwrite snapshot rather than retaining stale destination rows.
    let count_rows = |dir: &Path| -> usize {
        let src = IcebergTableSource::open_location_at(
            "check",
            &dir.to_string_lossy(),
            IcebergSnapshotSelector::Current,
            creds.clone(),
        )
        .unwrap();
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap();
        morsels
            .into_iter()
            .flat_map(|m| src.read_morsel(&m, 1024).unwrap())
            .map(|b| b.compact().num_rows)
            .sum()
    };
    let empty_src = wh.join("empty_src");
    IcebergTableWriter::write_table_v3(&empty_src, &schema, &[], None, 1024, &[]).unwrap();
    let non_empty_dst = wh.join("non_empty_dst");
    clone_iceberg_table(
        &src_dir.to_string_lossy(),
        None,
        &creds,
        &non_empty_dst.to_string_lossy(),
        &creds,
        IcebergCloneRequest::default(),
    )
    .unwrap();
    assert!(count_rows(&non_empty_dst) > 0);
    let cleared = clone_iceberg_table(
        &empty_src.to_string_lossy(),
        None,
        &creds,
        &non_empty_dst.to_string_lossy(),
        &creds,
        IcebergCloneRequest {
            replace: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(cleared.target_snapshot_id.is_some());
    assert_eq!(cleared.cloned_rows, 0);
    assert_eq!(count_rows(&non_empty_dst), 0);
}

#[test]
fn remove_orphan_files_aborts_on_manifest_length_or_entry_count_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("corrupt_manifest");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    IcebergTableWriter::write_table_v3(&table_dir, &schema, &[batch], None, 1024, &[]).unwrap();

    // Plant an unreferenced file in data/ that must NOT be deleted when manifest validation fails.
    let sentinel = table_dir.join("data").join("sentinel-keep.parquet");
    std::fs::write(&sentinel, b"sentinel").unwrap();

    let meta = IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let ml_path = snap
        .manifest_list
        .strip_prefix("file://")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| table_dir.join(&snap.manifest_list));
    let mut list = goose_lakehouse::iceberg::manifest::read_manifest_list(&ml_path).unwrap();
    assert_eq!(list.len(), 1);
    let mf_path = list[0]
        .manifest_path
        .strip_prefix("file://")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| table_dir.join(&list[0].manifest_path));
    let orig_list_bytes = std::fs::read(&ml_path).unwrap();
    let orig_mf_bytes = std::fs::read(&mf_path).unwrap();

    // 1. Entry count mismatch (valid manifest length, but manifest list claims more entries).
    *list[0].added_files_count.as_mut().unwrap() += 5;
    goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta(
        &ml_path,
        &list,
        3,
        snap.snapshot_id,
        snap.parent_snapshot_id,
        snap.sequence_number.try_into().unwrap(),
    )
    .unwrap();
    let creds = StorageCredentials::default();
    let loc = table_dir.to_string_lossy();
    let err = goose_lakehouse::iceberg::remove_orphan_files_location(
        &loc,
        Some(0),
        false,
        &creds,
        &WriteOriginWire::Override,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption, "{err}");
    assert!(
        sentinel.exists(),
        "orphan cleanup must abort before deleting any file on manifest entry-count mismatch"
    );

    // 2. Restore manifest list, then inflate manifest file by 1 byte -> length mismatch must abort.
    std::fs::write(&ml_path, &orig_list_bytes).unwrap();
    let mut padded = orig_mf_bytes.clone();
    padded.push(0u8);
    std::fs::write(&mf_path, &padded).unwrap();
    let len_err = goose_lakehouse::iceberg::remove_orphan_files_location(
        &loc,
        Some(0),
        false,
        &creds,
        &WriteOriginWire::Override,
    )
    .unwrap_err();
    assert_eq!(len_err.code, ErrorCode::DataCorruption, "{len_err}");
    assert!(
        sentinel.exists(),
        "orphan cleanup must abort before deleting any file on manifest length mismatch"
    );

    // Restore original manifest bytes and confirm cleanup now works cleanly.
    std::fs::write(&mf_path, &orig_mf_bytes).unwrap();
    let report = goose_lakehouse::iceberg::remove_orphan_files_location(
        &loc,
        Some(0),
        false,
        &creds,
        &WriteOriginWire::Override,
    )
    .unwrap();
    assert_eq!(report.orphan_files_deleted, 1);
    assert!(!sentinel.exists());
}
