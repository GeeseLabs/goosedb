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

use goose_io::IcebergCloneRequest;
use goose_io::IcebergSnapshotSelector;
use goose_io::IcebergTableMetadata;
use goose_io::IcebergTableSource;
use goose_io::IcebergTableWriter;
use goose_io::LocationPolicy;
use goose_io::PartitionConfig;
use goose_io::PartitionTransform;
use goose_io::TableSource;
use goose_io::clone_iceberg_table;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::IcebergCommitMode;
use goose_io::iceberg::IcebergDmlPolicy;
use goose_io::iceberg::IcebergDmlRequest;
use goose_io::iceberg::IcebergStagedFile;
use goose_io::iceberg::commit_iceberg_dml_location;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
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
    let confined_dst = dir.path().join("confined_dst");
    std::fs::create_dir_all(&confined_dst).unwrap();
    let dst_only_creds = StorageCredentials::default()
        .with_location_policy(LocationPolicy::confined(vec![confined_dst.clone()]));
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
}
