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

use goose_io::LocationPolicy;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::DmlStagingMetadata;
use goose_io::iceberg::IcebergDmlRequest;
use goose_io::iceberg::IcebergTableSource;
use goose_io::iceberg::IcebergTableWriter;
use goose_io::iceberg::PartitionConfig;
use goose_io::iceberg::PartitionTransform;
use goose_io::iceberg::commit_iceberg_dml_location;
use goose_io::iceberg::stage_dml_batches_to_parquet;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn batch_from_rows(schema: &Schema, rows: &[Vec<ScalarValue>]) -> RowVector {
    let mut cols = Vec::with_capacity(schema.len());
    for (c, field) in schema.fields.iter().enumerate() {
        let vals: Vec<ScalarValue> = rows.iter().map(|r| r[c].clone()).collect();
        cols.push(Vector::from_scalars(&field.data_type, &vals).unwrap());
    }
    RowVector::new(Arc::new(schema.clone()), cols).unwrap()
}

fn read_all_rows(table_dir: &std::path::Path) -> Vec<Vec<ScalarValue>> {
    let src = IcebergTableSource::open_location(
        "t",
        table_dir.to_str().unwrap(),
        None,
        StorageCredentials::default(),
    )
    .unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut rows = Vec::new();
    for m in morsels {
        for batch in src.read_morsel(&m, 1024).unwrap() {
            let dense = batch.compact();
            for r in 0..dense.num_rows {
                rows.push(dense.columns.iter().map(|c| c.get_scalar(r)).collect());
            }
        }
    }
    rows.sort_by_key(|r| format!("{r:?}"));
    rows
}

#[test]
fn stage_and_commit_unpartitioned_update_with_raii_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("tbl");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8, true),
    ]);
    let initial = batch_from_rows(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("a".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("b".into())],
            vec![ScalarValue::Int64(3), ScalarValue::Utf8("c".into())],
        ],
    );
    IcebergTableWriter::write_table_v3(&table_dir, &schema, &[initial], None, 1024, &[]).unwrap();

    let creds = StorageCredentials::default();
    let loc = table_dir.to_str().unwrap();
    let staging_meta =
        DmlStagingMetadata::load_location(loc, &creds, &WriteOriginWire::Adhoc).unwrap();
    let base_snap = staging_meta.current_snapshot_id().unwrap();

    // Update row 2 -> ("b2") via sparse Selection vector + delete pos 1.
    let raw_update = batch_from_rows(
        &schema,
        &[
            vec![ScalarValue::Int64(99), ScalarValue::Utf8("ignored".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("b2".into())],
        ],
    )
    .with_selection(SelectivityVector::from_sorted_u32_indices(2, &[1]));

    let staged = stage_dml_batches_to_parquet(&staging_meta, &[raw_update], loc, &creds).unwrap();
    assert_eq!(staged.files().len(), 1);
    let staging_parent = staged.files()[0]
        .staged_path
        .parent()
        .unwrap()
        .to_path_buf();
    assert!(staging_parent.exists());

    let (added_files, guard) = staged.into_files_with_guard();
    let src = IcebergTableSource::open_location("t", loc, None, creds.clone())
        .unwrap()
        .with_row_locator_columns("__file", "__pos")
        .unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut target_file = None;
    let mut target_pos = None;
    for m in morsels {
        for b in src.read_morsel(&m, 1024).unwrap() {
            let dense = b.compact();
            for r in 0..dense.num_rows {
                if dense.columns[0].get_scalar(r) == ScalarValue::Int64(2) {
                    if let ScalarValue::Utf8(f) = dense.columns[2].get_scalar(r) {
                        target_file = Some(f);
                    }
                    if let ScalarValue::Int64(p) = dense.columns[3].get_scalar(r) {
                        target_pos = Some(p as u64);
                    }
                }
            }
        }
    }

    let mut req = IcebergDmlRequest::new(base_snap);
    req.base_spec_id = Some(staging_meta.spec_id());
    req.deleted_positions
        .insert(target_file.unwrap(), vec![target_pos.unwrap()]);
    req.added_files = added_files;
    let report = commit_iceberg_dml_location(loc, req, &creds).unwrap();
    drop(guard);

    assert!(
        !staging_parent.exists(),
        "RAII guard must remove staging dir"
    );
    assert!(report.committed);
    assert_eq!(report.deleted_rows, 1);
    assert_eq!(report.inserted_rows, 1);

    let rows = read_all_rows(&table_dir);
    assert_eq!(
        rows,
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("a".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("b2".into())],
            vec![ScalarValue::Int64(3), ScalarValue::Utf8("c".into())],
        ]
    );
}

#[test]
fn stage_and_commit_partitioned_table_including_null_partition() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("part_tbl");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ]);
    let initial = batch_from_rows(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("us".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Null(DataType::Utf8)],
        ],
    );
    IcebergTableWriter::write_table_v3(
        &table_dir,
        &schema,
        &[initial],
        Some(PartitionConfig {
            source_col: "region".to_owned(),
            partition_field_name: "region".to_owned(),
            transform: PartitionTransform::Identity,
        }),
        1024,
        &[],
    )
    .unwrap();

    let creds = StorageCredentials::default();
    let loc = table_dir.to_str().unwrap();
    let staging_meta =
        DmlStagingMetadata::load_location(loc, &creds, &WriteOriginWire::Adhoc).unwrap();
    let base_snap = staging_meta.current_snapshot_id().unwrap();

    let inserts = batch_from_rows(
        &schema,
        &[
            vec![ScalarValue::Int64(3), ScalarValue::Utf8("eu".into())],
            vec![ScalarValue::Int64(4), ScalarValue::Null(DataType::Utf8)],
            vec![ScalarValue::Int64(5), ScalarValue::Utf8("us".into())],
        ],
    );
    let staged = stage_dml_batches_to_parquet(&staging_meta, &[inserts], loc, &creds).unwrap();
    assert_eq!(
        staged.files().len(),
        3,
        "expected 3 distinct partition files"
    );
    let (added_files, guard) = staged.into_files_with_guard();

    let mut req = IcebergDmlRequest::new(base_snap);
    req.base_spec_id = Some(staging_meta.spec_id());
    req.added_files = added_files;
    let report = commit_iceberg_dml_location(loc, req, &creds).unwrap();
    drop(guard);

    assert!(report.committed);
    assert_eq!(report.inserted_rows, 3);
    assert_eq!(read_all_rows(&table_dir).len(), 5);
}

#[test]
fn staging_enforces_not_null_empty_skip_raii_drop_and_location_policy() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("neg_tbl");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
    ]);
    let initial = batch_from_rows(
        &schema,
        &[vec![ScalarValue::Int64(1), ScalarValue::Int64(10)]],
    );
    IcebergTableWriter::write_table_v3(&table_dir, &schema, &[initial], None, 1024, &[]).unwrap();

    let loc = table_dir.to_str().unwrap();
    let creds = StorageCredentials::default();
    let staging_meta =
        DmlStagingMetadata::load_location(loc, &creds, &WriteOriginWire::Adhoc).unwrap();

    // 1. NOT NULL violation must fail cleanly before writing.
    let bad_null = batch_from_rows(
        &schema,
        &[vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(5),
        ]],
    );
    let err = stage_dml_batches_to_parquet(&staging_meta, &[bad_null], loc, &creds).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);

    // 2. All-unselected batch produces zero files without failing.
    let empty_sel = batch_from_rows(
        &schema,
        &[vec![ScalarValue::Int64(2), ScalarValue::Int64(20)]],
    )
    .with_selection(SelectivityVector::from_sorted_u32_indices(1, &[]));
    let empty_staged =
        stage_dml_batches_to_parquet(&staging_meta, &[empty_sel], loc, &creds).unwrap();
    assert!(empty_staged.files().is_empty());

    // 3. Dropping StagedDmlFiles without committing removes its staging dir.
    let valid = batch_from_rows(
        &schema,
        &[vec![ScalarValue::Int64(3), ScalarValue::Int64(30)]],
    );
    let staged =
        stage_dml_batches_to_parquet(&staging_meta, std::slice::from_ref(&valid), loc, &creds)
            .unwrap();
    let stage_dir = staged.files()[0]
        .staged_path
        .parent()
        .unwrap()
        .to_path_buf();
    assert!(stage_dir.exists());
    drop(staged);
    assert!(!stage_dir.exists());

    // 4. Confined LocationPolicy denies loading metadata outside allowed roots.
    let other_dir = tempfile::tempdir().unwrap();
    let confined_creds =
        StorageCredentials::default().with_location_policy(LocationPolicy::confined(vec![
            other_dir.path().to_path_buf(),
        ]));
    let policy_err =
        DmlStagingMetadata::load_location(loc, &confined_creds, &WriteOriginWire::Adhoc)
            .unwrap_err();
    assert_eq!(policy_err.code, ErrorCode::AccessDenied);

    // 5. Confining LocationPolicy strictly to `table_dir` still stages inside `table_dir`
    // (never escaping into `table_dir.parent()`), and remote URIs stage in OS temp dir rather
    // than creating a relative `./remote-staging/` directory in CWD.
    let self_confined =
        StorageCredentials::default().with_location_policy(LocationPolicy::confined(vec![
            table_dir.canonicalize().unwrap(),
        ]));
    let local_staged = stage_dml_batches_to_parquet(
        &staging_meta,
        std::slice::from_ref(&valid),
        loc,
        &self_confined,
    )
    .unwrap();
    let local_stage_dir = local_staged.files()[0]
        .staged_path
        .parent()
        .unwrap()
        .to_path_buf();
    assert!(
        local_stage_dir.starts_with(&table_dir),
        "local staging dir {} must stay strictly inside table_dir {}",
        local_stage_dir.display(),
        table_dir.display()
    );
    drop(local_staged);
    assert!(!local_stage_dir.exists());

    let remote_staged = stage_dml_batches_to_parquet(
        &staging_meta,
        &[valid],
        "s3://example-bucket/warehouse/neg_tbl",
        &creds,
    )
    .unwrap();
    let remote_stage_dir = remote_staged.files()[0]
        .staged_path
        .parent()
        .unwrap()
        .to_path_buf();
    assert!(remote_stage_dir.is_absolute());
    assert!(
        !remote_stage_dir
            .to_string_lossy()
            .contains("remote-staging"),
        "remote staging must use OS temp dir, got {}",
        remote_stage_dir.display()
    );
    drop(remote_staged);
    assert!(!remote_stage_dir.exists());
}
