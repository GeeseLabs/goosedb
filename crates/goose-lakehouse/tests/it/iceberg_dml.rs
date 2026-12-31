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
use std::path::Path;
use std::sync::Arc;

use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::DmlConflictPolicy;
use goose_lakehouse::iceberg::IcebergCommitMode;
use goose_lakehouse::iceberg::IcebergDmlPolicy;
use goose_lakehouse::iceberg::IcebergDmlRequest;
use goose_lakehouse::iceberg::IcebergStagedFile;
use goose_lakehouse::iceberg::commit_iceberg_dml_location;
use goose_lakehouse::iceberg::encode_puffin_deletion_vectors_to_bytes;
use goose_lakehouse::iceberg::read_puffin_deletion_vector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::common::TestDir;

fn locator_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ])
}

fn make_batch(schema: &Schema, ids: &[i64], vals: &[i64]) -> RowVector {
    let id_s: Vec<ScalarValue> = ids.iter().copied().map(ScalarValue::Int64).collect();
    let val_s: Vec<ScalarValue> = vals.iter().copied().map(ScalarValue::Int64).collect();
    RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &id_s).unwrap(),
            Vector::from_scalars(&DataType::Int64, &val_s).unwrap(),
        ],
    )
    .unwrap()
}

fn stage_file(
    dir: &Path,
    name: &str,
    schema: &Schema,
    ids: &[i64],
    vals: &[i64],
) -> IcebergStagedFile {
    let staged_path = dir.join(name);
    let batch = make_batch(schema, ids, vals);
    write_parquet_file_with_field_ids(&staged_path, schema, &[1, 2], &[batch], 64).unwrap();
    let bytes_written = std::fs::metadata(&staged_path).unwrap().len();
    IcebergStagedFile {
        staged_path,
        relative_name: name.to_owned(),
        partition_values: HashMap::new(),
        rows_written: ids.len() as u64,
        bytes_written,
        remote_uri: None,
        precomputed_stats: None,
    }
}

#[test]
fn row_locator_columns_and_puffin_byte_encoder() {
    let dir = TestDir::new("iceberg_row_locator");
    let table_dir = dir.path().join("tbl");
    let staging = dir.path().join("stage");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = locator_schema();

    let f1 = stage_file(&staging, "f1.parquet", &schema, &[10, 11, 12], &[1, 2, 3]);
    let f2 = stage_file(&staging, "f2.parquet", &schema, &[20, 21], &[4, 5]);
    IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f1, f2],
        IcebergCommitMode::Overwrite,
        &goose_ir::SinkOptions::default(),
    )
    .unwrap();

    // Reject colliding (case-insensitive), empty, or duplicate locator names.
    for (fc, pc) in [
        ("id", "__pos"),
        ("ID", "__pos"),
        ("__file", "VAL"),
        ("", "__pos"),
        ("__x", "__X"),
    ] {
        let err = IcebergTableSource::open("t", &table_dir, None)
            .unwrap()
            .with_row_locator_columns(fc, pc)
            .err()
            .expect("expected locator column conflict");
        assert_eq!(err.code, ErrorCode::InvalidSql);
    }

    // Calling with_row_locator_columns twice rejects the duplicate reserved field IDs.
    let err = IcebergTableSource::open("t", &table_dir, None)
        .unwrap()
        .with_row_locator_columns("__file", "__pos")
        .unwrap()
        .with_row_locator_columns("__file2", "__pos2")
        .err()
        .expect("expected duplicate locator field ID error");
    assert_eq!(err.code, ErrorCode::InvalidSql);

    // Verify exact (file_path, 0-based pos) across multiple files.
    let src = IcebergTableSource::open("t", &table_dir, None)
        .unwrap()
        .with_row_locator_columns("__file", "__pos")
        .unwrap();
    let mut rows = Vec::new();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    for morsel in morsels {
        src.read_morsel_streaming(&morsel, 1024, 4 * 1024 * 1024, &mut |batch| {
            for r in 0..batch.num_rows {
                let ScalarValue::Int64(id) = batch.columns[0].get_scalar(r) else {
                    panic!("expected Int64 id");
                };
                let ScalarValue::Utf8(file) = batch.columns[2].get_scalar(r) else {
                    panic!("expected Utf8 file");
                };
                let ScalarValue::Int64(pos) = batch.columns[3].get_scalar(r) else {
                    panic!("expected Int64 pos");
                };
                rows.push((id, file, pos));
            }
            Ok(true)
        })
        .unwrap();
    }
    rows.sort_by_key(|r| r.0);
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0].2, 0);
    assert_eq!(rows[1].2, 1);
    assert_eq!(rows[2].2, 2);
    assert_eq!(rows[3].2, 0);
    assert_eq!(rows[4].2, 1);
    assert_eq!(rows[0].1, rows[2].1);
    assert_eq!(rows[3].1, rows[4].1);
    assert_ne!(rows[0].1, rows[3].1);

    // Verify locator-only projection with filter pushdown returns exact filtered (file, pos).
    let filter = goose_ir::Expr::BinaryExpr {
        left: Box::new(goose_ir::Expr::Column {
            id: goose_ir::ColumnId(0),
            qualifier: None,
            name: "id".to_owned(),
            data_type: DataType::Int64,
        }),
        op: goose_ir::BinaryOp::Gt,
        right: Box::new(goose_ir::Expr::Literal(ScalarValue::Int64(11))),
        data_type: DataType::Boolean,
    };
    let mut loc_only = Vec::new();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[2, 3]),
            &[filter],
            1024,
        ))
        .unwrap();
    for morsel in morsels {
        src.read_morsel_streaming(&morsel, 1024, 4 * 1024 * 1024, &mut |batch| {
            for r in 0..batch.num_rows {
                let ScalarValue::Utf8(file) = batch.columns[0].get_scalar(r) else {
                    panic!("expected Utf8 file");
                };
                let ScalarValue::Int64(pos) = batch.columns[1].get_scalar(r) else {
                    panic!("expected Int64 pos");
                };
                loc_only.push((file, pos));
            }
            Ok(true)
        })
        .unwrap();
    }
    loc_only.sort();
    let mut expected_loc_only = vec![
        (rows[2].1.clone(), 2),
        (rows[3].1.clone(), 0),
        (rows[4].1.clone(), 1),
    ];
    expected_loc_only.sort();
    assert_eq!(loc_only, expected_loc_only);

    // Verify existing v3 Puffin DV preserves original 0-based pre-delete file row positions.
    let dv_dir = dir.path().join("tbl_dv");
    let dv_batch = make_batch(&schema, &[100, 101, 102, 103], &[1, 2, 3, 4]);
    IcebergTableWriter::write_table_v3(&dv_dir, &schema, &[dv_batch], None, 64, &[(0, vec![0, 2])])
        .unwrap();
    let dv_src = IcebergTableSource::open("t_dv", &dv_dir, None)
        .unwrap()
        .with_row_locator_columns("__file", "__pos")
        .unwrap();
    let mut dv_rows = Vec::new();
    let (morsels, _) = dv_src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    for morsel in morsels {
        dv_src
            .read_morsel_streaming(&morsel, 1024, 4 * 1024 * 1024, &mut |batch| {
                for r in 0..batch.num_rows {
                    let ScalarValue::Int64(id) = batch.columns[0].get_scalar(r) else {
                        panic!("expected Int64 id");
                    };
                    let ScalarValue::Int64(pos) = batch.columns[3].get_scalar(r) else {
                        panic!("expected Int64 pos");
                    };
                    dv_rows.push((id, pos));
                }
                Ok(true)
            })
            .unwrap();
    }
    dv_rows.sort_by_key(|r| r.0);
    assert_eq!(dv_rows, vec![(101, 1), (103, 3)]);

    // Verify encode_puffin_deletion_vectors_to_bytes roundtrips via read_puffin_deletion_vector.
    let (bytes, written) = encode_puffin_deletion_vectors_to_bytes(&[
        (rows[0].1.clone(), vec![2, 0, 2]),
        (rows[3].1.clone(), vec![1]),
    ])
    .unwrap();
    assert_eq!(written.len(), 2);
    let puffin_path = dir.path().join("roundtrip.puffin");
    std::fs::write(&puffin_path, &bytes).unwrap();
    let bm0 = read_puffin_deletion_vector(
        &puffin_path,
        written[0].content_offset,
        written[0].content_size_in_bytes,
    )
    .unwrap();
    let bm1 = read_puffin_deletion_vector(
        &puffin_path,
        written[1].content_offset,
        written[1].content_size_in_bytes,
    )
    .unwrap();
    assert_eq!(bm0.iter().collect::<Vec<_>>(), vec![0, 2]);
    assert_eq!(bm1.iter().collect::<Vec<_>>(), vec![1]);

    // Reject duplicate file reference or > i64::MAX position.
    assert!(
        encode_puffin_deletion_vectors_to_bytes(&[
            ("a.parquet".to_owned(), vec![0]),
            ("a.parquet".to_owned(), vec![1]),
        ])
        .is_err()
    );
    assert!(
        encode_puffin_deletion_vectors_to_bytes(&[("a.parquet".to_owned(), vec![u64::MAX])])
            .is_err()
    );
}

fn scan_ids_and_locators(table_dir: &Path) -> Vec<(i64, String, i64)> {
    let src = IcebergTableSource::open("t", table_dir, None)
        .unwrap()
        .with_row_locator_columns("__file", "__pos")
        .unwrap();
    let mut rows = Vec::new();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    for morsel in morsels {
        src.read_morsel_streaming(&morsel, 1024, 4 * 1024 * 1024, &mut |batch| {
            for r in 0..batch.num_rows {
                let ScalarValue::Int64(id) = batch.columns[0].get_scalar(r) else {
                    panic!("expected Int64 id");
                };
                let ScalarValue::Utf8(file) = batch.columns[2].get_scalar(r) else {
                    panic!("expected Utf8 file");
                };
                let ScalarValue::Int64(pos) = batch.columns[3].get_scalar(r) else {
                    panic!("expected Int64 pos");
                };
                rows.push((id, file, pos));
            }
            Ok(true)
        })
        .unwrap();
    }
    rows.sort_by_key(|r| r.0);
    rows
}

#[test]
fn commit_iceberg_dml_puffin_dv_merge_file_drop_and_conflicts() {
    let dir = TestDir::new("iceberg_dml_commit");
    let table_dir = dir.path().join("tbl");
    let staging = dir.path().join("stage");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = locator_schema();

    let f1 = stage_file(
        &staging,
        "f1.parquet",
        &schema,
        &[0, 1, 2, 3, 4],
        &[0, 10, 20, 30, 40],
    );
    let f2 = stage_file(
        &staging,
        "f2.parquet",
        &schema,
        &[10, 11, 12],
        &[100, 110, 120],
    );
    let init = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f1, f2],
        IcebergCommitMode::Overwrite,
        &goose_ir::SinkOptions::default(),
    )
    .unwrap();
    let loc = table_dir.to_string_lossy().into_owned();
    let creds = StorageCredentials::default();

    let rows = scan_ids_and_locators(&table_dir);
    let file_a = rows[0].1.clone();
    let file_b = rows[5].1.clone();

    // 1. Sparse Puffin DV delete with duplicate positions (raise ratio to keep MoR on 5-row file).
    let mut r1_req = IcebergDmlRequest::new(init.snapshot_id);
    r1_req.policy = IcebergDmlPolicy {
        cow_rewrite_ratio: 0.50,
    };
    r1_req.deleted_positions.insert(file_a.clone(), vec![1, 1]);
    let r1 = commit_iceberg_dml_location(&loc, r1_req, &creds).unwrap();
    assert!(
        r1.committed && r1.deleted_rows == 1 && r1.dv_files_written == 1 && r1.files_removed == 0
    );
    let snap1 = r1.new_snapshot_id.unwrap();
    assert_eq!(
        scan_ids_and_locators(&table_dir)
            .iter()
            .map(|r| r.0)
            .collect::<Vec<_>>(),
        vec![0, 2, 3, 4, 10, 11, 12]
    );

    // Idempotent re-delete of already-deleted position returns committed=false.
    let mut noop = IcebergDmlRequest::new(snap1);
    noop.deleted_positions.insert(file_a.clone(), vec![1]);
    assert!(
        !commit_iceberg_dml_location(&loc, noop, &creds)
            .unwrap()
            .committed
    );

    // 2. Second delete on same file A merges into ONE Puffin DV (single DV per data file).
    let mut r2_req = IcebergDmlRequest::new(snap1);
    r2_req.policy = IcebergDmlPolicy {
        cow_rewrite_ratio: 0.50,
    };
    r2_req.deleted_positions.insert(file_a.clone(), vec![3]);
    let r2 = commit_iceberg_dml_location(&loc, r2_req, &creds).unwrap();
    assert!(r2.committed && r2.deleted_rows == 1 && r2.dv_files_written == 1);
    let snap2 = r2.new_snapshot_id.unwrap();
    let meta = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
    let s2 = meta.resolve_snapshot(Some(snap2)).unwrap().unwrap();
    assert_eq!(
        s2.summary.get("total-delete-files").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        scan_ids_and_locators(&table_dir)
            .iter()
            .map(|r| r.0)
            .collect::<Vec<_>>(),
        vec![0, 2, 4, 10, 11, 12]
    );

    // 3. 100% file drop on file B, then negative edge checks while file A is live.
    let mut r3_req = IcebergDmlRequest::new(snap2);
    r3_req
        .deleted_positions
        .insert(file_b.clone(), vec![0, 1, 2]);
    let r3 = commit_iceberg_dml_location(&loc, r3_req, &creds).unwrap();
    assert!(
        r3.committed && r3.deleted_rows == 3 && r3.files_removed == 1 && r3.dv_files_written == 0
    );
    let snap3 = r3.new_snapshot_id.unwrap();
    assert_eq!(
        scan_ids_and_locators(&table_dir)
            .iter()
            .map(|r| r.0)
            .collect::<Vec<_>>(),
        vec![0, 2, 4]
    );

    // 4. Negative edge matrix: stale snapshot, schema evolution, unknown file, out-of-bounds pos.
    let mut schema_conflict = IcebergDmlRequest::new(snap3);
    schema_conflict.base_schema_id = Some(999);
    schema_conflict
        .deleted_positions
        .insert(file_a.clone(), vec![0]);
    let schema_err = commit_iceberg_dml_location(&loc, schema_conflict, &creds).unwrap_err();
    assert_eq!(schema_err.code, ErrorCode::CasConflict);
    assert!(
        schema_err.message.contains("schema evolved"),
        "expected schema evolution conflict, got: {}",
        schema_err.message
    );
    assert_eq!(
        commit_iceberg_dml_location(&loc, IcebergDmlRequest::new(init.snapshot_id), &creds)
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );
    let mut unknown = IcebergDmlRequest::new(snap3);
    unknown
        .deleted_positions
        .insert("data/missing.parquet".to_owned(), vec![0]);
    assert_eq!(
        commit_iceberg_dml_location(&loc, unknown, &creds)
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );
    let mut oob = IcebergDmlRequest::new(snap3);
    oob.deleted_positions.insert(file_a.clone(), vec![99]);
    assert_eq!(
        commit_iceberg_dml_location(&loc, oob, &creds)
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );

    // 5. Deleting all remaining rows on file A (with existing DV [1, 3]) drops file A + its DV.
    let mut r4_req = IcebergDmlRequest::new(snap3);
    r4_req.deleted_positions.insert(file_a, vec![0, 2, 4]);
    let r4 = commit_iceberg_dml_location(&loc, r4_req, &creds).unwrap();
    assert!(
        r4.committed && r4.deleted_rows == 3 && r4.files_removed == 1 && r4.dv_files_written == 0
    );
    let snap4 = r4.new_snapshot_id.unwrap();
    let meta4 = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
    let s4 = meta4.resolve_snapshot(Some(snap4)).unwrap().unwrap();
    assert_eq!(
        s4.summary.get("total-data-files").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        s4.summary.get("total-delete-files").map(String::as_str),
        Some("0")
    );
    assert!(scan_ids_and_locators(&table_dir).is_empty());
}

#[test]
fn commit_iceberg_dml_adaptive_cow_rewrite_and_atomic_staged_insert() {
    let dir = TestDir::new("iceberg_dml_cow");
    let table_dir = dir.path().join("tbl");
    let staging = dir.path().join("stage");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = locator_schema();

    let f1 = stage_file(
        &staging,
        "f1.parquet",
        &schema,
        &(0..10).collect::<Vec<_>>(),
        &(0..10).map(|x| x * 10).collect::<Vec<_>>(),
    );
    let init = IcebergTableWriter::commit_parquet_files_with_options(
        &table_dir,
        &schema,
        &[],
        &[f1],
        IcebergCommitMode::Overwrite,
        &goose_ir::SinkOptions::default(),
    )
    .unwrap();
    let loc = table_dir.to_string_lossy().into_owned();
    let creds = StorageCredentials::default();
    let file_a = scan_ids_and_locators(&table_dir)[0].1.clone();

    // Sparse delete (1/10 = 10% < 20%) uses MoR Puffin DV.
    let mut sparse = IcebergDmlRequest::new(init.snapshot_id);
    sparse.deleted_positions.insert(file_a.clone(), vec![1]);
    let r1 = commit_iceberg_dml_location(&loc, sparse, &creds).unwrap();
    assert!(r1.committed && r1.dv_files_written == 1 && r1.cow_files_rewritten == 0);
    let snap1 = r1.new_snapshot_id.unwrap();

    // High-density delete (2 more -> 3/10 = 30% >= 20%) + atomic staged insert (UPDATE primitive)
    // triggers adaptive CoW Parquet rewrite and folds away the prior Puffin DV.
    let upd = stage_file(&staging, "upd.parquet", &schema, &[2, 3], &[222, 333]);
    let mut cow_req = IcebergDmlRequest::new(snap1);
    cow_req.deleted_positions.insert(file_a, vec![2, 3]);
    cow_req.added_files.push(upd);
    let r2 = commit_iceberg_dml_location(&loc, cow_req, &creds).unwrap();
    assert!(
        r2.committed
            && r2.deleted_rows == 2
            && r2.inserted_rows == 2
            && r2.cow_files_rewritten == 1
            && r2.dv_files_written == 0
    );
    let snap2 = r2.new_snapshot_id.unwrap();
    let meta = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
    let s2 = meta.resolve_snapshot(Some(snap2)).unwrap().unwrap();
    assert_eq!(
        s2.summary.get("operation").map(String::as_str),
        Some("overwrite")
    );
    assert_eq!(
        s2.summary.get("total-delete-files").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        scan_ids_and_locators(&table_dir)
            .iter()
            .map(|r| r.0)
            .collect::<Vec<_>>(),
        vec![0, 2, 3, 4, 5, 6, 7, 8, 9]
    );

    // Invalid cow_rewrite_ratio values fail closed.
    for bad_ratio in [f64::NAN, -0.01, 1.01] {
        let mut bad = IcebergDmlRequest::new(snap2);
        bad.policy = IcebergDmlPolicy {
            cow_rewrite_ratio: bad_ratio,
        };
        assert_eq!(
            commit_iceberg_dml_location(&loc, bad, &creds)
                .unwrap_err()
                .code,
            ErrorCode::InvalidSql
        );
    }

    // Mismatched rows_written fails closed and preserves caller's staged file on disk.
    let mut bad_staged = stage_file(&staging, "bad_rows.parquet", &schema, &[99], &[999]);
    let bad_path = bad_staged.staged_path.clone();
    bad_staged.rows_written = 42;
    let mut bad_req = IcebergDmlRequest::new(snap2);
    bad_req.added_files.push(bad_staged);
    assert_eq!(
        commit_iceberg_dml_location(&loc, bad_req, &creds)
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );
    assert!(
        bad_path.exists(),
        "staged file must not be deleted on validation error"
    );

    // Local commit rejects staged.remote_uri.
    let mut remote_staged = stage_file(&staging, "rem.parquet", &schema, &[100], &[1000]);
    remote_staged.remote_uri = Some("s3://bucket/tbl/data/rem.parquet".to_owned());
    let mut rem_req = IcebergDmlRequest::new(snap2);
    rem_req.added_files.push(remote_staged);
    assert_eq!(
        commit_iceberg_dml_location(&loc, rem_req, &creds)
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );

    // Insert-only DML commit emits operation = "append".
    let ins_only = stage_file(&staging, "ins.parquet", &schema, &[101], &[1010]);
    let mut ins_req = IcebergDmlRequest::new(snap2);
    ins_req.added_files.push(ins_only);
    let r3 = commit_iceberg_dml_location(&loc, ins_req, &creds).unwrap();
    assert!(r3.committed && r3.deleted_rows == 0 && r3.inserted_rows == 1);
    let meta3 = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
    let s3 = meta3.resolve_snapshot(r3.new_snapshot_id).unwrap().unwrap();
    assert_eq!(
        s3.summary.get("operation").map(String::as_str),
        Some("append")
    );
}

fn resolve_dml_uri(table_dir: &Path, raw: &str) -> std::path::PathBuf {
    let no_scheme = raw.strip_prefix("file://").unwrap_or(raw);
    let trimmed = no_scheme
        .strip_prefix(&format!("{}/", table_dir.to_string_lossy()))
        .unwrap_or(no_scheme);
    let p = Path::new(trimmed);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        table_dir.join(p)
    }
}

fn verify_dml_table_with_spec(table_dir: &Path) {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let meta_bytes =
        std::fs::read(table_dir.join(format!("metadata/v{}.metadata.json", hint.trim()))).unwrap();
    let table = goose_iceberg_spec::TableMetadata::parse(&meta_bytes).unwrap();
    let snap = table.current().unwrap();
    let ml_bytes = std::fs::read(resolve_dml_uri(table_dir, &snap.manifest_list)).unwrap();
    let mlist = goose_iceberg_spec::manifest::decode_list(snap, &ml_bytes).unwrap();
    let map: std::collections::BTreeMap<String, Vec<u8>> = mlist
        .iter()
        .map(|m| {
            let b = std::fs::read(resolve_dml_uri(table_dir, &m.manifest_path)).unwrap();
            (m.manifest_path.clone(), b)
        })
        .collect();
    goose_iceberg_spec::manifest::decode(&table, snap, &ml_bytes, &map).unwrap();
}

fn snapshot_manifest_list(
    table_dir: &Path,
) -> (
    i64,
    Vec<goose_lakehouse::iceberg::manifest::ManifestListEntry>,
) {
    let meta = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(table_dir).unwrap();
    let snap_id = meta.current_snapshot_id.unwrap();
    let snap = meta.resolve_snapshot(Some(snap_id)).unwrap().unwrap();
    let ml = goose_lakehouse::iceberg::manifest::read_manifest_list(&resolve_dml_uri(
        table_dir,
        &snap.manifest_list,
    ))
    .unwrap();
    (snap_id, ml)
}

#[test]
fn dml_puffin_dv_retains_unchanged_data_manifests_in_o1_and_scales_flat() {
    let creds = StorageCredentials::default();
    let schema = locator_schema();
    let mut new_manifest_bytes_by_scale = Vec::new();

    for manifest_count in [16usize, 32, 64] {
        let dir = TestDir::new(&format!("dml_o1_retain_{manifest_count}"));
        let table_dir = dir.path().join("tbl");
        let staging = dir.path().join("stage");
        std::fs::create_dir_all(&staging).unwrap();
        let loc = table_dir.to_string_lossy().into_owned();

        // Build `manifest_count` distinct v3 data manifests (1 file / 10 rows per manifest)
        // via direct IcebergDmlRequest appends so manifest merging does not collapse them.
        let init_batch = make_batch(&schema, &(0..10).collect::<Vec<_>>(), &[1; 10]);
        IcebergTableWriter::write_table_v3(&table_dir, &schema, &[init_batch], None, 128, &[])
            .unwrap();
        let mut init_snap = snapshot_manifest_list(&table_dir).0;
        for m in 1..manifest_count {
            let base = (m as i64) * 10;
            let ids: Vec<i64> = (base..base + 10).collect();
            let staged = stage_file(&staging, &format!("f_{m}.parquet"), &schema, &ids, &[1; 10]);
            let mut req = IcebergDmlRequest::new(init_snap);
            req.added_files.push(staged);
            init_snap = commit_iceberg_dml_location(&loc, req, &creds)
                .unwrap()
                .new_snapshot_id
                .unwrap();
        }

        let (base_snap, before_ml) = snapshot_manifest_list(&table_dir);
        let before_data_paths: Vec<String> = before_ml
            .iter()
            .filter(|m| m.content == 0)
            .map(|m| m.manifest_path.clone())
            .collect();
        assert_eq!(before_data_paths.len(), manifest_count);

        let file0 = goose_lakehouse::iceberg::manifest::read_manifest_file(&resolve_dml_uri(
            &table_dir,
            &before_data_paths[0],
        ))
        .unwrap()[0]
            .data_file
            .file_path
            .clone();
        let file1 = goose_lakehouse::iceberg::manifest::read_manifest_file(&resolve_dml_uri(
            &table_dir,
            &before_data_paths[1],
        ))
        .unwrap()[0]
            .data_file
            .file_path
            .clone();

        // 1. Single-row Puffin DV delete on file0: retains ALL `manifest_count` data manifests
        // verbatim and writes ONLY 1 tiny delete manifest (O(1) in manifest_count).
        let mut req1 = IcebergDmlRequest::new(base_snap);
        req1.policy.cow_rewrite_ratio = 1.0;
        req1.deleted_positions.insert(file0.clone(), vec![0]);
        let rep1 = commit_iceberg_dml_location(&loc, req1, &creds).unwrap();
        assert!(rep1.committed && rep1.deleted_rows == 1 && rep1.dv_files_written == 1);
        verify_dml_table_with_spec(&table_dir);

        let (snap1, after1_ml) = snapshot_manifest_list(&table_dir);
        let after1_data: Vec<String> = after1_ml
            .iter()
            .filter(|m| m.content == 0)
            .map(|m| m.manifest_path.clone())
            .collect();
        assert_eq!(
            after1_data, before_data_paths,
            "all unchanged data manifests must be retained verbatim"
        );
        let new_in_snap1: Vec<_> = after1_ml
            .iter()
            .filter(|m| m.added_snapshot_id == snap1)
            .collect();
        assert_eq!(new_in_snap1.len(), 1);
        assert_eq!(new_in_snap1[0].content, 1);
        new_manifest_bytes_by_scale.push(new_in_snap1[0].manifest_length);

        if manifest_count == 16 {
            let dv0_manifest = new_in_snap1[0].manifest_path.clone();

            // 2. Single-row Puffin DV delete on file1 retains all 16 data manifests AND
            //    dv0_manifest.
            let mut req2 = IcebergDmlRequest::new(snap1);
            req2.policy.cow_rewrite_ratio = 1.0;
            req2.deleted_positions.insert(file1.clone(), vec![2]);
            let rep2 = commit_iceberg_dml_location(&loc, req2, &creds).unwrap();
            assert!(rep2.committed && rep2.deleted_rows == 1);
            verify_dml_table_with_spec(&table_dir);
            let (snap2, after2_ml) = snapshot_manifest_list(&table_dir);
            assert!(after2_ml.iter().any(|m| m.manifest_path == dv0_manifest));
            let dv1_manifest = after2_ml
                .iter()
                .find(|m| m.added_snapshot_id == snap2)
                .unwrap()
                .manifest_path
                .clone();

            // 3. Updating file0's DV replaces ONLY dv0_manifest; retains all 16 data manifests +
            //    dv1_manifest.
            let mut req3 = IcebergDmlRequest::new(snap2);
            req3.policy.cow_rewrite_ratio = 1.0;
            req3.deleted_positions.insert(file0.clone(), vec![1]);
            let rep3 = commit_iceberg_dml_location(&loc, req3, &creds).unwrap();
            assert!(rep3.committed && rep3.deleted_rows == 1);
            verify_dml_table_with_spec(&table_dir);
            let (snap3, after3_ml) = snapshot_manifest_list(&table_dir);
            assert!(!after3_ml.iter().any(|m| m.manifest_path == dv0_manifest));
            assert!(after3_ml.iter().any(|m| m.manifest_path == dv1_manifest));
            assert_eq!(
                after3_ml
                    .iter()
                    .filter(|m| m.content == 0)
                    .map(|m| m.manifest_path.clone())
                    .collect::<Vec<_>>(),
                before_data_paths
            );

            // 4. CoW rewrite on file0 replaces ONLY manifest 0; retains manifests 1..16 +
            //    dv1_manifest.
            let mut req4 = IcebergDmlRequest::new(snap3);
            req4.policy.cow_rewrite_ratio = 0.0;
            req4.deleted_positions.insert(file0.clone(), vec![3]);
            let rep4 = commit_iceberg_dml_location(&loc, req4, &creds).unwrap();
            assert!(rep4.committed && rep4.cow_files_rewritten == 1);
            verify_dml_table_with_spec(&table_dir);
            let (_, after4_ml) = snapshot_manifest_list(&table_dir);
            let retained_data: Vec<String> = after4_ml
                .iter()
                .filter(|m| m.content == 0 && before_data_paths.contains(&m.manifest_path))
                .map(|m| m.manifest_path.clone())
                .collect();
            assert_eq!(retained_data, before_data_paths[1..]);
            assert!(after4_ml.iter().any(|m| m.manifest_path == dv1_manifest));

            // Verify exact live row set after mixed Puffin DV + CoW + untouched manifest retention.
            let expected_ids: Vec<i64> = (0..160)
                .filter(|id| !matches!(id, 0 | 1 | 3 | 12))
                .collect();
            let mut actual_ids: Vec<i64> = scan_ids_and_locators(&table_dir)
                .into_iter()
                .map(|(id, _, _)| id)
                .collect();
            actual_ids.sort_unstable();
            assert_eq!(actual_ids, expected_ids);
        }
    }

    // Doubling-ratio O(1) proof: new delete manifest bytes stay flat across M = 16 -> 32 -> 64.
    let ratio_32 = new_manifest_bytes_by_scale[1] as f64 / new_manifest_bytes_by_scale[0] as f64;
    let ratio_64 = new_manifest_bytes_by_scale[2] as f64 / new_manifest_bytes_by_scale[1] as f64;
    assert!(
        ratio_32 <= 1.25 && ratio_64 <= 1.25,
        "new manifest bytes must stay O(1) across M=16/32/64, got {new_manifest_bytes_by_scale:?}"
    );
}

#[test]
fn dml_rebases_over_disjoint_concurrent_appends_and_rejects_non_append_conflicts() {
    let dir = TestDir::new("dml_occ_append_rebase");
    let table_dir = dir.path().join("tbl");
    let staging = dir.path().join("stage");
    std::fs::create_dir_all(&staging).unwrap();
    let loc = table_dir.to_string_lossy().into_owned();
    let creds = StorageCredentials::default();
    let schema = locator_schema();

    let b1 = make_batch(&schema, &[1, 2, 3, 4, 5], &[10, 20, 30, 40, 50]);
    IcebergTableWriter::write_table_v3(&table_dir, &schema, &[b1], None, 64, &[]).unwrap();
    let (s1, ml1) = snapshot_manifest_list(&table_dir);
    let file_a = goose_lakehouse::iceberg::manifest::read_manifest_file(&resolve_dml_uri(
        &table_dir,
        &ml1[0].manifest_path,
    ))
    .unwrap()[0]
        .data_file
        .file_path
        .clone();

    // Two concurrent pure appends advance the table head from S1 -> S2 -> S3.
    let mut s_head = s1;
    for (i, ids) in [(2, vec![101, 102]), (3, vec![201, 202])] {
        let staged = stage_file(
            &staging,
            &format!("app_{i}.parquet"),
            &schema,
            &ids,
            &[1, 1],
        );
        let mut app = IcebergDmlRequest::new(s_head);
        app.added_files.push(staged);
        s_head = commit_iceberg_dml_location(&loc, app, &creds)
            .unwrap()
            .new_snapshot_id
            .unwrap();
    }
    let s3 = s_head;

    // 1. Default `DmlConflictPolicy::Serializable` MUST fail closed on concurrent append to prevent
    //    predicate phantoms and write skew (e.g. `DELETE WHERE ...` missing a concurrent `INSERT`).
    let mut serializable_del = IcebergDmlRequest::new(s1);
    serializable_del.policy.cow_rewrite_ratio = 1.0;
    serializable_del
        .deleted_positions
        .insert(file_a.clone(), vec![1]);
    assert_eq!(
        commit_iceberg_dml_location(&loc, serializable_del, &creds)
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );

    // 2. Explicit `DmlConflictPolicy::Snapshot` rebases a Puffin DV delete cleanly from S1 onto S3
    //    over disjoint pure appends.
    let mut del_req = IcebergDmlRequest::new(s1);
    del_req.conflict_policy = DmlConflictPolicy::Snapshot;
    del_req.base_spec_id = Some(0);
    del_req.policy.cow_rewrite_ratio = 1.0;
    del_req.deleted_positions.insert(file_a.clone(), vec![1]);
    let del_rep = commit_iceberg_dml_location(&loc, del_req, &creds).unwrap();
    assert!(del_rep.committed && del_rep.deleted_rows == 1);
    let s4 = del_rep.new_snapshot_id.unwrap();
    let meta4 = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
    assert_eq!(
        meta4
            .resolve_snapshot(Some(s4))
            .unwrap()
            .unwrap()
            .parent_snapshot_id,
        Some(s3)
    );
    verify_dml_table_with_spec(&table_dir);

    let live_ids: Vec<i64> = scan_ids_and_locators(&table_dir)
        .into_iter()
        .map(|(id, _, _)| id)
        .collect();
    assert_eq!(live_ids, vec![1, 3, 4, 5, 101, 102, 201, 202]);

    // Fail-closed 1: intervening DELETE snapshot (S4) blocks Snapshot rebase from S3.
    let mut stale_over_del = IcebergDmlRequest::new(s3);
    stale_over_del.conflict_policy = DmlConflictPolicy::Snapshot;
    stale_over_del
        .deleted_positions
        .insert(file_a.clone(), vec![2]);
    assert_eq!(
        commit_iceberg_dml_location(&loc, stale_over_del, &creds)
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );

    // Fail-closed 2: default partition spec evolution (`base_spec_id` mismatch) fails closed with
    // `CasConflict` even without concurrent data mutations.
    let mut spec_mismatch = IcebergDmlRequest::new(s4);
    spec_mismatch.conflict_policy = DmlConflictPolicy::Snapshot;
    spec_mismatch.base_spec_id = Some(99);
    spec_mismatch
        .deleted_positions
        .insert(file_a.clone(), vec![2]);
    assert_eq!(
        commit_iceberg_dml_location(&loc, spec_mismatch, &creds)
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );

    // Fail-closed 3: intervening schema evolution (ALTER TABLE ADD COLUMN) + append blocks
    // Snapshot rebase from S4.
    goose_lakehouse::iceberg::writer::alter_table(
        &loc,
        &goose_ir::TableChange::AddColumn {
            name: goose_ir::ColumnName {
                name: "extra".into(),
                quoted: false,
            },
            ty: goose_ir::ColumnType {
                data_type: DataType::Int64,
                temporal: None,
            },
            comment: None,
            if_not_exists: false,
        },
        &goose_ir::SinkOptions::default(),
        &creds,
    )
    .unwrap();
    let mut stale_over_schema = IcebergDmlRequest::new(s4);
    stale_over_schema.conflict_policy = DmlConflictPolicy::Snapshot;
    stale_over_schema
        .deleted_positions
        .insert(file_a.clone(), vec![3]);
    // Current snapshot is still S4 until an append happens; after an append on the new schema S5,
    // rebasing from S4 (old schema_id) MUST fail closed with CasConflict.
    let evolved_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new("extra", DataType::Int64, true),
    ]);
    let evolved_batch = RowVector::new(
        Arc::new(evolved_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(301)]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap(),
        ],
    )
    .unwrap();
    let evolved_path = staging.join("evolved.parquet");
    write_parquet_file_with_field_ids(
        &evolved_path,
        &evolved_schema,
        &[1, 2, 3],
        &[evolved_batch],
        64,
    )
    .unwrap();
    let mut app_evolved = IcebergDmlRequest::new(s4);
    app_evolved.added_files.push(IcebergStagedFile {
        staged_path: evolved_path.clone(),
        relative_name: "evolved.parquet".into(),
        partition_values: HashMap::new(),
        rows_written: 1,
        bytes_written: std::fs::metadata(&evolved_path).unwrap().len(),
        remote_uri: None,
        precomputed_stats: None,
    });
    commit_iceberg_dml_location(&loc, app_evolved, &creds).unwrap();
    assert_eq!(
        commit_iceberg_dml_location(&loc, stale_over_schema, &creds)
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );

    // Fail-closed 4: concurrent snapshot whose summary reports `added-dvs = 1` (even if
    // operation = "append" and `added-delete-files` is omitted) MUST fail Snapshot rebase.
    {
        let meta_path = table_dir.join("metadata/v6.metadata.json");
        let meta_cur =
            goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
        let cur_ver = std::fs::read_to_string(table_dir.join("metadata/version-hint.text"))
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap();
        let cur_path = table_dir.join(format!("metadata/v{cur_ver}.metadata.json"));
        let mut raw_json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&cur_path).unwrap()).unwrap();
        let head_id = meta_cur.current_snapshot_id.unwrap();
        let s_evolved = raw_json["snapshots"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|s| s["snapshot-id"].as_i64() == Some(head_id))
            .unwrap();
        let s4_schema = meta4.current_schema_id;
        s_evolved["summary"]["added-dvs"] = serde_json::json!("1");
        // Align schema-id so only `added-dvs` differs from a pure append.
        s_evolved["schema-id"] = serde_json::json!(s4_schema);
        raw_json["current-schema-id"] = serde_json::json!(s4_schema);
        std::fs::write(&cur_path, serde_json::to_vec_pretty(&raw_json).unwrap()).unwrap();
        let _ = meta_path;

        let mut over_dv = IcebergDmlRequest::new(s4);
        over_dv.conflict_policy = DmlConflictPolicy::Snapshot;
        over_dv.deleted_positions.insert(file_a.clone(), vec![4]);
        assert_eq!(
            commit_iceberg_dml_location(&loc, over_dv, &creds)
                .unwrap_err()
                .code,
            ErrorCode::CasConflict
        );
    }
}

#[test]
fn dml_cow_preserves_sibling_files_in_multi_file_manifest() {
    let dir = TestDir::new("dml_multi_file_manifest_siblings");
    let table_dir = dir.path().join("tbl");
    let staging = dir.path().join("stage");
    std::fs::create_dir_all(&staging).unwrap();
    let loc = table_dir.to_string_lossy().into_owned();
    let creds = StorageCredentials::default();
    let schema = locator_schema();

    // Write initial snapshot, then commit 2 staged files in ONE snapshot so both files share
    // a single multi-file manifest (`shared_manifest`).
    let b0 = make_batch(&schema, &[0], &[0]);
    IcebergTableWriter::write_table_v3(&table_dir, &schema, &[b0], None, 64, &[]).unwrap();
    let (s0, ml0) = snapshot_manifest_list(&table_dir);
    let untouched_manifest = ml0[0].manifest_path.clone();

    let f1 = stage_file(&staging, "sib1.parquet", &schema, &[1, 2, 3], &[10, 20, 30]);
    let f2 = stage_file(&staging, "sib2.parquet", &schema, &[4, 5, 6], &[40, 50, 60]);
    let mut app = IcebergDmlRequest::new(s0);
    app.added_files.push(f1);
    app.added_files.push(f2);
    let s1 = commit_iceberg_dml_location(&loc, app, &creds)
        .unwrap()
        .new_snapshot_id
        .unwrap();
    let (_, ml1) = snapshot_manifest_list(&table_dir);
    let shared_manifest = ml1
        .iter()
        .find(|m| m.added_snapshot_id == s1)
        .unwrap()
        .manifest_path
        .clone();
    let m1_entries = goose_lakehouse::iceberg::manifest::read_manifest_file(&resolve_dml_uri(
        &table_dir,
        &shared_manifest,
    ))
    .unwrap();
    assert_eq!(m1_entries.len(), 2, "expected 2-file shared manifest");
    let target_file = m1_entries[0].data_file.file_path.clone();

    // CoW-rewrite only the first file in `shared_manifest`: sibling file MUST survive in the
    // rewritten manifest AND `untouched_manifest` MUST be retained verbatim.
    let mut cow = IcebergDmlRequest::new(s1);
    cow.policy.cow_rewrite_ratio = 0.0;
    cow.deleted_positions.insert(target_file, vec![1]);
    let rep = commit_iceberg_dml_location(&loc, cow, &creds).unwrap();
    assert!(rep.committed && rep.deleted_rows == 1 && rep.cow_files_rewritten == 1);
    verify_dml_table_with_spec(&table_dir);

    let (_, ml2) = snapshot_manifest_list(&table_dir);
    assert!(
        ml2.iter().any(|m| m.manifest_path == untouched_manifest),
        "untouched manifest must remain verbatim"
    );
    assert!(
        !ml2.iter().any(|m| m.manifest_path == shared_manifest),
        "dirty shared manifest must be replaced"
    );
    let mut live_ids: Vec<i64> = scan_ids_and_locators(&table_dir)
        .into_iter()
        .map(|(id, _, _)| id)
        .collect();
    live_ids.sort_unstable();
    assert_eq!(live_ids, vec![0, 1, 3, 4, 5, 6]);
}
