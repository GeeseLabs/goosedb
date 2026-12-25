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

use goose_io::IcebergTableSource;
use goose_io::IcebergTableWriter;
use goose_io::TableSource;
use goose_io::iceberg::IcebergCommitMode;
use goose_io::iceberg::IcebergStagedFile;
use goose_io::iceberg::encode_puffin_deletion_vectors_to_bytes;
use goose_io::iceberg::read_puffin_deletion_vector;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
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
    let (morsels, _) = src.plan_morsels(None, &[], 1024).unwrap();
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
    let (morsels, _) = src.plan_morsels(Some(&[2, 3]), &[filter], 1024).unwrap();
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
    let (morsels, _) = dv_src.plan_morsels(None, &[], 1024).unwrap();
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
