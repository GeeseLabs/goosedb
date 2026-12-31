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
use std::sync::Arc;

use goose_io::LocationPolicy;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
use goose_lakehouse::iceberg::DmlStagingMetadata;
use goose_lakehouse::iceberg::IcebergDmlRequest;
use goose_lakehouse::iceberg::IcebergTableSource;
use goose_lakehouse::iceberg::IcebergTableWriter;
use goose_lakehouse::iceberg::PartitionConfig;
use goose_lakehouse::iceberg::PartitionTransform;
use goose_lakehouse::iceberg::commit_iceberg_dml_location;
use goose_lakehouse::iceberg::stage_dml_batches_to_parquet;
use goose_lakehouse::iceberg::stage_dml_batches_with_row_ids;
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

fn read_parquet_rows_in_order(path: &std::path::Path) -> Vec<Vec<ScalarValue>> {
    let src = ParquetTableSource::open("staged", vec![path.to_path_buf()]).unwrap();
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
    rows
}

fn partition_key_oracle(val: &ScalarValue) -> Option<String> {
    match val {
        ScalarValue::Null(_) => None,
        ScalarValue::Utf8(s) => Some(s.clone()),
        other => panic!("unexpected partition scalar {other:?}"),
    }
}

/// Reference per-row Slow oracle for partitioned DML staging: independently groups visible rows
/// by partition value preserving exact intra-partition batch/row arrival order.
fn slow_partition_oracle(
    batches: &[RowVector],
    part_col_idx: usize,
) -> BTreeMap<Option<String>, Vec<Vec<ScalarValue>>> {
    let mut grouped: BTreeMap<Option<String>, Vec<Vec<ScalarValue>>> = BTreeMap::new();
    for batch in batches {
        let dense = batch.compact();
        for r in 0..dense.num_rows {
            let row: Vec<ScalarValue> = dense.columns.iter().map(|c| c.get_scalar(r)).collect();
            let key = partition_key_oracle(&row[part_col_idx]);
            grouped.entry(key).or_default().push(row);
        }
    }
    grouped
}

#[test]
fn partitioned_staging_fast_equiv_slow_nulls_full_batch_mixed_and_row_id_order() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("diff_part_tbl");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("val", DataType::Int64, false),
    ]);
    let row3 = |id: i64, reg: Option<&str>, val: i64| {
        vec![
            ScalarValue::Int64(id),
            reg.map_or(ScalarValue::Null(DataType::Utf8), |s| {
                ScalarValue::Utf8(s.into())
            }),
            ScalarValue::Int64(val),
        ]
    };
    let row4 = |id: i64, reg: Option<&str>, val: i64, rid: Option<i64>| {
        vec![
            ScalarValue::Int64(id),
            reg.map_or(ScalarValue::Null(DataType::Utf8), |s| {
                ScalarValue::Utf8(s.into())
            }),
            ScalarValue::Int64(val),
            rid.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
        ]
    };
    let initial = batch_from_rows(&schema, &[row3(1, Some("us"), 10), row3(2, None, 20)]);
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

    let mut row_id_fields = schema.fields.to_vec();
    row_id_fields.push(Field::new("_row_id", DataType::Int64, true));
    let staged_schema = Schema::new(row_id_fields);

    // Batch 0: pure single-partition dense batch ("us") -> exercises full-batch direct write.
    let batch_full_us = batch_from_rows(
        &staged_schema,
        &[
            row4(10, Some("us"), 100, Some(1001)),
            row4(11, Some("us"), 110, None),
            row4(12, Some("us"), 120, Some(1003)),
        ],
    );
    // Batch 1: pure NULL-partition dense batch -> full-batch direct write for NULL partition.
    let batch_full_null = batch_from_rows(
        &staged_schema,
        &[row4(20, None, 200, Some(2001)), row4(21, None, 210, None)],
    );
    // Batch 2: mixed partitions + non-trivial selection vector -> exercises gather path and
    // cross-batch order preservation when appending onto existing "us" and NULL partitions.
    let batch_mixed = batch_from_rows(
        &staged_schema,
        &[
            row4(999, Some("skip"), 0, Some(9999)),
            row4(30, Some("eu"), 300, Some(3001)),
            row4(31, Some("us"), 310, Some(3002)),
            row4(32, None, 320, Some(3003)),
            row4(33, Some("eu"), 330, None),
        ],
    )
    .with_selection(SelectivityVector::from_sorted_u32_indices(5, &[1, 2, 3, 4]));
    // Batch 3: another pure single-partition batch ("eu") following a mixed batch.
    let batch_full_eu = batch_from_rows(
        &staged_schema,
        &[
            row4(40, Some("eu"), 400, Some(4001)),
            row4(41, Some("eu"), 410, Some(4002)),
        ],
    );

    let inputs = vec![batch_full_us, batch_full_null, batch_mixed, batch_full_eu];
    let expected = slow_partition_oracle(&inputs, 1);

    let staged = stage_dml_batches_with_row_ids(&staging_meta, &inputs, loc, &creds).unwrap();
    assert_eq!(staged.files().len(), expected.len());

    let mut actual: BTreeMap<Option<String>, Vec<Vec<ScalarValue>>> = BTreeMap::new();
    for file in staged.files() {
        let pv = file
            .partition_values
            .get("region")
            .expect("partition_values must carry 'region'");
        let key = pv.as_ref().map(|v| match v {
            ScalarValue::Utf8(s) => s.clone(),
            other => panic!("unexpected partition value {other:?}"),
        });
        let rows = read_parquet_rows_in_order(&file.staged_path);
        assert_eq!(rows.len() as u64, file.rows_written);
        assert!(
            actual.insert(key, rows).is_none(),
            "duplicate staged file for same partition"
        );
    }

    assert_eq!(
        actual, expected,
        "Fast staged output (rows, order, _row_id, partition map) must match Slow oracle identically"
    );
}

#[test]
fn partitioned_staging_high_cardinality_adversary_matches_oracle() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("high_card_tbl");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("part_key", DataType::Utf8, true),
    ]);
    let initial = batch_from_rows(
        &schema,
        &[vec![
            ScalarValue::Int64(0),
            ScalarValue::Utf8("seed".into()),
        ]],
    );
    IcebergTableWriter::write_table_v3(
        &table_dir,
        &schema,
        &[initial],
        Some(PartitionConfig {
            source_col: "part_key".to_owned(),
            partition_field_name: "part_key".to_owned(),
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

    // Almost every row maps to a distinct partition (256 distinct keys across 260 rows, including
    // NULL and 4 collisions across two batches).
    let mut rows_b0 = Vec::with_capacity(130);
    let mut rows_b1 = Vec::with_capacity(130);
    for i in 0..260i64 {
        let pk = if i == 0 || i == 259 {
            ScalarValue::Null(DataType::Utf8)
        } else if i >= 256 {
            ScalarValue::Utf8(format!("p-{:03}", i - 255))
        } else {
            ScalarValue::Utf8(format!("p-{i:03}"))
        };
        let row = vec![ScalarValue::Int64(i + 1), pk];
        if i < 130 {
            rows_b0.push(row);
        } else {
            rows_b1.push(row);
        }
    }
    let inputs = vec![
        batch_from_rows(&schema, &rows_b0),
        batch_from_rows(&schema, &rows_b1),
    ];
    let expected = slow_partition_oracle(&inputs, 1);
    assert_eq!(expected.len(), 256);

    let staged = stage_dml_batches_to_parquet(&staging_meta, &inputs, loc, &creds).unwrap();
    assert!(staged.files().len() >= expected.len());

    let mut actual: BTreeMap<Option<String>, Vec<Vec<ScalarValue>>> = BTreeMap::new();
    for file in staged.files() {
        let mut expected_map = HashMap::new();
        let pv = file.partition_values.get("part_key").unwrap().clone();
        expected_map.insert("part_key".to_owned(), pv.clone());
        assert_eq!(file.partition_values, expected_map);
        let key = pv.map(|v| match v {
            ScalarValue::Utf8(s) => s,
            other => panic!("unexpected partition value {other:?}"),
        });
        let rows = read_parquet_rows_in_order(&file.staged_path);
        assert_eq!(rows.len() as u64, file.rows_written);
        actual.entry(key).or_default().extend(rows);
    }
    assert_eq!(actual, expected);
}

#[test]
fn cancellation_drops_an_incremental_writer_with_open_parquet_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tbl");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let rows = batch_from_rows(&schema, &[vec![ScalarValue::Int64(1)]]);
    IcebergTableWriter::write_table_v3(&path, &schema, &[rows], None, 1024, &[]).unwrap();
    let creds = StorageCredentials::default();
    let loc = path.to_str().unwrap();
    let meta = DmlStagingMetadata::load_location(loc, &creds, &WriteOriginWire::Adhoc).unwrap();
    let memory = goose_vector::SinkMemoryReservations {
        target_work_bytes: 64 << 10,
        create: Arc::new(|| Box::new(|_| Ok(()))),
    };
    let mut fields = schema.fields.to_vec();
    fields.push(Field::new("_row_id", DataType::Int64, true));
    let batch = batch_from_rows(
        &Schema::new(fields),
        &vec![vec![ScalarValue::Int64(2), ScalarValue::Int64(0)]; 4096],
    );
    let files = || {
        std::fs::read_dir(path.join("metadata"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = files();
    let mut writer = meta.writer(loc, &creds, &memory).unwrap();
    writer.push_batch(&batch).unwrap();
    assert!(
        files()
            .difference(&before)
            .any(|p| p.is_dir() && std::fs::read_dir(p).unwrap().next().is_some())
    );
    let _budget = goose_vector::ScanByteBudget::default()
        .with_cancellation(Arc::new(std::sync::atomic::AtomicBool::new(true)))
        .enter();
    assert_eq!(
        writer.push_batch(&batch).unwrap_err().code,
        ErrorCode::Cancelled
    );
    drop(writer);
    assert_eq!(files(), before);
}
