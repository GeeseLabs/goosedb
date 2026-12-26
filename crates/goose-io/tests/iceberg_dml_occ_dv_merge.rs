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
use std::sync::Arc;

use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::CompactionGroupTask;
use goose_io::iceberg::DataCompactionConfig;
use goose_io::iceberg::DmlConflictPolicy;
use goose_io::iceberg::IcebergDmlRequest;
use goose_io::iceberg::IcebergTableMetadata;
use goose_io::iceberg::IcebergTableSource;
use goose_io::iceberg::IcebergTableWriter;
use goose_io::iceberg::commit_data_compaction;
use goose_io::iceberg::commit_iceberg_dml_location;
use goose_io::iceberg::compact::CompactionRun;
use goose_io::iceberg::execute_compaction_group;
use goose_io::iceberg::is_retryable_physical_replace_conflict;
use goose_io::iceberg::plan_data_compaction;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::TableSource;
use goose_vector::Vector;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]))
}

fn make_batch(rows: &[(i64, i64)]) -> RowVector {
    let ids: Vec<ScalarValue> = rows.iter().map(|(id, _)| ScalarValue::Int64(*id)).collect();
    let vals: Vec<ScalarValue> = rows.iter().map(|(_, v)| ScalarValue::Int64(*v)).collect();
    RowVector::new(
        schema(),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap()
}

fn read_ids(loc: &str) -> Vec<i64> {
    let src =
        IcebergTableSource::open_location("t", loc, None, StorageCredentials::default()).unwrap();
    let (morsels, _) = src
        .plan_morsels(ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut ids = Vec::new();
    for m in morsels {
        for batch in src.read_morsel(&m, 1024).unwrap() {
            let b = batch.compact();
            for r in 0..b.num_rows {
                let ScalarValue::Int64(id) = b.columns[0].get_scalar(r) else {
                    panic!("expected Int64 id");
                };
                ids.push(id);
            }
        }
    }
    ids.sort_unstable();
    ids
}

fn locate_first_file(loc: &str) -> String {
    let src = IcebergTableSource::open_location("t", loc, None, StorageCredentials::default())
        .unwrap()
        .with_row_locator_columns("__file", "__pos")
        .unwrap();
    let (morsels, _) = src
        .plan_morsels(ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    for m in morsels {
        for batch in src.read_morsel(&m, 1024).unwrap() {
            let b = batch.compact();
            if b.num_rows > 0 {
                let ScalarValue::Utf8(path) = b.columns[2].get_scalar(0) else {
                    panic!("expected locator file path");
                };
                return path;
            }
        }
    }
    panic!("table has no rows");
}

#[test]
fn same_file_disjoint_puffin_dvs_auto_merge_and_overlapping_row_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("tbl");
    let loc = table_dir.to_string_lossy().into_owned();
    let creds = StorageCredentials::default();

    // 10 rows in a single data file so deleting 1 row each uses Puffin DVs on the same file.
    let rows: Vec<(i64, i64)> = (1..=10).map(|i| (i, i * 10)).collect();
    IcebergTableWriter::write_table_v3(
        &table_dir,
        &schema(),
        &[make_batch(&rows)],
        None,
        1024,
        &[],
    )
    .unwrap();
    let base_snap = IcebergTableMetadata::load_from_table_dir(&table_dir)
        .unwrap()
        .current_snapshot_id
        .unwrap();
    let data_file = locate_first_file(&loc);

    // Tx1 commits first: deletes row pos=0 (id=1) via Puffin DV.
    let mut tx1 = IcebergDmlRequest::new(base_snap);
    tx1.conflict_policy = DmlConflictPolicy::Disjoint;
    tx1.policy.cow_rewrite_ratio = 0.5;
    tx1.deleted_positions.insert(data_file.clone(), vec![0]);
    let r1 = commit_iceberg_dml_location(&loc, tx1, &creds).unwrap();
    assert!(r1.committed);
    assert_eq!(r1.deleted_rows, 1);

    // Tx2 anchored to stale base_snap deletes DIFFERENT row pos=1 (id=2) in the SAME data file.
    // Under Disjoint policy, delta_dv = {0} is disjoint from {1} -> auto-merges into {0, 1}.
    let mut tx2 = IcebergDmlRequest::new(base_snap);
    tx2.conflict_policy = DmlConflictPolicy::Disjoint;
    tx2.policy.cow_rewrite_ratio = 0.5;
    tx2.deleted_positions.insert(data_file.clone(), vec![1]);
    let r2 = commit_iceberg_dml_location(&loc, tx2, &creds).unwrap();
    assert!(r2.committed);
    assert_eq!(r2.deleted_rows, 1);
    assert_eq!(read_ids(&loc), vec![3, 4, 5, 6, 7, 8, 9, 10]);

    // Tx3 anchored to stale base_snap targets OVERLAPPING row pos=0 -> deterministic CasConflict.
    let mut tx3 = IcebergDmlRequest::new(base_snap);
    tx3.conflict_policy = DmlConflictPolicy::Disjoint;
    tx3.policy.cow_rewrite_ratio = 0.5;
    tx3.deleted_positions.insert(data_file.clone(), vec![0]);
    let err = commit_iceberg_dml_location(&loc, tx3, &creds).unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");
    assert!(
        err.message.contains("overlapping row position"),
        "expected row-level conflict diagnostic, got: {err}"
    );
    assert!(!is_retryable_physical_replace_conflict(&err));

    // Under Serializable policy, even a disjoint row on the same file is rejected.
    let mut tx4 = IcebergDmlRequest::new(base_snap);
    tx4.conflict_policy = DmlConflictPolicy::Serializable;
    tx4.policy.cow_rewrite_ratio = 0.5;
    tx4.deleted_positions.insert(data_file, vec![2]);
    let ser_err = commit_iceberg_dml_location(&loc, tx4, &creds).unwrap_err();
    assert_eq!(ser_err.code, ErrorCode::CasConflict, "{ser_err}");
    assert!(!is_retryable_physical_replace_conflict(&ser_err));
}

#[test]
fn intervening_pure_replace_marks_missing_target_file_retryable() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("compact_tbl");
    let loc = table_dir.to_string_lossy().into_owned();
    let creds = StorageCredentials::default();

    IcebergTableWriter::write_table_v3(
        &table_dir,
        &schema(),
        &[
            make_batch(&[(1, 10), (2, 20)]),
            make_batch(&[(3, 30), (4, 40)]),
        ],
        None,
        1024,
        &[],
    )
    .unwrap();
    let base_snap = IcebergTableMetadata::load_from_table_dir(&table_dir)
        .unwrap()
        .current_snapshot_id
        .unwrap();
    let old_file = locate_first_file(&loc);

    let config = DataCompactionConfig {
        min_input_files: 1,
        force_rewrite_all: true,
        ..DataCompactionConfig::default()
    };
    let plan = plan_data_compaction(&table_dir, &config).unwrap();
    assert!(
        !plan.groups.is_empty(),
        "expected at least one compaction group"
    );
    let run = CompactionRun::start(&table_dir, true).unwrap().unwrap();
    let outcomes: Vec<_> = plan
        .groups
        .iter()
        .map(|group| {
            execute_compaction_group(&CompactionGroupTask {
                table_dir: table_dir.clone(),
                table_location: None,
                base_metadata_location: None,
                storage_credentials: Vec::new(),
                base_snapshot_id: plan.base_snapshot_id,
                group_id: group.group_id,
                partition_spec_id: group.partition_spec_id,
                input_file_paths: group.input_file_paths.clone(),
                target_file_size_bytes: config.target_file_size_bytes,
                sort_by: Vec::new(),
                encoder: config.encoder.clone(),
                staging_dir: run.staging_dir().to_owned(),
                run_id: run.run_id().into(),
                worker_id: 0,
            })
            .unwrap()
        })
        .collect();
    let report = commit_data_compaction(&plan, outcomes).unwrap();
    assert!(report.new_snapshot_id.is_some());

    // Stale DML targeting old_file fails with retryable physical-replace CasConflict.
    let mut req = IcebergDmlRequest::new(base_snap);
    req.deleted_positions = BTreeMap::from([(old_file, vec![0])]);
    let err = commit_iceberg_dml_location(&loc, req, &creds).unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");
    assert!(
        is_retryable_physical_replace_conflict(&err),
        "expected retryable physical replace conflict, got: {err}"
    );
}
