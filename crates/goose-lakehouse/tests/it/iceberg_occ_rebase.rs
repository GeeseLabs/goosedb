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

use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::CompactionGroupOutcome;
use goose_lakehouse::CompactionGroupTask;
use goose_lakehouse::DataCompactionConfig;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::commit_data_compaction;
use goose_lakehouse::execute_compaction_group;
use goose_lakehouse::iceberg::DataCompactionPlan;
use goose_lakehouse::iceberg::DmlConflictPolicy;
use goose_lakehouse::iceberg::IcebergCommitMode;
use goose_lakehouse::iceberg::IcebergDmlPolicy;
use goose_lakehouse::iceberg::IcebergDmlRequest;
use goose_lakehouse::iceberg::IcebergStagedFile;
use goose_lakehouse::iceberg::commit_iceberg_dml_location;
use goose_lakehouse::iceberg::compact::CompactionRun;
use goose_lakehouse::plan_data_compaction;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::Vector;

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("val", DataType::Int64, false),
    ])
}

fn make_batch(rows: &[(i64, &str, i64)]) -> RowVector {
    let s = Arc::new(schema());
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
        s,
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &regions).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap()
}

fn append_file(
    table_dir: &Path,
    stage_dir: &Path,
    name: &str,
    region: &str,
    rows: &[(i64, &str, i64)],
) {
    let s = schema();
    let staged_path = stage_dir.join(name);
    let batch = make_batch(rows);
    write_parquet_file_with_field_ids(&staged_path, &s, &[1, 2, 3], &[batch], 64).unwrap();
    let bytes_written = std::fs::metadata(&staged_path).unwrap().len();
    let mut part = HashMap::new();
    part.insert("region".to_owned(), Some(ScalarValue::Utf8(region.into())));
    let staged = IcebergStagedFile {
        staged_path,
        relative_name: name.to_owned(),
        partition_values: part,
        rows_written: rows.len() as u64,
        bytes_written,
        remote_uri: None,
        precomputed_stats: None,
    };
    IcebergTableWriter::commit_parquet_files(
        table_dir,
        &s,
        &["region".to_owned()],
        &[staged],
        IcebergCommitMode::Append,
        3,
    )
    .unwrap();
}

fn locate_row(table_dir: &Path, target_id: i64) -> (i64, String, u64) {
    let creds = StorageCredentials::default();
    let src =
        IcebergTableSource::open_location("t", &table_dir.to_string_lossy(), None, creds).unwrap();
    let snap = src.current_snapshot_id().unwrap();
    let located = src.with_row_locator_columns("__f", "__p").unwrap();
    let (morsels, _) = located
        .plan_morsels(ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    for m in morsels {
        for batch in located.read_morsel(&m, 1024).unwrap() {
            let b = batch.compact();
            for r in 0..b.num_rows {
                if b.columns[0].get_scalar(r) == ScalarValue::Int64(target_id) {
                    let ScalarValue::Utf8(fp) = b.columns[3].get_scalar(r) else {
                        panic!("expected file path");
                    };
                    let ScalarValue::Int64(pos) = b.columns[4].get_scalar(r) else {
                        panic!("expected pos");
                    };
                    return (snap, fp, pos as u64);
                }
            }
        }
    }
    panic!("row {target_id} not found");
}

fn read_ids(table_dir: &Path) -> Vec<i64> {
    let creds = StorageCredentials::default();
    let src =
        IcebergTableSource::open_location("t", &table_dir.to_string_lossy(), None, creds).unwrap();
    let (morsels, _) = src
        .plan_morsels(ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut ids = Vec::new();
    for m in morsels {
        for batch in src.read_morsel(&m, 1024).unwrap() {
            let b = batch.compact();
            for r in 0..b.num_rows {
                let ScalarValue::Int64(id) = b.columns[0].get_scalar(r) else {
                    panic!("expected id");
                };
                ids.push(id);
            }
        }
    }
    ids.sort_unstable();
    ids
}

fn execute_all_groups(
    plan: &DataCompactionPlan,
    cfg: &DataCompactionConfig,
) -> (CompactionRun, Vec<CompactionGroupOutcome>) {
    let run = CompactionRun::start(&plan.table_dir, true)
        .unwrap()
        .unwrap();
    let outcomes = plan
        .groups
        .iter()
        .map(|g| {
            execute_compaction_group(&CompactionGroupTask {
                table_dir: plan.table_dir.clone(),
                table_location: plan.table_location.clone(),
                base_metadata_location: plan.base_metadata_location.clone(),
                storage_credentials: vec![],
                base_snapshot_id: plan.base_snapshot_id,
                group_id: g.group_id,
                partition_spec_id: g.partition_spec_id,
                input_file_paths: g.input_file_paths.clone(),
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
    (run, outcomes)
}

#[test]
fn dml_serializable_rebases_over_disjoint_optimize_and_rejects_overlapping() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("tbl");
    let stage = dir.path().join("stage");
    std::fs::create_dir_all(&stage).unwrap();
    let creds = StorageCredentials::default();

    // Two small files in `us` (eligible for compaction) and one file in `eu`.
    append_file(
        &table_dir,
        &stage,
        "us1.parquet",
        "us",
        &[(1, "us", 10), (2, "us", 20)],
    );
    append_file(
        &table_dir,
        &stage,
        "us2.parquet",
        "us",
        &[(3, "us", 30), (4, "us", 40)],
    );
    append_file(
        &table_dir,
        &stage,
        "eu1.parquet",
        "eu",
        &[
            (5, "eu", 50),
            (6, "eu", 60),
            (7, "eu", 70),
            (8, "eu", 80),
            (9, "eu", 90),
        ],
    );

    // Capture row locations at `base_snap` before background OPTIMIZE runs.
    let (base_snap, eu_file, eu_pos) = locate_row(&table_dir, 5);
    let (_, us_file, us_pos) = locate_row(&table_dir, 1);

    // Run background OPTIMIZE compacting ONLY `us` (2 files -> 1 file; `eu` untouched).
    let cfg = DataCompactionConfig {
        min_input_files: 2,
        ..Default::default()
    };
    let plan = plan_data_compaction(&table_dir, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let (_run, outcomes) = execute_all_groups(&plan, &cfg);
    let compact_report = commit_data_compaction(&plan, outcomes).unwrap();
    assert!(compact_report.committed);
    assert_eq!(compact_report.files_rewritten, 2);

    // 1. Overlapping Serializable DML targeting compacted `us` file MUST fail closed with
    //    CasConflict.
    let mut overlap_del = BTreeMap::new();
    overlap_del.insert(us_file, vec![us_pos]);
    let err = commit_iceberg_dml_location(
        &table_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: overlap_del,
            conflict_policy: DmlConflictPolicy::Serializable,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");

    // 2. Disjoint Serializable DML targeting untouched `eu` file MUST transparently rebase!
    let mut disjoint_del = BTreeMap::new();
    disjoint_del.insert(eu_file, vec![eu_pos]);
    let report = commit_iceberg_dml_location(
        &table_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: disjoint_del,
            conflict_policy: DmlConflictPolicy::Serializable,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap();
    assert!(report.committed);
    assert_eq!(report.deleted_rows, 1);
    assert_eq!(report.dv_files_written, 1);
    assert_eq!(read_ids(&table_dir), vec![1, 2, 3, 4, 6, 7, 8, 9]);
}

#[test]
fn dml_disjoint_rebases_over_concurrent_puffin_dv_and_rejects_same_file_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("tbl");
    let stage = dir.path().join("stage");
    std::fs::create_dir_all(&stage).unwrap();
    let creds = StorageCredentials::default();

    append_file(
        &table_dir,
        &stage,
        "us1.parquet",
        "us",
        &[
            (1, "us", 10),
            (2, "us", 20),
            (3, "us", 30),
            (4, "us", 40),
            (5, "us", 50),
        ],
    );
    append_file(
        &table_dir,
        &stage,
        "eu1.parquet",
        "eu",
        &[
            (6, "eu", 60),
            (7, "eu", 70),
            (8, "eu", 80),
            (9, "eu", 90),
            (10, "eu", 100),
        ],
    );

    let (base_snap, us_file, us_pos_1) = locate_row(&table_dir, 1);
    let (_, _, us_pos_2) = locate_row(&table_dir, 2);
    let (_, eu_file, eu_pos_6) = locate_row(&table_dir, 6);

    // DML-A commits a Puffin DV on `us1.parquet` row 0 (id=1).
    let mut del_a = BTreeMap::new();
    del_a.insert(us_file.clone(), vec![us_pos_1]);
    let rep_a = commit_iceberg_dml_location(
        &table_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: del_a,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap();
    assert_eq!(rep_a.dv_files_written, 1);

    // 1. Serializable DML on `eu1.parquet` from stale `base_snap` MUST still fail closed (no
    //    phantom/skew).
    let mut del_eu = BTreeMap::new();
    del_eu.insert(eu_file, vec![eu_pos_6]);
    let ser_err = commit_iceberg_dml_location(
        &table_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: del_eu.clone(),
            conflict_policy: DmlConflictPolicy::Serializable,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap_err();
    assert_eq!(ser_err.code, ErrorCode::CasConflict, "{ser_err}");

    // 2. Disjoint DML on SAME file (`us1.parquet`) and OVERLAPPING row (`us_pos_1`) MUST fail
    //    closed with CasConflict.
    let mut del_same_row = BTreeMap::new();
    del_same_row.insert(us_file.clone(), vec![us_pos_1]);
    let same_err = commit_iceberg_dml_location(
        &table_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: del_same_row,
            conflict_policy: DmlConflictPolicy::Disjoint,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap_err();
    assert_eq!(same_err.code, ErrorCode::CasConflict, "{same_err}");

    // 3. Disjoint DML on DIFFERENT file (`eu1.parquet`) transparently rebases and preserves BOTH
    //    DVs!
    let rep_b = commit_iceberg_dml_location(
        &table_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: del_eu,
            conflict_policy: DmlConflictPolicy::Disjoint,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap();
    assert!(rep_b.committed);
    assert_eq!(rep_b.dv_files_written, 1);
    assert_eq!(read_ids(&table_dir), vec![2, 3, 4, 5, 7, 8, 9, 10]);

    // 4. Disjoint DML on SAME file (`us1.parquet`) and DIFFERENT row (`us_pos_2`) auto-merges into
    //    the Puffin DV bitmap without conflict.
    let mut del_same_file_other_row = BTreeMap::new();
    del_same_file_other_row.insert(us_file, vec![us_pos_2]);
    let rep_c = commit_iceberg_dml_location(
        &table_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: del_same_file_other_row,
            conflict_policy: DmlConflictPolicy::Disjoint,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap();
    assert!(rep_c.committed);
    assert_eq!(rep_c.dv_files_written, 1);
    assert_eq!(read_ids(&table_dir), vec![3, 4, 5, 7, 8, 9, 10]);
}

#[test]
fn optimize_rebases_disjoint_group_and_skips_group_hit_by_concurrent_puffin_dv() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("tbl");
    let stage = dir.path().join("stage");
    std::fs::create_dir_all(&stage).unwrap();
    let creds = StorageCredentials::default();

    // Two groups eligible for compaction: `us` (2 files) and `eu` (2 files).
    append_file(
        &table_dir,
        &stage,
        "us1.parquet",
        "us",
        &[(1, "us", 10), (2, "us", 20)],
    );
    append_file(
        &table_dir,
        &stage,
        "us2.parquet",
        "us",
        &[(3, "us", 30), (4, "us", 40)],
    );
    append_file(
        &table_dir,
        &stage,
        "eu1.parquet",
        "eu",
        &[(5, "eu", 50), (6, "eu", 60)],
    );
    append_file(
        &table_dir,
        &stage,
        "eu2.parquet",
        "eu",
        &[(7, "eu", 70), (8, "eu", 80)],
    );

    let cfg = DataCompactionConfig {
        min_input_files: 2,
        ..Default::default()
    };
    let plan = plan_data_compaction(&table_dir, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 2);
    let (_run, outcomes) = execute_all_groups(&plan, &cfg);

    // Concurrent DML commits a Puffin DV on `eu1.parquet` before OPTIMIZE commits!
    let (base_snap, eu_file, eu_pos) = locate_row(&table_dir, 5);
    let mut del_eu = BTreeMap::new();
    del_eu.insert(eu_file, vec![eu_pos]);
    let dml_rep = commit_iceberg_dml_location(
        &table_dir.to_string_lossy(),
        IcebergDmlRequest {
            deleted_positions: del_eu,
            policy: IcebergDmlPolicy {
                cow_rewrite_ratio: 1.0,
            },
            ..IcebergDmlRequest::new(base_snap)
        },
        &creds,
    )
    .unwrap();
    assert_eq!(dml_rep.dv_files_written, 1);

    // OPTIMIZE commits cleanly: compacts untouched `us` group, skips conflicted `eu` group,
    // preserves DV!
    let report = commit_data_compaction(&plan, outcomes).unwrap();
    assert!(report.committed);
    assert_eq!(report.groups_compacted, 1);
    assert_eq!(report.conflicted_groups.len(), 1);
    assert_eq!(read_ids(&table_dir), vec![1, 2, 3, 4, 6, 7, 8]);
}

#[test]
fn optimize_rejects_clone_replacement_that_removes_a_dv() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    let creds = StorageCredentials::default();
    IcebergTableWriter::write_table_v3(
        &src,
        &schema(),
        &[make_batch(&[(1, "us", 10), (2, "us", 20)])],
        None,
        1024,
        &[],
    )
    .unwrap();
    let (before, file, pos) = locate_row(&src, 1);
    let mut delete = IcebergDmlRequest::new(before);
    delete.policy.cow_rewrite_ratio = 1.0;
    delete.deleted_positions.insert(file, vec![pos]);
    let deleted = commit_iceberg_dml_location(&src.to_string_lossy(), delete, &creds).unwrap();
    assert_eq!(deleted.dv_files_written, 1);

    let clone = |request| {
        goose_lakehouse::clone_iceberg_table(
            &src.to_string_lossy(),
            None,
            &creds,
            &dst.to_string_lossy(),
            &creds,
            request,
        )
        .unwrap()
    };
    clone(goose_lakehouse::IcebergCloneRequest::default());
    assert_eq!(read_ids(&dst), [2]);
    let cfg = DataCompactionConfig {
        force_rewrite_all: true,
        ..Default::default()
    };
    let plan = plan_data_compaction(&dst, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let (_run, outputs) = execute_all_groups(&plan, &cfg);

    clone(goose_lakehouse::IcebergCloneRequest {
        selector: goose_lakehouse::IcebergSnapshotSelector::SnapshotId(before),
        replace: true,
        ..Default::default()
    });
    assert_eq!(read_ids(&dst), [1, 2]);
    let err = commit_data_compaction(&plan, outputs).unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict);
    assert_eq!(read_ids(&dst), [1, 2]);
}

#[test]
fn optimize_rebase_matches_reference_oracle_across_interleaved_dml_and_clone_replace() {
    use std::collections::BTreeSet;

    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    let creds = StorageCredentials::default();
    IcebergTableWriter::write_table_v3(
        &src,
        &schema(),
        &[make_batch(&[(1, "us", 10), (2, "us", 20), (3, "eu", 30)])],
        None,
        1024,
        &[],
    )
    .unwrap();
    // Create an initial source snapshot with row 1 deleted via Puffin DV.
    let (s0, f1, p1) = locate_row(&src, 1);
    let mut del1 = IcebergDmlRequest::new(s0);
    del1.policy.cow_rewrite_ratio = 1.0;
    del1.deleted_positions.insert(f1, vec![p1]);
    let snap_del1 = commit_iceberg_dml_location(&src.to_string_lossy(), del1, &creds)
        .unwrap()
        .new_snapshot_id
        .unwrap();

    let clone_dst = |sid, replace| {
        goose_lakehouse::clone_iceberg_table(
            &src.to_string_lossy(),
            None,
            &creds,
            &dst.to_string_lossy(),
            &creds,
            goose_lakehouse::IcebergCloneRequest {
                selector: goose_lakehouse::IcebergSnapshotSelector::SnapshotId(sid),
                replace,
                ..Default::default()
            },
        )
        .unwrap();
    };
    clone_dst(snap_del1, false);
    let mut oracle: BTreeSet<i64> = [2, 3].into_iter().collect();
    let mut next_id = 10i64;
    let cfg = DataCompactionConfig {
        force_rewrite_all: true,
        ..Default::default()
    };

    for step in 0..16 {
        let plan = plan_data_compaction(&dst, &cfg).unwrap();
        let (_run, outputs) = execute_all_groups(&plan, &cfg);
        match step % 4 {
            0 => {
                // Disjoint append before commit: OPTIMIZE must rebase cleanly without losing rows.
                let id = next_id;
                next_id += 1;
                let s = schema();
                let name = format!("append-{step}.parquet");
                let staged_path = dir.path().join(&name);
                let batch = make_batch(&[(id, "ap", id * 10)]);
                write_parquet_file_with_field_ids(&staged_path, &s, &[1, 2, 3], &[batch], 64)
                    .unwrap();
                let bytes_written = std::fs::metadata(&staged_path).unwrap().len();
                let staged = IcebergStagedFile {
                    staged_path,
                    relative_name: name,
                    partition_values: HashMap::new(),
                    rows_written: 1,
                    bytes_written,
                    remote_uri: None,
                    precomputed_stats: None,
                };
                IcebergTableWriter::commit_parquet_files(
                    &dst,
                    &s,
                    &[],
                    &[staged],
                    IcebergCommitMode::Append,
                    3,
                )
                .unwrap();
                oracle.insert(id);
                let report = commit_data_compaction(&plan, outputs).unwrap();
                assert!(
                    report.committed,
                    "append rebase should commit at step {step}"
                );
            }
            1 => {
                // Intervening DV delete on a live compacted row: OPTIMIZE must not resurrect/drop
                // it.
                if let Some(&victim) = oracle.iter().next() {
                    let (snap, file, pos) = locate_row(&dst, victim);
                    let mut req = IcebergDmlRequest::new(snap);
                    req.policy.cow_rewrite_ratio = 1.0;
                    req.deleted_positions.insert(file, vec![pos]);
                    commit_iceberg_dml_location(&dst.to_string_lossy(), req, &creds).unwrap();
                    oracle.remove(&victim);
                }
                let _ = commit_data_compaction(&plan, outputs);
            }
            2 => {
                // Restore a fresh pre-DV source snapshot via CREATE OR REPLACE CLONE:
                // stale OPTIMIZE built over the DV-deleted state must fail closed.
                let fresh_id = next_id;
                next_id += 1;
                let s = schema();
                let name = format!("src-fresh-{step}.parquet");
                let staged_path = dir.path().join(&name);
                let batch = make_batch(&[(fresh_id, "us", 10), (fresh_id + 1, "us", 20)]);
                next_id += 1;
                write_parquet_file_with_field_ids(&staged_path, &s, &[1, 2, 3], &[batch], 64)
                    .unwrap();
                let bytes_written = std::fs::metadata(&staged_path).unwrap().len();
                let staged = IcebergStagedFile {
                    staged_path,
                    relative_name: name,
                    partition_values: HashMap::new(),
                    rows_written: 2,
                    bytes_written,
                    remote_uri: None,
                    precomputed_stats: None,
                };
                let snap_before_dv = IcebergTableWriter::commit_parquet_files(
                    &src,
                    &s,
                    &[],
                    &[staged],
                    IcebergCommitMode::Overwrite,
                    3,
                )
                .unwrap()
                .snapshot_id;
                let (s_src, f_src, p_src) = locate_row(&src, fresh_id);
                let mut del_src = IcebergDmlRequest::new(s_src);
                del_src.policy.cow_rewrite_ratio = 1.0;
                del_src.deleted_positions.insert(f_src, vec![p_src]);
                let snap_after_dv =
                    commit_iceberg_dml_location(&src.to_string_lossy(), del_src, &creds)
                        .unwrap()
                        .new_snapshot_id
                        .unwrap();

                clone_dst(snap_after_dv, true);
                let plan2 = plan_data_compaction(&dst, &cfg).unwrap();
                let (_run2, outputs2) = execute_all_groups(&plan2, &cfg);
                clone_dst(snap_before_dv, true);
                oracle = [fresh_id, fresh_id + 1].into_iter().collect();
                let err = commit_data_compaction(&plan2, outputs2).unwrap_err();
                assert_eq!(err.code, ErrorCode::CasConflict, "step {step}");
            }
            _ => {
                // Uncontested OPTIMIZE must preserve exact oracle set.
                let _ = commit_data_compaction(&plan, outputs).unwrap();
            }
        }
        let actual: BTreeSet<i64> = read_ids(&dst).into_iter().collect();
        assert_eq!(actual, oracle, "oracle mismatch at step {step}");
    }
}

#[test]
fn pinned_groups_and_cow_workers_need_no_manifest_reads() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host_guard = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("tbl");
    for i in 0..8 {
        append_file(
            &table,
            dir.path(),
            &format!("{i}.parquet"),
            "us",
            &[(2 * i, "us", 0), (2 * i + 1, "us", 1)],
        );
    }
    let cfg = DataCompactionConfig {
        force_rewrite_all: true,
        target_file_size_bytes: 1,
        ..Default::default()
    };
    let plan = plan_data_compaction(&table, &cfg).unwrap();
    assert_eq!(plan.groups.len(), 8);
    let meta = table.join("metadata");
    let avro: Vec<_> = std::fs::read_dir(&meta)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "avro"))
        .collect();
    assert!(!avro.is_empty());
    let hide = || {
        for p in &avro {
            std::fs::rename(p, p.with_extension("hidden")).unwrap();
        }
    };
    let restore = || {
        for p in &avro {
            std::fs::rename(p.with_extension("hidden"), p).unwrap();
        }
    };
    hide();
    let (_run, outcomes) = execute_all_groups(&plan, &cfg);
    restore();
    assert_eq!(outcomes.iter().map(|o| o.rows_written).sum::<u64>(), 16);

    let memory = goose_vector::SinkMemoryReservations {
        target_work_bytes: 1 << 20,
        create: Arc::new(|| Box::new(|_| Ok(()))),
    };
    let locator = IcebergTableSource::open("tbl", &table, None).unwrap();
    let prepare = || {
        let mut positions = IcebergDmlRequest::positions(&memory);
        positions.pin(&locator).unwrap();
        for group in &plan.groups {
            assert!(positions.insert(&group.input_file_paths[0], 0).unwrap());
        }
        positions
    };
    let paths = || {
        std::fs::read_dir(table.join("data"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = paths();
    {
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _budget = goose_vector::ScanByteBudget::default()
            .with_cancellation(cancelled.clone())
            .enter();
        let cancel = |_: usize, run: &(dyn Fn(usize) + Sync)| {
            run(0);
            assert!(paths().len() > before.len());
            cancelled.store(true, std::sync::atomic::Ordering::Release);
        };
        let error = prepare()
            .commit(
                IcebergDmlRequest::new(plan.base_snapshot_id),
                table.to_str().unwrap(),
                None,
                &StorageCredentials::default(),
                &memory,
                (2, &cancel),
            )
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Cancelled);
    }
    assert_eq!(paths(), before);
    let positions = prepare();
    // Deny Avro reads for the entire commit after the locator decode.
    hide();
    let scope = |count: usize, run: &(dyn Fn(usize) + Sync)| {
        assert_eq!(count, 2);
        std::thread::scope(|s| {
            for i in 0..count {
                s.spawn(move || run(i));
            }
        });
    };
    let report = positions
        .commit(
            IcebergDmlRequest::new(plan.base_snapshot_id),
            table.to_str().unwrap(),
            None,
            &StorageCredentials::default(),
            &memory,
            (2, &scope),
        )
        .unwrap();
    restore();
    assert_eq!(report.cow_files_rewritten, 8);
    assert_eq!(
        read_ids(&table),
        (0..8).map(|i| 2 * i + 1).collect::<Vec<_>>()
    );
}
