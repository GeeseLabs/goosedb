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
use goose_io::write_parquet_file;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::IcebergDiffTableSource;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::DIFF_COL_FILE;
use goose_lakehouse::iceberg::DIFF_COL_POS;
use goose_lakehouse::iceberg::DIFF_COL_WEIGHT;
use goose_lakehouse::iceberg::IcebergCommitMode;
use goose_lakehouse::iceberg::IcebergStagedFile;
use goose_lakehouse::iceberg::deletion_vector::write_puffin_deletion_vectors;
use goose_lakehouse::iceberg::manifest::DataFileEntry;
use goose_lakehouse::iceberg::manifest::ManifestEntry;
use goose_lakehouse::iceberg::manifest::ManifestListEntry;
use goose_lakehouse::iceberg::manifest::read_manifest_file;
use goose_lakehouse::iceberg::manifest::read_manifest_list;
use goose_lakehouse::iceberg::manifest::write_manifest_file_with_version;
use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
use goose_lakehouse::iceberg::metadata::IcebergField;
use goose_lakehouse::iceberg::metadata::IcebergSchema;
use goose_lakehouse::iceberg::metadata::IcebergSnapshot;
use goose_lakehouse::iceberg::metadata::path_to_file_uri;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::common::TestDir;

fn sample_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
    ])
}

fn make_batch(schema: &Schema, ids: &[i64], vals: &[i64]) -> RowVector {
    let id_scalars: Vec<ScalarValue> = ids.iter().copied().map(ScalarValue::Int64).collect();
    let val_scalars: Vec<ScalarValue> = vals.iter().copied().map(ScalarValue::Int64).collect();
    RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &id_scalars).unwrap(),
            Vector::from_scalars(&DataType::Int64, &val_scalars).unwrap(),
        ],
    )
    .unwrap()
}

fn stage_parquet(
    dir: &Path,
    name: &str,
    schema: &Schema,
    ids: &[i64],
    vals: &[i64],
    rg_rows: usize,
) -> IcebergStagedFile {
    let batch = make_batch(schema, ids, vals);
    let staged_path = dir.join(name);
    write_parquet_file(&staged_path, schema, &[batch], rg_rows).unwrap();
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

fn load_local_metadata(table_dir: &Path) -> (u64, IcebergTableMetadata) {
    let hint = std::fs::read_to_string(table_dir.join("metadata/version-hint.text")).unwrap();
    let ver: u64 = hint.trim().parse().unwrap();
    let path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    (ver, IcebergTableMetadata::load_from_file(&path).unwrap())
}

fn save_local_metadata(table_dir: &Path, ver: u64, meta: &IcebergTableMetadata) {
    let path = table_dir.join(format!("metadata/v{ver}.metadata.json"));
    std::fs::write(&path, serde_json::to_vec_pretty(meta).unwrap()).unwrap();
    std::fs::write(
        table_dir.join("metadata/version-hint.text"),
        format!("{ver}\n"),
    )
    .unwrap();
}

fn scan_table_rows(src: &dyn TableSource) -> Vec<Vec<ScalarValue>> {
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .unwrap();
    let mut rows = Vec::new();
    for m in &morsels {
        for batch in src.read_morsel(m, 4096).unwrap() {
            for r in 0..batch.num_rows {
                let mut row = Vec::with_capacity(batch.columns.len());
                for c in 0..batch.columns.len() {
                    row.push(batch.column(c).get_scalar(r));
                }
                rows.push(row);
            }
        }
    }
    rows
}

fn snapshot_multiset(table_dir: &Path, snap_id: i64) -> BTreeMap<(i64, i64), i64> {
    let src = IcebergTableSource::open("snap", table_dir, Some(snap_id)).unwrap();
    let mut bag = BTreeMap::new();
    for row in scan_table_rows(&src) {
        let (ScalarValue::Int64(id), ScalarValue::Int64(val)) = (&row[0], &row[1]) else {
            panic!("unexpected row: {row:?}");
        };
        *bag.entry((*id, *val)).or_insert(0) += 1;
    }
    bag
}

fn apply_diff_zset(
    base: &BTreeMap<(i64, i64), i64>,
    diff_rows: &[Vec<ScalarValue>],
) -> BTreeMap<(i64, i64), i64> {
    let mut out = base.clone();
    for row in diff_rows {
        let (
            ScalarValue::Int64(id),
            ScalarValue::Int64(val),
            ScalarValue::Utf8(_file),
            ScalarValue::Int64(pos),
            ScalarValue::Int64(weight),
        ) = (&row[0], &row[1], &row[2], &row[3], &row[4])
        else {
            panic!("unexpected diff row: {row:?}");
        };
        assert!(*pos >= 0, "negative _pos");
        assert!(*weight == 1 || *weight == -1, "unexpected _weight {weight}");
        let entry = out.entry((*id, *val)).or_insert(0);
        *entry += *weight;
        if *entry == 0 {
            out.remove(&(*id, *val));
        }
    }
    out
}

#[test]
fn zset_conservation_across_append_overwrite_and_initial_load() {
    let dir = TestDir::new("iceberg_diff_zset");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();

    // S1: 2 rows
    let f1 = stage_parquet(&staging, "f1.parquet", &schema, &[1, 2], &[10, 20], 1024);
    let r1 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f1],
        IcebergCommitMode::Overwrite,
        3,
    )
    .unwrap();
    // S2: append 3 rows
    let f2 = stage_parquet(
        &staging,
        "f2.parquet",
        &schema,
        &[3, 4, 5],
        &[30, 40, 50],
        1024,
    );
    let r2 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f2],
        IcebergCommitMode::Append,
        3,
    )
    .unwrap();
    // S3: overwrite with 2 rows
    let f3 = stage_parquet(&staging, "f3.parquet", &schema, &[2, 6], &[20, 60], 1024);
    let r3 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f3],
        IcebergCommitMode::Overwrite,
        3,
    )
    .unwrap();

    // Verify schema has trailing (_file, _pos, _weight).
    let d_init =
        IcebergDiffTableSource::open_local("d_init", &table_dir, None, Some(r1.snapshot_id))
            .unwrap();
    let names: Vec<&str> = d_init
        .schema()
        .fields
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    assert_eq!(
        names,
        vec!["id", "val", DIFF_COL_FILE, DIFF_COL_POS, DIFF_COL_WEIGHT]
    );
    let init_rows = scan_table_rows(&d_init);
    assert_eq!(init_rows.len(), 2);
    assert_eq!(
        apply_diff_zset(&BTreeMap::new(), &init_rows),
        snapshot_multiset(&table_dir, r1.snapshot_id)
    );

    // S1 -> S2: reads ONLY S2's added file (footer_reads == 1).
    let d12 = IcebergDiffTableSource::open_local(
        "d12",
        &table_dir,
        Some(r1.snapshot_id),
        Some(r2.snapshot_id),
    )
    .unwrap();
    assert_eq!(d12.added_file_count(), 1);
    assert_eq!(d12.deleted_file_count(), 0);
    assert_eq!(d12.surviving_delta_delete_file_count(), 0);
    let rows12 = scan_table_rows(&d12);
    assert_eq!(d12.footer_reads(), 1);
    assert_eq!(rows12.len(), 3);
    let positions: Vec<i64> = rows12
        .iter()
        .map(|r| match r[3] {
            ScalarValue::Int64(p) => p,
            _ => panic!(),
        })
        .collect();
    assert_eq!(positions, vec![0, 1, 2]);
    assert_eq!(
        apply_diff_zset(&snapshot_multiset(&table_dir, r1.snapshot_id), &rows12),
        snapshot_multiset(&table_dir, r2.snapshot_id)
    );

    // S2 -> S3: overwrite emits 5 deletions + 2 insertions.
    let d23 = IcebergDiffTableSource::open_local(
        "d23",
        &table_dir,
        Some(r2.snapshot_id),
        Some(r3.snapshot_id),
    )
    .unwrap();
    assert_eq!(d23.added_file_count(), 1);
    assert_eq!(d23.deleted_file_count(), 2);
    let rows23 = scan_table_rows(&d23);
    assert_eq!(rows23.len(), 7);
    assert_eq!(
        apply_diff_zset(&snapshot_multiset(&table_dir, r2.snapshot_id), &rows23),
        snapshot_multiset(&table_dir, r3.snapshot_id)
    );

    // S1 -> S3 (multi-hop): exact Z-set conservation.
    let d13 = IcebergDiffTableSource::open_local(
        "d13",
        &table_dir,
        Some(r1.snapshot_id),
        Some(r3.snapshot_id),
    )
    .unwrap();
    let rows13 = scan_table_rows(&d13);
    assert_eq!(
        apply_diff_zset(&snapshot_multiset(&table_dir, r1.snapshot_id), &rows13),
        snapshot_multiset(&table_dir, r3.snapshot_id)
    );

    // S3 -> S3 (identical snapshot): 0 rows, 0 footer reads.
    let d33 = IcebergDiffTableSource::open_local(
        "d33",
        &table_dir,
        Some(r3.snapshot_id),
        Some(r3.snapshot_id),
    )
    .unwrap();
    assert!(scan_table_rows(&d33).is_empty());
    assert_eq!(d33.footer_reads(), 0);
}

#[test]
fn pure_replace_zero_io_and_mixed_append_then_replace_conservation() {
    let dir = TestDir::new("iceberg_diff_replace");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();

    // S1: F1 (1, 2)
    let f1 = stage_parquet(&staging, "f1.parquet", &schema, &[1, 2], &[10, 20], 1024);
    let r1 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f1],
        IcebergCommitMode::Overwrite,
        3,
    )
    .unwrap();
    // S2: append F2 (3, 4)
    let f2 = stage_parquet(&staging, "f2.parquet", &schema, &[3, 4], &[30, 40], 1024);
    let r2 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f2],
        IcebergCommitMode::Append,
        3,
    )
    .unwrap();

    // S3: simulate compaction ("replace") rewriting F1+F2 into single F3 (1, 2, 3, 4).
    let f3 = stage_parquet(
        &staging,
        "f3.parquet",
        &schema,
        &[1, 2, 3, 4],
        &[10, 20, 30, 40],
        1024,
    );
    let r3 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f3],
        IcebergCommitMode::Overwrite,
        3,
    )
    .unwrap();
    // Mark S3's operation as "replace" (identical to Iceberg OPTIMIZE compaction output).
    let (ver, mut meta) = load_local_metadata(&table_dir);
    meta.snapshots
        .last_mut()
        .unwrap()
        .summary
        .insert("operation".into(), "replace".into());
    save_local_metadata(&table_dir, ver, &meta);

    // 1. S2 -> S3 is a pure replace: 0 rows, 0 data-file footer reads!
    let d23 = IcebergDiffTableSource::open_local(
        "d23",
        &table_dir,
        Some(r2.snapshot_id),
        Some(r3.snapshot_id),
    )
    .unwrap();
    assert!(d23.is_pure_replace());
    assert_eq!(d23.operations(), &["replace".to_owned()]);
    assert!(scan_table_rows(&d23).is_empty());
    assert_eq!(d23.footer_reads(), 0);

    // 2. S1 -> S3 is mixed ["append", "replace"]: MUST NOT skip; emits F1 (-1) + F3 (+1) so
    // rows(S1) + diff(S1, S3) == rows(S3)!
    let d13 = IcebergDiffTableSource::open_local(
        "d13",
        &table_dir,
        Some(r1.snapshot_id),
        Some(r3.snapshot_id),
    )
    .unwrap();
    assert!(!d13.is_pure_replace());
    assert_eq!(
        d13.operations(),
        &["append".to_owned(), "replace".to_owned()]
    );
    let rows13 = scan_table_rows(&d13);
    assert_eq!(rows13.len(), 6);
    assert_eq!(
        apply_diff_zset(&snapshot_multiset(&table_dir, r1.snapshot_id), &rows13),
        snapshot_multiset(&table_dir, r3.snapshot_id)
    );
}

#[test]
fn surviving_file_puffin_dv_delta_prunes_disjoint_rgs_and_rejects_non_monotonic() {
    let dir = TestDir::new("iceberg_diff_dv_delta");
    let table_dir = dir.path().join("tbl");
    let schema = sample_schema();
    let ids: Vec<i64> = (0..300).collect();
    let vals: Vec<i64> = (0..300).map(|i| i * 10).collect();
    let batch = make_batch(&schema, &ids, &vals);

    // S1: 1 data file with 3 row groups of 100 rows each, v3 Puffin DV deleting {5, 10} (RG 0).
    IcebergTableWriter::write_table_v3(
        &table_dir,
        &schema,
        &[batch],
        None,
        100,
        &[(0, vec![5, 10])],
    )
    .unwrap();
    let (v1, mut meta) = load_local_metadata(&table_dir);
    let s1 = meta.current_snapshot_id.unwrap();
    let s1_snap = meta.resolve_snapshot(None).unwrap().unwrap().clone();
    let s1_mlist = read_manifest_list(
        &table_dir.join(
            s1_snap
                .manifest_list
                .strip_prefix(&format!("{}/", meta.location))
                .unwrap(),
        ),
    )
    .unwrap();
    let data_manifest_entry = s1_mlist.iter().find(|m| m.content == 0).unwrap().clone();

    // Find the committed data file URI from the data manifest.
    let data_manifest_rel = data_manifest_entry
        .manifest_path
        .strip_prefix(&format!("{}/", meta.location))
        .unwrap();
    let data_entries = read_manifest_file(&table_dir.join(data_manifest_rel)).unwrap();
    let data_file_entry = &data_entries[0].data_file;

    // Helper to append a new snapshot with an updated Puffin DV on the same surviving data file.
    let append_dv_snapshot = |meta: &mut IcebergTableMetadata,
                              ver: u64,
                              new_snap_id: i64,
                              parent_id: i64,
                              seq: i64,
                              dv_positions: &[u64]| {
        let dv_rel = format!("data/dv-snap-{new_snap_id}.puffin");
        let dv_path = table_dir.join(&dv_rel);
        let dv_uri = format!("{}/{dv_rel}", meta.location);
        let written = write_puffin_deletion_vectors(
            &dv_path,
            new_snap_id,
            seq,
            &[(data_file_entry.file_path.clone(), dv_positions.to_vec())],
        )
        .unwrap();
        let dv_len = std::fs::metadata(&dv_path).unwrap().len() as i64;
        let del_entry = ManifestEntry {
            status: 1,
            snapshot_id: Some(new_snap_id),
            sequence_number: Some(seq),
            file_sequence_number: Some(seq),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 1,
                file_path: dv_uri,
                file_format: "PUFFIN".into(),
                partition: HashMap::new(),
                record_count: written[0].cardinality as i64,
                file_size_in_bytes: dv_len,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                split_offsets: Vec::new(),
                equality_ids: Vec::new(),
                referenced_data_file: Some(data_file_entry.file_path.clone()),
                content_offset: Some(written[0].content_offset),
                content_size_in_bytes: Some(written[0].content_size_in_bytes),
            },
        };
        let del_manifest_rel = format!("metadata/snap-{new_snap_id}-del.avro");
        let del_manifest_path = table_dir.join(&del_manifest_rel);
        write_manifest_file_with_version(
            &del_manifest_path,
            meta.current_schema().unwrap(),
            None,
            &[del_entry],
            3,
        )
        .unwrap();
        let del_manifest_len = std::fs::metadata(&del_manifest_path).unwrap().len() as i64;
        let del_ml_entry = ManifestListEntry {
            manifest_path: format!("{}/{del_manifest_rel}", meta.location),
            manifest_length: del_manifest_len,
            partition_spec_id: 0,
            content: 1,
            sequence_number: seq,
            min_sequence_number: seq,
            added_snapshot_id: new_snap_id,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(dv_positions.len() as i64),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            first_row_id: None,
        };
        let ml_rel = format!("metadata/snap-{new_snap_id}-mlist.avro");
        let ml_path = table_dir.join(&ml_rel);
        write_manifest_list_with_meta(
            &ml_path,
            &[data_manifest_entry.clone(), del_ml_entry],
            3,
            new_snap_id,
            Some(parent_id),
            seq,
        )
        .unwrap();
        let mut summary = std::collections::BTreeMap::new();
        summary.insert("operation".into(), "delete".into());
        meta.last_sequence_number = seq;
        meta.current_snapshot_id = Some(new_snap_id);
        meta.snapshots.push(IcebergSnapshot {
            snapshot_id: new_snap_id,
            parent_snapshot_id: Some(parent_id),
            sequence_number: seq.try_into().unwrap(),
            timestamp_ms: meta.last_updated_ms + seq * 1000,
            manifest_list: format!("{}/{ml_rel}", meta.location),
            schema_id: Some(meta.current_schema_id),
            summary,
            first_row_id: None,
            added_rows: Some(0),
        });
        save_local_metadata(&table_dir, ver, meta);
    };

    // S2: DV grows from {5, 10} to {5, 10, 250, 251} (new deletes ONLY in RG 2 [200..300)).
    let s2 = s1 + 10;
    append_dv_snapshot(&mut meta, v1 + 1, s2, s1, 2, &[5, 10, 250, 251]);

    let d12 = IcebergDiffTableSource::open_local("d12", &table_dir, Some(s1), Some(s2)).unwrap();
    assert_eq!(d12.added_file_count(), 0);
    assert_eq!(d12.deleted_file_count(), 0);
    assert_eq!(d12.surviving_delta_delete_file_count(), 1);

    let (morsels, plan_stats) = d12
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .unwrap();
    assert_eq!(plan_stats.total_row_groups, 3);
    assert_eq!(
        plan_stats.pruned_row_groups, 2,
        "RG 0 and RG 1 disjoint from del_delta={{250, 251}} must be pruned without reading"
    );
    assert_eq!(morsels.len(), 1);

    let rows12 = scan_table_rows(&d12);
    assert_eq!(rows12.len(), 2);
    let emitted: Vec<(i64, i64, i64, i64)> = rows12
        .iter()
        .map(|r| match (&r[0], &r[1], &r[3], &r[4]) {
            (
                ScalarValue::Int64(id),
                ScalarValue::Int64(val),
                ScalarValue::Int64(pos),
                ScalarValue::Int64(w),
            ) => (*id, *val, *pos, *w),
            _ => panic!("unexpected row: {r:?}"),
        })
        .collect();
    assert_eq!(emitted, vec![(250, 2500, 250, -1), (251, 2510, 251, -1)]);
    assert_eq!(
        apply_diff_zset(&snapshot_multiset(&table_dir, s1), &rows12),
        snapshot_multiset(&table_dir, s2)
    );

    // Verify `keep_positions` combined with data-column filter (`id > 250`) + virtual filter
    // (`_weight = -1`) returns only row 251 without misalignment or panic.
    let filter_exprs = vec![
        goose_ir::binary(
            goose_ir::col("id"),
            goose_ir::BinaryOp::Gt,
            goose_ir::lit(250_i64),
        ),
        goose_ir::binary(
            goose_ir::col(DIFF_COL_WEIGHT),
            goose_ir::BinaryOp::Eq,
            goose_ir::lit(-1_i64),
        ),
    ];
    let (filt_morsels, _) = d12
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter_exprs, 64))
        .unwrap();
    let mut filt_rows = Vec::new();
    for m in &filt_morsels {
        for b in d12.read_morsel(m, 64).unwrap() {
            for r in 0..b.num_rows {
                filt_rows.push((b.column(0).get_scalar(r), b.column(3).get_scalar(r)));
            }
        }
    }
    assert_eq!(
        filt_rows,
        vec![(ScalarValue::Int64(251), ScalarValue::Int64(251))]
    );

    // S3: non-monotonic delete (drops row 5 from DV -> {10, 250, 251}) MUST fail closed!
    let s3 = s2 + 10;
    append_dv_snapshot(&mut meta, v1 + 2, s3, s2, 3, &[10, 250, 251]);
    let err = IcebergDiffTableSource::open_local("d23_bad", &table_dir, Some(s2), Some(s3))
        .err()
        .expect("non-monotonic position delete must fail closed");
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn cross_snapshot_schema_evolution_by_field_id_and_incompatible_fail_closed() {
    let dir = TestDir::new("iceberg_diff_schema_evo");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(table_dir.join("data")).unwrap();
    std::fs::create_dir_all(table_dir.join("metadata")).unwrap();
    let table_uri = path_to_file_uri(&table_dir).unwrap();

    // Schema 0 (S1): id:Int64(1), score:Int32(2), legacy:Utf8(3)
    let schema0_ir = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("score", DataType::Int32, false),
        Field::new("legacy", DataType::Utf8, true),
    ]);
    let schema0_ice = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_id: 0,
        schema_type: "struct".into(),
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "long".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "score".into(),
                required: true,
                ty: "int".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 3,
                name: "legacy".into(),
                required: false,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let f1_path = table_dir.join("data/f1.parquet");
    let b1 = RowVector::new(
        Arc::new(schema0_ir.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(42)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("old".into())]).unwrap(),
        ],
    )
    .unwrap();
    write_parquet_file_with_field_ids(&f1_path, &schema0_ir, &[1, 2, 3], &[b1], 1024).unwrap();

    // Schema 1 (S2): id:Int64(1), points:Int64(2) [renamed & promoted], tag:Utf8(4) [added];
    // legacy(3) dropped!
    let schema1_ir = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("points", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, true),
    ]);
    let schema1_ice = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_id: 1,
        schema_type: "struct".into(),
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "long".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "points".into(),
                required: true,
                ty: "long".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 4,
                name: "tag".into(),
                required: false,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let f2_path = table_dir.join("data/f2.parquet");
    let b2 = RowVector::new(
        Arc::new(schema1_ir.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(2)]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(99)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("new".into())]).unwrap(),
        ],
    )
    .unwrap();
    write_parquet_file_with_field_ids(&f2_path, &schema1_ir, &[1, 2, 4], &[b2], 1024).unwrap();

    // Schema 2 (S3): incompatible change on field_id=2 (Int64 -> Utf8).
    let schema2_ice = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_id: 2,
        schema_type: "struct".into(),
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "long".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "points".into(),
                required: true,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };

    let write_snap = |snap_id: i64,
                      parent_id: Option<i64>,
                      seq: i64,
                      ice_schema: &IcebergSchema,
                      file_rel: &str,
                      file_path: &Path|
     -> IcebergSnapshot {
        let len = std::fs::metadata(file_path).unwrap().len() as i64;
        let entry = ManifestEntry {
            status: 1,
            snapshot_id: Some(snap_id),
            sequence_number: Some(seq),
            file_sequence_number: Some(seq),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: format!("{table_uri}/{file_rel}"),
                file_format: "PARQUET".into(),
                partition: HashMap::new(),
                record_count: 1,
                file_size_in_bytes: len,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                split_offsets: Vec::new(),
                equality_ids: Vec::new(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        };
        let m_rel = format!("metadata/snap-{snap_id}-m.avro");
        let m_path = table_dir.join(&m_rel);
        write_manifest_file_with_version(&m_path, ice_schema, None, &[entry], 2).unwrap();
        let ml_rel = format!("metadata/snap-{snap_id}-ml.avro");
        let ml_path = table_dir.join(&ml_rel);
        let ml_entry = ManifestListEntry {
            manifest_path: format!("{table_uri}/{m_rel}"),
            manifest_length: std::fs::metadata(&m_path).unwrap().len() as i64,
            partition_spec_id: 0,
            content: 0,
            sequence_number: seq,
            min_sequence_number: seq,
            added_snapshot_id: snap_id,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            first_row_id: None,
        };
        write_manifest_list_with_meta(&ml_path, &[ml_entry], 2, snap_id, parent_id, seq).unwrap();
        let mut summary = std::collections::BTreeMap::new();
        summary.insert("operation".into(), "overwrite".into());
        IcebergSnapshot {
            snapshot_id: snap_id,
            parent_snapshot_id: parent_id,
            sequence_number: seq.try_into().unwrap(),
            timestamp_ms: 1_700_000_000_000 + seq * 1000,
            manifest_list: format!("{table_uri}/{ml_rel}"),
            schema_id: Some(ice_schema.schema_id),
            summary,
            first_row_id: None,
            added_rows: None,
        }
    };

    let s1 = write_snap(101, None, 1, &schema0_ice, "data/f1.parquet", &f1_path);
    let s2 = write_snap(102, Some(101), 2, &schema1_ice, "data/f2.parquet", &f2_path);
    let s3_ml_rel = "metadata/snap-103-ml.avro";
    write_manifest_list_with_meta(&table_dir.join(s3_ml_rel), &[], 2, 103, Some(102), 3).unwrap();
    let s3 = IcebergSnapshot {
        snapshot_id: 103,
        parent_snapshot_id: Some(102),
        sequence_number: 3,
        timestamp_ms: 1_700_000_003_000,
        manifest_list: format!("{table_uri}/{s3_ml_rel}"),
        schema_id: Some(2),
        summary: std::collections::BTreeMap::from([("operation".into(), "overwrite".into())]),
        first_row_id: None,
        added_rows: None,
    };

    let meta = IcebergTableMetadata {
        format_version: 2,
        table_uuid: "00000000-0000-4000-8000-000000000001".into(),
        location: table_uri,
        last_sequence_number: 3,
        last_updated_ms: 1_700_000_003_000,
        last_column_id: 4,
        current_schema_id: 1,
        schemas: vec![schema0_ice, schema1_ice, schema2_ice],
        default_spec_id: 0,
        partition_specs: vec![goose_lakehouse::iceberg::metadata::PartitionSpec {
            spec_id: 0,
            fields: vec![],
        }],
        properties: HashMap::new(),
        current_snapshot_id: Some(102),
        snapshots: vec![s1, s2, s3],
        next_row_id: None,
        extra: HashMap::new(),
    };
    save_local_metadata(&table_dir, 1, &meta);

    // S1 -> S2: resolves deleted f1 against S2 schema by field_id: score(Int32)->points(Int64),
    // legacy dropped, tag=NULL.
    let d12 =
        IcebergDiffTableSource::open_local("evo12", &table_dir, Some(101), Some(102)).unwrap();
    let mut rows = scan_table_rows(&d12);
    rows.sort_by_key(|r| match r[0] {
        ScalarValue::Int64(id) => id,
        _ => panic!(),
    });
    assert_eq!(rows.len(), 2);
    // Deleted row from f1: (id=1, points=42, tag=NULL, _pos=0, _weight=-1)
    assert_eq!(rows[0][0], ScalarValue::Int64(1));
    assert_eq!(rows[0][1], ScalarValue::Int64(42));
    assert_eq!(rows[0][2], ScalarValue::Null(DataType::Utf8));
    assert_eq!(rows[0][4], ScalarValue::Int64(0));
    assert_eq!(rows[0][5], ScalarValue::Int64(-1));
    // Added row from f2: (id=2, points=99, tag="new", _pos=0, _weight=+1)
    assert_eq!(rows[1][0], ScalarValue::Int64(2));
    assert_eq!(rows[1][1], ScalarValue::Int64(99));
    assert_eq!(rows[1][2], ScalarValue::Utf8("new".into()));
    assert_eq!(rows[1][4], ScalarValue::Int64(0));
    assert_eq!(rows[1][5], ScalarValue::Int64(1));

    // S2 -> S3: incompatible field_id=2 change (Int64 -> Utf8) MUST fail closed on planning!
    let d23 =
        IcebergDiffTableSource::open_local("evo23", &table_dir, Some(102), Some(103)).unwrap();
    let err = d23
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .expect_err("incompatible cross-snapshot field_id type change must fail closed");
    assert_ne!(err.code, ErrorCode::Internal);
}

#[test]
fn fail_closed_non_ancestor_expired_equality_delete_and_column_collision() {
    let dir = TestDir::new("iceberg_diff_fail_closed");
    let staging = dir.path().join("staging");
    let table_dir = dir.path().join("tbl");
    std::fs::create_dir_all(&staging).unwrap();
    let schema = sample_schema();

    let f1 = stage_parquet(&staging, "f1.parquet", &schema, &[1], &[10], 1024);
    let r1 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f1],
        IcebergCommitMode::Overwrite,
        3,
    )
    .unwrap();
    let f2 = stage_parquet(&staging, "f2.parquet", &schema, &[2], &[20], 1024);
    let r2 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f2],
        IcebergCommitMode::Append,
        3,
    )
    .unwrap();
    let f3 = stage_parquet(&staging, "f3.parquet", &schema, &[3], &[30], 1024);
    let r3 = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[f3],
        IcebergCommitMode::Append,
        3,
    )
    .unwrap();

    // 1. Reversed (non-ancestor) order fails closed.
    let rev_err = IcebergDiffTableSource::open_local(
        "rev",
        &table_dir,
        Some(r2.snapshot_id),
        Some(r1.snapshot_id),
    )
    .err()
    .unwrap();
    assert_eq!(rev_err.code, ErrorCode::InvalidSql);

    // 2. Missing intermediate ancestor (S2 expired) fails closed.
    let (ver, mut meta) = load_local_metadata(&table_dir);
    let orig_meta = meta.clone();
    meta.snapshots.retain(|s| s.snapshot_id != r2.snapshot_id);
    save_local_metadata(&table_dir, ver, &meta);
    let exp_err = IcebergDiffTableSource::open_local(
        "expired",
        &table_dir,
        Some(r1.snapshot_id),
        Some(r3.snapshot_id),
    )
    .err()
    .unwrap();
    assert_eq!(exp_err.code, ErrorCode::InvalidSql);
    save_local_metadata(&table_dir, ver, &orig_meta);

    // 3. Reserved virtual column collision (_weight / _file / _pos) fails closed.
    for (idx, col_name) in ["_file", "_pos", "_weight", "_WEIGHT"]
        .into_iter()
        .enumerate()
    {
        let col_dir = dir.path().join(format!("collision_{idx}_{col_name}"));
        let bad_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(col_name, DataType::Int64, false),
        ]);
        let f = stage_parquet(
            &staging,
            &format!("{idx}_{col_name}.parquet"),
            &bad_schema,
            &[1],
            &[2],
            1024,
        );
        IcebergTableWriter::commit_parquet_files(
            &col_dir,
            &bad_schema,
            &[],
            &[f],
            IcebergCommitMode::Overwrite,
            3,
        )
        .unwrap();
        let err = IcebergDiffTableSource::open_local("col", &col_dir, None, None)
            .err()
            .unwrap();
        assert_eq!(err.code, ErrorCode::InvalidSql, "column {col_name}");
    }

    // 4. Live equality delete file (content == 2) fails closed.
    let eq_dir = dir.path().join("eq_tbl");
    let f_eq_data = stage_parquet(
        &staging,
        "eq_data.parquet",
        &schema,
        &[1, 2],
        &[10, 20],
        1024,
    );
    IcebergTableWriter::commit_parquet_files(
        &eq_dir,
        &schema,
        &[],
        &[f_eq_data],
        IcebergCommitMode::Overwrite,
        2,
    )
    .unwrap();
    let (eq_ver, mut eq_meta) = load_local_metadata(&eq_dir);
    let eq_snap = eq_meta.snapshots.last().unwrap().clone();
    let eq_ml_rel = eq_snap
        .manifest_list
        .strip_prefix(&format!("{}/", eq_meta.location))
        .unwrap();
    let mut eq_mlist = read_manifest_list(&eq_dir.join(eq_ml_rel)).unwrap();
    let eq_file_rel = "data/eq-del.parquet";
    let eq_file_path = eq_dir.join(eq_file_rel);
    let eq_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let eq_batch = RowVector::new(
        Arc::new(eq_schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap()],
    )
    .unwrap();
    write_parquet_file_with_field_ids(&eq_file_path, &eq_schema, &[1], &[eq_batch], 1024).unwrap();
    let eq_del_entry = ManifestEntry {
        status: 1,
        snapshot_id: Some(eq_snap.snapshot_id),
        sequence_number: Some(2),
        file_sequence_number: Some(2),
        first_row_id: None,
        data_file: DataFileEntry {
            content: 2,
            file_path: format!("{}/{eq_file_rel}", eq_meta.location),
            file_format: "PARQUET".into(),
            partition: HashMap::new(),
            record_count: 1,
            file_size_in_bytes: std::fs::metadata(&eq_file_path).unwrap().len() as i64,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: vec![1],
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    };
    let eq_m_rel = "metadata/eq-del-manifest.avro";
    let eq_m_path = eq_dir.join(eq_m_rel);
    write_manifest_file_with_version(
        &eq_m_path,
        eq_meta.current_schema().unwrap(),
        None,
        &[eq_del_entry],
        2,
    )
    .unwrap();
    eq_mlist.push(ManifestListEntry {
        manifest_path: format!("{}/{eq_m_rel}", eq_meta.location),
        manifest_length: std::fs::metadata(&eq_m_path).unwrap().len() as i64,
        partition_spec_id: 0,
        content: 1,
        sequence_number: 2,
        min_sequence_number: 2,
        added_snapshot_id: eq_snap.snapshot_id,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(1),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: None,
        first_row_id: None,
    });
    write_manifest_list_with_meta(
        &eq_dir.join(eq_ml_rel),
        &eq_mlist,
        2,
        eq_snap.snapshot_id,
        None,
        2,
    )
    .unwrap();
    eq_meta.last_sequence_number = 2;
    save_local_metadata(&eq_dir, eq_ver, &eq_meta);

    let eq_err = IcebergDiffTableSource::open_local("eq", &eq_dir, None, Some(eq_snap.snapshot_id))
        .err()
        .expect("equality delete files must fail closed");
    assert_eq!(eq_err.code, ErrorCode::InvalidSql);
}

#[test]
fn goose_format_data_files_diff_scan() {
    use goose_lakehouse::SinkConfig;
    use goose_lakehouse::SinkFormat;
    use goose_lakehouse::SinkWriteMode;
    use goose_lakehouse::commit_sink;
    use goose_lakehouse::iceberg::metadata::IcebergDataFormat;
    use goose_lakehouse::sink::DriverSinkWriter;

    let dir = TestDir::new("iceberg_diff_goose_fmt");
    let table_dir = dir.path().join("tbl");
    let schema = sample_schema();

    let commit_goose_batch = |mode: SinkWriteMode, ids: &[i64], vals: &[i64]| -> i64 {
        let mut cfg =
            SinkConfig::new(&table_dir).with_iceberg_data_format(IcebergDataFormat::Goose);
        cfg.format = SinkFormat::Iceberg;
        cfg.write_mode = mode;
        let run_id = goose_io::new_run_id();
        let stage_dir = goose_lakehouse::sink::staging_dir_for(&table_dir, &run_id);
        let mut writer =
            DriverSinkWriter::new(cfg.clone(), schema.clone(), &stage_dir, 0, 0).unwrap();
        writer.write_batch(&make_batch(&schema, ids, vals)).unwrap();
        let outcome = writer.finish().unwrap();
        commit_sink(&cfg, &schema, vec![outcome])
            .unwrap()
            .snapshot_id
            .unwrap()
    };

    let s1 = commit_goose_batch(SinkWriteMode::Overwrite, &[1, 2], &[10, 20]);
    let s2 = commit_goose_batch(SinkWriteMode::Append, &[3, 4], &[30, 40]);

    let d12 =
        IcebergDiffTableSource::open_local("goose_d12", &table_dir, Some(s1), Some(s2)).unwrap();
    let rows12 = scan_table_rows(&d12);
    assert_eq!(rows12.len(), 2);
    assert_eq!(
        apply_diff_zset(&snapshot_multiset(&table_dir, s1), &rows12),
        snapshot_multiset(&table_dir, s2)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_s3_diff_reads_zero_unchanged_data_files() {
    use std::net::SocketAddr;

    use goose_io::credentials::StorageCredentials;
    use goose_lakehouse::SinkWriteMode;

    use crate::remote_storage::mock_s3;
    use crate::remote_storage::mock_s3::MockS3Server;

    const BUCKET: &str = "diff-bucket";
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let state_bg = Arc::clone(&state);

    tokio::task::spawn_blocking(move || {
        let s3_creds = |s3_addr: SocketAddr| {
            let mut cfg = HashMap::new();
            cfg.insert("s3.endpoint".into(), format!("http://{s3_addr}"));
            cfg.insert("s3.region".into(), "us-east-1".into());
            cfg.insert("s3.access-key-id".into(), "ak".into());
            cfg.insert("s3.secret-access-key".into(), "sk".into());
            cfg.insert("s3.path-style-access".into(), "true".into());
            StorageCredentials::from_properties(format!("s3://{BUCKET}"), cfg).unwrap()
        };
        let dir = TestDir::new("iceberg_diff_s3");
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).unwrap();
        let creds = s3_creds(addr);
        let schema = sample_schema();
        let location = format!("s3://{BUCKET}/events");

        // S1: 5 unchanged data files (10 rows total).
        let base_files: Vec<IcebergStagedFile> = (0..5)
            .map(|i| {
                stage_parquet(
                    &staging,
                    &format!("base-{i}.parquet"),
                    &schema,
                    &[i * 2, i * 2 + 1],
                    &[i * 20, i * 20 + 10],
                    1024,
                )
            })
            .collect();
        let r1 = IcebergTableWriter::commit_parquet_files_location(
            &location,
            &schema,
            &[],
            &base_files,
            SinkWriteMode::Overwrite,
            3,
            &creds,
        )
        .unwrap();

        // S2: append 1 new file (2 rows).
        let delta_file = stage_parquet(
            &staging,
            "delta.parquet",
            &schema,
            &[100, 101],
            &[1, 2],
            1024,
        );
        let r2 = IcebergTableWriter::commit_parquet_files_location(
            &location,
            &schema,
            &[],
            &[delta_file],
            SinkWriteMode::Append,
            3,
            &creds,
        )
        .unwrap();

        state_bg.clear_get_log();
        let diff = IcebergDiffTableSource::open_location(
            "s3_diff",
            &location,
            Some(r1.snapshot_id),
            Some(r2.snapshot_id),
            creds,
        )
        .unwrap();
        assert_eq!(diff.added_file_count(), 1);
        assert_eq!(diff.deleted_file_count(), 0);
        let rows = scan_table_rows(&diff);
        assert_eq!(rows.len(), 2);

        let gets = state_bg.recorded_gets();
        assert!(
            !gets.iter().any(|k| k.contains("base-")),
            "S3 diff scan must never GET unchanged S1 data files; got: {gets:?}"
        );
        assert!(
            gets.iter().any(|k| k.contains("delta.parquet")),
            "S3 diff scan must read the added delta file; got: {gets:?}"
        );
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}
