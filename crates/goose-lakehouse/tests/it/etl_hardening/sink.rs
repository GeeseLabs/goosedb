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

use goose_io::new_run_id;
use goose_io::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::parse_date32;
use goose_lakehouse::*;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;

use crate::common::TestDir;
use crate::common::sample_batch;

#[test]
fn test_sink_file_rolling_hive_partitions_append_and_error_cleanup() {
    let dir = TestDir::new("sink_parquet_hive");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d_year", DataType::Int32, true),
        Field::new("payload", DataType::Utf8, false),
    ]);

    let make_batch = |start: i64, count: usize, year: Option<i32>| -> RowVector {
        let ids: Vec<ScalarValue> = (0..count)
            .map(|i| ScalarValue::Int64(start + i as i64))
            .collect();
        let years: Vec<ScalarValue> = vec![
            year.map(ScalarValue::Int32)
                .unwrap_or(ScalarValue::Null(DataType::Int32));
            count
        ];
        let payloads: Vec<ScalarValue> = (0..count)
            .map(|i| {
                ScalarValue::Utf8(format!("payload_record_{:08}_extra_data", start + i as i64))
            })
            .collect();
        RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                Vector::from_scalars(&DataType::Int32, &years).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &payloads).unwrap(),
            ],
        )
        .unwrap()
    };

    // 1. Hive PARTITION BY (d_year) + small max_file_size_bytes triggering file rolling
    let hive_target = dir.join("hive_out");
    let run1 = new_run_id();
    let stage1 = staging_dir_for(&hive_target, &run1);
    let mut cfg = SinkConfig::new(&hive_target);
    cfg.partition_by = vec!["d_year".to_string()];
    cfg.max_file_size_bytes = 8 * 1024; // small limit to exercise rolling

    let mut d0 = DriverSinkWriter::new(cfg.clone(), schema.clone(), &stage1, 0, 0).unwrap();
    let mut d1 = DriverSinkWriter::new(cfg.clone(), schema.clone(), &stage1, 0, 1).unwrap();
    // Write multiple batches across years 1993, 1994, and NULL
    for c in 0..4 {
        d0.write_batch(&make_batch(c * 200, 200, Some(1993)))
            .unwrap();
        d1.write_batch(&make_batch(10_000 + c * 200, 200, Some(1994)))
            .unwrap();
    }
    // Test selection vector filtering on DriverSinkWriter::write_batch
    let mut null_batch = make_batch(20_000, 10, None);
    null_batch.selection = Some(goose_vector::SelectivityVector::from_bitmap(
        goose_vector::Bitmap::from_bools(&[
            true, false, true, false, false, false, false, false, false, false,
        ]),
    ));
    d1.write_batch(&null_batch).unwrap();

    let o0 = d0.finish().unwrap();
    let o1 = d1.finish().unwrap();
    // Wire JSON codec round-trip check
    let encoded_outcomes = encode_driver_outcomes_json(&[o0, o1]).unwrap();
    let decoded_outcomes = decode_driver_outcomes_json(&encoded_outcomes).unwrap();

    let summary = commit_sink(&cfg, &schema, decoded_outcomes).unwrap();
    assert_eq!(summary.rows_written, 1_602);
    assert!(
        summary.files_written >= 4,
        "expected file rolling, got {}",
        summary.files_written
    );
    assert!(!stage1.exists(), "staging dir must be cleaned up on commit");

    let sum_json = encode_sink_commit_summary_json(&summary).unwrap();
    let sum_rt = decode_sink_commit_summary_json(&sum_json).unwrap();
    assert_eq!(sum_rt.rows_written, 1_602);

    // Verify Hive subdirs exist including __HIVE_DEFAULT_PARTITION__
    assert!(hive_target.join("d_year=1993").is_dir());
    assert!(hive_target.join("d_year=1994").is_dir());
    assert!(
        hive_target
            .join("d_year=__HIVE_DEFAULT_PARTITION__")
            .is_dir()
    );

    // Discover and query via ParquetTableSource (verifying partition pruning!)
    let files = discover_parquet_files(&hive_target).unwrap();
    assert_eq!(files.len() as u64, summary.files_written);
    let src = ParquetTableSource::open("hive", files).unwrap();
    assert_eq!(
        src.estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(1_602)
    );
    let (m93, stats93) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[col("d_year").eq(lit(1993_i32))],
            1024,
        ))
        .unwrap();
    assert!(stats93.pruned_files > 0);
    let rows93: usize = m93
        .iter()
        .flat_map(|m| src.read_morsel(m, 256).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(rows93, 800);

    // 2. Append into existing Hive directory -> unique run_id filenames never collide
    let run2 = new_run_id();
    let stage2 = staging_dir_for(&hive_target, &run2);
    let mut append_cfg = cfg.clone();
    append_cfg.write_mode = SinkWriteMode::Append;
    let mut d_app =
        DriverSinkWriter::new(append_cfg.clone(), schema.clone(), &stage2, 0, 0).unwrap();
    d_app
        .write_batch(&make_batch(30_000, 150, Some(1993)))
        .unwrap();
    let o_app = d_app.finish().unwrap();
    let app_sum = commit_sink(&append_cfg, &schema, vec![o_app]).unwrap();
    assert_eq!(app_sum.rows_written, 150);
    assert!(!stage2.exists());

    let files_after = discover_parquet_files(&hive_target).unwrap();
    let src_after = ParquetTableSource::open("hive_after", files_after).unwrap();
    assert_eq!(
        src_after
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(1_752)
    );

    // 3. ErrorIfExists must fail AND clean up its staging directory without touching target
    let run3 = new_run_id();
    let stage3 = staging_dir_for(&hive_target, &run3);
    let mut err_cfg = cfg.clone();
    err_cfg.write_mode = SinkWriteMode::ErrorIfExists;
    let mut d_err = DriverSinkWriter::new(err_cfg.clone(), schema.clone(), &stage3, 0, 0).unwrap();
    d_err
        .write_batch(&make_batch(40_000, 50, Some(1995)))
        .unwrap();
    let o_err = d_err.finish().unwrap();
    assert!(stage3.exists());
    assert!(commit_sink(&err_cfg, &schema, vec![o_err]).is_err());
    assert!(
        !stage3.exists(),
        "staging dir must be cleaned up on ErrorIfExists failure"
    );
    assert!(!hive_target.join("d_year=1995").exists());

    // 4. Single-file .parquet target (including 0-row case)
    let single_path = dir.join("single_empty.parquet");
    let single_cfg = SinkConfig::new(&single_path);
    let single_sum = commit_sink(&single_cfg, &schema, vec![]).unwrap();
    assert_eq!(single_sum.rows_written, 0);
    assert_eq!(single_sum.files_written, 1);
    let single_src = ParquetTableSource::open("single_empty", vec![single_path]).unwrap();
    assert_eq!(
        single_src
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(0)
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_iceberg_v3_sink_overwrite_append_timetravel_and_deletion_vectors() {
    let dir = TestDir::new("iceberg_v3_sink");
    let table_dir = dir.join("orders_iceberg");
    let (schema, b1) = sample_batch(0, 300, "1993-04-10", true);
    let (_, b2) = sample_batch(300, 200, "1994-08-15", true);
    let (_, b3) = sample_batch(1_000, 50, "1995-01-20", true);

    let count_iceberg_rows = |tbl: &std::path::Path, snap: Option<i64>| -> usize {
        let src = IcebergTableSource::open("orders", tbl, snap).unwrap();
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 512))
            .unwrap();
        morsels
            .iter()
            .flat_map(|m| src.read_morsel(m, 128).unwrap())
            .map(|b| b.active_rows())
            .sum()
    };

    // 1. Initial Iceberg v3 commit (default format_version = 3)
    let run1 = new_run_id();
    let stage1 = staging_dir_for(&table_dir, &run1);
    let mut cfg = SinkConfig::new(&table_dir);
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = SinkWriteMode::Overwrite;
    assert_eq!(cfg.format_version, 3);

    let mut w1 = DriverSinkWriter::new(cfg.clone(), schema.clone(), &stage1, 0, 0).unwrap();
    w1.write_batch(&b1).unwrap();
    let s1 = commit_sink(&cfg, &schema, vec![w1.finish().unwrap()]).unwrap();
    assert_eq!(s1.format_version, Some(3));
    assert!(s1.snapshot_id.unwrap() > 0);
    assert_eq!(s1.rows_written, 300);
    assert!(!stage1.exists());

    let meta1 = IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
    assert_eq!(meta1.format_version, 3);
    assert_eq!(meta1.next_row_id, Some(300));
    assert_eq!(meta1.snapshots[0].first_row_id, Some(0));
    assert_eq!(meta1.snapshots[0].added_rows, Some(300));
    assert_eq!(count_iceberg_rows(&table_dir, None), 300);

    // 2. The append links to the initial snapshot and advances next_row_id to 500.
    let run2 = new_run_id();
    let stage2 = staging_dir_for(&table_dir, &run2);
    let mut app_cfg = cfg.clone();
    app_cfg.write_mode = SinkWriteMode::Append;
    let mut w2 = DriverSinkWriter::new(app_cfg.clone(), schema.clone(), &stage2, 0, 0).unwrap();
    w2.write_batch(&b2).unwrap();
    let s2 = commit_sink(&app_cfg, &schema, vec![w2.finish().unwrap()]).unwrap();
    assert_eq!(s2.format_version, Some(3));
    assert!(s2.snapshot_id.unwrap() > 0);
    assert_ne!(s2.snapshot_id, s1.snapshot_id);
    assert_eq!(s2.rows_written, 200);

    let meta2 = IcebergTableMetadata::load_from_table_dir(&table_dir).unwrap();
    assert_eq!(meta2.format_version, 3);
    assert_eq!(meta2.next_row_id, Some(500));
    assert_eq!(meta2.snapshots.len(), 2);
    assert_eq!(meta2.snapshots[1].parent_snapshot_id, s1.snapshot_id);
    assert_eq!(meta2.snapshots[1].first_row_id, Some(300));
    assert_eq!(meta2.snapshots[1].added_rows, Some(200));

    // Latest snapshot has 500 rows; time-travel to snapshot 1 still has 300 rows!
    assert_eq!(count_iceberg_rows(&table_dir, None), 500);
    assert_eq!(count_iceberg_rows(&table_dir, s1.snapshot_id), 300);

    // Verify Parquet footer bounds populated in Iceberg manifests prune files on filter
    let src_v3 = IcebergTableSource::open("orders", &table_dir, None).unwrap();
    assert_eq!(src_v3.format_version(), 3);
    assert_eq!(src_v3.next_row_id(), Some(500));
    let (_, stats) = src_v3
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[col("id").gte(lit(300_i64))],
            512,
        ))
        .unwrap();
    assert_eq!(stats.total_files, 2);
    assert_eq!(stats.pruned_files, 1);

    // 3. Iceberg v3 Overwrite -> snapshot 3 sees 50 rows while time-travel to snap 2 sees 500!
    let run3 = new_run_id();
    let stage3 = staging_dir_for(&table_dir, &run3);
    let mut w3 = DriverSinkWriter::new(cfg.clone(), schema.clone(), &stage3, 0, 0).unwrap();
    w3.write_batch(&b3).unwrap();
    let s3 = commit_sink(&cfg, &schema, vec![w3.finish().unwrap()]).unwrap();
    assert!(s3.snapshot_id.unwrap() > 0);
    assert_eq!(count_iceberg_rows(&table_dir, None), 50);
    assert_eq!(count_iceberg_rows(&table_dir, s2.snapshot_id), 500);
    assert_eq!(count_iceberg_rows(&table_dir, s1.snapshot_id), 300);

    // 4. Iceberg v3 Puffin Roaring64 Deletion Vectors (both sparse array & dense >4096 bitmap!)
    let dv_dir = dir.join("iceberg_v3_dv");
    let (dv_schema, dv_batch) = sample_batch(0, 6_000, "1996-02-01", false);
    // Delete 4,500 rows -> exceeds Roaring array threshold (4096), exercising bitmap container!
    let del_positions: Vec<u64> = (0..4_500).collect();
    IcebergTableWriter::write_table_v3(
        &dv_dir,
        &dv_schema,
        &[dv_batch],
        None,
        4_096,
        &[(0, del_positions)],
    )
    .unwrap();

    let dv_src = IcebergTableSource::open("dv_tbl", &dv_dir, None).unwrap();
    assert_eq!(dv_src.format_version(), 3);
    assert_eq!(dv_src.delete_file_count(), 1);
    assert_eq!(dv_src.next_row_id(), Some(6_000));
    let (dv_morsels, _) = dv_src
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 2_048))
        .unwrap();
    let mut surviving_ids = Vec::new();
    for m in &dv_morsels {
        for b in dv_src.read_morsel(m, 512).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                if let ScalarValue::Int64(id) = c.column(0).get_scalar(r) {
                    surviving_ids.push(id);
                }
            }
        }
    }
    assert_eq!(surviving_ids.len(), 1_500);
    assert_eq!(surviving_ids[0], 4_500);
    assert_eq!(*surviving_ids.last().unwrap(), 5_999);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_iceberg_v2_partition_bounds_pruning_and_pos_deletes() {
    let dir = TestDir::new("iceberg");
    let (schema, b93) = sample_batch(0, 100, "1993-03-10", false);
    let (_, b94) = sample_batch(100, 100, "1994-07-20", false);
    let (_, b95) = sample_batch(200, 100, "1995-11-05", false);

    // Partition by year(shipdate) and delete rows [0, 10, 99] from file 1 (year 1994)
    IcebergTableWriter::write_table(
        &dir,
        &schema,
        &[b93, b94, b95],
        Some(PartitionConfig {
            source_col: "shipdate".into(),
            partition_field_name: "ship_year".into(),
            transform: PartitionTransform::Year,
        }),
        500,
        &[(1, vec![0, 10, 99])],
    )
    .unwrap();

    let ice = IcebergTableSource::open("lineitem", &dir, None).unwrap();

    // Filter shipdate in 1994 -> must prune 1993 and 1995 files (2 of 3 files)!
    let d94_start = ScalarValue::Date32(parse_date32("1994-01-01").unwrap());
    let d95_start = ScalarValue::Date32(parse_date32("1995-01-01").unwrap());
    let filters = vec![
        col("shipdate").gte(lit(d94_start)),
        col("shipdate").lt(lit(d95_start)),
    ];
    let (morsels, stats) = ice
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0, 3]),
            &filters,
            1000,
        ))
        .unwrap();
    assert_eq!(stats.total_files, 3);
    assert_eq!(stats.pruned_files, 2);
    assert_eq!(morsels.len(), 1);

    // 100 rows in 1994 partition minus 3 positional deletes = 97 active rows!
    let batches = ice.read_morsel(&morsels[0], 64).unwrap();
    let active: usize = batches.iter().map(|b| b.active_rows()).sum();
    assert_eq!(active, 97);

    let rf = RuntimeFilter::from_i64_keys("id", &[100, 101, 110, 120, 199]);
    assert!(ice.supports_exact_runtime_filter(&rf));
    for projection in [&[1][..], &[][..]] {
        let (morsels, _) = ice
            .plan_morsels(
                goose_vector::ScanPlanRequest::new(Some(projection), &filters, 32)
                    .with_runtime_filters(std::slice::from_ref(&rf)),
            )
            .unwrap();
        let mut rows = 0;
        let mut prices = Vec::new();
        for morsel in &morsels {
            for batch in ice.read_morsel(morsel, 16).unwrap() {
                let compact = batch.compact();
                rows += compact.num_rows;
                assert_eq!(compact.columns.len(), projection.len());
                if !projection.is_empty() {
                    prices.extend((0..compact.num_rows).map(|i| compact.column(0).get_scalar(i)));
                }
            }
        }
        assert_eq!(rows, 2);
        if !projection.is_empty() {
            assert_eq!(
                prices,
                [ScalarValue::Float64(151.5), ScalarValue::Float64(180.0)]
            );
        }
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn partition_writers_evict_and_reopen_without_losing_rows() {
    let dir = TestDir::new("partition_eviction");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let values: Vec<_> = (0..1000).map(ScalarValue::Int64).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    for format in [SinkFormat::Csv, SinkFormat::Parquet] {
        let target = dir.join(format!("{format:?}"));
        let stage = staging_dir_for(&target, &new_run_id());
        let mut config = SinkConfig::new(&target);
        config.partition_by = vec!["id".into()];
        config.format = format;
        let mut writer = DriverSinkWriter::new(config, schema.clone(), &stage, 0, 0).unwrap();
        writer.write_batch(&batch).unwrap();
        writer.write_batch(&batch.slice(0, 1)).unwrap();
        let outcome = writer.finish().unwrap();
        assert_eq!(outcome.rows_written, 1001);
        assert_eq!(outcome.staged_files.len(), 1001);
        let names: std::collections::HashSet<_> = outcome
            .staged_files
            .iter()
            .map(|file| {
                std::path::Path::new(&file.relative_path)
                    .file_name()
                    .unwrap()
            })
            .collect();
        assert_eq!(names.len(), 1001);
        assert!(
            outcome
                .staged_files
                .iter()
                .all(|f| f.rows_written == 1 && f.staged_path.is_file())
        );
    }
}
