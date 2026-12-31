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

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_io::AdaptiveEncoderConfig;
use goose_io::AdaptiveParquetWriter;
use goose_io::LocalPathPolicy;
use goose_io::LocationPolicy;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::CompactionGroupTask;
use goose_lakehouse::DataCompactionConfig;
use goose_lakehouse::DriverSinkWriter;
use goose_lakehouse::IcebergMetadataTable;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::SinkFormat;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::commit_sink;
use goose_lakehouse::execute_compaction_group_location;
use goose_lakehouse::iceberg::compact::CompactionRun;
use goose_lakehouse::plan_data_compaction;
use goose_lakehouse::staging_dir_for;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::Vector;

use crate::common::TestDir;

fn simple_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ])
}

fn make_batch(start: i64, count: i64) -> RowVector {
    let schema = Arc::new(simple_schema());
    let ids: Vec<ScalarValue> = (start..start + count).map(ScalarValue::Int64).collect();
    let tags: Vec<ScalarValue> = (start..start + count)
        .map(|i| ScalarValue::Utf8(format!("row-{i:04}")))
        .collect();
    RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &tags).unwrap(),
        ],
    )
    .unwrap()
}

fn write_three_manifest_table(dir: &std::path::Path) {
    let schema = Arc::new(simple_schema());
    for i in 0..3 {
        let mut cfg = SinkConfig::new(dir);
        cfg.format = SinkFormat::Iceberg;
        cfg.write_mode = if i == 0 {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::Append
        };
        let staging = staging_dir_for(dir, &format!("run-{i}"));
        let mut w = DriverSinkWriter::new(cfg.clone(), (*schema).clone(), &staging, 0, 0).unwrap();
        w.write_batch(&make_batch(i * 10, 10)).unwrap();
        let out = w.finish().unwrap();
        commit_sink(&cfg, &schema, vec![out]).unwrap();
    }
}

#[test]
fn streaming_files_metadata_table_streams_lazily_projects_and_charges_budget() {
    let dir = TestDir::new("streaming_files_meta");
    let table_dir = dir.path().join("tbl");
    write_three_manifest_table(&table_dir);

    let src = IcebergTableSource::open("tbl", &table_dir, None).unwrap();
    let files_src = src
        .open_metadata_table("tbl$files", IcebergMetadataTable::Files)
        .unwrap();

    // 3 commits -> 3 lazy per-manifest morsels without materializing all rows up front.
    let (morsels, plan_stats) = files_src
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[1, 5]), &[], 1024))
        .unwrap();
    assert_eq!(morsels.len(), 3, "expected 1 lazy morsel per manifest");
    assert_eq!(plan_stats.total_files, 3);

    // Streaming with early stop stops after the first batch of the first morsel.
    let mut emitted = Vec::new();
    files_src
        .read_morsel_streaming(&morsels[0], 1, usize::MAX, &mut |batch| {
            assert_eq!(batch.schema.len(), 2);
            assert_eq!(batch.schema.field(0).name, "file_path");
            assert_eq!(batch.schema.field(1).name, "record_count");
            emitted.push(batch.num_rows);
            Ok(false)
        })
        .unwrap();
    assert_eq!(emitted, vec![1]);

    // Full scan across all 3 morsels produces all 3 distinct data files.
    let mut paths = HashSet::new();
    let mut total_records = 0i64;
    for m in &morsels {
        for batch in files_src.read_morsel(m, 16).unwrap() {
            for r in 0..batch.num_rows {
                let ScalarValue::Utf8(path) = batch.columns[0].get_scalar(r) else {
                    panic!("expected Utf8 file_path");
                };
                let ScalarValue::Int64(rc) = batch.columns[1].get_scalar(r) else {
                    panic!("expected Int64 record_count");
                };
                paths.insert(path);
                total_records += rc;
            }
        }
    }
    assert_eq!(paths.len(), 3);
    assert_eq!(total_records, 30);

    // ScanByteBudget enforcement: a tiny byte limit blocks streaming `$files` BEFORE decoding
    // the manifest, even on an empty projection (`SELECT COUNT(*) FROM "tbl$files"`).
    let tiny = ScanByteBudget::new(Some(1));
    let _guard = tiny.enter();
    let (empty_proj_morsels, _) = files_src
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[]), &[], 1024))
        .unwrap();
    let err = files_src
        .read_morsel(&empty_proj_morsels[0], 16)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::QuotaExceeded);
    drop(_guard);

    // Cancellation stops immediately before decoding the manifest.
    let cancel = Arc::new(AtomicBool::new(true));
    let cancelled = ScanByteBudget::new(None).with_cancellation(cancel);
    let _cguard = cancelled.enter();
    let err = files_src.read_morsel(&morsels[0], 16).unwrap_err();
    assert_eq!(err.code, ErrorCode::Cancelled);
}

#[test]
fn manifests_and_partitions_read_nothing_until_scanned() {
    let dir = TestDir::new("lazy_manifest_relations");
    let table_dir = dir.path().join("tbl");
    write_three_manifest_table(&table_dir);
    let (avro, metadata): (Vec<_>, Vec<_>) = std::fs::read_dir(table_dir.join("metadata"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .partition(|path| path.extension().is_some_and(|ext| ext == "avro"));
    // Table metadata names the manifest lists, and only those.
    let named: String = metadata
        .iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .map(|path| std::fs::read_to_string(path).unwrap())
        .collect();
    let hide =
        |file: &std::path::PathBuf| std::fs::rename(file, file.with_extension("off")).unwrap();
    let show =
        |file: &std::path::PathBuf| std::fs::rename(file.with_extension("off"), file).unwrap();
    let is_list =
        |file: &&std::path::PathBuf| named.contains(file.file_name().unwrap().to_str().unwrap());
    let (lists, manifests): (Vec<_>, Vec<_>) = avro.iter().partition(is_list);
    assert_eq!((lists.len(), manifests.len()), (3, 3));

    // Opening and planning `$manifests`/`$partitions` directly from location must read zero `.avro`
    // files, and `$snapshots`/`$history` must also scan completely without any `.avro` files.
    let location = table_dir.to_string_lossy().into_owned();
    let creds = StorageCredentials::default();
    let active_list = lists
        .iter()
        .max_by_key(|p| std::fs::metadata(p).unwrap().modified().unwrap())
        .copied()
        .unwrap();
    let list_len = std::fs::metadata(active_list).unwrap().len();
    let first_manifest_len = std::fs::metadata(manifests[0]).unwrap().len();

    avro.iter().for_each(hide);
    let open_direct = |kind| {
        IcebergTableSource::open_metadata_table_location("tbl$lazy", &location, kind, creds.clone())
            .unwrap()
    };
    let snapshots = open_direct(IcebergMetadataTable::Snapshots);
    let history = open_direct(IcebergMetadataTable::History);
    let listed = open_direct(IcebergMetadataTable::Manifests);
    let partitions = open_direct(IcebergMetadataTable::Partitions);

    let plan = |source: &Arc<dyn TableSource>, projection: &[usize]| {
        source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(projection),
                &[],
                64,
            ))
            .unwrap()
            .0
    };
    let scan = |source: &Arc<dyn TableSource>, projection: &[usize], limit: usize| {
        let mut rows = Vec::new();
        for morsel in plan(source, projection) {
            source.read_morsel_streaming(&morsel, 1, usize::MAX, &mut |batch| {
                if projection.is_empty() {
                    for _ in 0..batch.num_rows {
                        rows.push(Vec::new());
                    }
                } else {
                    for row_idx in 0..batch.num_rows {
                        let values = batch
                            .columns
                            .iter()
                            .map(|column| column.get_scalar(row_idx))
                            .collect();
                        rows.push(values);
                    }
                }
                Ok(rows.len() < limit)
            })?;
        }
        Ok::<_, exn::Exn<goose_io::IoError>>(rows)
    };

    // `$snapshots` and `$history` scan purely from `metadata.json` with zero `.avro` files.
    assert_eq!(scan(&snapshots, &[1], usize::MAX).unwrap().len(), 3);
    assert_eq!(scan(&history, &[1], usize::MAX).unwrap().len(), 3);

    // `$manifests` and `$partitions` plan with zero `.avro` files and fail only when scanned.
    for relation in [&listed, &partitions] {
        assert_eq!(plan(relation, &[0]).len(), 1);
        scan(relation, &[0], usize::MAX).unwrap_err();
    }

    // Restore manifest lists only: `$manifests` enforces exact pre-read byte budget even on empty
    // projections (`COUNT(*)`), supports `LIMIT 1`, and scans cleanly without manifest files.
    lists.iter().copied().for_each(show);
    {
        let _guard = ScanByteBudget::new(Some(list_len.saturating_sub(1))).enter();
        let err = scan(&listed, &[], usize::MAX).unwrap_err();
        assert_eq!(err.code, ErrorCode::QuotaExceeded, "{err}");
    }
    assert_eq!(scan(&listed, &[], usize::MAX).unwrap().len(), 3);
    assert_eq!(scan(&listed, &[1], 1).unwrap().len(), 1);
    let rows = scan(&listed, &[5, 1], usize::MAX).unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row[0] == ScalarValue::Int32(1)));

    // Expired deadline and cancellation stop `$manifests` and `$partitions` before I/O.
    {
        let _dguard = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
        let err = scan(&listed, &[0], usize::MAX).unwrap_err();
        assert_eq!(err.code, ErrorCode::Cancelled, "{err}");
    }
    for (budget, code) in [
        (
            ScanByteBudget::new(Some(list_len.saturating_sub(1))),
            ErrorCode::QuotaExceeded,
        ),
        (
            ScanByteBudget::new(None).with_cancellation(Arc::new(AtomicBool::new(true))),
            ErrorCode::Cancelled,
        ),
    ] {
        let _guard = budget.enter();
        let error = scan(&partitions, &[0], usize::MAX).unwrap_err();
        assert_eq!(error.code, code, "{error}");
    }
    // With manifest lists present and manifests still hidden, a generous budget reaches manifest
    // open and fails with a missing-file error rather than `QuotaExceeded`.
    assert_ne!(
        scan(&partitions, &[0], usize::MAX).unwrap_err().code,
        ErrorCode::QuotaExceeded
    );

    // Restore manifests: a budget large enough for the list (plus decoded entries) but smaller
    // than the manifest still stops `$partitions` with `QuotaExceeded`, and full scan aggregates
    // exact partition totals and preserves empty-projection row counts.
    manifests.iter().copied().for_each(show);
    {
        // A budget covering list bytes + 1 byte is still below list + decoded + manifest length.
        let _guard =
            ScanByteBudget::new(Some(list_len + first_manifest_len.saturating_sub(1))).enter();
        let err = scan(&partitions, &[], usize::MAX).unwrap_err();
        assert_eq!(err.code, ErrorCode::QuotaExceeded, "{err}");
    }
    assert_eq!(scan(&partitions, &[], usize::MAX).unwrap().len(), 1);
    let part_rows = scan(&partitions, &[2, 3, 4, 10], usize::MAX).unwrap();
    assert_eq!(part_rows.len(), 1);
    assert_eq!(part_rows[0][0], ScalarValue::Int64(30)); // record_count
    assert_eq!(part_rows[0][1], ScalarValue::Int32(3)); // file_count
    assert!(matches!(part_rows[0][2], ScalarValue::Int64(b) if b > 0));
    assert!(!part_rows[0][3].is_null()); // last_updated_snapshot_id

    // Empty table (no snapshots): zero morsels, exact zero row estimate, zero rows.
    let empty_dir = dir.path().join("empty_tbl");
    let empty_loc = empty_dir.to_string_lossy().into_owned();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    goose_lakehouse::iceberg::writer::IcebergTableWriter::create_empty_table_location(
        &empty_loc,
        &schema,
        &[],
        2,
        false,
        &StorageCredentials::default(),
    )
    .unwrap();
    for kind in [
        IcebergMetadataTable::Manifests,
        IcebergMetadataTable::Partitions,
    ] {
        let rel = IcebergTableSource::open_metadata_table_location(
            "empty$meta",
            &empty_loc,
            kind,
            creds.clone(),
        )
        .unwrap();
        assert_eq!(
            rel.estimated_row_count(),
            Some(goose_ir::stats::Estimate::Exact {
                value: 0,
                source: goose_ir::stats::Provenance::IcebergManifestList,
            })
        );
        assert!(plan(&rel, &[0]).is_empty());
        assert!(scan(&rel, &[0], usize::MAX).unwrap().is_empty());
    }
}

#[test]
fn confined_policy_blocks_local_compaction_and_out_of_root_metadata_tables() {
    let dir = TestDir::new("confined_compaction_and_meta");
    let table_dir = dir.path().join("tbl");
    let allowed_dir = dir.path().join("allowed_only");
    std::fs::create_dir_all(&allowed_dir).unwrap();
    write_three_manifest_table(&table_dir);

    let confined = StorageCredentials::default()
        .with_location_policy(LocationPolicy::confined(vec![allowed_dir.clone()]));

    // Local compaction through `execute_compaction_group_location` must enforce `LocationPolicy`
    // rather than dropping credentials into `execute_local`.
    let plan = plan_data_compaction(&table_dir, &DataCompactionConfig::default()).unwrap();
    assert!(
        !plan.groups.is_empty(),
        "3-file table should plan a compaction group"
    );
    let run = CompactionRun::start(&table_dir, true).unwrap().unwrap();
    let group = &plan.groups[0];
    let task = CompactionGroupTask {
        table_dir: plan.table_dir.clone(),
        table_location: plan.table_location.clone(),
        base_metadata_location: plan.base_metadata_location.clone(),
        storage_credentials: vec![],
        base_snapshot_id: plan.base_snapshot_id,
        group_id: group.group_id,
        partition_spec_id: group.partition_spec_id,
        input_file_paths: group.input_file_paths.clone(),
        target_file_size_bytes: DataCompactionConfig::default().target_file_size_bytes,
        sort_by: vec![],
        encoder: Default::default(),
        staging_dir: run.staging_dir().to_path_buf(),
        run_id: run.run_id().into(),
        worker_id: 0,
    };
    let err = execute_compaction_group_location(&task, &confined).unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);

    // Opening `$files` or `$partitions` on a source whose policy no longer permits `table_dir`
    // must fail closed with `AccessDenied`.
    let src = IcebergTableSource::open("tbl", &table_dir, None)
        .unwrap()
        .with_storage_credentials(confined.clone());
    let err = src
        .open_metadata_table("tbl$files", IcebergMetadataTable::Files)
        .err()
        .expect("confined policy must deny out-of-root $files");
    assert_eq!(err.code, ErrorCode::AccessDenied);

    // `encode_stage_source` must also enforce policy on surviving data files before encoding.
    let err = src.encode_stage_source(&[]).unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);

    // `plan_data_compaction_location` must also enforce local `LocationPolicy`.
    let err = goose_lakehouse::plan_data_compaction_location(
        &table_dir.to_string_lossy(),
        &DataCompactionConfig::default(),
        &confined,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);

    // `check_concrete_read_path` must not split `*`/`?` globs over symlinks.
    #[cfg(unix)]
    {
        let link_star = allowed_dir.join("link*");
        std::os::unix::fs::symlink(&table_dir, &link_star).unwrap();
        let escaped = link_star.join("metadata");
        let err = confined
            .location_policy()
            .check_concrete_read_path(&escaped.to_string_lossy())
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied);
    }
}

#[test]
fn remote_iceberg_stage_scan_rejects_local_file_path_smuggling() {
    let dir = TestDir::new("remote_stage_smuggle");
    let table_dir = dir.path().join("tbl");
    write_three_manifest_table(&table_dir);

    let src = IcebergTableSource::open("tbl", &table_dir, None).unwrap();
    let encoded = src.encode_stage_source(&[]).unwrap().unwrap();

    // Rewrite `table_location` inside the JSON stage payload (after the 3-byte stage header) to a
    // remote S3 URI while leaving surviving data paths pointing at local filesystem paths;
    // `decode_stage_source` must reject remote->local dereferencing EVEN under
    // `LocalPathPolicy::Unrestricted`.
    let body = &encoded[3..];
    let json_len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
    let mut json_val: serde_json::Value = serde_json::from_slice(&body[4..4 + json_len]).unwrap();
    json_val["Iceberg"]["table_location"] = serde_json::json!("s3://example-bucket/warehouse/tbl");
    let patched_json = serde_json::to_vec(&json_val).unwrap();
    let mut patched = Vec::new();
    patched.extend_from_slice(&encoded[..3]);
    patched.extend_from_slice(&(patched_json.len() as u32).to_le_bytes());
    patched.extend_from_slice(&patched_json);
    patched.extend_from_slice(&body[4 + json_len..]);

    let unrestricted = StorageCredentials::default()
        .with_location_policy(LocationPolicy::default().with_local(LocalPathPolicy::Unrestricted));
    let err = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "tbl",
        src.schema(),
        &patched,
        unrestricted.to_wire_entries(),
    )
    .err()
    .expect("remote Iceberg stage scan must reject local file paths");
    assert_eq!(err.code, ErrorCode::AccessDenied);
}

#[test]
fn adaptive_parquet_writer_handles_dictionary_and_constant_vectors_without_flattening() {
    let dir = TestDir::new("adaptive_dict_const");
    let out_path = dir.path().join("encoded.parquet");
    let schema = Arc::new(simple_schema());

    let dict_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("alpha".into()),
            ScalarValue::Utf8("beta".into()),
        ],
    )
    .unwrap()
    .to_flat();
    let indices = AlignedBuffer::from_slice(&[0u32, 1, 0, 1, 0, 1, 0, 1]);
    let dict_col = Vector::Dictionary(DictionaryVector {
        indices,
        values: Arc::new(dict_vals),
        nulls: None,
    });
    let const_col = Vector::new_constant(ScalarValue::Int64(42), 8);
    let batch = RowVector::new(Arc::clone(&schema), vec![const_col, dict_col]).unwrap();

    let mut writer =
        AdaptiveParquetWriter::new(&out_path, &schema, AdaptiveEncoderConfig::default()).unwrap();
    writer.write_batch(&batch).unwrap();
    let summary = writer.finish().unwrap();
    assert_eq!(summary.rows_written, 8);

    let reader = ParquetTableSource::open("encoded", vec![out_path]).unwrap();
    let (morsels, _) = reader
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut rows = 0usize;
    for m in &morsels {
        for b in reader.read_morsel(m, 1024).unwrap() {
            rows += b.num_rows;
            for r in 0..b.num_rows {
                assert_eq!(b.columns[0].get_scalar(r), ScalarValue::Int64(42));
                let expected = if r % 2 == 0 { "alpha" } else { "beta" };
                assert_eq!(
                    b.columns[1].get_scalar(r),
                    ScalarValue::Utf8(expected.into())
                );
            }
        }
    }
    assert_eq!(rows, 8);
}
