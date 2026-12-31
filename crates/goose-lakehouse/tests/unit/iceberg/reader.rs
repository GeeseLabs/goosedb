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

use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_lakehouse::iceberg::IcebergTableSource;
use goose_lakehouse::iceberg::manifest::read_manifest_file;
use goose_lakehouse::iceberg::manifest::write_manifest_file;
use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
use goose_lakehouse::iceberg::metadata::IcebergFieldExt;
use goose_lakehouse::iceberg::metadata::resolve_iceberg_path;
use goose_lakehouse::iceberg::writer::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::PartitionConfig;
use goose_lakehouse::iceberg::writer::PartitionTransform;
use goose_lakehouse::sink::DriverSinkWriter;
use goose_lakehouse::sink::SinkConfig;
use goose_lakehouse::sink::SinkFormat;
use goose_lakehouse::sink::SinkWriteMode;
use goose_lakehouse::sink::commit_sink;
use goose_lakehouse::sink::staging_dir_for;
use goose_lakehouse::test_utils::iceberg::reader::IcebergAdaptedMorselTestExt;
use goose_lakehouse::test_utils::iceberg::reader::IcebergTableSourceTestExt;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::Vector;
use goose_vector::source::PlannedFilePruning;

#[test]
fn legacy_v1_partition_spec_is_never_assumed_unpartitioned() {
    for transform in ["identity", "unknown[3]"] {
        let dir = tempfile::tempdir().unwrap();
        let metadata = dir.path().join("metadata");
        std::fs::create_dir(&metadata).unwrap();
        let table = serde_json::json!({
            "format-version": 1, "table-uuid": "legacy", "location": dir.path(),
            "last-updated-ms": 1, "last-column-id": 1,
            "schema": {"type":"struct", "fields":[
                {"id":1, "name":"id", "type":"int", "required":false}
            ]},
            "partition-spec": [{"source-id":1, "name":"id", "transform":transform}]
        });
        std::fs::write(metadata.join("v1.metadata.json"), table.to_string()).unwrap();
        let source = IcebergTableSource::open("legacy", dir.path(), None).unwrap();
        let spec = &source.partition_specs_ref()[&0];
        assert_eq!(spec.fields[0].field_id, 1000);
        assert_eq!(spec.fields[0].transform, transform);
        if transform == "identity" {
            assert_eq!(source.partition_columns(), ["id"]);
            assert_eq!(
                source
                    .write_options()
                    .unwrap()
                    .iceberg_base_spec
                    .as_ref()
                    .map(|s| s.spec_id),
                Some(0)
            );
        } else {
            assert!(source.writable_options().unwrap().is_none());
            let mut config = SinkConfig::new(dir.path());
            config.format = SinkFormat::Iceberg;
            config.write_mode = SinkWriteMode::Overwrite;
            let error = commit_sink(&config, source.schema(), Vec::new()).unwrap_err();
            assert!(
                error.message.contains("unsupported Iceberg partition spec"),
                "{error}"
            );
            assert!(!metadata.join("v2.metadata.json").exists());
        }
    }
}

#[test]
fn manifest_nan_counts_preserve_matching_files() {
    let dt = DataType::Float64;
    let schema = Schema::new(vec![Field::new("x", dt.clone(), false)]);
    for (last, n) in [(2.0, 0), (f64::NAN, 1)] {
        let dir = tempfile::tempdir().unwrap();
        let values = [1.0, 2.0, 1.0, last].map(ScalarValue::Float64);
        let column = Vector::from_scalars(&dt, &values).unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
        IcebergTableWriter::write_table(dir.path(), &schema, &[batch], None, 2, &[]).unwrap();
        let table = IcebergTableSource::open("t", dir.path(), None).unwrap();
        let files = table.try_data_files().unwrap();
        assert_eq!(files[0].nan_value_counts[&1], n);
        let (parts, stats) = table
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                None,
                &[col("x").gt(lit(2.0f64))],
                1024,
            ))
            .unwrap();
        assert_eq!(parts.is_empty(), n == 0);
        assert_eq!(stats.pruned_files, usize::from(n == 0));
    }
}

/// Strips the logical type `date` from the partition field `d_day` of a manifest to simulate a
/// legacy plain-`int` day manifest while keeping the manifest byte length unchanged.
fn strip_day_logical_type(manifest: &mut [u8]) {
    fn edit(schema: &mut serde_json::Value) {
        match schema {
            serde_json::Value::Object(fields) => {
                if fields.get("name").is_some_and(|name| name == "d_day") {
                    assert!(fields["type"].to_string().contains("date"));
                    fields.insert("type".into(), serde_json::json!(["null", "int"]));
                }
                fields.values_mut().for_each(edit);
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(edit),
            _ => {}
        }
    }
    let key = b"avro.schema";
    let mut start = manifest.windows(key.len()).position(|w| w == key).unwrap() + key.len();
    let (mut len, mut shift) = (0_usize, 0);
    loop {
        let byte = manifest[start];
        start += 1;
        len |= usize::from(byte & 0x7f) << shift;
        shift += 7;
        if byte < 0x80 {
            break;
        }
    }
    // Lengths are zigzag encoded.
    let text = &mut manifest[start..start + len / 2];
    let mut schema = serde_json::from_slice(text).unwrap();
    edit(&mut schema);
    let schema = schema.to_string();
    text[..schema.len()].copy_from_slice(schema.as_bytes());
    text[schema.len()..].fill(b' ');
}

#[test]
fn day_int_and_date_manifests_share_bounds_and_delete_keys() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("d", DataType::Date32, false)]);
    let batch = |days: &[i32]| {
        let values: Vec<_> = days.iter().copied().map(ScalarValue::Date32).collect();
        let column = Vector::from_scalars(&DataType::Date32, &values).unwrap();
        RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap()
    };
    let part = PartitionConfig {
        source_col: "d".into(),
        partition_field_name: "d_day".into(),
        transform: PartitionTransform::Day,
    };
    IcebergTableWriter::write_table(
        dir.path(),
        &schema,
        &[batch(&[7, 7])],
        Some(part.clone()),
        1024,
        &[(0, vec![0])],
    )
    .unwrap();
    let open = || IcebergTableSource::open("days", dir.path(), None).unwrap();
    // Earlier releases annotated the Avro int with a date type. Only the data manifest does here.
    let original = open();
    let path = goose_io::local_path_from_location(
        &original.manifest_list_ref()[original.data_manifest_indices_ref()[0]].manifest_path,
    )
    .unwrap();
    let mut bytes = std::fs::read(&path).unwrap();
    strip_day_logical_type(&mut bytes);
    std::fs::write(path, bytes).unwrap();

    let legacy = open();
    let data = legacy
        .load_manifest_cached(legacy.data_manifest_indices_ref()[0])
        .unwrap();
    let data = &data.data[0].0;
    let deletes = legacy
        .load_manifest_cached(legacy.delete_manifest_indices_ref()[0])
        .unwrap();
    let delete = &deletes.pos_deletes[0];
    assert!(goose_lakehouse::test_utils::iceberg::reader::pos_delete_applies(delete, data));
    assert_eq!(
        goose_lakehouse::test_utils::iceberg::reader::deletes::partition_bucket_key(
            data.spec_id,
            &data.file.partition
        ),
        goose_lakehouse::test_utils::iceberg::reader::deletes::partition_bucket_key(
            delete.spec_id,
            &delete.file.partition
        )
    );
    let mut equality = delete.clone();
    equality.file.content = 2;
    equality.sequence_number += 1;
    assert!(
        goose_lakehouse::test_utils::iceberg::reader::eq_delete_applies(
            &equality,
            data,
            legacy.partition_specs_ref()
        )
    );

    let mut config = SinkConfig::new(dir.path());
    config.format = SinkFormat::Iceberg;
    config.write_mode = SinkWriteMode::Append;
    config.iceberg_partitions = vec![part];
    let stage = staging_dir_for(dir.path(), &goose_io::new_run_id());
    let mut writer = DriverSinkWriter::new(config.clone(), schema.clone(), stage, 0, 0).unwrap();
    writer.write_batch(&batch(&[-2])).unwrap();
    commit_sink(&config, &schema, vec![writer.finish().unwrap()]).unwrap();

    let filter = |day| [col("d").eq(lit(ScalarValue::Date32(day)))];
    let check_rows = |src: &IcebergTableSource| {
        for day in [-2, 7] {
            let (parts, stats) = src
                .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter(day), 1024))
                .unwrap();
            assert_eq!(stats.pruned_files, 1);
            assert_eq!(parts.len(), 1);
            let rows: Vec<_> = src
                .read_morsel(&parts[0], 1024)
                .unwrap()
                .into_iter()
                .map(|b| b.compact())
                .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
                .collect();
            assert_eq!(rows, [vec![ScalarValue::Date32(day)]]);
        }
    };
    let mixed = open();
    assert!(
        mixed
            .try_data_files()
            .unwrap()
            .iter()
            .all(|file| matches!(file.partition["d_day"], Some(ScalarValue::Date32(_))))
    );
    check_rows(&mixed);
    let report = goose_lakehouse::iceberg::rewrite_manifests(dir.path(), 1 << 20).unwrap();
    assert!(report.committed);
    let rewritten = open();
    assert_eq!(rewritten.data_manifest_indices_ref().len(), 1);
    let manifest = &rewritten.manifest_list_ref()[rewritten.data_manifest_indices_ref()[0]];
    let summary = &manifest.partitions.as_ref().unwrap()[0];
    assert_eq!(summary.lower_bound, Some((-2_i32).to_le_bytes().to_vec()));
    assert_eq!(summary.upper_bound, Some(7_i32.to_le_bytes().to_vec()));
    assert!(!rewritten.can_prune_manifest(manifest, &filter(-2)));
    assert!(!rewritten.can_prune_manifest(manifest, &filter(7)));
    assert!(rewritten.can_prune_manifest(manifest, &filter(8)));
    check_rows(&rewritten);
}

#[test]
fn manifest_list_pruning_lazy_deletes_and_cached_footers() {
    let dir = std::env::temp_dir().join(format!("goose_ice_scale_{}", goose_io::new_run_id()));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]);
    let make_batch = |ids: &[i64], region: &str| {
        RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(
                    &DataType::Int64,
                    &ids.iter()
                        .copied()
                        .map(ScalarValue::Int64)
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::Utf8,
                    &vec![ScalarValue::Utf8(region.to_owned()); ids.len()],
                )
                .unwrap(),
            ],
        )
        .unwrap()
    };

    let part_cfg = PartitionConfig {
        source_col: "region".into(),
        partition_field_name: "region".into(),
        transform: PartitionTransform::Identity,
    };
    // Snapshot 1: partition "us" with a v3 Puffin Deletion Vector deleting row 1 (id=2).
    IcebergTableWriter::write_table_v3(
        &dir,
        &schema,
        &[make_batch(&[1, 2, 3], "us")],
        Some(part_cfg),
        1024,
        &[(0, vec![1])],
    )
    .unwrap();

    // Snapshot 2: append partition "eu" in a separate manifest (no deletes).
    let mut sink_cfg = SinkConfig::new(dir.clone());
    sink_cfg.format = SinkFormat::Iceberg;
    sink_cfg.write_mode = SinkWriteMode::Append;
    sink_cfg.partition_by = vec!["region".into()];
    let stage = staging_dir_for(&dir, &goose_io::new_run_id());
    let mut writer = DriverSinkWriter::new(sink_cfg.clone(), schema.clone(), stage, 0, 0).unwrap();
    writer
        .write_batch(&make_batch(&[10, 20, 30], "eu"))
        .unwrap();
    let outcome = writer.finish().unwrap();
    commit_sink(&sink_cfg, &schema, vec![outcome]).unwrap();

    // A scan grant covering the data directory alone does not authorize its manifests.
    let data_only =
        goose_io::LocationPolicy::confined(vec![dir.join("data").canonicalize().unwrap()]);
    let restricted = IcebergTableSource::open("parted", &dir, None)
        .unwrap()
        .with_storage_credentials(
            goose_io::credentials::StorageCredentials::default().with_location_policy(data_only),
        );
    let denied = restricted
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .expect_err("manifest outside the allowed root");
    assert_eq!(denied.code, goose_ir::ErrorCode::AccessDenied);
    assert!(
        denied.to_string().contains("outside the configured roots"),
        "{denied}"
    );
    assert_eq!(restricted.loaded_manifest_count(), 0);

    let src = IcebergTableSource::open("parted", &dir, None).unwrap();
    // Opening the table reads only the manifest list — zero manifests and zero deletes loaded.
    assert_eq!(src.loaded_manifest_count(), 0);
    assert_eq!(src.loaded_delete_file_count(), 0);
    assert_eq!(src.parquet_footer_reads(), 0);

    // Query filtering strictly to region = 'eu': must prune BOTH the 'us' data manifest and
    // the 'us' delete manifest Avro files, loading zero delete files!
    let eu_filter = vec![col("region").eq(lit("eu"))];
    let planned = src.planned_file_pruning(&eu_filter).unwrap();
    assert_eq!(
        planned,
        Some(PlannedFilePruning {
            pruned_files: 1,
            total_files: 2
        })
    );
    assert_eq!(src.loaded_manifest_count(), 1);
    assert_eq!(src.loaded_delete_file_count(), 0);
    assert_eq!(src.parquet_footer_reads(), 0);
    let (morsels, stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &eu_filter, 1024))
        .unwrap();
    assert_eq!(stats.pruned_files, 1);
    assert_eq!(morsels.len(), 1);
    assert_eq!(src.loaded_manifest_count(), 1);
    assert_eq!(src.loaded_delete_file_count(), 0);
    assert_eq!(src.parquet_footer_reads(), 1);
    assert_eq!(src.cached_footer_count(), 1);

    let mut eu_ids = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, 1024).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                if let ScalarValue::Int64(v) = c.get_row(r)[0] {
                    eu_ids.push(v);
                }
            }
        }
    }
    assert_eq!(eu_ids, vec![10, 20, 30]);

    // A worker's complete cache may only contain the selected partition.
    let wire = src.encode_stage_source(&eu_filter).unwrap().unwrap();
    let (goose_lakehouse::test_utils::stage_scan::IoStageScanPayload::Iceberg(raw), _, _) =
        goose_lakehouse::test_utils::stage_scan::decode_io_stage_scan(&wire).unwrap()
    else {
        panic!("expected Iceberg stage scan");
    };
    let scan = goose_lakehouse::test_utils::stage_scan::decode_iceberg_stage_scan(&raw).unwrap();
    let worker =
        IcebergTableSource::from_stage_scan("parted", schema.clone(), scan, Default::default())
            .unwrap();
    assert_eq!(worker.try_data_files().unwrap().len(), 1);
    assert_eq!(worker.integer_bounds("id"), None);

    // Repeat query on 'eu': must reuse the cached Parquet footer (zero new footer reads).
    let (morsels2, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &eu_filter, 1024))
        .unwrap();
    assert_eq!(morsels2.len(), 1);
    assert_eq!(src.parquet_footer_reads(), 1);

    // Now query region = 'us': lazily loads the 'us' data manifest, 'us' delete manifest,
    // and the 'us' Puffin DV, filtering out deleted row id=2!
    let us_filter = vec![col("region").eq(lit("us"))];
    let (us_morsels, us_stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &us_filter, 1024))
        .unwrap();
    assert_eq!(us_stats.pruned_files, 1);
    assert_eq!(src.loaded_delete_file_count(), 1);
    assert_eq!(src.parquet_footer_reads(), 2);
    let mut us_ids = Vec::new();
    for m in &us_morsels {
        for b in src.read_morsel(m, 1024).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                if let ScalarValue::Int64(v) = c.get_row(r)[0] {
                    us_ids.push(v);
                }
            }
        }
    }
    assert_eq!(us_ids, vec![1, 3]);

    // A missing delete-manifest count leaves the data manifests ambiguous
    // until their entries or the separate deletes are available.
    let mut unknown = IcebergTableSource::open("parted", &dir, None).unwrap();
    let del_idx = unknown.delete_manifest_indices_ref()[0];
    unknown.manifest_list_mut()[del_idx].added_files_count = Some(-1);
    assert_eq!(unknown.planned_file_pruning(&[]).unwrap(), None);
    assert_eq!(unknown.loaded_manifest_count(), 0);
    unknown
        .active_snapshot_summary_mut()
        .remove("total-delete-files");
    assert_eq!(unknown.try_delete_file_count().unwrap(), 1);

    // Omit optional writer statistics to exercise readers of older snapshots.
    // Asking for a costing value must never populate the manifest cache.
    let mut older = IcebergTableSource::open("parted", &dir, None).unwrap();
    assert_eq!(
        older.estimated_row_count(),
        Some(Estimate::Upper {
            limit: 6,
            source: Provenance::IcebergSummary
        })
    );
    // A writer summary can guide costing. The execution proof uses the manifests.
    older
        .active_snapshot_summary_mut()
        .insert("total-records".into(), "1".into());
    assert_eq!(older.row_count_upper_bound(), Some(6));
    older.active_snapshot_summary_mut().remove("total-records");
    assert_eq!(
        older.estimated_row_count(),
        Some(Estimate::Upper {
            limit: 6,
            source: Provenance::IcebergManifestList
        })
    );
    assert!(older.data_manifest_indices_ref().len() > 1);
    // One missing count invalidates the total, even when the remaining
    // manifests have known positive counts.
    let data_idx = older.data_manifest_indices_ref()[0];
    older.manifest_list_mut()[data_idx].added_rows_count = None;
    assert_eq!(older.estimated_row_count(), None);
    assert_eq!(older.row_count_upper_bound(), None);
    assert_eq!(older.loaded_manifest_count(), 0);
    older.prepare_statistics().unwrap();
    // Multi-manifest partitioned snapshots now stream-merge complete column bounds.
    assert_eq!(older.integer_bounds("id"), Some((1, 30)));
    assert_eq!(
        older.loaded_manifest_count(),
        older.data_manifest_indices_ref().len()
    );
    let files = older.try_data_files().unwrap();
    assert_eq!(older.row_count_upper_bound(), Some(6));
    assert_eq!(older.integer_bounds("id"), Some((1, 30)));
    assert_eq!(older.integer_bounds("region"), None);
    for lower in [true, false] {
        let mut incomplete = files.clone();
        let file = &mut incomplete[0];
        if lower {
            file.lower_bounds.remove(&1);
        } else {
            file.upper_bounds.remove(&1);
        }
        let fresh = IcebergTableSource::open("parted", &dir, None).unwrap();
        *fresh.all_data_files_ref().write() = Some(incomplete);
        assert_eq!(fresh.integer_bounds("id"), None);
    }
    *older.all_data_files_ref().write() = Some(files.clone());
    // The first file's key range spans three rows. Matching endpoints do not prove uniqueness.
    let contiguous = files
        .iter()
        .find(|f| f.lower_bounds.get(&1).map(Vec::as_slice) == Some(1i64.to_le_bytes().as_slice()))
        .unwrap();
    let bounds = older
        .manifest_column_stats(0, std::iter::once(contiguous))
        .unwrap();
    assert_eq!(
        bounds.distinct_count,
        Some(Estimate::Upper {
            limit: 3,
            source: Provenance::ColumnRange
        })
    );
    assert_eq!(
        older.estimated_row_count(),
        Some(Estimate::Upper {
            limit: 6,
            source: Provenance::IcebergDataFiles
        })
    );

    let mut metadata = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(&dir).unwrap();
    let current = metadata.current_snapshot_id.unwrap();
    let earlier = metadata
        .snapshots
        .iter()
        .find(|s| s.snapshot_id != current)
        .unwrap()
        .snapshot_id;
    let field = metadata.schemas[0].fields[0].id;
    metadata.extra.insert("statistics".into(), serde_json::json!([{
        "snapshot-id": current, "blob-metadata": [
            {"type":"apache-datasketches-theta-v1","snapshot-id":earlier,"fields":[field],"properties":{"ndv":"99"}},
            {"type":"apache-datasketches-theta-v1","snapshot-id":current,"fields":[field],"properties":{"ndv":"6"}}
        ]
    }]));
    for (snapshot, expected_sketch) in [(current, Some(6)), (earlier, None)] {
        let table = IcebergTableSource::open_local_metadata(
            "t".into(),
            dir.clone(),
            metadata.clone(),
            Some(snapshot),
        )
        .unwrap();
        table.prepare_statistics().unwrap();
        // Only the matching snapshot can use the Puffin sketch; earlier partitioned snapshots
        // fall back to stream-merged column-range bounds without inheriting the newer sketch.
        let expected = match expected_sketch {
            Some(point) => Some(Estimate::Sketch {
                point,
                interval: None,
                source: Provenance::IcebergTheta { snapshot },
            }),
            None => Some(Estimate::Upper {
                limit: 3,
                source: Provenance::ColumnRange,
            }),
        };
        assert_eq!(table.distinct_estimate("id"), expected);
        assert_eq!(
            table.estimated_distinct_count("id"),
            expected_sketch.or(Some(3))
        );
        assert!(table.column_stats("id").is_some());
        assert_eq!(
            table.loaded_manifest_count(),
            table.data_manifest_indices_ref().len()
        );
        assert_eq!(table.parquet_footer_reads(), 0);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn legacy_calendar_year_partition_bound_does_not_falsely_prune_manifest() {
    use goose_ir::days_from_civil;
    use goose_lakehouse::iceberg::manifest::ManifestListEntry;
    use goose_lakehouse::iceberg::manifest::PartitionFieldSummary;
    use goose_lakehouse::iceberg::manifest::encode_iceberg_bound;
    use goose_lakehouse::iceberg::metadata::PartitionField;
    use goose_lakehouse::iceberg::metadata::PartitionSpec;

    let dir = std::env::temp_dir().join(format!("goose_ice_calyr_{}", goose_io::new_run_id()));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("dt", DataType::Date32, false),
    ]);
    let target_day = days_from_civil(2024, 6, 15);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap(),
            Vector::from_scalars(&DataType::Date32, &[ScalarValue::Date32(target_day)]).unwrap(),
        ],
    )
    .unwrap();
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch], None, 1024, &[]).unwrap();

    let mut src = IcebergTableSource::open("calyr", &dir, None).unwrap();
    let data = goose_lakehouse::test_utils::iceberg::reader::TrackedFile {
        file: src.try_data_files().unwrap().remove(0),
        spec_id: 0,
        sequence_number: 23,
        legacy_mixed_manifest: false,
    };
    let mut positional = data.clone();
    positional.file.content = 1;
    positional.file.referenced_data_file = Some(data.file.file_path.clone());
    assert!(goose_lakehouse::test_utils::iceberg::reader::pos_delete_applies(&positional, &data));
    positional.spec_id = 7;
    assert!(!goose_lakehouse::test_utils::iceberg::reader::pos_delete_applies(&positional, &data));
    positional.spec_id = data.spec_id;
    positional.sequence_number -= 1;
    assert!(!goose_lakehouse::test_utils::iceberg::reader::pos_delete_applies(&positional, &data));
    src.partition_specs_mut().insert(
        7,
        PartitionSpec {
            spec_id: 7,
            fields: vec![PartitionField {
                source_id: Some(2),
                source_ids: None,
                field_id: 1000,
                name: "dt_year".into(),
                transform: "year".into(),
            }],
        },
    );
    let legacy_manifest = ManifestListEntry {
        manifest_path: "dummy".into(),
        manifest_length: 0,
        partition_spec_id: 7,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(1),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: Some(vec![PartitionFieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: encode_iceberg_bound(&ScalarValue::Int32(2024)),
            upper_bound: encode_iceberg_bound(&ScalarValue::Int32(2024)),
        }]),
        first_row_id: None,
    };
    let filter = vec![col("dt").eq(lit(ScalarValue::Date32(target_day)))];
    assert!(
        !src.can_prune_manifest(&legacy_manifest, &filter),
        "Legacy calendar year 2024 must not be misinterpreted as 1970 + 2024 = 3994"
    );

    // Standard Iceberg epoch-year (54 => 2024) still prunes a non-matching year (2025).
    let standard_manifest = ManifestListEntry {
        partitions: Some(vec![PartitionFieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: encode_iceberg_bound(&ScalarValue::Int32(54)),
            upper_bound: encode_iceberg_bound(&ScalarValue::Int32(54)),
        }]),
        ..legacy_manifest
    };
    let filter_2025 = vec![col("dt").eq(lit(ScalarValue::Date32(days_from_civil(2025, 1, 1))))];
    assert!(src.can_prune_manifest(&standard_manifest, &filter_2025));
    assert!(!src.can_prune_manifest(&standard_manifest, &filter));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn page_candidates_keep_physical_offsets_for_identity_and_reordered_files() {
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let ids = (0..64).collect::<Vec<i64>>();
    for reordered in [false, true] {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let column = Vector::from_scalars(
            &DataType::Int64,
            &ids.iter()
                .copied()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
        IcebergTableWriter::write_table_v3(&dir, &schema, &[batch], None, 1024, &[(0, vec![25])])
            .unwrap();
        let extra = if reordered {
            "REQUIRED INT64 old_field = 2;"
        } else {
            ""
        };
        let parquet = parse_message_type(&format!(
            "message root {{ {extra} REQUIRED INT64 id = 1; }}"
        ))
        .unwrap();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(8)
            .set_write_batch_size(8)
            .build();
        let mut writer = SerializedFileWriter::new(
            std::fs::File::create(dir.join("data/part-00000.parquet")).unwrap(),
            Arc::new(parquet),
            Arc::new(props),
        )
        .unwrap();
        let mut rg = writer.next_row_group().unwrap();
        while let Some(mut column) = rg.next_column().unwrap() {
            column
                .typed::<Int64Type>()
                .write_batch(&ids, None, None)
                .unwrap();
            column.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        let source = IcebergTableSource::open("t", &dir, None).unwrap();
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                None,
                &[col("id").gte(lit(24_i64)), col("id").lt(lit(28_i64))],
                3,
            ))
            .unwrap();
        assert_eq!(splits.len(), 3);
        let actual = splits
            .iter()
            .flat_map(|s| source.read_morsel(s, 2).unwrap())
            .map(|b| b.compact())
            .flat_map(|b| {
                (0..b.num_rows)
                    .map(|r| b.get_row(r)[0].clone())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, [24, 26, 27].map(ScalarValue::Int64));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn surviving_groups_bound_split_size_and_preserve_delete_positions() {
    let dir = std::env::temp_dir().join(format!("goose_ice_groups_{}", goose_io::new_run_id()));
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let values: Vec<_> = (0..72).map(ScalarValue::Int64).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch], None, 12, &[(0, vec![26])])
        .unwrap();
    let source = IcebergTableSource::open("r", &dir, None).unwrap();
    let direct = ParquetTableSource::open("r", vec![dir.join("data/part-00000.parquet")]).unwrap();
    source.prepare_statistics().unwrap();
    direct.prepare_statistics().unwrap();
    // Physical rows include position 26. Only the Iceberg read below applies the delete.
    assert_eq!(
        direct.estimated_row_count(),
        Some(Estimate::Exact {
            value: 72,
            source: Provenance::ParquetFooter
        })
    );
    assert_eq!(
        source.estimated_row_count(),
        Some(Estimate::Upper {
            limit: 72,
            source: Provenance::IcebergSummary
        })
    );
    assert_eq!(source.row_count_upper_bound(), Some(72));
    let tail = [col("id").gte(lit(48_i64))];
    // Manifest pruning retains the whole file. The footer can exclude four groups.
    assert_eq!(
        source.estimated_scan_input_bytes(None, &tail),
        direct.estimated_scan_input_bytes(None, &[])
    );
    let tail_bytes = direct.estimated_scan_input_bytes(None, &tail).unwrap();
    assert!(tail_bytes < direct.estimated_scan_input_bytes(None, &[]).unwrap());
    for (drivers, minimum, expected_splits) in [(3, 0, 6), (4, 0, 12), (2, 48, 4), (1, 48, 2)] {
        let (tasks, stats) = source
            .plan_morsels(
                goose_vector::ScanPlanRequest::new(None, &[col("id").gte(lit(minimum))], 8)
                    .with_drivers(drivers),
            )
            .unwrap();
        assert_eq!(tasks.len(), expected_splits);
        if minimum == 48 {
            assert_eq!(stats.bytes_scanned, tail_bytes);
        }
        assert_eq!(
            tasks
                .iter()
                .map(|m| m.planned_scan_bytes().unwrap())
                .sum::<u64>(),
            stats.bytes_scanned
        );
        let mut rows = Vec::new();
        for task in tasks {
            for batch in source.read_morsel(&task, 8).unwrap() {
                let batch = batch.compact();
                rows.extend((0..batch.num_rows).map(|row| batch.column(0).get_scalar(row)));
            }
        }
        assert_eq!(
            rows,
            (minimum..72)
                .filter(|&id| id != 26)
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

fn estimate_sources() -> (tempfile::TempDir, ParquetTableSource, IcebergTableSource) {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
        Field::new("sequence", DataType::Int64, true),
    ]);
    let ids: Vec<_> = (0..2048).map(|i| ScalarValue::Int64(i % 4)).collect();
    let payload: Vec<_> = (0..2048)
        .map(|i| ScalarValue::Utf8(format!("repeated-{}", i % 8)))
        .collect();
    let mut unique: Vec<_> = (0..2048).map(ScalarValue::Int64).collect();
    unique[1] = ScalarValue::Null(DataType::Int64);
    let columns = vec![
        Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
        Vector::from_scalars(&DataType::Utf8, &payload).unwrap(),
        Vector::from_scalars(&DataType::Int64, &unique).unwrap(),
    ];
    let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
    IcebergTableWriter::write_table(dir.path(), &schema, &[batch], None, 1024, &[]).unwrap();
    let file = dir.path().join("data/part-00000.parquet");
    let direct = ParquetTableSource::open("t", vec![file]).unwrap();
    let snapshot = IcebergTableSource::open("t", dir.path(), None).unwrap();
    assert_eq!(snapshot.estimated_scan_input_bytes(None, &[]), None);
    assert_eq!(snapshot.loaded_manifest_count(), 0);
    direct.prepare_statistics().unwrap();
    snapshot.prepare_statistics().unwrap();
    assert_eq!(snapshot.loaded_manifest_count(), 1);
    (dir, direct, snapshot)
}

#[test]
fn parquet_replay_follows_storage_and_column_statistics() {
    use crate::unit::request_log::RequestLogStore;

    let (_dir, _, local) = estimate_sources();
    let open = |store| {
        IcebergTableSource::open_with_store(
            "t",
            local.metadata_location_ref().unwrap(),
            None,
            store,
            Default::default(),
        )
        .unwrap()
    };
    let replay = open(Arc::new(goose_io::LocalFileStore::default()));
    let remote = open(Arc::new(RequestLogStore::wrapping(Arc::new(
        goose_io::LocalFileStore::default(),
    ))));
    for (source, local) in [(&local, true), (&replay, true), (&remote, false)] {
        assert_eq!(source.host_page_cache(), local);
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[2, 0, 1]),
                &[],
                1024,
            ))
            .unwrap();
        let first = &splits[0];
        assert_eq!(source.replayable_integer_bounds(first, 0), None);
        assert_eq!(
            source.replayable_integer_bounds(first, 1),
            local.then_some((0, 3))
        );
        assert_eq!(source.replayable_integer_bounds(first, 2), None);
        assert_eq!(source.replayable_integer_bounds(first, 3), None);
        assert_eq!(source.scan_tail_rows(first), 0);
    }
}

#[test]
fn parquet_tail_preserves_unread_rows_bounds_and_deletes() {
    use goose_io::IoMorsel;
    use goose_lakehouse::test_utils::iceberg::reader::deletes::EqualityDeleteSet;
    use goose_lakehouse::test_utils::iceberg::reader::deletes::bind_equality_deletes;
    use parquet::data_type::Int32Type;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    for evolved in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("key", DataType::Int64, false),
        ];
        if evolved {
            fields.push(Field::new("added", DataType::Int64, true));
        }
        let schema = Schema::new(fields);
        let values = (0..128).map(ScalarValue::Int64).collect::<Vec<_>>();
        let ids = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![ids; schema.len()]).unwrap();
        IcebergTableWriter::write_table(
            dir.path(),
            &schema,
            &[batch],
            None,
            64,
            &[(0, vec![95, 96])],
        )
        .unwrap();

        // Keep the field IDs, but give the older file a different order, name and width.
        let physical = if evolved {
            "message r { REQUIRED INT64 old_key = 2; REQUIRED INT32 old_id = 1; }"
        } else {
            "message r { REQUIRED INT64 id = 1; REQUIRED INT64 old_key = 2; }"
        };
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(8)
            .set_write_batch_size(8)
            .build();
        let mut writer = SerializedFileWriter::new(
            std::fs::File::create(dir.path().join("data/part-00000.parquet")).unwrap(),
            Arc::new(parse_message_type(physical).unwrap()),
            Arc::new(props),
        )
        .unwrap();
        for start in [0, 64] {
            let mut group = writer.next_row_group().unwrap();
            let ids = (start..start + 64).collect::<Vec<i32>>();
            for column in 0..2 {
                let mut col = group.next_column().unwrap().unwrap();
                if evolved && column == 1 {
                    col.typed::<Int32Type>()
                        .write_batch(&ids, None, None)
                        .unwrap();
                } else {
                    let offset = if evolved || column == 1 { 1000 } else { 0 };
                    let data = ids
                        .iter()
                        .map(|&i| i64::from(i) + offset)
                        .collect::<Vec<_>>();
                    col.typed::<Int64Type>()
                        .write_batch(&data, None, None)
                        .unwrap();
                }
                col.close().unwrap();
            }
            group.close().unwrap();
        }
        writer.close().unwrap();
        let source = IcebergTableSource::open("t", dir.path(), None).unwrap();
        let (keys, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[1]), &[], 64))
            .unwrap();
        assert_eq!(
            source.replayable_integer_bounds(&keys[1], 0),
            Some((1064, 1127))
        );
        let projection = if evolved { &[2, 0][..] } else { &[0][..] };
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(projection),
                &[],
                23,
            ))
            .unwrap();
        // The second range of the second group starts 23 rows into that group.
        let mut split = splits[4].clone();
        if evolved {
            let mut adapted = split
                .downcast_custom::<goose_lakehouse::test_utils::iceberg::reader::IcebergAdaptedMorsel>()
                .unwrap()
                .clone();
            let keys =
                Vector::from_scalars(&DataType::Int64, &[1090, 1100].map(ScalarValue::Int64))
                    .unwrap();
            let deletes = Arc::new(vec![Arc::new(
                EqualityDeleteSet::from_columns(vec![2], &[keys], usize::MAX).unwrap(),
            )]);
            *adapted.eq_deletes_mut() =
                Arc::new(bind_equality_deletes(&source, Some(&deletes)).unwrap().2);
            split = IoMorsel::custom(adapted);
            assert_eq!(source.replayable_integer_bounds(&split, 0), None);
        } else {
            assert!(split.downcast_custom::<goose_io::ParquetMorsel>().is_some());
        }
        let id = projection.len() - 1;
        assert_eq!(
            source.replayable_integer_bounds(&split, id),
            Some((64, 127))
        );
        assert_eq!(source.scan_tail_rows(&split), 23);
        assert!(source.split_scan_tail(&split, 10).unwrap().is_none());
        let (left, right) = source.split_scan_tail(&split, 8).unwrap().unwrap();
        assert_eq!((left.estimated_rows(), right.estimated_rows()), (9, 14));
        // Split children (including fast-path PlannedParquetMorsel) retain replay bounds
        // and recursive tail splitting.
        assert_eq!(
            source.replayable_integer_bounds(&right, id),
            Some((64, 127))
        );
        assert_eq!(source.scan_tail_rows(&right), 14);
        let (r_left, r_right) = source.split_scan_tail(&right, 4).unwrap().unwrap();
        assert_eq!(
            r_left.estimated_rows() + r_right.estimated_rows(),
            right.estimated_rows()
        );
        let read = |m: &IoMorsel| {
            source
                .read_morsel(m, 3)
                .unwrap()
                .into_iter()
                .flat_map(|b| b.active_indices().map(|r| b.get_row(r)).collect::<Vec<_>>())
                .collect::<Vec<_>>()
        };
        let mut rows = read(&left);
        rows.extend(read(&r_left));
        rows.extend(read(&r_right));
        assert_eq!(rows, read(&split));
        assert_eq!(
            rows.iter().map(|row| row[id].clone()).collect::<Vec<_>>(),
            (87..110)
                .filter(|i| !matches!(i, 95 | 96))
                .filter(|i| !evolved || !matches!(i, 90 | 100))
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn same_file_row_and_column_estimates() {
    use ScalarValue::Int64;
    use ScalarValue::Utf8;

    let (_dir, direct, snapshot) = estimate_sources();
    // The footer counts physical rows exactly. Snapshot totals bound rows after deletes.
    for (source, rows, provenance, text_ndv) in [
        (
            &direct as &dyn TableSource,
            Estimate::Exact {
                value: 2048,
                source: Provenance::ParquetFooter,
            },
            Provenance::ParquetFooter,
            Some(8),
        ),
        (
            &snapshot,
            Estimate::Upper {
                limit: 2048,
                source: Provenance::IcebergSummary,
            },
            Provenance::ColumnRange,
            None,
        ),
    ] {
        assert_eq!(source.estimated_row_count(), Some(rows));
        assert_eq!(source.row_count_upper_bound(), Some(2048));
        // The integer ranges bound NDV including NULL. Only the footer has the
        // unencoded length that bounds the string domain without a Puffin sketch.
        for (name, min, max, nulls, limit) in [
            ("id", Int64(0), Int64(3), 0, Some(4)),
            ("sequence", Int64(0), Int64(2047), 1, Some(2048)),
            (
                "payload",
                Utf8("repeated-0".into()),
                Utf8("repeated-7".into()),
                0,
                text_ndv,
            ),
        ] {
            let distinct = limit.map(|limit| Estimate::Upper {
                limit,
                source: provenance,
            });
            assert_eq!(
                source.column_stats(name),
                Some(goose_ir::ColumnStatistics {
                    min_value: Some(min),
                    max_value: Some(max),
                    null_count: Some(nulls),
                    nan_count: None,
                    distinct_count: distinct,
                }),
                "{name}"
            );
            assert_eq!(source.distinct_estimate(name), distinct);
            assert_eq!(source.estimated_distinct_count(name), limit);
        }
        // A range alone supplies no frequency for a key within a nonconstant group.
        assert_eq!(
            source.estimated_equality_rows("id", &ScalarValue::Int64(2)),
            None
        );
        assert_eq!(source.estimated_decoded_column_bytes(0), Some(2048 * 8));
        assert_eq!(source.estimated_decoded_column_bytes(2), Some(2048 * 8));
        assert_eq!(source.estimated_decoded_column_bytes(3), None);
    }
    // Only Parquet has resident row-group frequency bands at binding.
    let outside = ScalarValue::Int64(4);
    assert_eq!(direct.estimated_equality_rows("id", &outside), Some(0.0));
    assert_eq!(snapshot.estimated_equality_rows("id", &outside), None);
    assert_eq!(snapshot.parquet_footer_reads(), 0);
}

#[test]
fn incomplete_manifest_sizes_leave_projected_input_unknown() {
    let (_dir, direct, snapshot) = estimate_sources();
    let id = snapshot.ice_fields_ref()[0].id;
    {
        let mut manifests = snapshot.manifest_cache_ref().write();
        let manifest = manifests
            .get_mut(&snapshot.data_manifest_indices_ref()[0])
            .unwrap();
        let (tracked, _) = &mut Arc::get_mut(manifest).unwrap().data[0];
        tracked.file.column_sizes.remove(&id);
    }
    // The footer still covers both columns. Only projections needing the missing
    // size lose their manifest estimate, including a predicate-only use of id.
    let predicate = [col("id").eq(lit(2_i64))];
    let payload = Some(&[1][..]);
    let size = direct.estimated_scan_input_bytes(payload, &[]).unwrap();
    assert_eq!(
        snapshot.estimated_scan_input_bytes(payload, &[]),
        Some(size)
    );
    assert_eq!(
        snapshot.estimated_scan_input_bytes(payload, &predicate),
        None
    );
    assert_eq!(snapshot.estimated_scan_input_bytes(None, &[]), None);
    assert_eq!(snapshot.parquet_footer_reads(), 0);
}

#[test]
fn same_file_planned_compressed_bytes_include_filter_only_leaves() {
    let (_dir, direct, snapshot) = estimate_sources();
    let groups = direct.files()[0].metadata.row_groups();
    let chunks = |cols: &[usize]| -> u64 {
        groups
            .iter()
            .flat_map(|rg| {
                cols.iter()
                    .map(move |&col| rg.column(col).compressed_size() as u64)
            })
            .sum()
    };
    let predicate = [col("id").eq(lit(2_i64))];
    assert!(
        groups
            .iter()
            .all(|rg| rg.column(1).dictionary_page_offset().is_some())
    );
    // Each row needs a 16-byte slot and the full string, even for repeated dictionary keys.
    let decoded = 2048 * (16 + "repeated-0".len() as u64);
    assert!(chunks(&[1]) < decoded);
    assert_eq!(direct.estimated_decoded_column_bytes(1), Some(decoded));
    assert_eq!(snapshot.estimated_decoded_column_bytes(1), None);
    // Direct costing expects the caller to include predicate inputs exactly once.
    // Iceberg also accepts the output projection and adds pushed inputs itself.
    assert_eq!(
        direct.estimated_scan_input_bytes(Some(&[1]), &predicate),
        Some(chunks(&[1]))
    );
    // Duplicate projection indices: ParquetTableSource::compressed_leaf_bytes sums
    // repeated projection entries, whereas IcebergTableSource deduplicates physical
    // field IDs. Assert both explicitly so the intentional divergence stays visible.
    assert_eq!(
        direct.estimated_scan_input_bytes(Some(&[0, 1, 0]), &predicate),
        Some(chunks(&[0, 1, 0]))
    );
    assert_eq!(
        snapshot.estimated_scan_input_bytes(Some(&[0, 1, 0]), &predicate),
        Some(chunks(&[0, 1]))
    );
    let residual = [goose_ir::binary(
        goose_ir::binary(col("id"), goose_ir::BinaryOp::Add, col("sequence")),
        goose_ir::BinaryOp::Gt,
        lit(ScalarValue::Int64(5)),
    )];
    let cases = [
        (None, &[][..], &[0, 1, 2][..]),
        (Some(&[1][..]), &[][..], &[1][..]),
        (Some(&[1][..]), predicate.as_slice(), &[0, 1][..]),
        (Some(&[0, 1, 0][..]), predicate.as_slice(), &[0, 1][..]),
        (Some(&[1][..]), residual.as_slice(), &[1][..]),
        (Some(&[0, 1, 2][..]), residual.as_slice(), &[0, 1, 2][..]),
        (Some(&[][..]), &[][..], &[][..]),
    ];
    for (projection, filters, inputs) in cases {
        let bytes = Some(chunks(inputs));
        assert_eq!(
            direct.estimated_scan_input_bytes(projection.map(|_| inputs), filters),
            bytes
        );
        assert_eq!(
            snapshot.estimated_scan_input_bytes(projection, filters),
            bytes
        );
    }
    assert_eq!(snapshot.parquet_footer_reads(), 0);
    for source in [&direct as &dyn TableSource, &snapshot] {
        for (projection, filters, inputs) in cases {
            let bytes = chunks(inputs);
            let (ranges, stats) = source
                .plan_morsels(goose_vector::ScanPlanRequest::new(
                    projection, filters, 1024,
                ))
                .unwrap();
            assert_eq!(ranges.len(), 2);
            assert_eq!(
                ranges
                    .iter()
                    .map(|m| m.planned_scan_bytes().unwrap())
                    .sum::<u64>(),
                bytes
            );
            assert_eq!(stats.bytes_scanned, bytes, "{projection:?} {filters:?}");
        }
    }
    assert_eq!(snapshot.estimated_decoded_column_bytes(1), Some(decoded));
    assert_eq!(snapshot.parquet_footer_reads(), 1);
    let remote = IcebergTableSource::open_with_store(
        "t",
        snapshot.metadata_location_ref().unwrap(),
        None,
        Arc::new(goose_io::LocalFileStore::default()),
        Default::default(),
    )
    .unwrap();
    // An upper operator evaluates this residual. Its inputs enter the scan through
    // the projection. The ticket covers all live row groups in this scan.
    for projection in [&[1][..], &[0, 1, 2][..]] {
        let (morsels, stats) = remote
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(projection),
                &residual,
                1024,
            ))
            .unwrap();
        let ticket = morsels[0]
            .downcast_custom::<goose_io::ParquetMorsel>()
            .unwrap()
            .object_store
            .as_ref()
            .unwrap()
            .prefetch_ticket
            .as_ref()
            .unwrap();
        assert_eq!(stats.bytes_scanned, chunks(projection));
        assert_eq!(ticket.planned_bytes(), stats.bytes_scanned);
    }
}

#[test]
fn nested_leaf_sizes_require_complete_metrics_for_each_file_schema() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("bytes", DataType::Binary, false)]);
    let values = [ScalarValue::Binary(vec![1, 2, 3])];
    let column = Vector::from_scalars(&DataType::Binary, &values).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    IcebergTableWriter::write_table(dir.path(), &schema, &[batch], None, 1024, &[]).unwrap();
    let mut metadata =
        goose_lakehouse::IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    let mut evolved = metadata.schemas[0].clone();
    evolved.schema_id = 1;
    evolved.fields.insert(
        0,
        serde_json::from_value(serde_json::json!({
            "id": 2, "name": "added", "required": false,
            "type": {"type": "struct", "fields": [
                {"id": 7, "name": "key", "required": false, "type": "long"},
                {"id": 8, "name": "items", "required": false, "type": {
                    "type": "list", "element-required": false, "element-id": 9, "element": {
                    "type": "map", "key-id": 10, "key": "string", "value-id": 11, "value-required": false, "value": "int"
                }}}
            ]}
        }))
        .unwrap(),
    );
    metadata.schemas.push(evolved);
    metadata.current_schema_id = 1;
    let mut source =
        IcebergTableSource::open_local_metadata("t".into(), dir.path().to_owned(), metadata, None)
            .unwrap();
    let old = source.try_data_files().unwrap().pop().unwrap();
    let stored = old.column_sizes[&1] as u64;
    assert_eq!(source.estimated_scan_input_bytes(Some(&[0]), &[]), Some(0));
    assert_eq!(source.estimated_scan_input_bytes(None, &[]), Some(stored));
    assert_eq!(source.estimated_decoded_column_bytes(0), None);
    assert_eq!(source.estimated_decoded_column_bytes(1), None);
    assert_eq!(source.parquet_footer_reads(), 0);
    source.load_cached_parquet_metadata(&old.file_path).unwrap();
    assert_eq!(source.estimated_decoded_column_bytes(1), Some(16 + 3));

    // Model a rewritten manifest containing both an old file and a new file.
    // The same missing metric is valid only in the old file.
    let old_snap_id = source.snapshots_ref()[0].snapshot_id;
    let next_snap_id = if old_snap_id == 2 { 3 } else { 2 };
    let unknown_snap_id = [999, 1000, 1001]
        .into_iter()
        .find(|&id| id != old_snap_id && id != next_snap_id)
        .unwrap();
    let mut next = source.snapshots_ref()[0].clone();
    next.snapshot_id = next_snap_id;
    next.schema_id = Some(1);
    source.snapshots_mut().push(next);
    let idx = source.data_manifest_indices_ref()[0];
    source.manifest_list_mut()[idx].added_snapshot_id = next_snap_id;
    let mut new = old.clone();
    new.file_path = "new.parquet".into();
    new.column_sizes.extend([(7, 10), (10, 20), (11, 30)]);
    let entry = |status, snapshot_id, data_file| {
        goose_lakehouse::test_utils::iceberg::reader::ManifestEntry {
            status,
            snapshot_id,
            sequence_number: None,
            file_sequence_number: None,
            first_row_id: None,
            data_file,
        }
    };
    for expected in [Some(60), None] {
        source.manifest_cache_ref().write().remove(&idx);
        source
            .build_parsed_manifest(
                idx,
                vec![
                    entry(0, Some(old_snap_id), old.clone()),
                    entry(1, None, new.clone()),
                ],
            )
            .unwrap();
        assert_eq!(
            source.estimated_scan_input_bytes(Some(&[0, 0]), &[]),
            expected
        );
        assert_eq!(
            source.estimated_scan_input_bytes(Some(&[1]), &[]),
            Some(2 * stored)
        );
        assert_eq!(source.estimated_decoded_column_bytes(1), None);
        new.column_sizes.remove(&11);
    }
    assert_eq!(source.parquet_footer_reads(), 1);

    // P1 regression 1: dropped nested subfields in an older file must still be charged,
    // because execution maps the nested root to all of its physical leaves in that file.
    let mut shrunk = source.all_schemas_mut()[1].clone();
    shrunk.schema_id = 2;
    shrunk.fields[0].ty = serde_json::from_value(serde_json::json!({
        "type": "struct",
        "fields": [
            {"id": 7, "name": "a", "required": false, "type": "int"}
        ]
    }))
    .unwrap();
    *source.ice_fields_mut() = shrunk.fields.clone();
    source.all_schemas_mut().push(shrunk);
    let mut old_nested = old.clone();
    old_nested.file_path = "old_nested.parquet".into();
    old_nested
        .column_sizes
        .extend([(7, 10), (10, 20), (11, 30)]);
    source.manifest_cache_ref().write().remove(&idx);
    source
        .build_parsed_manifest(idx, vec![entry(0, Some(next_snap_id), old_nested.clone())])
        .unwrap();
    // Next snapshot had schema_id 1 with leaves 7, 10, 11 under root 6; current schema only
    // exposes leaf 7, yet all three physical leaves (10 + 20 + 30 = 60) must be charged.
    assert_eq!(source.estimated_scan_input_bytes(Some(&[0]), &[]), Some(60));
    // If origin snapshot is unknown under multi-schema evolution, fail closed with None.
    let unknown_origin = goose_lakehouse::test_utils::iceberg::reader::ManifestEntry {
        status: 0,
        snapshot_id: None,
        sequence_number: None,
        file_sequence_number: None,
        first_row_id: None,
        data_file: old_nested.clone(),
    };
    source.manifest_list_mut()[idx].added_snapshot_id = unknown_snap_id;
    source.manifest_cache_ref().write().remove(&idx);
    source
        .build_parsed_manifest(idx, vec![unknown_origin])
        .unwrap();
    assert_eq!(source.estimated_scan_input_bytes(Some(&[0]), &[]), None);

    // P1 regression 2: applicable equality-delete key columns must be charged even for
    // an empty or non-key projection, and an uncached delete manifest must return None.
    source.manifest_list_mut()[idx].added_snapshot_id = next_snap_id;
    source.manifest_cache_ref().write().remove(&idx);
    source
        .build_parsed_manifest(idx, vec![entry(0, Some(next_snap_id), old_nested.clone())])
        .unwrap();
    let del_idx = source.manifest_list_ref().len();
    let mut del_entry = source.manifest_list_ref()[idx].clone();
    del_entry.content = 1;
    del_entry.manifest_path = "eq-delete-manifest.avro".into();
    del_entry.sequence_number = source.manifest_list_ref()[idx].sequence_number + 1;
    source.manifest_list_mut().push(del_entry);
    source.delete_manifest_indices_mut().push(del_idx);
    source
        .active_snapshot_summary_mut()
        .insert("total-equality-deletes".into(), "1".into());
    // Delete manifest is not resident yet -> must fail closed with None without I/O.
    assert_eq!(source.estimated_scan_input_bytes(Some(&[]), &[]), None);
    let mut eq_del_file = old_nested.clone();
    eq_del_file.content = 2;
    eq_del_file.file_path = "eq-del.parquet".into();
    eq_del_file.record_count = 1;
    eq_del_file.equality_ids = vec![1];
    source.manifest_cache_ref().write().insert(
        del_idx,
        Arc::new(
            goose_lakehouse::test_utils::iceberg::reader::ParsedManifest {
                data: Vec::new(),
                pos_deletes: Vec::new(),
                eq_deletes: vec![goose_lakehouse::test_utils::iceberg::reader::TrackedFile {
                    file: eq_del_file,
                    sequence_number: source.manifest_list_ref()[del_idx].sequence_number,
                    spec_id: 0,
                    legacy_mixed_manifest: false,
                }],
            },
        ),
    );
    // Empty projection now charges equality-delete key leaf id=1 (`stored` bytes).
    assert_eq!(
        source.estimated_scan_input_bytes(Some(&[]), &[]),
        Some(stored)
    );
    // Projecting nested column 0 charges its 60 bytes PLUS equality-delete key id=1 (`stored`).
    assert_eq!(
        source.estimated_scan_input_bytes(Some(&[0]), &[]),
        Some(60 + stored)
    );
    assert_eq!(source.parquet_footer_reads(), 1);
}

/// Each data file's manifest entry records its length, so opening its footer through a store
/// issues no size probe: one tail read covers the footer of these small files.
#[test]
fn manifest_file_sizes_open_data_footers_without_size_probes() {
    use goose_io::test_utils::object_store::PARQUET_FOOTER_PREFETCH_BYTES;

    use crate::unit::request_log::Request;
    use crate::unit::request_log::RequestLogStore;

    let dir = std::env::temp_dir().join(format!("goose_ice_sizes_{}", goose_io::new_run_id()));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]);
    let ids: Vec<_> = (0..4096).map(ScalarValue::Int64).collect();
    let regions: Vec<_> = (0..4096)
        .map(|i| ScalarValue::Utf8(["us", "eu", "ap"][i % 3].to_owned()))
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &regions).unwrap(),
        ],
    )
    .unwrap();
    let partition = PartitionConfig {
        source_col: "region".into(),
        partition_field_name: "region".into(),
        transform: PartitionTransform::Identity,
    };
    IcebergTableWriter::write_table(&dir, &schema, &[batch], Some(partition), 1024, &[]).unwrap();

    let read_ids = |table: &IcebergTableSource| {
        let (morsels, _) = table
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap();
        let mut ids = Vec::new();
        for morsel in &morsels {
            for batch in table.read_morsel(morsel, 1024).unwrap() {
                let batch = batch.compact();
                ids.extend((0..batch.num_rows).map(|row| batch.get_row(row)[0].clone()));
            }
        }
        ids.sort_by_key(|id| match id {
            ScalarValue::Int64(v) => *v,
            other => panic!("unexpected {other:?}"),
        });
        ids
    };
    let local = IcebergTableSource::open("t", &dir, None).unwrap();
    local.prepare_statistics().unwrap();
    let log = Arc::new(RequestLogStore::wrapping(Arc::new(
        goose_io::LocalFileStore::default(),
    )));
    let remote = IcebergTableSource::open_with_store(
        "t",
        local.metadata_location_ref().unwrap(),
        None,
        log.clone(),
        Default::default(),
    )
    .unwrap();
    let before = log.requests();
    assert_eq!(remote.estimated_scan_input_bytes(None, &[]), None);
    assert_eq!(remote.estimated_decoded_column_bytes(0), Some(4096 * 8));
    assert_eq!(remote.estimated_decoded_column_bytes(1), None);
    assert_eq!(log.requests(), before);
    assert_eq!(read_ids(&remote), ids);
    assert_eq!(read_ids(&local), ids);
    assert_eq!(remote.parquet_footer_reads(), 3);

    let requests = log.requests();
    let paths = (0..3)
        .map(|i| dir.join(format!("data/part-{i:05}.parquet")))
        .collect();
    let direct = ParquetTableSource::open("t", paths).unwrap();
    direct.prepare_statistics().unwrap();
    let bytes = direct.estimated_scan_input_bytes(None, &[]).unwrap();
    assert_eq!(remote.estimated_scan_input_bytes(None, &[]), Some(bytes));
    assert_eq!(
        remote.estimated_decoded_column_bytes(1),
        Some(4096 * (16 + 2))
    );
    assert_eq!(log.requests(), requests);
    // Six groups across three files keep two drivers busy. Iceberg makes this
    // decision per file, splitting each 1024-row group into two 512-row tasks.
    for (source, count) in [(&direct as &dyn TableSource, 6), (&local, 9)] {
        let (tasks, stats) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 512).with_drivers(2))
            .unwrap();
        assert_eq!(tasks.len(), count);
        assert_eq!(stats.bytes_scanned, bytes);
        assert_eq!(
            tasks
                .iter()
                .map(|m| m.planned_scan_bytes().unwrap())
                .sum::<u64>(),
            bytes
        );
    }
    // Each group is constant within its partition. Manifest ranges carry no frequencies.
    let eu = ScalarValue::Utf8("eu".into());
    assert_eq!(direct.estimated_equality_rows("region", &eu), Some(1365.0));
    assert_eq!(local.estimated_equality_rows("region", &eu), None);

    let mut data_files: Vec<&str> = requests
        .iter()
        .map(Request::key)
        .filter(|key| key.ends_with(".parquet"))
        .collect();
    data_files.sort_unstable();
    data_files.dedup();
    assert_eq!(data_files.len(), 3, "{requests:?}");
    for key in data_files {
        let len = std::fs::metadata(goose_io::local_path_from_location(key).unwrap())
            .unwrap()
            .len();
        let tail = len.min(PARQUET_FOOTER_PREFETCH_BYTES);
        let first = requests.iter().find(|request| request.key() == key);
        assert_eq!(
            first,
            Some(&Request::Range(key.to_owned(), len - tail, tail as usize)),
            "{requests:?}"
        );
        assert!(
            !requests.contains(&Request::Head(key.to_owned())),
            "{key} was probed: {requests:?}"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn staged_interleaved_iceberg_planning_overlaps_manifests_footers_and_reuses_tail_page_indexes() {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use asyncband::event::ManualResetEvent;
    use bytes::Bytes;
    use goose_io::IoError;
    use goose_io::object_store::BoxFuture;
    use goose_io::object_store::ObjectStore;
    use goose_lakehouse::iceberg::metadata::resolve_iceberg_location;
    use parking_lot::Mutex;

    let dir = std::env::temp_dir().join(format!("goose_ice_interleave_{}", goose_io::new_run_id()));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]);
    let partition = PartitionConfig {
        source_col: "region".into(),
        partition_field_name: "region".into(),
        transform: PartitionTransform::Identity,
    };

    let make_batch = |commit: usize| {
        let base = (commit as i64) * 1000;
        let ids: Vec<_> = (0..120).map(|i| ScalarValue::Int64(base + i)).collect();
        let regions: Vec<_> = (0..120)
            .map(|i| ScalarValue::Utf8(["us", "eu", "ap", "sa"][i % 4].to_owned()))
            .collect();
        RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &regions).unwrap(),
            ],
        )
        .unwrap()
    };

    IcebergTableWriter::write_table(&dir, &schema, &[make_batch(0)], Some(partition), 64, &[])
        .unwrap();
    for commit in 1..6 {
        let mut sink_cfg = SinkConfig::new(dir.clone());
        sink_cfg.format = SinkFormat::Iceberg;
        sink_cfg.write_mode = SinkWriteMode::Append;
        sink_cfg.partition_by = vec!["region".into()];
        let stage = staging_dir_for(&dir, &goose_io::new_run_id());
        let mut writer =
            DriverSinkWriter::new(sink_cfg.clone(), schema.clone(), stage, 0, 0).unwrap();
        writer.write_batch(&make_batch(commit)).unwrap();
        let outcome = writer.finish().unwrap();
        commit_sink(&sink_cfg, &schema, vec![outcome]).unwrap();
    }

    let local = IcebergTableSource::open("interleave", &dir, None).unwrap();
    assert_eq!(local.data_manifest_indices_ref().len(), 6);

    struct InterleavingProbeStore {
        inner: Arc<dyn ObjectStore>,
        arm_gate: AtomicBool,
        slow_manifest_key: String,
        footer_seen: ManualResetEvent,
        inflight: AtomicUsize,
        max_inflight: AtomicUsize,
        parquet_gets: Mutex<HashMap<String, usize>>,
    }

    impl InterleavingProbeStore {
        fn enter(&self) {
            let cur = self.inflight.fetch_add(1, Ordering::AcqRel) + 1;
            self.max_inflight.fetch_max(cur, Ordering::AcqRel);
        }

        fn leave(&self) {
            self.inflight.fetch_sub(1, Ordering::AcqRel);
        }

        fn record_key(&self, key: &str) {
            if key.ends_with(".parquet") {
                *self.parquet_gets.lock().entry(key.to_owned()).or_default() += 1;
                if self.arm_gate.load(Ordering::Acquire) {
                    self.footer_seen.set();
                }
            }
        }
    }

    impl ObjectStore for InterleavingProbeStore {
        fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
            self.inner.file_len(key)
        }

        fn get_range<'a>(
            &'a self,
            key: &'a str,
            start: u64,
            len: usize,
        ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
            Box::pin(async move {
                self.enter();
                self.record_key(key);
                if self.arm_gate.load(Ordering::Acquire) && key == self.slow_manifest_key {
                    // Hold this manifest until a Stage 2 Parquet footer request arrives from
                    // another manifest; any Stage 1 -> Stage 2 barrier would time out here.
                    let waited = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        self.footer_seen.wait(),
                    )
                    .await;
                    if waited.is_err() {
                        self.leave();
                        exn::bail!(IoError::transport(
                            "Iceberg Stage 2 footer fetch did not overlap Stage 1 manifest fetch"
                        ));
                    }
                }
                let res = self.inner.get_range(key, start, len).await;
                self.leave();
                res
            })
        }
    }

    // Hold the very first manifest in the list so faster sibling manifests MUST decode and
    // trigger Stage 2 Parquet footer fetches before manifest 0 completes.
    let slow_manifest_key = resolve_iceberg_location(
        local.table_dir_ref(),
        Some(local.table_location_ref()),
        &local.manifest_list_ref()[local.data_manifest_indices_ref()[0]].manifest_path,
    );
    let probe = Arc::new(InterleavingProbeStore {
        inner: Arc::new(goose_io::LocalFileStore::default()),
        arm_gate: AtomicBool::new(false),
        slow_manifest_key,
        footer_seen: ManualResetEvent::new(),
        inflight: AtomicUsize::new(0),
        max_inflight: AtomicUsize::new(0),
        parquet_gets: Mutex::new(HashMap::new()),
    });

    let remote = IcebergTableSource::open_with_store(
        "interleave",
        local.metadata_location_ref().unwrap(),
        None,
        probe.clone(),
        Default::default(),
    )
    .unwrap();

    probe.arm_gate.store(true, Ordering::Release);
    // Filter matches every file's zone map range (`id >= 0`), exercising page-index planning
    // on every surviving Parquet file while proving tail_bytes avoids extra page-index GETs.
    let filters = vec![col("id").gte(lit(0i64))];
    let (morsels, stats) = remote
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filters, 1024))
        .unwrap();
    assert_eq!(stats.total_files, 24);
    assert_eq!(remote.loaded_manifest_count(), 6);
    assert_eq!(remote.parquet_footer_reads(), 24);
    assert!(
        probe.max_inflight.load(Ordering::Acquire) >= 2,
        "expected concurrent metadata fetches, saw max_inflight={}",
        probe.max_inflight.load(Ordering::Acquire)
    );
    // Every small Parquet file's footer + page index fits inside the 64 KiB tail fetch, so
    // `plan_morsels` must issue strictly 1 GET per Parquet file (0 extra page-index RTTs).
    {
        let gets = probe.parquet_gets.lock();
        assert_eq!(gets.len(), 24);
        for (file, &count) in gets.iter() {
            assert_eq!(
                count, 1,
                "expected 1 tail GET (zero extra page-index RTT) for {file}, got {count}"
            );
        }
    }

    let mut total_rows = 0usize;
    for m in &morsels {
        for batch in remote.read_morsel(m, 1024).unwrap() {
            total_rows += batch.num_rows;
        }
    }
    assert_eq!(total_rows, 6 * 120);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn repeated_text_key_deletes_filter_parquet_and_goose_morsels() {
    use goose_lakehouse::iceberg::metadata::IcebergDataFormat;
    use goose_lakehouse::test_utils::stage_scan::IoStageScanPayload;
    use goose_lakehouse::test_utils::stage_scan::decode_io_stage_scan;

    let schema = Schema::new(vec![Field::new("k", DataType::Utf8, false)]);
    let value = |i: usize| ScalarValue::Utf8(format!("out-of-line equality key {i}"));
    let batch = |values: &[ScalarValue]| {
        RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Utf8, values).unwrap()],
        )
        .unwrap()
    };
    for format in [IcebergDataFormat::Parquet, IcebergDataFormat::Goose] {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        IcebergTableWriter::write_table_with_options(
            &dir,
            &schema,
            &[batch(&(0..200).map(value).collect::<Vec<_>>())],
            goose_lakehouse::iceberg::BatchTableWriteOptions {
                partition: None,
                max_row_group_size: 200,
                positional_deletes: &[],
                format_version: 2,
                data_format: format,
            },
        )
        .unwrap();
        let source = IcebergTableSource::open("t", &dir, None).unwrap();
        let wire = source.encode_stage_source(&[]).unwrap().unwrap();
        let (IoStageScanPayload::Iceberg(raw), _, _) = decode_io_stage_scan(&wire).unwrap() else {
            panic!("expected Iceberg stage scan");
        };
        let mut scan =
            goose_lakehouse::test_utils::stage_scan::decode_iceberg_stage_scan(&raw).unwrap();
        for i in (0..200).step_by(2) {
            let path = dir.join(format!("delete-{i}.parquet"));
            goose_io::write_parquet_file_with_field_ids(
                &path,
                &schema,
                &[1],
                &[batch(&[value(i)])],
                1,
            )
            .unwrap();
            let mut delete = scan.surviving_data[0].tracked.clone();
            delete.sequence_number += 1;
            delete.file.content = 2;
            delete.file.file_size_in_bytes = path.metadata().unwrap().len() as i64;
            delete.file.file_path = path.to_str().unwrap().to_owned();
            delete.file.file_format = "PARQUET".into();
            delete.file.record_count = 1;
            delete.file.equality_ids = vec![1];
            scan.applicable_eq_deletes.push(delete);
        }
        let source =
            IcebergTableSource::from_stage_scan("t", schema.clone(), scan, Default::default())
                .unwrap();
        for grain in [200, 8] {
            let (tasks, _) = source
                .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], grain))
                .unwrap();
            goose_lakehouse::test_utils::iceberg::reader::deletes::ROW_KEY_READS.set(0);
            let mut rows = Vec::new();
            for task in tasks {
                for batch in source.read_morsel(&task, grain).unwrap() {
                    let batch = batch.compact();
                    rows.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
                }
            }
            assert_eq!(
                goose_lakehouse::test_utils::iceberg::reader::deletes::ROW_KEY_READS.get(),
                200
            );
            assert_eq!(rows, (1..200).step_by(2).map(value).collect::<Vec<_>>());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}

fn integer_snapshot() -> tempfile::TempDir {
    write_integers(&[2, 7], None)
}

fn partitioned_integers() -> tempfile::TempDir {
    write_integers(
        &[2, 7, 10],
        Some(PartitionConfig {
            source_col: "x".into(),
            partition_field_name: "x".into(),
            transform: PartitionTransform::Identity,
        }),
    )
}

fn write_integers(values: &[i32], partition: Option<PartitionConfig>) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
    let values: Vec<_> = values.iter().copied().map(ScalarValue::Int32).collect();
    let column = Vector::from_scalars(&DataType::Int32, &values).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    IcebergTableWriter::write_table(dir.path(), &schema, &[batch], partition, 1024, &[]).unwrap();
    dir
}

#[test]
fn snapshot_file_count_uses_manifests_when_summary_is_missing_or_stale() {
    let dir = partitioned_integers();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let expected = Some(PlannedFilePruning {
        total_files: 3,
        pruned_files: 0,
    });
    table
        .active_snapshot_summary_mut()
        .remove("total-data-files");
    assert_eq!(table.planned_file_pruning(&[]).unwrap(), expected);
    table
        .active_snapshot_summary_mut()
        .insert("total-data-files".into(), "1".into());
    assert_eq!(table.planned_file_pruning(&[]).unwrap(), expected);
    assert_eq!(table.loaded_manifest_count(), 0);
    assert_eq!(table.parquet_footer_reads(), 0);
}

#[test]
fn missing_v1_counts_remain_unknown_until_the_manifest_is_loaded() {
    let dir = partitioned_integers();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let idx = table.data_manifest_indices_ref()[0];
    let filter = [col("x").gt(lit(20_i32))];
    let empty = [RuntimeFilter::empty("x")];
    for (added, existing) in [(-1, 0), (3, -1), (-1, -1)] {
        table.manifest_list_mut()[idx].added_files_count = Some(added);
        table.manifest_list_mut()[idx].existing_files_count = Some(existing);
        assert_eq!(table.planned_file_pruning(&[]).unwrap(), None);
        assert_eq!(table.planned_file_pruning(&filter).unwrap(), None);
        let (tasks, stats) = table
            .plan_morsels(
                goose_vector::ScanPlanRequest::new(None, &[], 1024).with_runtime_filters(&empty),
            )
            .unwrap();
        assert!(tasks.is_empty());
        assert!(stats.file_counts_incomplete);
    }
    let wire = table.encode_stage_source(&filter).unwrap().unwrap();
    let (goose_lakehouse::test_utils::stage_scan::IoStageScanPayload::Iceberg(raw), _, _) =
        goose_lakehouse::test_utils::stage_scan::decode_io_stage_scan(&wire).unwrap()
    else {
        panic!("expected Iceberg stage scan");
    };
    let scan = goose_lakehouse::test_utils::stage_scan::decode_iceberg_stage_scan(&raw).unwrap();
    let worker = IcebergTableSource::from_stage_scan(
        "t",
        table.schema_ref().clone(),
        scan,
        Default::default(),
    )
    .unwrap();
    let (_, stats) = worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert!(stats.file_counts_incomplete);
    assert_eq!(table.loaded_manifest_count(), 0);

    table.load_manifest_cached(idx).unwrap();
    assert_eq!(
        table.planned_file_pruning(&filter).unwrap(),
        Some(PlannedFilePruning {
            total_files: 3,
            pruned_files: 3,
        })
    );
    let (_, stats) = table
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], 1024).with_runtime_filters(&empty),
        )
        .unwrap();
    assert!(!stats.file_counts_incomplete);
    assert_eq!((stats.pruned_files, stats.total_files), (3, 3));
    assert_eq!(table.parquet_footer_reads(), 0);
}

#[test]
fn empty_manifest_has_known_zero_live_files() {
    let dir = integer_snapshot();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let idx = table.data_manifest_indices_ref()[0];
    let manifest_path = table.manifest_list_ref()[idx].manifest_path.clone();
    let path = resolve_iceberg_path(dir.path(), &manifest_path);
    write_manifest_file(&path, &table.all_schemas_ref()[0], None, &[]).unwrap();
    let manifest = &mut table.manifest_list_mut()[idx];
    manifest.manifest_length = path.metadata().unwrap().len() as i64;
    manifest.added_files_count = Some(0);
    manifest.added_rows_count = Some(0);
    assert_eq!(
        table.planned_file_pruning(&[]).unwrap(),
        Some(PlannedFilePruning::default())
    );
    let (_, stats) = table
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], 1024)
                .with_runtime_filters(&[RuntimeFilter::empty("x")]),
        )
        .unwrap();
    assert!(!stats.file_counts_incomplete);
    assert_eq!((stats.pruned_files, stats.total_files), (0, 0));
    assert_eq!(table.loaded_manifest_count(), 0);
    assert!(table.load_manifest_cached(idx).unwrap().data.is_empty());
}

fn embed_legacy_deletes(table: &mut IcebergTableSource, contents: &[i32]) {
    let idx = table.data_manifest_indices_ref()[0];
    let (manifest_path, partition_spec_id) = {
        let manifest = &table.manifest_list_ref()[idx];
        (manifest.manifest_path.clone(), manifest.partition_spec_id)
    };
    let path = resolve_iceberg_path(table.table_dir_ref(), &manifest_path);
    let mut entries = read_manifest_file(&path).unwrap();
    for &content in contents {
        let mut delete = entries[0].clone();
        delete.data_file.content = content;
        delete.data_file.file_path = format!("data/delete-{content}.parquet");
        delete.data_file.record_count = 1;
        if content == 2 {
            delete.data_file.equality_ids = vec![table.ice_fields_ref()[0].id];
        }
        entries.push(delete);
    }
    write_manifest_file(
        &path,
        &table.all_schemas_ref()[0],
        table.partition_specs_ref().get(&partition_spec_id),
        &entries,
    )
    .unwrap();
    let manifest = &mut table.manifest_list_mut()[idx];
    manifest.manifest_length = path.metadata().unwrap().len() as i64;
    manifest.added_files_count = Some(entries.len() as i32);
    manifest.added_rows_count = Some(entries.iter().map(|e| e.data_file.record_count).sum());
}

#[test]
fn legacy_mixed_manifest_counts_only_live_data_after_parsing() {
    let dir = partitioned_integers();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    embed_legacy_deletes(&mut table, &[1, 2]);
    let idx = table.data_manifest_indices_ref()[0];
    table
        .active_snapshot_summary_mut()
        .insert("total-delete-files".into(), "2".into());
    let filter = [col("x").gt(lit(20_i32))];
    assert_eq!(table.planned_file_pruning(&[]).unwrap(), None);
    assert_eq!(table.planned_file_pruning(&filter).unwrap(), None);
    let (_, stats) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter, 1024))
        .unwrap();
    assert!(stats.file_counts_incomplete);
    assert_eq!(table.loaded_manifest_count(), 0);

    let parsed = table.load_manifest_cached(idx).unwrap();
    assert_eq!((parsed.pos_deletes.len(), parsed.eq_deletes.len()), (1, 1));
    assert_eq!(
        table.planned_file_pruning(&[]).unwrap(),
        Some(PlannedFilePruning {
            total_files: 3,
            pruned_files: 0,
        })
    );
    assert_eq!(
        table.planned_file_pruning(&filter).unwrap(),
        Some(PlannedFilePruning {
            total_files: 3,
            pruned_files: 3,
        })
    );
    let (_, stats) = table
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], 1024)
                .with_runtime_filters(&[RuntimeFilter::empty("x")]),
        )
        .unwrap();
    assert!(!stats.file_counts_incomplete);
    assert_eq!((stats.pruned_files, stats.total_files), (3, 3));
}

#[test]
fn contradictory_zero_file_count_with_positive_rows_is_incomplete_until_parsed() {
    let dir = partitioned_integers();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let idx = table.data_manifest_indices_ref()[0];
    table.manifest_list_mut()[idx].added_files_count = Some(0);
    table.manifest_list_mut()[idx].existing_files_count = Some(0);
    table.manifest_list_mut()[idx].added_rows_count = Some(3);
    let filter = [col("x").gt(lit(20_i32))];

    assert_eq!(table.planned_file_pruning(&filter).unwrap(), None);
    let (_, cold) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter, 1024))
        .unwrap();
    assert!(cold.file_counts_incomplete);
    assert_eq!(table.loaded_manifest_count(), 0);

    let parsed = table.load_manifest_cached(idx).unwrap();
    assert_eq!(parsed.data.len(), 3);
    assert_eq!(
        table.planned_file_pruning(&filter).unwrap(),
        Some(PlannedFilePruning {
            total_files: 3,
            pruned_files: 3,
        })
    );
    let (_, warm) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter, 1024))
        .unwrap();
    assert!(!warm.file_counts_incomplete);
    assert_eq!((warm.pruned_files, warm.total_files), (3, 3));
}

#[test]
fn negative_manifest_row_counts_round_trip_through_avro_as_incomplete_until_parsed() {
    let dir = partitioned_integers();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let idx = table.data_manifest_indices_ref()[0];
    table.manifest_list_mut()[idx].added_files_count = Some(0);
    table.manifest_list_mut()[idx].existing_files_count = Some(0);
    table.manifest_list_mut()[idx].added_rows_count = Some(-1);
    let metadata = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    let snapshot = &metadata.snapshots[0];
    // Write a manifest list fixture carrying an invalid negative `added_rows_count` (-1)
    // (the production writer rejects negative row counts).
    let schema = r#"{
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string"},
            {"name": "manifest_length", "type": "long"},
            {"name": "partition_spec_id", "type": "int"},
            {"name": "content", "type": "int"},
            {"name": "sequence_number", "type": "long"},
            {"name": "min_sequence_number", "type": "long"},
            {"name": "added_snapshot_id", "type": "long"},
            {"name": "added_files_count", "type": "int"},
            {"name": "existing_files_count", "type": "int"},
            {"name": "deleted_files_count", "type": "int"},
            {"name": "added_rows_count", "type": "long"},
            {"name": "existing_rows_count", "type": "long"},
            {"name": "deleted_rows_count", "type": "long"},
            {"name": "partitions", "type": ["null", {
                "type": "array",
                "items": {
                    "type": "record",
                    "name": "r508",
                    "fields": [
                        {"name": "contains_null", "type": "boolean"},
                        {"name": "contains_nan", "type": ["null", "boolean"]},
                        {"name": "lower_bound", "type": ["null", "bytes"]},
                        {"name": "upper_bound", "type": ["null", "bytes"]}
                    ]
                }
            }]}
        ]
    }"#;
    let m = &table.manifest_list_ref()[idx];
    let mut body = Vec::new();
    super::test_ocf::write_avro_bytes(&mut body, m.manifest_path.as_bytes());
    super::test_ocf::write_varint(&mut body, m.manifest_length);
    super::test_ocf::write_varint(&mut body, i64::from(m.partition_spec_id));
    super::test_ocf::write_varint(&mut body, i64::from(m.content));
    super::test_ocf::write_varint(&mut body, m.sequence_number);
    super::test_ocf::write_varint(&mut body, m.min_sequence_number);
    super::test_ocf::write_varint(&mut body, m.added_snapshot_id);
    super::test_ocf::write_varint(&mut body, i64::from(m.added_files_count.unwrap()));
    super::test_ocf::write_varint(&mut body, i64::from(m.existing_files_count.unwrap()));
    super::test_ocf::write_varint(&mut body, i64::from(m.deleted_files_count.unwrap()));
    super::test_ocf::write_varint(&mut body, m.added_rows_count.unwrap());
    super::test_ocf::write_varint(&mut body, m.existing_rows_count.unwrap_or(0));
    super::test_ocf::write_varint(&mut body, m.deleted_rows_count.unwrap());
    match &m.partitions {
        None => super::test_ocf::write_varint(&mut body, 0),
        Some(parts) => {
            super::test_ocf::write_varint(&mut body, 1);
            if !parts.is_empty() {
                super::test_ocf::write_varint(&mut body, parts.len() as i64);
                for p in parts {
                    body.push(u8::from(p.contains_null));
                    match p.contains_nan {
                        None => super::test_ocf::write_varint(&mut body, 0),
                        Some(b) => {
                            super::test_ocf::write_varint(&mut body, 1);
                            body.push(u8::from(b));
                        }
                    }
                    for bound in [&p.lower_bound, &p.upper_bound] {
                        match bound {
                            None => super::test_ocf::write_varint(&mut body, 0),
                            Some(b) => {
                                super::test_ocf::write_varint(&mut body, 1);
                                super::test_ocf::write_avro_bytes(&mut body, b);
                            }
                        }
                    }
                }
            }
            super::test_ocf::write_varint(&mut body, 0);
        }
    }
    std::fs::write(
        resolve_iceberg_path(dir.path(), &snapshot.manifest_list),
        super::test_ocf::write_test_ocf(schema, &[], 1, &body),
    )
    .unwrap();

    let reopened = IcebergTableSource::open("t", dir.path(), None).unwrap();
    assert_eq!(reopened.manifest_list_ref()[idx].added_rows_count, Some(-1));
    let filter = [col("x").gt(lit(20_i32))];
    assert_eq!(reopened.planned_file_pruning(&filter).unwrap(), None);
    let (_, cold) = reopened
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter, 1024))
        .unwrap();
    assert!(cold.file_counts_incomplete);
    assert_eq!(reopened.loaded_manifest_count(), 0);

    let parsed = reopened.load_manifest_cached(idx).unwrap();
    assert_eq!(parsed.data.len(), 3);
    assert_eq!(
        reopened.planned_file_pruning(&filter).unwrap(),
        Some(PlannedFilePruning {
            total_files: 3,
            pruned_files: 3,
        })
    );
    let (_, warm) = reopened
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter, 1024))
        .unwrap();
    assert!(!warm.file_counts_incomplete);
    assert_eq!((warm.pruned_files, warm.total_files), (3, 3));
}

#[test]
fn append_preserves_unknown_delete_totals_for_inherited_mixed_manifest() {
    let dir = integer_snapshot();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    embed_legacy_deletes(&mut table, &[1, 2]);
    let mut metadata =
        goose_lakehouse::IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    let snapshot = &mut metadata.snapshots[0];
    let keys = [
        "total-delete-files",
        "total-position-deletes",
        "total-equality-deletes",
    ];
    for key in keys {
        snapshot.summary.remove(key);
    }
    write_manifest_list_with_meta(
        &resolve_iceberg_path(dir.path(), &snapshot.manifest_list),
        table.manifest_list_ref(),
        2,
        snapshot.snapshot_id,
        snapshot.parent_snapshot_id,
        snapshot.sequence_number.try_into().unwrap(),
    )
    .unwrap();
    std::fs::write(
        table.metadata_location_ref().as_ref().unwrap(),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();

    let mut config = SinkConfig::new(dir.path());
    config.format = SinkFormat::Iceberg;
    config.write_mode = SinkWriteMode::Append;
    let stage = staging_dir_for(dir.path(), &goose_io::new_run_id());
    let schema = table.schema_ref();
    let mut writer = DriverSinkWriter::new(config.clone(), schema.clone(), stage, 0, 0).unwrap();
    let column = Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(11)]).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    writer.write_batch(&batch).unwrap();
    commit_sink(&config, schema, vec![writer.finish().unwrap()]).unwrap();

    let appended = IcebergTableSource::open("t", dir.path(), None).unwrap();
    for key in keys {
        assert!(
            !appended.active_snapshot_summary_ref().contains_key(key),
            "{key}"
        );
    }
    assert_eq!(appended.planned_file_pruning(&[]).unwrap(), None);
    let (_, stats) = appended
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], 1024)
                .with_runtime_filters(&[RuntimeFilter::empty("x")]),
        )
        .unwrap();
    assert!(stats.file_counts_incomplete);
    assert_eq!(appended.try_delete_file_count().unwrap(), 2);
    assert_eq!(
        appended.planned_file_pruning(&[]).unwrap(),
        Some(PlannedFilePruning {
            total_files: 2,
            pruned_files: 0,
        })
    );
}

fn snapshot_with_position_delete() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
    let column = Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(7)]).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    IcebergTableWriter::write_table(dir.path(), &schema, &[batch], None, 1024, &[(0, vec![0])])
        .unwrap();
    dir
}

#[test]
fn delete_count_ignores_understated_manifest_list_counts_before_and_after_caching() {
    let dir = snapshot_with_position_delete();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    table
        .active_snapshot_summary_mut()
        .remove("total-delete-files");
    let del_idx = table.delete_manifest_indices_ref()[0];
    let manifest = &mut table.manifest_list_mut()[del_idx];
    manifest.added_files_count = Some(0);
    manifest.existing_files_count = Some(0);
    assert_eq!(table.loaded_manifest_count(), 0);
    let cold = table.try_delete_file_count().unwrap();
    assert_eq!(cold, 1);
    assert_eq!(table.loaded_manifest_count(), 2);
    assert_eq!(table.try_delete_file_count().unwrap(), cold);
}

#[test]
fn delete_count_includes_embedded_and_separate_deletes_before_and_after_caching() {
    let dir = snapshot_with_position_delete();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    embed_legacy_deletes(&mut table, &[2]);
    table
        .active_snapshot_summary_mut()
        .remove("total-delete-files");
    let del_idx = table.delete_manifest_indices_ref()[0];
    table.manifest_list_mut()[del_idx].added_files_count = Some(-1);
    assert_eq!(table.loaded_manifest_count(), 0);
    for _ in 0..2 {
        assert_eq!(table.try_delete_file_count().unwrap(), 2);
        assert_eq!(table.loaded_manifest_count(), 2);
    }
}

#[test]
fn worker_local_empty_filter_counts_only_owned_files() {
    let dir = partitioned_integers();
    let table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let filter = [col("x").gte(lit(7_i32))];
    let empty = [RuntimeFilter::empty("x")];
    for (worker, local) in [&[][..], &empty[..]].into_iter().enumerate() {
        let (tasks, stats) = table
            .plan_worker_files(
                goose_vector::ScanPlanRequest::new(None, &filter, 1024)
                    .with_runtime_filters(local)
                    .with_drivers(1),
                0,
                &mut |files| {
                    assert_eq!(files.len(), 2);
                    Some(vec![worker == 0, worker == 1])
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(tasks.is_empty(), worker == 1);
        assert!(!stats.file_counts_incomplete);
        assert_eq!(stats.total_files, 2 - worker);
        assert_eq!(stats.pruned_files, 1);
    }
    assert_eq!(table.parquet_footer_reads(), 1);
}

#[test]
fn iceberg_planned_pruning_omits_incomplete_metadata_without_opening_data() {
    let dir = integer_snapshot();
    let mut table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let filter = [col("x").eq(lit(7_i32))];
    let index = table.data_manifest_indices_ref()[0];
    let original = table.manifest_list_ref()[index].clone();
    for length in [0, i64::MAX] {
        table.manifest_list_mut()[index].manifest_length = length;
        assert_eq!(table.planned_file_pruning(&filter).unwrap(), None);
    }
    table.manifest_list_mut()[index] = original.clone();
    table.manifest_list_mut()[index]
        .manifest_path
        .push_str(".unavailable");
    assert_eq!(table.planned_file_pruning(&filter).unwrap(), None);
    assert_eq!(table.loaded_manifest_count(), 0);
    table.manifest_list_mut()[index] = original;
    assert_eq!(
        table.planned_file_pruning(&filter).unwrap(),
        Some(PlannedFilePruning {
            pruned_files: 0,
            total_files: 1
        })
    );
    assert_eq!(table.loaded_manifest_count(), 1);
    assert_eq!(table.parquet_footer_reads(), 0);
}

#[test]
fn added_time_column_uses_its_iceberg_default() {
    let dir = integer_snapshot();
    let table = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let file = table.try_data_files().unwrap().remove(0);
    let field = Field::new("clock", DataType::Int64, false);
    let added: goose_lakehouse::test_utils::iceberg::reader::IcebergField =
        serde_json::from_value(serde_json::json!({
            "id": 2, "name": "clock", "type": "time", "required": true,
            "initial-default": "12:34:56.000000", "write-default": "00:00:00.000001"
        }))
        .unwrap();
    let source = goose_lakehouse::test_utils::iceberg::reader::evolution::absent_column_source(
        &field, &added, &file, None,
    )
    .unwrap();
    assert!(matches!(
        source,
        goose_lakehouse::test_utils::iceberg::reader::FileColumnSource::Constant(
            ScalarValue::Int64(45_296_000_000)
        )
    ));
    assert_eq!(
        added.scalar_default(&added.write_default).unwrap(),
        ScalarValue::Int64(1)
    );
    for invalid in ["24:00:00", "12:00:00.0000001", "12:00:60"] {
        assert!(added.scalar_default(&serde_json::json!(invalid)).is_err());
    }
}

#[test]
fn v3_appendix_d_nested_struct_list_map_defaults_decode_by_schema() {
    use goose_ir::variant::VariantRef;

    let struct_field: goose_lakehouse::test_utils::iceberg::reader::IcebergField =
        serde_json::from_value(serde_json::json!({
            "id": 10,
            "name": "meta",
            "type": {
                "type": "struct",
                "fields": [
                    {"id": 11, "name": "count", "required": true, "type": "int"},
                    {"id": 12, "name": "day", "required": false, "type": "date"},
                    {"id": 13, "name": "tag", "required": false, "type": "string", "initial-default": "v0"},
                    {"id": 14, "name": "note", "required": false, "type": "string"}
                ]
            },
            "required": false,
            "initial-default": {"11": 42, "12": "2026-01-02"}
        }))
        .unwrap();
    let ScalarValue::Variant(v) = struct_field
        .scalar_default(&struct_field.initial_default)
        .unwrap()
    else {
        panic!("expected Variant for struct default");
    };
    assert_eq!(v.as_ref().get_field("count"), Some(VariantRef::Int(42)));
    assert_eq!(v.as_ref().get_field("tag"), Some(VariantRef::String("v0")));
    assert_eq!(v.as_ref().get_field("note"), Some(VariantRef::JsonNull));
    assert!(matches!(
        v.as_ref().get_field("day"),
        Some(VariantRef::Date32(_))
    ));
    // Field names instead of stringified field-ids must fail closed.
    assert!(
        struct_field
            .scalar_default(&serde_json::json!({"count": 42}))
            .is_err()
    );

    let map_field: goose_lakehouse::test_utils::iceberg::reader::IcebergField =
        serde_json::from_value(serde_json::json!({
            "id": 20,
            "name": "labels",
            "type": {
                "type": "map",
                "key-id": 21,
                "key": "string",
                "value-id": 22,
                "value": "long",
                "value-required": true
            },
            "required": false,
            "initial-default": {"keys": ["env", "tier"], "values": [1, 2]}
        }))
        .unwrap();
    let ScalarValue::Variant(mv) = map_field
        .scalar_default(&map_field.initial_default)
        .unwrap()
    else {
        panic!("expected Variant for map default");
    };
    assert_eq!(mv.as_ref().get_field("env"), Some(VariantRef::Int(1)));
    assert_eq!(mv.as_ref().get_field("tier"), Some(VariantRef::Int(2)));
    assert_eq!(mv.as_ref().get_field("keys"), None);
    // Mismatched keys/values or raw JSON objects must fail closed.
    assert!(
        map_field
            .scalar_default(&serde_json::json!({"keys": ["a"], "values": [1, 2]}))
            .is_err()
    );
    assert!(
        map_field
            .scalar_default(&serde_json::json!({"env": 1}))
            .is_err()
    );

    // Binary map default keys use bare lowercase hex matching Parquet MAP keys.
    let bin_map_field: goose_lakehouse::test_utils::iceberg::reader::IcebergField =
        serde_json::from_value(serde_json::json!({
            "id": 25,
            "name": "bin_labels",
            "type": {
                "type": "map",
                "key-id": 26,
                "key": "binary",
                "value-id": 27,
                "value": "long",
                "value-required": true
            },
            "required": false,
            "initial-default": {"keys": ["00abff"], "values": [7]}
        }))
        .unwrap();
    let ScalarValue::Variant(bmv) = bin_map_field
        .scalar_default(&bin_map_field.initial_default)
        .unwrap()
    else {
        panic!("expected Variant for binary map default");
    };
    assert_eq!(bmv.as_ref().get_field("00abff"), Some(VariantRef::Int(7)));
    assert_eq!(bmv.as_ref().get_field("\\x00abff"), None);

    // Nanosecond timestamp map default keys reject sub-microsecond truncation and accept exact
    // microsecond-aligned timestamps.
    let ts_ns_map_field: goose_lakehouse::test_utils::iceberg::reader::IcebergField =
        serde_json::from_value(serde_json::json!({
            "id": 28,
            "name": "ts_ns_labels",
            "type": {
                "type": "map",
                "key-id": 29,
                "key": "timestamp_ns",
                "value-id": 30,
                "value": "long",
                "value-required": true
            },
            "required": false,
            "initial-default": {
                "keys": ["1970-01-01T00:00:00.000001000"],
                "values": [10]
            }
        }))
        .unwrap();
    let ScalarValue::Variant(tsmv) = ts_ns_map_field
        .scalar_default(&ts_ns_map_field.initial_default)
        .unwrap()
    else {
        panic!("expected Variant for timestamp_ns map default");
    };
    assert_eq!(
        tsmv.as_ref().get_field("1970-01-01 00:00:00.000001"),
        Some(VariantRef::Int(10))
    );
    assert!(
        ts_ns_map_field
            .scalar_default(&serde_json::json!({
                "keys": ["1970-01-01T00:00:00.000001001", "1970-01-01T00:00:00.000001999"],
                "values": [10, 20]
            }))
            .is_err()
    );
    let upper_ts_ns_map_field: goose_lakehouse::test_utils::iceberg::reader::IcebergField =
        serde_json::from_value(serde_json::json!({
            "id": 31,
            "name": "upper_ts_ns_labels",
            "type": {
                "type": "map",
                "key-id": 32,
                "key": "TIMESTAMP_NS",
                "value-id": 33,
                "value": "long",
                "value-required": true
            },
            "required": false,
            "initial-default": {
                "keys": [1001, 1999],
                "values": [10, 20]
            }
        }))
        .unwrap();
    assert!(
        upper_ts_ns_map_field
            .scalar_default(&upper_ts_ns_map_field.initial_default)
            .is_err()
    );

    let list_field: goose_lakehouse::test_utils::iceberg::reader::IcebergField =
        serde_json::from_value(serde_json::json!({
            "id": 30,
            "name": "items",
            "type": {
                "type": "list",
                "element-id": 31,
                "element-required": true,
                "element": {
                    "type": "struct",
                    "fields": [{"id": 32, "name": "k", "required": true, "type": "int"}]
                }
            },
            "required": false,
            "initial-default": [{"32": 7}, {"32": 9}]
        }))
        .unwrap();
    let ScalarValue::Variant(lv) = list_field
        .scalar_default(&list_field.initial_default)
        .unwrap()
    else {
        panic!("expected Variant for list default");
    };
    assert_eq!(
        lv.as_ref().get_index(0).and_then(|e| e.get_field("k")),
        Some(VariantRef::Int(7))
    );
    assert_eq!(
        lv.as_ref().get_index(1).and_then(|e| e.get_field("k")),
        Some(VariantRef::Int(9))
    );
}

#[test]
fn existing_entry_with_none_sequence_does_not_inherit_manifest_sequence() {
    use goose_lakehouse::iceberg::manifest::DataFileEntry;
    use goose_lakehouse::iceberg::manifest::ManifestEntry;
    use goose_lakehouse::iceberg::manifest::ManifestListEntry;
    use goose_lakehouse::iceberg::manifest::write_manifest_file;
    use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;

    let dir = integer_snapshot();
    let meta = goose_lakehouse::IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap().clone();
    let ml_path = dir.path().join(
        snap.manifest_list
            .trim_start_matches(&meta.location)
            .trim_start_matches('/'),
    );
    let mut mlist = goose_lakehouse::iceberg::manifest::read_manifest_list(&ml_path).unwrap();
    let manifest_path = dir.path().join(
        mlist[0]
            .manifest_path
            .trim_start_matches(&meta.location)
            .trim_start_matches('/'),
    );
    let mut entries =
        goose_lakehouse::iceberg::manifest::read_manifest_file(&manifest_path).unwrap();
    // Rewrite data entry as EXISTING (`status = 0`) with `sequence_number = None` inside a
    // manifest whose `manifest.sequence_number = 5`, plus a pos-delete at `sequence_number = 3`
    // deleting row 0. If EXISTING wrongly inherited seq=5, the delete (seq=3) would be skipped!
    let data_path = entries[0].data_file.file_path.clone();
    entries[0].status = 0;
    entries[0].sequence_number = None;
    write_manifest_file(
        &manifest_path,
        meta.current_schema().unwrap(),
        None,
        &entries,
    )
    .unwrap();
    mlist[0].manifest_length = std::fs::metadata(&manifest_path).unwrap().len() as i64;
    mlist[0].sequence_number = 5;
    mlist[0].min_sequence_number = 0;
    mlist[0].added_files_count = Some(0);
    mlist[0].existing_files_count = Some(entries.len() as i32);
    mlist[0].added_rows_count = Some(0);
    mlist[0].existing_rows_count = Some(entries.iter().map(|e| e.data_file.record_count).sum());

    // Write a separate position-delete file at seq=3 deleting row 0 of `data_path`.
    let del_parquet = dir.path().join("data/pos-del-seq3.parquet");
    let del_schema = Schema::new(vec![
        Field::non_null("file_path", DataType::Utf8),
        Field::non_null("pos", DataType::Int64),
    ]);
    let del_batch = RowVector::new(
        Arc::new(del_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(data_path)]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(0)]).unwrap(),
        ],
    )
    .unwrap();
    goose_io::write_parquet_file(&del_parquet, &del_schema, &[del_batch], 1024).unwrap();
    let del_uri = format!(
        "{}/data/pos-del-seq3.parquet",
        meta.location.trim_end_matches('/')
    );
    let del_manifest = dir.path().join("metadata/del-seq3.avro");
    let del_entry = ManifestEntry {
        status: 1,
        snapshot_id: Some(snap.snapshot_id),
        sequence_number: Some(3),
        file_sequence_number: Some(3),
        first_row_id: None,
        data_file: DataFileEntry {
            content: 1,
            file_path: del_uri,
            file_format: "PARQUET".into(),
            partition: Default::default(),
            record_count: 1,
            file_size_in_bytes: std::fs::metadata(&del_parquet).unwrap().len() as i64,
            column_sizes: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
            nan_value_counts: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            split_offsets: vec![],
            equality_ids: vec![],
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    };
    write_manifest_file(
        &del_manifest,
        meta.current_schema().unwrap(),
        None,
        &[del_entry],
    )
    .unwrap();
    mlist.push(ManifestListEntry {
        manifest_path: format!(
            "{}/metadata/del-seq3.avro",
            meta.location.trim_end_matches('/')
        ),
        manifest_length: std::fs::metadata(&del_manifest).unwrap().len() as i64,
        partition_spec_id: 0,
        content: 1,
        sequence_number: 3,
        min_sequence_number: 3,
        added_snapshot_id: snap.snapshot_id,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(1),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: Some(vec![]),
        first_row_id: None,
    });
    write_manifest_list_with_meta(&ml_path, &mlist, 2, snap.snapshot_id, None, 5).unwrap();

    let source = IcebergTableSource::open("t", dir.path(), None).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let mut rows = Vec::new();
    for m in &morsels {
        for batch in source.read_morsel(m, 1024).unwrap() {
            for r in batch.active_indices() {
                rows.push(batch.get_row(r));
            }
        }
    }
    // `integer_snapshot` has 2 rows (2, 7); deleting pos 0 must leave exactly 1 row!
    assert_eq!(
        rows.len(),
        1,
        "EXISTING file with seq=None must resolve to seq=0 so seq=3 position delete still applies"
    );
}

// Model a second live file in a rewritten manifest, before either statistics
// path consumes it. Each path starts with a fresh source.
fn second_file_metrics(
    table: &IcebergTableSource,
    update: impl FnOnce(&mut goose_lakehouse::test_utils::iceberg::reader::DataFileEntry),
) {
    let [index] = table.data_manifest_indices_ref()[..] else {
        panic!("expected one manifest")
    };
    table.load_manifest_cached(index).unwrap();
    let mut cache = table.manifest_cache_ref().write();
    let files = &mut Arc::get_mut(cache.get_mut(&index).unwrap()).unwrap().data;
    let mut second = files[0].0.clone();
    second.file.file_path.push_str(".second");
    update(&mut second.file);
    files.push((
        second,
        goose_lakehouse::test_utils::iceberg::reader::FileOrigin {
            snapshot_id: None,
            lineage: (None, 2),
        },
    ));
}

fn load_bounds(table: &IcebergTableSource, prepared: bool) {
    if prepared {
        table.prepare_statistics().unwrap();
        assert!(table.all_data_files_ref().read().is_none());
    } else {
        assert_eq!(table.try_data_files().unwrap().len(), 2);
    }
}

#[test]
fn integer_bounds_require_complete_live_file_metrics() {
    let dir = integer_snapshot();
    for prepared in [true, false] {
        let check =
            |mutate: fn(&mut goose_lakehouse::test_utils::iceberg::reader::DataFileEntry),
             expected| {
                let table = IcebergTableSource::open("t", dir.path(), None).unwrap();
                assert_eq!(table.integer_bounds("x"), None);
                second_file_metrics(&table, |file| {
                    file.lower_bounds
                        .insert(1, (-91_i32).to_le_bytes().to_vec());
                    file.upper_bounds.insert(1, 500_i32.to_le_bytes().to_vec());
                    mutate(file);
                });
                load_bounds(&table, prepared);
                assert_eq!(table.integer_bounds("x"), expected, "prepared={prepared}");
            };
        check(|_| {}, Some((-91, 500)));
        check(
            |f| {
                f.lower_bounds.clear();
                f.null_value_counts.clear();
            },
            None,
        );
        check(
            |f| {
                f.upper_bounds.clear();
                f.null_value_counts.clear();
            },
            None,
        );
        check(
            |f| {
                f.lower_bounds.clear();
                f.null_value_counts.insert(1, 1);
            },
            None,
        );
        check(
            |f| {
                f.lower_bounds.clear();
                f.upper_bounds.clear();
                f.null_value_counts.insert(1, f.record_count);
            },
            Some((2, 7)),
        );
        check(
            |f| {
                f.lower_bounds.clear();
                f.nan_value_counts.insert(1, f.record_count);
            },
            None,
        );
        check(
            |f| {
                f.lower_bounds.insert(1, 501_i32.to_le_bytes().to_vec());
            },
            None,
        );
        check(
            |f| {
                f.upper_bounds.insert(1, i64::MAX.to_le_bytes().to_vec());
            },
            None,
        );
    }
}

#[test]
fn integer_bounds_decline_mixed_schema_files() {
    let dir = integer_snapshot();
    for promote in [false, true] {
        for prepared in [true, false] {
            let mut metadata =
                goose_lakehouse::IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
            let mut evolved = metadata.schemas[0].clone();
            evolved.schema_id = 1;
            if promote {
                evolved.fields[0].ty = "long".into();
            } else {
                let mut reused = evolved.fields[0].clone();
                reused.id = 2;
                evolved.fields[0].name = "renamed".into();
                evolved.fields.push(reused);
            }
            metadata.schemas.push(evolved);
            metadata.current_schema_id = 1;
            let table = IcebergTableSource::open_local_metadata(
                "t".into(),
                dir.path().to_owned(),
                metadata,
                None,
            )
            .unwrap();
            second_file_metrics(&table, |f| {
                if promote {
                    f.lower_bounds.insert(1, i64::MIN.to_le_bytes().to_vec());
                    f.upper_bounds.insert(1, i64::MAX.to_le_bytes().to_vec());
                } else {
                    f.lower_bounds.insert(2, (-80_i32).to_le_bytes().to_vec());
                    f.upper_bounds.insert(2, 200_i32.to_le_bytes().to_vec());
                }
            });
            load_bounds(&table, prepared);
            assert_eq!(table.integer_bounds("x"), None);
            if !promote {
                assert_eq!(table.ice_fields_ref()[1].id, 2);
                assert_eq!(table.integer_bounds("renamed"), None);
            }
        }
    }
}

fn check_equality_probes(deletes: &[Vector], data: &[Vector], expected: &[u32]) {
    use goose_lakehouse::test_utils::iceberg::reader::deletes::BoundEqualityDelete;
    use goose_lakehouse::test_utils::iceberg::reader::deletes::EqualityDeleteSet;
    use goose_vector::SelectivityVector;

    for limit in [usize::MAX, 0] {
        let ids = (1..=deletes.len() as i32).collect();
        let set = EqualityDeleteSet::from_columns(ids, deletes, limit).unwrap();
        let path = set.spill_path().map(std::path::Path::to_owned);
        assert_eq!(path.is_some(), limit == 0);
        let bound = BoundEqualityDelete::new((0..deletes.len()).collect(), vec![Arc::new(set)]);
        let rows = data[0].len();
        let mut selection = None;
        assert_eq!(
            bound.filter(data, rows, &mut selection).unwrap(),
            !expected.is_empty()
        );
        assert_eq!(
            selection
                .unwrap_or_else(|| SelectivityVector::all(rows))
                .to_indices(),
            expected
        );
        drop(bound);
        if let Some(path) = path {
            assert!(!path.exists());
        }
    }
}

#[test]
fn equality_delete_typed_and_spilled_keys_match_after_widening() {
    let ids = (0..10_000).map(ScalarValue::Int32).collect::<Vec<_>>();
    let mut values = (0..10_001).map(ScalarValue::Int64).collect::<Vec<_>>();
    values.push(ScalarValue::Int64(1 << 32));
    check_equality_probes(
        &[Vector::from_scalars(&DataType::Int32, &ids).unwrap()],
        &[Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        &[10_000, 10_001],
    );
    check_equality_probes(
        &[Vector::new_constant(ScalarValue::Int64(-1), 3)],
        &[Vector::new_constant(ScalarValue::Int32(-1), 5)],
        &[],
    );
    check_equality_probes(
        &[Vector::new_constant(ScalarValue::UInt64(u64::MAX), 1)],
        &[Vector::new_constant(ScalarValue::Int64(-1), 1)],
        &[0],
    );
    let text = |values: &[Option<&str>]| {
        let values = values
            .iter()
            .map(|v| match v {
                Some(s) => ScalarValue::Utf8((*s).into()),
                None => ScalarValue::Null(DataType::Utf8),
            })
            .collect::<Vec<_>>();
        Vector::from_scalars(&DataType::Utf8, &values).unwrap()
    };
    let long = "a".repeat(90_000);
    check_equality_probes(
        &[text(&[Some(""), None, Some(&long), Some("")])],
        &[text(&[None, Some(""), Some("a"), Some(&long)])],
        &[2],
    );
}

#[test]
fn equality_delete_composite_keys_preserve_boundaries_and_canonical_values() {
    use goose_ir::variant::parse_json;
    let text = |values: [&str; 4]| {
        Vector::from_scalars(
            &DataType::Utf8,
            &values.map(|v| ScalarValue::Utf8(v.into())),
        )
        .unwrap()
    };
    let floats = |values: [f64; 4]| {
        Vector::from_scalars(&DataType::Float64, &values.map(ScalarValue::Float64)).unwrap()
    };
    let variants = |values: [&str; 4]| {
        Vector::from_scalars(
            &DataType::Variant,
            &values.map(|v| ScalarValue::Variant(parse_json(v).unwrap())),
        )
        .unwrap()
    };
    let nan = f64::from_bits(f64::NAN.to_bits() | 1);
    check_equality_probes(
        &[
            Vector::new_constant(ScalarValue::Int32(7), 4),
            Vector::new_null(DataType::Int32, 4),
            Vector::new_constant(ScalarValue::Decimal128(120, 10, 1), 4),
            text(["ab"; 4]),
            text(["c"; 4]),
            floats([-0.0, nan, 0.0, nan]),
            variants(["[[1],2]"; 4]),
        ],
        &[
            Vector::new_constant(ScalarValue::UInt64(7), 4),
            Vector::new_null(DataType::Int64, 4),
            Vector::new_constant(ScalarValue::Decimal128(1200, 10, 2), 4),
            text(["ab", "ab", "a", "ab"]),
            text(["c", "c", "bc", "c"]),
            floats([0.0, f64::NAN, 0.0, 0.0]),
            variants(["[[1.0],2]", "[[1],2]", "[[1],2]", "[[1,2]]"]),
        ],
        &[2, 3],
    );
}

#[test]
fn equality_delete_spill_propagates_read_errors_only_for_selected_rows() {
    use goose_lakehouse::test_utils::iceberg::reader::deletes::BoundEqualityDelete;
    use goose_lakehouse::test_utils::iceberg::reader::deletes::EqualityDeleteSet;
    use goose_vector::SelectivityVector;
    let data = [Vector::new_constant(ScalarValue::Int64(1), 1)];
    let set = EqualityDeleteSet::from_columns(vec![1], &data, 0).unwrap();
    let path = set.spill_path().unwrap().to_owned();
    let bound = BoundEqualityDelete::new(vec![0], vec![Arc::new(set)]);
    std::fs::write(&path, []).unwrap();
    let mut none = Some(SelectivityVector::from_sorted_u32_indices(1, &[]));
    assert!(!bound.filter(&data, 1, &mut none).unwrap());
    assert!(bound.filter(&data, 1, &mut None).is_err());
    drop(bound);
    assert!(!path.exists());
}

#[test]
#[ignore = "manual release comparison of equality delete probes"]
fn equality_delete_probe_throughput() {
    use std::hint::black_box;

    use fastant::Instant;
    use goose_ir::hash::TableSet;
    use goose_lakehouse::test_utils::iceberg::reader::deletes::BoundEqualityDelete;
    use goose_lakehouse::test_utils::iceberg::reader::deletes::EqKeyValue;
    use goose_lakehouse::test_utils::iceberg::reader::deletes::EqualityDeleteSet;

    let make = |rows: i64| {
        let values = (0..rows).map(ScalarValue::Int64).collect::<Vec<_>>();
        Vector::from_scalars(&DataType::Int64, &values).unwrap()
    };
    let data = [make(200_000)];
    let legacy: TableSet<_> = (0..100_000).map(|v| vec![EqKeyValue::Int64(v)]).collect();
    let set = EqualityDeleteSet::from_columns(vec![1], &[make(100_000)], usize::MAX).unwrap();
    let bound = BoundEqualityDelete::new(vec![0], vec![Arc::new(set)]);
    let now = Instant::now();
    for _ in 0..10 {
        let mut key = Vec::with_capacity(data.len());
        let mut keep = goose_vector::MutableBitmap::with_capacity(200_000);
        let data = black_box(&data);
        for row in 0..200_000 {
            key.clear();
            key.extend(data.iter().map(|column| match column {
                Vector::Flat(goose_vector::FlatVector::Int64 { values, .. }) => {
                    EqKeyValue::Int64(values[row])
                }
                _ => unreachable!(),
            }));
            keep.push(!legacy.contains(key.as_slice()));
        }
        assert_eq!(
            goose_vector::SelectivityVector::from_bitmap(keep.freeze()).active_count(),
            100_000
        );
    }
    let old = now.elapsed();
    let now = Instant::now();
    for _ in 0..10 {
        let mut selection = None;
        bound
            .filter(black_box(&data), 200_000, &mut selection)
            .unwrap();
        assert_eq!(selection.unwrap().active_count(), 100_000);
    }
    eprintln!(
        "2M single-column probes, row vectors {old:?}, typed {:?}",
        now.elapsed()
    );
}

#[test]
fn negative_null_count_in_manifest_does_not_prune_is_null() {
    let (_dir, _direct, snapshot) = estimate_sources();
    let seq_field_id = snapshot
        .ice_fields_ref()
        .iter()
        .find(|f| f.name == "sequence")
        .unwrap()
        .id;
    {
        let mut manifests = snapshot.manifest_cache_ref().write();
        let manifest = manifests
            .get_mut(&snapshot.data_manifest_indices_ref()[0])
            .unwrap();
        let (tracked, _) = &mut Arc::get_mut(manifest).unwrap().data[0];
        // External writers may emit `-1` to signal unknown null counts.
        tracked.file.null_value_counts.insert(seq_field_id, -1);
    }
    let is_null = [goose_ir::Expr::IsNull(Box::new(col("sequence")))];
    let (morsels, plan_stats) = snapshot
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[2]),
            &is_null,
            1024,
        ))
        .unwrap();
    assert_eq!(
        plan_stats.pruned_files, 0,
        "unknown (-1) null_value_counts must not prune IS NULL queries"
    );
    assert!(!morsels.is_empty());
}
