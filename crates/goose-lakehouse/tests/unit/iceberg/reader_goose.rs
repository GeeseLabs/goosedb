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

//! Apache Iceberg tables whose data files are `.goose` files.

use std::collections::BTreeSet;
use std::io::Cursor;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::IoMorsel;
use goose_io::ParquetMorsel;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::goose_db::GooseFile;
use goose_lakehouse::goose_db::GooseFileWriter;
use goose_lakehouse::goose_db::GooseTableSource;
use goose_lakehouse::goose_db::GooseWriteOptions;
use goose_lakehouse::iceberg::IcebergTableSource;
use goose_lakehouse::iceberg::manifest::decode_iceberg_bound;
use goose_lakehouse::iceberg::manifest::encode_iceberg_bound;
use goose_lakehouse::iceberg::metadata::IcebergDataFormat;
use goose_lakehouse::iceberg::metadata::IcebergField;
use goose_lakehouse::iceberg::metadata::IcebergTableMetadata;
use goose_lakehouse::iceberg::metadata::WRITE_FORMAT_DEFAULT;
use goose_lakehouse::iceberg::writer::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::PartitionConfig;
use goose_lakehouse::iceberg::writer::PartitionTransform;
use goose_lakehouse::sink::DriverSinkWriter;
use goose_lakehouse::sink::SinkConfig;
use goose_lakehouse::sink::SinkFormat;
use goose_lakehouse::sink::SinkWriteMode;
use goose_lakehouse::sink::commit_sink;
use goose_lakehouse::sink::staging_dir_for;
use goose_lakehouse::test_utils::goose_db::GooseFileTestExt;
use goose_lakehouse::test_utils::goose_db::GooseFragment;
use goose_lakehouse::test_utils::goose_db::GooseTableSourceTestExt;
use goose_lakehouse::test_utils::iceberg::reader::IcebergGooseMorsel;
use goose_lakehouse::test_utils::iceberg::reader::IcebergTableSourceTestExt;
use goose_lakehouse::test_utils::iceberg::writer::ParquetFooterStatsTestExt;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::Vector;

fn temp_table(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("goose_ice_gf_{tag}_{}", goose_io::new_run_id()))
}

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, false),
    ])
}

/// Rows `ids` with `name = NULL` for every tenth id and region `us` below 5000.
fn batch(schema: &Schema, ids: std::ops::Range<i64>) -> RowVector {
    let ids: Vec<i64> = ids.collect();
    let column =
        |dt: &DataType, values: Vec<ScalarValue>| Vector::from_scalars(dt, &values).unwrap();
    let mut columns = vec![
        column(
            &DataType::Int64,
            ids.iter().map(|&i| ScalarValue::Int64(i)).collect(),
        ),
        column(
            &DataType::Utf8,
            ids.iter()
                .map(|&i| {
                    if i % 10 == 0 {
                        ScalarValue::Null(DataType::Utf8)
                    } else {
                        ScalarValue::Utf8(format!("n{i}"))
                    }
                })
                .collect(),
        ),
    ];
    if schema.len() > 2 {
        columns.push(column(
            &DataType::Utf8,
            ids.iter()
                .map(|&i| ScalarValue::Utf8(if i < 5000 { "us" } else { "eu" }.into()))
                .collect(),
        ));
    }
    RowVector::new(Arc::new(schema.clone()), columns).unwrap()
}

fn scan(
    src: &IcebergTableSource,
    projection: Option<&[usize]>,
    filters: &[Expr],
) -> (
    Vec<Vec<ScalarValue>>,
    goose_vector::ScanPlanStats,
    Vec<IoMorsel>,
) {
    let (morsels, stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            projection, filters, 1024,
        ))
        .unwrap();
    let mut rows = Vec::new();
    for morsel in &morsels {
        for batch in src.read_morsel(morsel, 1000).unwrap() {
            let batch = batch.compact();
            rows.extend((0..batch.num_rows).map(|r| batch.get_row(r)));
        }
    }
    // NULL sorts before every value; values of one type compare directly.
    rows.sort_by(|a, b| {
        a.partial_cmp(b)
            .unwrap_or_else(|| format!("{a:?}").cmp(&format!("{b:?}")))
    });
    (rows, stats, morsels)
}

fn ids_of(rows: &[Vec<ScalarValue>]) -> Vec<i64> {
    rows.iter()
        .map(|row| match row[0] {
            ScalarValue::Int64(v) => v,
            ref other => panic!("unexpected {other:?}"),
        })
        .collect()
}

fn sink_write(dir: &Path, config: SinkConfig, schema: &Schema, batches: &[RowVector]) {
    let stage = staging_dir_for(dir, &goose_io::new_run_id());
    let mut writer = DriverSinkWriter::new(config.clone(), schema.clone(), stage, 0, 0).unwrap();
    for batch in batches {
        writer.write_batch(batch).unwrap();
    }
    commit_sink(&config, schema, vec![writer.finish().unwrap()]).unwrap();
}

fn iceberg_config(dir: &Path, mode: SinkWriteMode) -> SinkConfig {
    let mut config = SinkConfig::new(dir);
    config.format = SinkFormat::Iceberg;
    config.write_mode = mode;
    config
}

fn data_formats(src: &IcebergTableSource) -> BTreeSet<String> {
    src.try_data_files()
        .unwrap()
        .into_iter()
        .map(|f| f.file_format)
        .collect()
}

#[test]
fn write_format_property_parses_case_insensitively_and_rejects_other_formats() {
    assert_eq!(
        IcebergDataFormat::parse("GoOsE").unwrap(),
        IcebergDataFormat::Goose
    );
    assert_eq!(
        IcebergDataFormat::parse("parquet").unwrap(),
        IcebergDataFormat::Parquet
    );
    let err = IcebergDataFormat::parse("orc").unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);

    let dir = temp_table("orc");
    let mut config = iceberg_config(&dir, SinkWriteMode::Overwrite);
    config
        .custom_options
        .insert(WRITE_FORMAT_DEFAULT.into(), "orc".into());
    let stage = staging_dir_for(&dir, &goose_io::new_run_id());
    assert!(DriverSinkWriter::new(config, schema(), stage, 0, 0).is_err());
}

#[test]
fn narrow_integer_bounds_widen_to_iceberg_int_and_long() {
    let int = |v: i32| Some(v.to_le_bytes().to_vec());
    assert_eq!(encode_iceberg_bound(&ScalarValue::Int8(-3)), int(-3));
    assert_eq!(encode_iceberg_bound(&ScalarValue::Int16(-300)), int(-300));
    assert_eq!(encode_iceberg_bound(&ScalarValue::UInt8(200)), int(200));
    assert_eq!(
        encode_iceberg_bound(&ScalarValue::UInt16(60_000)),
        int(60_000)
    );
    assert_eq!(
        encode_iceberg_bound(&ScalarValue::UInt32(u32::MAX)),
        Some(i64::from(u32::MAX).to_le_bytes().to_vec())
    );
    assert_eq!(
        encode_iceberg_bound(&ScalarValue::UInt64(7)),
        Some(7_i64.to_le_bytes().to_vec())
    );
    assert_eq!(encode_iceberg_bound(&ScalarValue::UInt64(u64::MAX)), None);
}

/// A v3 table written with `write.format.default = 'goose'` records `GOOSE` data files with
/// column bounds and null counts, and those bounds prune files before any is opened.
#[test]
fn goose_v3_table_records_manifest_stats_and_prunes_files() {
    let dir = temp_table("v3");
    let schema = schema();
    IcebergTableWriter::write_table_with_options(
        &dir,
        &schema,
        &[batch(&schema, 0..1000), batch(&schema, 5000..6000)],
        goose_lakehouse::iceberg::BatchTableWriteOptions {
            partition: Some(PartitionConfig {
                source_col: "region".into(),
                partition_field_name: "region".into(),
                transform: PartitionTransform::Identity,
            }),
            max_row_group_size: 256,
            positional_deletes: &[],
            format_version: 3,
            data_format: IcebergDataFormat::Goose,
        },
    )
    .unwrap();

    let meta = IcebergTableMetadata::load_from_table_dir(&dir).unwrap();
    assert_eq!(meta.properties[WRITE_FORMAT_DEFAULT], "goose");
    assert_eq!(meta.write_data_format().unwrap(), IcebergDataFormat::Goose);

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let files = src.try_data_files().unwrap();
    assert_eq!(files.len(), 2);
    let mut bounds = Vec::new();
    for file in &files {
        assert_eq!(file.file_format, "GOOSE");
        assert!(file.file_path.ends_with(".goose"), "{}", file.file_path);
        assert_eq!(file.record_count, 1000);
        assert_eq!(file.null_value_counts[&2], 100);
        assert_eq!(file.null_value_counts[&1], 0);
        assert_eq!(file.value_counts[&1], 1000);
        let bound = |b: &Vec<u8>| decode_iceberg_bound(b, &DataType::Int64).unwrap();
        bounds.push((bound(&file.lower_bounds[&1]), bound(&file.upper_bounds[&1])));
        assert!(file.column_sizes[&1] > 0);
    }
    bounds.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(
        bounds,
        vec![
            (ScalarValue::Int64(0), ScalarValue::Int64(999)),
            (ScalarValue::Int64(5000), ScalarValue::Int64(5999)),
        ]
    );

    // Column bounds alone prune the `eu` file; the surviving file takes the direct path.
    let (rows, stats, morsels) = scan(&src, None, &[col("id").lt(lit(100_i64))]);
    assert_eq!(stats.pruned_files, 1);
    assert_eq!(ids_of(&rows), (0..100).collect::<Vec<_>>());
    assert!(morsels.iter().all(|m| {
        m.downcast_custom::<IcebergGooseMorsel>()
            .is_some_and(|g| g.adapt.is_none())
    }));
    assert_eq!(src.parquet_footer_reads(), 1);

    let (rows, _, _) = scan(&src, None, &[]);
    assert_eq!(rows.len(), 2000);
    assert_eq!(rows[1][1], ScalarValue::Utf8("n1".into()));
    assert!(rows[0][1].is_null());
    std::fs::remove_dir_all(dir).unwrap();
}

/// A distributed sink worker writes `.goose` parts with the table's field IDs; an append
/// without an explicit format follows the table's `write.format.default`.
#[test]
fn sink_writes_goose_parts_and_append_follows_table_property() {
    let dir = temp_table("sink");
    let schema = schema();
    let create = iceberg_config(&dir, SinkWriteMode::Overwrite)
        .with_iceberg_data_format(IcebergDataFormat::Goose);
    sink_write(&dir, create, &schema, &[batch(&schema, 0..3000)]);
    let append = iceberg_config(&dir, SinkWriteMode::Append);
    sink_write(&dir, append, &schema, &[batch(&schema, 3000..4000)]);

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    assert_eq!(data_formats(&src), BTreeSet::from(["GOOSE".to_owned()]));
    assert!(
        src.try_data_files()
            .unwrap()
            .iter()
            .all(|f| f.file_path.ends_with(".goose") && f.lower_bounds.contains_key(&1))
    );
    assert_eq!(src.write_data_format().unwrap(), IcebergDataFormat::Goose);

    // Project `name` while filtering on the unprojected `id`.
    let (rows, stats, _) = scan(&src, Some(&[1]), &[col("id").gte(lit(3990_i64))]);
    assert_eq!(stats.pruned_files, 1);
    assert_eq!(rows.len(), 10);
    assert!(rows[0][0].is_null());
    assert_eq!(rows[1][0], ScalarValue::Utf8("n3991".into()));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Statistics a remote worker derives from its in-memory fragment equal those the
/// coordinator would read back from the uploaded file.
#[test]
fn in_memory_goose_fragment_stats_match_the_written_file() {
    let dir = temp_table("frag");
    std::fs::create_dir_all(&dir).unwrap();
    let schema = schema();
    let ice_schema =
        goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write(
            &schema,
            &[7, 3, 5],
        )
        .unwrap();
    let mut fragment = GooseFragment::new_with_field_ids(
        Cursor::new(Vec::new()),
        &schema,
        &GooseWriteOptions::default(),
        &[7, 3, 5],
    )
    .unwrap();
    fragment.write_batch(&batch(&schema, 10..500)).unwrap();
    let (cursor, rows, _, columns) = fragment.finish_with_columns().unwrap();
    let worker = goose_lakehouse::test_utils::iceberg::writer::stats::goose_file_stats(
        rows,
        &schema,
        &columns,
        &schema,
        &ice_schema,
    )
    .unwrap();
    let path = dir.join("part.goose");
    std::fs::write(&path, cursor.into_inner()).unwrap();
    let coordinator = goose_lakehouse::test_utils::iceberg::writer::stats::compute_data_file_stats(
        &path,
        &schema,
        &ice_schema,
    )
    .unwrap();
    assert_eq!(worker.record_count_ref(), 490);
    assert_eq!(worker.lower_bounds_ref(), coordinator.lower_bounds_ref());
    assert_eq!(worker.upper_bounds_ref(), coordinator.upper_bounds_ref());
    assert_eq!(
        worker.null_value_counts_ref(),
        coordinator.null_value_counts_ref()
    );
    assert_eq!(worker.null_value_counts_ref()[&3], 49);
    assert_eq!(
        decode_iceberg_bound(&worker.upper_bounds_ref()[&7], &DataType::Int64),
        Some(ScalarValue::Int64(499))
    );
    std::fs::remove_dir_all(dir).unwrap();
}

/// A snapshot holding Parquet and `.goose` data files returns the rows of both.
#[test]
fn mixed_parquet_and_goose_snapshot_reads_all_rows() {
    let dir = temp_table("mixed");
    let schema = Schema::new(schema().fields[..2].to_vec());
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch(&schema, 0..100)], None, 64, &[])
        .unwrap();
    let append = iceberg_config(&dir, SinkWriteMode::Append)
        .with_iceberg_data_format(IcebergDataFormat::Goose);
    sink_write(&dir, append, &schema, &[batch(&schema, 100..200)]);

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    assert_eq!(
        data_formats(&src),
        BTreeSet::from(["GOOSE".to_owned(), "PARQUET".to_owned()])
    );
    let (rows, _, _) = scan(&src, None, &[]);
    assert_eq!(ids_of(&rows), (0..200).collect::<Vec<_>>());
    let (rows, stats, _) = scan(&src, Some(&[0]), &[col("id").gte(lit(150_i64))]);
    assert_eq!(stats.pruned_files, 1);
    assert_eq!(ids_of(&rows), (150..200).collect::<Vec<_>>());
    std::fs::remove_dir_all(dir).unwrap();
}

/// v3 deletion vectors on a `.goose` data file skip a fully deleted 4096-row stripe without
/// reading it and remove partially deleted rows, while the file keeps its own morsels.
#[test]
fn deletion_vectors_skip_whole_goose_stripes_and_filter_partial_ones() {
    let dir = temp_table("dv");
    let schema = Schema::new(schema().fields[..2].to_vec());
    let mut deleted: Vec<u64> = (4096..8192).collect();
    deleted.extend([0, 5, 9000]);
    IcebergTableWriter::write_table_with_options(
        &dir,
        &schema,
        &[batch(&schema, 0..12_288)],
        goose_lakehouse::iceberg::BatchTableWriteOptions {
            partition: None,
            max_row_group_size: 4096,
            positional_deletes: &[(0, deleted)],
            format_version: 3,
            data_format: IcebergDataFormat::Goose,
        },
    )
    .unwrap();
    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    assert_eq!(src.try_delete_file_count().unwrap(), 1);

    let (rows, stats, morsels) = scan(&src, None, &[]);
    let mut expected: Vec<i64> = (1..4096).filter(|&i| i != 5).collect();
    expected.extend((8192..12_288).filter(|&i| i != 9000));
    assert_eq!(ids_of(&rows), expected);
    assert_eq!(stats.total_row_groups, 3);
    assert_eq!(stats.pruned_row_groups, 1);
    assert_eq!(morsels.len(), 2);
    assert!(morsels.iter().all(|m| {
        m.downcast_custom::<IcebergGooseMorsel>()
            .is_some_and(|g| g.adapt.is_none())
    }));

    let (rows, stats, _) = scan(&src, None, &[col("id").gte(lit(8990_i64))]);
    assert_eq!(stats.pruned_row_groups, 2);
    assert_eq!(
        ids_of(&rows),
        (8990..12_288).filter(|&i| i != 9000).collect::<Vec<_>>()
    );
    std::fs::remove_dir_all(dir).unwrap();
}

/// A deleted 4096-row page inside a larger stripe and v2 position delete files both apply to
/// `.goose` data files.
#[test]
fn position_deletes_apply_inside_goose_stripes() {
    for version in [2, 3] {
        let dir = temp_table("pos");
        let schema = Schema::new(schema().fields[..2].to_vec());
        let mut deleted: Vec<u64> = (4096..8192).collect();
        deleted.extend([1, 2, 3]);
        IcebergTableWriter::write_table_with_options(
            &dir,
            &schema,
            &[batch(&schema, 0..10_000)],
            goose_lakehouse::iceberg::BatchTableWriteOptions {
                partition: None,
                max_row_group_size: 8192,
                positional_deletes: &[(0, deleted)],
                format_version: version,
                data_format: IcebergDataFormat::Goose,
            },
        )
        .unwrap();
        let src = IcebergTableSource::open("t", &dir, None).unwrap();
        let (rows, stats, _) = scan(&src, Some(&[0]), &[]);
        let expected: Vec<i64> = (0..10_000)
            .filter(|&i| !(1..=3).contains(&i) && !(4096..8192).contains(&i))
            .collect();
        assert_eq!(ids_of(&rows), expected, "format version {version}");
        assert_eq!(stats.total_row_groups, 2);
        assert_eq!(stats.pruned_row_groups, 0);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Renaming a column and adding one with an `initial-default` resolve `.goose` columns by
/// their stored Iceberg field IDs.
/// Renames `name` to `full_name` and moves it before `id`, then adds `extra` with initial
/// default 7, so every existing `.goose` file is read through an adapted split.
fn evolve_with_renamed_and_added_columns(dir: &Path) {
    let (version, _, mut meta) =
        goose_lakehouse::test_utils::iceberg::writer::load_existing_metadata_version(dir)
            .unwrap()
            .unwrap();
    let mut evolved = meta.current_schema().unwrap().clone();
    evolved.schema_id += 1;
    // Reorder so the renamed column precedes `id`.
    let id_field = evolved.fields.remove(0);
    evolved.fields[0].name = "full_name".into();
    evolved.fields.push(id_field);
    evolved.fields.push(IcebergField {
        doc: None,
        id: meta.last_column_id + 1,
        name: "extra".into(),
        required: false,
        ty: "long".into(),
        initial_default: serde_json::json!(7),
        write_default: serde_json::Value::Null,
    });
    meta.last_column_id += 1;
    meta.current_schema_id = evolved.schema_id;
    meta.schemas.push(evolved);
    goose_lakehouse::test_utils::iceberg::writer::write_metadata_and_hint(
        &dir.join("metadata"),
        version + 1,
        &meta,
        None,
    )
    .unwrap();
}

#[test]
fn renamed_and_added_columns_resolve_by_goose_field_id() {
    let dir = temp_table("evolve");
    let schema = Schema::new(schema().fields[..2].to_vec());
    let create = iceberg_config(&dir, SinkWriteMode::Overwrite)
        .with_iceberg_data_format(IcebergDataFormat::Goose);
    sink_write(&dir, create, &schema, &[batch(&schema, 0..50)]);

    evolve_with_renamed_and_added_columns(&dir);

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let names: Vec<_> = src.schema().fields.iter().map(|f| f.name.clone()).collect();
    assert_eq!(names, ["full_name", "id", "extra"]);
    let (rows, _, morsels) = scan(&src, None, &[col("full_name").eq(lit("n7"))]);
    assert_eq!(
        rows,
        vec![vec![
            ScalarValue::Utf8("n7".into()),
            ScalarValue::Int64(7),
            ScalarValue::Int64(7),
        ]]
    );
    assert!(morsels.iter().all(|m| {
        m.downcast_custom::<IcebergGooseMorsel>()
            .is_some_and(|g| g.adapt.is_some())
    }));
    let (rows, _, _) = scan(&src, Some(&[2, 1]), &[]);
    assert_eq!(rows.len(), 50);
    assert_eq!(rows[3], vec![ScalarValue::Int64(7), ScalarValue::Int64(3)]);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Compaction reads a snapshot mixing Parquet and `.goose` files and writes `.goose` output
/// when the table's `write.format.default` is `goose`.
#[test]
fn compaction_rewrites_mixed_files_into_goose() {
    use goose_lakehouse::iceberg::CompactionGroupTask;
    use goose_lakehouse::iceberg::DataCompactionConfig;
    use goose_lakehouse::iceberg::compact::CompactionRun;

    let dir = temp_table("compact");
    let schema = Schema::new(schema().fields[..2].to_vec());
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch(&schema, 0..100)], None, 64, &[])
        .unwrap();
    let append = iceberg_config(&dir, SinkWriteMode::Append)
        .with_iceberg_data_format(IcebergDataFormat::Goose);
    sink_write(&dir, append, &schema, &[batch(&schema, 100..200)]);
    let append = iceberg_config(&dir, SinkWriteMode::Append);
    sink_write(&dir, append, &schema, &[batch(&schema, 200..300)]);

    let config = DataCompactionConfig {
        force_rewrite_all: true,
        ..DataCompactionConfig::default()
    };
    let plan = goose_lakehouse::iceberg::plan_data_compaction(&dir, &config).unwrap();
    assert!(!plan.groups.is_empty());
    let run = CompactionRun::start(&dir, true).unwrap().unwrap();
    let outcomes = plan
        .groups
        .iter()
        .map(|group| {
            goose_lakehouse::iceberg::execute_compaction_group(&CompactionGroupTask {
                table_dir: plan.table_dir.clone(),
                table_location: plan.table_location.clone(),
                base_metadata_location: plan.base_metadata_location.clone(),
                storage_credentials: vec![],
                base_snapshot_id: plan.base_snapshot_id,
                group_id: group.group_id,
                partition_spec_id: group.partition_spec_id,
                input_file_paths: group.input_file_paths.clone(),
                target_file_size_bytes: config.target_file_size_bytes,
                sort_by: config.sort_by.clone(),
                encoder: config.encoder.clone(),
                staging_dir: run.staging_dir().to_path_buf(),
                run_id: run.run_id().into(),
                worker_id: 0,
            })
            .unwrap()
        })
        .collect();
    goose_lakehouse::iceberg::commit_data_compaction(&plan, outcomes).unwrap();
    drop(run);

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let files = src.try_data_files().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].file_format, "GOOSE");
    assert!(files[0].file_path.ends_with(".goose"));
    assert_eq!(files[0].record_count, 300);
    let (rows, _, _) = scan(&src, None, &[]);
    assert_eq!(ids_of(&rows), (0..300).collect::<Vec<_>>());
    std::fs::remove_dir_all(dir).unwrap();
}

/// Through an object store, each `.goose` data file opens with one tail range read placed
/// by the manifest's file length: no length request precedes it.
#[test]
fn store_scans_open_goose_catalogs_from_manifest_lengths() {
    use crate::unit::request_log::Request;
    use crate::unit::request_log::RequestLogStore;

    let dir = temp_table("store");
    let schema = schema();
    IcebergTableWriter::write_table_with_options(
        &dir,
        &schema,
        &[batch(&schema, 0..1000), batch(&schema, 5000..6000)],
        goose_lakehouse::iceberg::BatchTableWriteOptions {
            partition: Some(PartitionConfig {
                source_col: "region".into(),
                partition_field_name: "region".into(),
                transform: PartitionTransform::Identity,
            }),
            max_row_group_size: 256,
            positional_deletes: &[(0, vec![3])],
            format_version: 3,
            data_format: IcebergDataFormat::Goose,
        },
    )
    .unwrap();
    let local = IcebergTableSource::open("t", &dir, None).unwrap();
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
    let (remote_rows, _, _) = scan(&remote, None, &[]);
    let (local_rows, _, _) = scan(&local, None, &[]);
    assert_eq!(remote_rows.len(), 1999);
    assert_eq!(remote_rows, local_rows);

    let requests = log.requests();
    let mut keys: Vec<&str> = requests
        .iter()
        .map(Request::key)
        .filter(|key| key.ends_with(".goose"))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    assert_eq!(keys.len(), 2, "{requests:?}");
    for key in keys {
        let len = std::fs::metadata(goose_io::local_path_from_location(key).unwrap())
            .unwrap()
            .len();
        let (start, size) = goose_lakehouse::goose_db::GooseFile::remote_tail_range(len);
        let first = requests.iter().find(|request| request.key() == key);
        assert_eq!(
            first,
            Some(&Request::Range(key.to_owned(), start, size)),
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
fn existing_goose_table_append_options_and_bound_normalization() {
    let dir = temp_table("append_opts_and_bounds");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("f", DataType::Float64, false),
        Field::new("s", DataType::Utf8, false),
    ]);
    let long_s = format!("{}tail", "a".repeat(80));
    let batch1 = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            Vector::from_scalars(&DataType::Float64, &[ScalarValue::Float64(-0.0)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(long_s.clone())]).unwrap(),
        ],
    )
    .unwrap();

    // Verify in-memory GooseFragment summary bounds match catalog 64B truncation and -0.0 rules.
    let ice_schema = goose_lakehouse::iceberg::metadata::IcebergSchema {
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
                name: "f".into(),
                required: true,
                ty: "double".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 3,
                name: "s".into(),
                required: true,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let mut frag = GooseFragment::new_with_field_ids(
        Cursor::new(Vec::new()),
        &schema,
        &GooseWriteOptions::default(),
        &[1, 2, 3],
    )
    .unwrap();
    frag.write_batch(&batch1).unwrap();
    let (_, rows, _, mem_cols) = frag.finish_with_columns().unwrap();
    let mem_stats = goose_lakehouse::test_utils::iceberg::writer::stats::goose_file_stats(
        rows,
        &schema,
        &mem_cols,
        &schema,
        &ice_schema,
    )
    .unwrap();
    assert_eq!(
        mem_stats.lower_bounds_ref().get(&2).map(Vec::as_slice),
        Some((-0.0f64).to_le_bytes().as_slice())
    );
    assert_eq!(
        mem_stats.upper_bounds_ref().get(&2).map(Vec::as_slice),
        Some(0.0f64.to_le_bytes().as_slice())
    );
    assert_eq!(mem_stats.lower_bounds_ref().get(&3).map(Vec::len), Some(64));
    // A long string keeps a finite upper bound: its 64-byte prefix with the last
    // character incremented, which still sorts above every value sharing the prefix.
    assert_eq!(
        mem_stats.upper_bounds_ref().get(&3).map(Vec::as_slice),
        Some(format!("{}b", "a".repeat(63)).as_bytes())
    );

    // Create initial .goose Iceberg table, then APPEND with .goose-only `for` encoding WITHOUT
    // repeating `write.format.default = 'goose'` in SinkConfig.
    let mut create_cfg = SinkConfig::new(&dir).with_iceberg_data_format(IcebergDataFormat::Goose);
    create_cfg.format = SinkFormat::Iceberg;
    create_cfg.write_mode = SinkWriteMode::ErrorIfExists;
    let stage1 = staging_dir_for(&dir, &goose_io::new_run_id());
    let mut w1 = DriverSinkWriter::new(create_cfg.clone(), schema.clone(), &stage1, 0, 0).unwrap();
    w1.write_batch(&batch1).unwrap();
    commit_sink(&create_cfg, &schema, vec![w1.finish().unwrap()]).unwrap();

    let mut append_cfg = SinkConfig::new(&dir);
    append_cfg.format = SinkFormat::Iceberg;
    append_cfg.write_mode = SinkWriteMode::Append;
    append_cfg.encoder = goose_io::AdaptiveEncoderConfig::from_sink_options(
        &goose_ir::SinkOptions::default().with_column_encoding("id", "for"),
    );
    let stage2 = staging_dir_for(&dir, &goose_io::new_run_id());
    let mut w2 = DriverSinkWriter::new(append_cfg.clone(), schema.clone(), &stage2, 0, 0).unwrap();
    w2.write_batch(&batch1).unwrap();
    commit_sink(&append_cfg, &schema, vec![w2.finish().unwrap()]).unwrap();

    // Unknown external `write.format.default` (e.g. 'orc') in table properties falls back to
    // Parquet without breaking table metadata reads.
    let mut ext_props = std::collections::HashMap::new();
    ext_props.insert(WRITE_FORMAT_DEFAULT.to_owned(), "orc".to_owned());
    assert_eq!(
        IcebergDataFormat::from_table_properties(&ext_props),
        IcebergDataFormat::Parquet
    );

    std::fs::remove_dir_all(dir).unwrap();
}

/// Drains a split through its cursor, which a local `.goose` file serves without waiting.
fn drain_cursor(src: &dyn TableSource, morsel: &IoMorsel) -> Vec<RowVector> {
    let mut cursor = src
        .open_morsel_cursor(morsel, 1024, usize::MAX)
        .unwrap()
        .expect("unadapted Goose split has a cursor");
    let mut batches = Vec::new();
    loop {
        match cursor.poll_next_batch().unwrap() {
            MorselPoll::Batch(batch) => batches.push(batch.compact()),
            MorselPoll::PendingIo { .. } => panic!("local Goose cursor waited for I/O"),
            MorselPoll::Done => return batches,
        }
    }
}

fn cursor_ids(src: &dyn TableSource, morsels: &[IoMorsel]) -> Vec<i64> {
    let mut ids: Vec<i64> = morsels
        .iter()
        .flat_map(|m| drain_cursor(src, m))
        .flat_map(|batch| {
            (0..batch.num_rows)
                .map(|r| match batch.columns[0].get_scalar(r) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("unexpected {other:?}"),
                })
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// Sums the first partial column of each split's pushed `COUNT(*)`, read through both the
/// cursor and the streaming path.
fn pushed_count(src: &IcebergTableSource, morsels: &[IoMorsel]) -> (i64, i64) {
    let partial = Arc::new(Schema::new(vec![Field::new("cnt", DataType::Int64, false)]));
    let aggs = [ScanAggSpec {
        op: ScanAggOp::CountStar,
        state_kind: ScanAggStateKind::CountI64,
    }];
    let sum = |batches: Vec<RowVector>| -> i64 {
        batches
            .iter()
            .map(|batch| {
                let batch = batch.compact();
                (0..batch.num_rows)
                    .map(|r| match batch.columns[0].get_scalar(r) {
                        ScalarValue::Int64(n) => n,
                        other => panic!("unexpected {other:?}"),
                    })
                    .sum::<i64>()
            })
            .sum()
    };
    let mut via_cursor = 0;
    let mut via_stream = 0;
    for morsel in morsels {
        let pushed = morsel
            .with_pushed_aggregates(&aggs, Arc::clone(&partial))
            .expect("unadapted Goose split accepts pushed aggregates");
        assert!(pushed.downcast_custom::<IcebergGooseMorsel>().is_some());
        via_cursor += sum(drain_cursor(src, &pushed));
        via_stream += sum(src.read_morsel(&pushed, 1024).unwrap());
    }
    (via_cursor, via_stream)
}

/// Deletion vectors and v2 position deletes keep `.goose` files on their own morsels:
/// filters prune stripes and pages, the cursor never blocks, and `COUNT(*)` subtracts
/// deleted rows from stripe metadata.
#[test]
fn deletes_keep_goose_files_on_cursor_fast_path() {
    for version in [2, 3] {
        let dir = temp_table(&format!("fast_dv{version}"));
        let schema = Schema::new(schema().fields[..2].to_vec());
        let mut deleted: Vec<u64> = (4096..8192).collect();
        deleted.extend([0, 5, 9000, 12_000]);
        IcebergTableWriter::write_table_with_options(
            &dir,
            &schema,
            &[batch(&schema, 0..12_288)],
            goose_lakehouse::iceberg::BatchTableWriteOptions {
                partition: None,
                max_row_group_size: 8192,
                positional_deletes: &[(0, deleted.clone())],
                format_version: version,
                data_format: IcebergDataFormat::Goose,
            },
        )
        .unwrap();
        let src = IcebergTableSource::open("t", &dir, None).unwrap();
        let live = |range: std::ops::Range<i64>| -> Vec<i64> {
            range.filter(|&i| !deleted.contains(&(i as u64))).collect()
        };

        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 1024))
            .unwrap();
        assert!(morsels.iter().all(|m| {
            m.downcast_custom::<IcebergGooseMorsel>()
                .is_some_and(|g| g.adapt.is_none())
        }));
        assert_eq!(cursor_ids(&src, &morsels), live(0..12_288), "v{version}");
        let expected = live(0..12_288).len() as i64;
        assert_eq!(
            pushed_count(&src, &morsels),
            (expected, expected),
            "v{version}"
        );

        let filter = col("id").gte(lit(8990_i64));
        let (rows, stats, morsels) = scan(&src, Some(&[0]), std::slice::from_ref(&filter));
        assert_eq!(ids_of(&rows), live(8990..12_288), "v{version}");
        assert_eq!(stats.pruned_row_groups, 1, "v{version}");
        assert_eq!(cursor_ids(&src, &morsels), live(8990..12_288), "v{version}");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Narrow decimal outputs pass through to the stored file of an unadapted split.
#[test]
fn goose_splits_forward_narrow_decimal_outputs() {
    let dir = temp_table("narrow");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Decimal(15, 2), false),
    ]);
    let ids: Vec<ScalarValue> = (0..5000).map(ScalarValue::Int64).collect();
    let prices: Vec<ScalarValue> = (0..5000)
        .map(|i| ScalarValue::Decimal128(i128::from(i) * 100 + 1, 15, 2))
        .collect();
    let rows = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Decimal(15, 2), &prices).unwrap(),
        ],
    )
    .unwrap();
    IcebergTableWriter::write_table_with_options(
        &dir,
        &schema,
        &[rows],
        goose_lakehouse::iceberg::BatchTableWriteOptions {
            partition: None,
            max_row_group_size: 8192,
            positional_deletes: &[(0, vec![7])],
            format_version: 3,
            data_format: IcebergDataFormat::Goose,
        },
    )
    .unwrap();
    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert!(!morsels.is_empty());
    for morsel in &morsels {
        let narrow = morsel
            .with_narrow_decimal_outputs(&[1])
            .expect("unadapted Goose split narrows its decimal outputs");
        assert!(
            narrow
                .downcast_custom::<IcebergGooseMorsel>()
                .is_some_and(|g| g.adapt.is_none())
        );
        let rows: usize = drain_cursor(&src, &narrow).iter().map(|b| b.num_rows).sum();
        assert_eq!(rows, 4999);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// A renamed column stored at its position with its type keeps the file's own morsels,
/// which filter and emit it under the table's name.
#[test]
fn renamed_goose_column_stays_on_fast_path() {
    let dir = temp_table("rename_fast");
    let schema = Schema::new(schema().fields[..2].to_vec());
    let create = iceberg_config(&dir, SinkWriteMode::Overwrite)
        .with_iceberg_data_format(IcebergDataFormat::Goose);
    sink_write(&dir, create, &schema, &[batch(&schema, 0..50)]);

    let (version, _, mut meta) =
        goose_lakehouse::test_utils::iceberg::writer::load_existing_metadata_version(&dir)
            .unwrap()
            .unwrap();
    let mut evolved = meta.current_schema().unwrap().clone();
    evolved.schema_id += 1;
    evolved.fields[1].name = "full_name".into();
    meta.current_schema_id = evolved.schema_id;
    meta.schemas.push(evolved);
    goose_lakehouse::test_utils::iceberg::writer::write_metadata_and_hint(
        &dir.join("metadata"),
        version + 1,
        &meta,
        None,
    )
    .unwrap();

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[col("full_name").eq(lit("n7"))],
            1024,
        ))
        .unwrap();
    assert!(morsels.iter().all(|m| {
        m.downcast_custom::<IcebergGooseMorsel>()
            .is_some_and(|g| g.adapt.is_none())
    }));
    let batches: Vec<RowVector> = morsels.iter().flat_map(|m| drain_cursor(&src, m)).collect();
    let rows: Vec<Vec<ScalarValue>> = batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)).collect::<Vec<_>>())
        .collect();
    assert_eq!(
        rows,
        vec![vec![ScalarValue::Int64(7), ScalarValue::Utf8("n7".into())]]
    );
    assert!(
        batches
            .iter()
            .all(|b| b.schema.field(1).name == "full_name")
    );
    std::fs::remove_dir_all(dir).unwrap();
}

/// Remote `.goose` files of one scan share one prefetch hub, which sizes its cache bypass
/// from the bytes planned across every file, and one filter feedback.
#[test]
fn goose_files_of_one_scan_share_prefetch_hub_and_filter_feedback() {
    let dir = temp_table("shared_hub");
    let schema = schema();
    IcebergTableWriter::write_table_with_options(
        &dir,
        &schema,
        &[batch(&schema, 0..1000), batch(&schema, 5000..9000)],
        goose_lakehouse::iceberg::BatchTableWriteOptions {
            partition: Some(PartitionConfig {
                source_col: "region".into(),
                partition_field_name: "region".into(),
                transform: PartitionTransform::Identity,
            }),
            max_row_group_size: 8192,
            positional_deletes: &[],
            format_version: 3,
            data_format: IcebergDataFormat::Goose,
        },
    )
    .unwrap();
    let local = IcebergTableSource::open("t", &dir, None).unwrap();
    let remote = IcebergTableSource::open_with_store(
        "t",
        local.metadata_location_ref().unwrap(),
        None,
        Arc::new(goose_io::LocalFileStore::default()),
        Default::default(),
    )
    .unwrap();
    let filter = col("id").gte(lit(0_i64));
    let (morsels, _) = remote
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            std::slice::from_ref(&filter),
            1024,
        ))
        .unwrap();
    let inner: Vec<&IoMorsel> = morsels
        .iter()
        .map(|m| &m.downcast_custom::<IcebergGooseMorsel>().unwrap().inner)
        .collect();
    let files: BTreeSet<&str> = inner.iter().map(|m| m.locality_key().unwrap().0).collect();
    assert_eq!(files.len(), 2);
    let planned: BTreeSet<u64> = inner
        .iter()
        .map(|m| GooseTableSource::hub_planned_bytes(m).expect("prefetch ticket"))
        .collect();
    assert_eq!(planned.len(), 1, "{planned:?}");
    let feedback: Vec<_> = inner
        .iter()
        .map(|m| GooseTableSource::morsel_filter_feedback(m).expect("filter feedback"))
        .collect();
    assert!(feedback.iter().all(|f| Arc::ptr_eq(f, &feedback[0])));

    let (rows, _, _) = scan(&remote, None, std::slice::from_ref(&filter));
    assert_eq!(rows.len(), 5000);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Idle drivers split an unread `.goose` split at a 4096-row page boundary. The halves
/// cover every live row exactly once and keep the file's position deletes.
#[test]
fn goose_scan_tail_splits_at_page_boundaries() {
    let dir = temp_table("tail");
    let schema = Schema::new(schema().fields[..2].to_vec());
    let deleted = vec![0, 5000, 9999];
    IcebergTableWriter::write_table_with_options(
        &dir,
        &schema,
        &[batch(&schema, 0..10_000)],
        goose_lakehouse::iceberg::BatchTableWriteOptions {
            partition: None,
            max_row_group_size: 16_384,
            positional_deletes: &[(0, deleted.clone())],
            format_version: 3,
            data_format: IcebergDataFormat::Goose,
        },
    )
    .unwrap();
    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0, 1]), &[], 1024))
        .unwrap();
    assert_eq!(morsels.len(), 1);
    let whole = &morsels[0];
    assert_eq!(src.scan_tail_rows(whole), 10_000);
    let (left, right) = src.split_scan_tail(whole, 1024).unwrap().expect("split");
    assert_eq!(
        (left.estimated_rows(), right.estimated_rows()),
        (4096, 5904)
    );
    assert_eq!(src.scan_tail_rows(&right), 5904);
    let (middle, last) = src.split_scan_tail(&right, 1024).unwrap().expect("split");
    assert_eq!(
        (middle.estimated_rows(), last.estimated_rows()),
        (4096, 1808)
    );
    assert!(src.split_scan_tail(&last, 1024).unwrap().is_none());
    assert!(src.split_scan_tail(&middle, 4096).unwrap().is_none());

    let expected: Vec<i64> = (0..10_000)
        .filter(|&i| !deleted.contains(&(i as u64)))
        .collect();
    let parts = [left, middle, last];
    assert_eq!(cursor_ids(&src, &parts), expected);
    let mut streamed: Vec<i64> = parts
        .iter()
        .flat_map(|m| src.read_morsel(m, 1000).unwrap())
        .flat_map(|b| {
            let b = b.compact();
            (0..b.num_rows)
                .map(|r| match b.columns[0].get_scalar(r) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("unexpected {other:?}"),
                })
                .collect::<Vec<_>>()
        })
        .collect();
    streamed.sort_unstable();
    assert_eq!(streamed, expected);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A `.goose` stage payload carries the summaries of its surviving stripes, so a worker
/// sizes projected reads without metadata from the coordinator.
#[test]
fn goose_stage_payload_preserves_column_summaries() {
    let dir = temp_table("stage");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("t.goose");
    let schema = Schema::new(schema().fields[..2].to_vec());
    let mut writer = GooseFileWriter::create(
        &path,
        &schema,
        GooseWriteOptions {
            stripe_rows: Some(5000),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    writer.write_batch(&batch(&schema, 0..5000)).unwrap();
    writer.write_batch(&batch(&schema, 5000..9000)).unwrap();
    writer.finish().unwrap();
    let local = GooseFile::open_location(&path.to_string_lossy(), Default::default())
        .unwrap()
        .open_table("t");
    let full = local
        .estimated_scan_input_bytes(Some(&[0, 1]), &[])
        .unwrap();
    let ids = local.estimated_scan_input_bytes(Some(&[0]), &[]).unwrap();
    assert!(0 < ids && ids < full);

    let encoded = local.encode_stage_source(&[]).unwrap().unwrap();
    let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "t",
        &schema,
        &encoded,
        vec![],
    )
    .unwrap();
    assert_eq!(
        worker.estimated_scan_input_bytes(Some(&[0]), &[]),
        Some(ids)
    );
    assert_eq!(worker.estimated_scan_input_bytes(None, &[]), Some(full));
    assert_eq!(
        worker.estimated_decoded_column_bytes(1),
        local.estimated_decoded_column_bytes(1)
    );
    assert!(worker.estimated_decoded_column_bytes(1).unwrap() > 0);

    let pruned = local
        .encode_stage_source(&[col("id").gte(lit(5000_i64))])
        .unwrap()
        .unwrap();
    let worker =
        goose_lakehouse::test_utils::stage_scan::decode_stage_source("t", &schema, &pruned, vec![])
            .unwrap();
    let kept = worker.estimated_scan_input_bytes(Some(&[0]), &[]).unwrap();
    assert!(0 < kept && kept < ids);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Iceberg scan input bytes cover only projected columns of files that survive pruning.
#[test]
fn iceberg_scan_input_bytes_follow_projection_and_pruning() {
    let dir = temp_table("input_bytes");
    let schema = schema();
    IcebergTableWriter::write_table_with_options(
        &dir,
        &schema,
        &[batch(&schema, 0..1000), batch(&schema, 5000..9000)],
        goose_lakehouse::iceberg::BatchTableWriteOptions {
            partition: Some(PartitionConfig {
                source_col: "region".into(),
                partition_field_name: "region".into(),
                transform: PartitionTransform::Identity,
            }),
            max_row_group_size: 8192,
            positional_deletes: &[],
            format_version: 3,
            data_format: IcebergDataFormat::Goose,
        },
    )
    .unwrap();
    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    src.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let all = src.estimated_scan_input_bytes(None, &[]).unwrap();
    let files: u64 = src
        .try_data_files()
        .unwrap()
        .iter()
        .map(|f| f.file_size_in_bytes as u64)
        .sum();
    assert_eq!(all, files);
    let ids = src.estimated_scan_input_bytes(Some(&[0]), &[]).unwrap();
    assert!(0 < ids && ids < all, "{ids} of {all}");
    let eu = src
        .estimated_scan_input_bytes(Some(&[0]), &[col("region").eq(lit("eu"))])
        .unwrap();
    assert!(0 < eu && eu < ids, "{eu} of {ids}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// Sorted values of column `id_col` across `batches`.
fn sorted_ids(batches: &[RowVector], id_col: usize) -> Vec<i64> {
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows)
                .map(|r| match batch.columns[id_col].get_scalar(r) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("unexpected {other:?}"),
                })
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// Reads each split through `prefetcher` as a scan driver does: prefetch, then a cursor when
/// the prefetcher opens one, else a stream. Returns the sorted values of column `id_col` and
/// the number of splits whose columns were prefetched.
fn prefetched_ids(
    src: &IcebergTableSource,
    prefetcher: &mut dyn goose_vector::LocalScanPrefetcher,
    morsels: &[IoMorsel],
    id_col: usize,
) -> (Vec<i64>, usize) {
    let mut batches = Vec::new();
    let mut prefetched = 0;
    for morsel in morsels {
        let mut handle = prefetcher.prefetch(morsel, usize::MAX);
        prefetched += usize::from(handle.is_some());
        match prefetcher
            .open_morsel_cursor(src, morsel, &mut handle, 1024, usize::MAX)
            .unwrap()
        {
            Some(mut cursor) => loop {
                match cursor.poll_next_batch().unwrap() {
                    MorselPoll::Batch(batch) => batches.push(batch),
                    MorselPoll::PendingIo { .. } => panic!("local cursor waited for I/O"),
                    MorselPoll::Done => break,
                }
            },
            None => prefetcher
                .read_morsel_streaming(src, morsel, handle, 1024, usize::MAX, &mut |batch| {
                    batches.push(batch);
                    Ok(true)
                })
                .unwrap(),
        }
    }
    (sorted_ids(&batches, id_col), prefetched)
}

/// Plans `src` afresh for each read path and returns the sorted values of column `id_col`,
/// asserting that whole reads, cursors and streams return the same rows.
fn ids_by_every_read_path(src: &dyn TableSource, id_col: usize) -> Vec<i64> {
    let plan = || {
        src.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap()
            .0
    };
    let mut whole = Vec::new();
    for morsel in &plan() {
        whole.extend(src.read_morsel(morsel, 1024).unwrap());
    }
    let mut cursor_batches = Vec::new();
    for morsel in &plan() {
        match src.open_morsel_cursor(morsel, 1024, usize::MAX).unwrap() {
            Some(mut cursor) => loop {
                match cursor.poll_next_batch().unwrap() {
                    MorselPoll::Batch(batch) => cursor_batches.push(batch),
                    MorselPoll::PendingIo { .. } => panic!("local cursor waited for I/O"),
                    MorselPoll::Done => break,
                }
            },
            None => src
                .read_morsel_streaming(morsel, 1024, usize::MAX, &mut |batch| {
                    cursor_batches.push(batch);
                    Ok(true)
                })
                .unwrap(),
        }
    }
    let mut streamed = Vec::new();
    for morsel in &plan() {
        src.read_morsel_streaming(morsel, 1024, usize::MAX, &mut |batch| {
            streamed.push(batch);
            Ok(true)
        })
        .unwrap();
    }
    let ids = sorted_ids(&whole, id_col);
    assert_eq!(sorted_ids(&cursor_batches, id_col), ids);
    assert_eq!(sorted_ids(&streamed, id_col), ids);
    ids
}

/// Whether this host grants `io_uring` rings in buffered mode.
fn buffered_uring_available() -> bool {
    goose_io::test_utils::uring::PooledUring::acquire_with_mode_and_cache(
        goose_io::test_utils::uring::LocalIoMode::UringBuffered,
        None,
    )
    .is_some()
}

fn is_parquet_split(morsel: &IoMorsel) -> bool {
    morsel.downcast_custom::<ParquetMorsel>().is_some()
}

/// A local table of Parquet files hands each scan driver an `io_uring` prefetcher that
/// prefetches and reads its splits through the ring, returning every row once.
#[test]
fn local_parquet_files_scan_through_driver_uring_prefetchers() {
    let context = goose_ir::GlobalContext::builder_from_host()
        .env("GOOSE_LOCAL_IO", "uring_buffered")
        .build();
    let _guard = context.enter();
    let uring = buffered_uring_available();

    let dir = temp_table("uring_parquet");
    let schema = Schema::new(schema().fields[..2].to_vec());
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch(&schema, 0..3000)], None, 1024, &[])
        .unwrap();

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert!(!morsels.is_empty() && morsels.iter().all(is_parquet_split));
    let mut prefetchers = src.create_local_prefetchers(2);
    assert_eq!(prefetchers.len(), if uring { 2 } else { 0 });
    if let Some(prefetcher) = prefetchers.first_mut() {
        let (ids, prefetched) = prefetched_ids(&src, prefetcher.as_mut(), &morsels, 0);
        assert_eq!(ids, (0..3000).collect::<Vec<_>>());
        assert!(
            prefetched > 0,
            "no Parquet split was prefetched through the ring"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// A local table of `.goose` and Parquet files hands each scan driver one `io_uring`
/// prefetcher. It reads direct Parquet splits and direct and adapted `.goose` splits through
/// the same ring, streams adapted Parquet splits, and returns every row once.
#[test]
fn local_goose_files_scan_through_driver_uring_prefetchers() {
    let context = goose_ir::GlobalContext::builder_from_host()
        .env("GOOSE_LOCAL_IO", "uring_buffered")
        .build();
    let _guard = context.enter();
    let uring = buffered_uring_available();

    let dir = temp_table("uring");
    let schema = Schema::new(schema().fields[..2].to_vec());
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch(&schema, 0..100)], None, 64, &[])
        .unwrap();
    for start in [100, 3000] {
        let append = iceberg_config(&dir, SinkWriteMode::Append)
            .with_iceberg_data_format(IcebergDataFormat::Goose);
        sink_write(
            &dir,
            append,
            &schema,
            &[batch(&schema, start..start + 2900)],
        );
    }
    let expected: Vec<i64> = (0..100).chain(100..3000).chain(3000..5900).collect();

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    assert!(
        src.create_local_prefetchers(2).is_empty(),
        "no data file is open before planning"
    );
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert!(
        morsels
            .iter()
            .any(|m| m.downcast_custom::<IcebergGooseMorsel>().is_some())
    );
    assert!(morsels.iter().any(is_parquet_split));
    let mut prefetchers = src.create_local_prefetchers(2);
    assert_eq!(prefetchers.len(), if uring { 2 } else { 0 });
    if let Some(prefetcher) = prefetchers.first_mut() {
        let (ids, prefetched) = prefetched_ids(&src, prefetcher.as_mut(), &morsels, 0);
        assert_eq!(ids, expected);
        assert!(prefetched > 0, "no split was prefetched through the ring");
    }

    // Renamed and added columns adapt every split; `id` is now the second column.
    evolve_with_renamed_and_added_columns(&dir);
    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert!(morsels.iter().any(|m| {
        m.downcast_custom::<IcebergGooseMorsel>()
            .is_some_and(|g| g.adapt.is_some())
    }));
    assert!(morsels.iter().any(|m| {
        m.downcast_custom::<goose_lakehouse::test_utils::iceberg::reader::IcebergAdaptedMorsel>()
            .is_some()
    }));
    let mut prefetchers = src.create_local_prefetchers(1);
    assert_eq!(prefetchers.len(), usize::from(uring));
    if let Some(prefetcher) = prefetchers.first_mut() {
        assert_eq!(
            prefetched_ids(&src, prefetcher.as_mut(), &morsels, 1).0,
            expected
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Under `GOOSE_LOCAL_IO=pread` no local Parquet, `.goose` or Iceberg source hands out an
/// `io_uring` prefetcher, and whole reads, cursors and streams return the same rows through
/// `PreadFile`.
#[test]
fn pread_mode_scans_local_files_without_uring_prefetchers() {
    let context = goose_ir::GlobalContext::builder_from_host()
        .env("GOOSE_LOCAL_IO", "pread")
        .build();
    let _guard = context.enter();

    let dir = temp_table("pread");
    let schema = Schema::new(schema().fields[..2].to_vec());
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch(&schema, 0..100)], None, 64, &[])
        .unwrap();
    let append = iceberg_config(&dir, SinkWriteMode::Append)
        .with_iceberg_data_format(IcebergDataFormat::Goose);
    sink_write(&dir, append, &schema, &[batch(&schema, 100..3000)]);
    let expected: Vec<i64> = (0..3000).collect();

    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    assert_eq!(ids_by_every_read_path(&src, 0), expected);
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert!(src.create_local_prefetchers(2).is_empty());

    let parquet_path = morsels
        .iter()
        .find_map(|m| m.downcast_custom::<ParquetMorsel>())
        .map(|pm| PathBuf::from(&*pm.file_key))
        .expect("a direct Parquet split");
    let parquet = ParquetTableSource::open("p", vec![parquet_path]).unwrap();
    assert!(parquet.create_local_prefetchers(2).is_empty());
    assert_eq!(ids_by_every_read_path(&parquet, 0), expected[..100]);

    let goose = morsels
        .iter()
        .find_map(|m| m.downcast_custom::<IcebergGooseMorsel>())
        .map(|g| Arc::clone(&g.file.source))
        .expect("a `.goose` split");
    assert!(goose.create_local_prefetchers(2).is_empty());
    assert_eq!(ids_by_every_read_path(goose.as_ref(), 0), expected[100..]);

    // Adapted Parquet and `.goose` splits read the same rows; `id` is now the second column.
    evolve_with_renamed_and_added_columns(&dir);
    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    assert_eq!(ids_by_every_read_path(&src, 1), expected);
    assert!(src.create_local_prefetchers(2).is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

/// Workers that choose owners from the manifest listing open only their own data files, and
/// together they read every file exactly once.
#[test]
fn worker_file_owners_partition_files_before_any_is_opened() {
    const WORKERS: usize = 3;
    let dir = temp_table("workers");
    let schema = Schema::new(schema().fields[..2].to_vec());
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch(&schema, 0..100)], None, 64, &[])
        .unwrap();
    for part in 1..12 {
        let append = iceberg_config(&dir, SinkWriteMode::Append)
            .with_iceberg_data_format(IcebergDataFormat::Goose);
        sink_write(
            &dir,
            append,
            &schema,
            &[batch(&schema, part * 100..part * 100 + 100)],
        );
    }
    let files = IcebergTableSource::open("t", &dir, None)
        .unwrap()
        .try_data_files()
        .unwrap()
        .len();
    assert_eq!(files, 12);

    // A worker that declines the listing has opened no data file.
    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let declined = src
        .plan_worker_files(
            goose_vector::ScanPlanRequest::new(None, &[], 1024).with_drivers(4),
            0,
            &mut |_| None,
        )
        .unwrap();
    assert!(declined.is_none());
    assert_eq!(src.parquet_footer_reads(), 0);

    let mut listings = Vec::new();
    let mut ids = Vec::new();
    let mut reported_files = 0;
    for worker in 0..WORKERS {
        let src = IcebergTableSource::open("t", &dir, None).unwrap();
        let mut owned = 0;
        let (morsels, stats) = src
            .plan_worker_files(
                goose_vector::ScanPlanRequest::new(None, &[], 1024).with_drivers(4),
                0,
                &mut |files| {
                    let mut names: Vec<&str> = files.iter().map(|&(name, _)| name).collect();
                    names.sort_unstable();
                    listings.push(
                        names
                            .iter()
                            .map(|name| (*name).to_owned())
                            .collect::<Vec<_>>(),
                    );
                    let owners: Vec<bool> = files
                        .iter()
                        .map(|(name, bytes)| {
                            assert!(*bytes > 0);
                            names.binary_search(name).unwrap() % WORKERS == worker
                        })
                        .collect();
                    owned = owners.iter().filter(|&&own| own).count();
                    Some(owners)
                },
            )
            .unwrap()
            .expect("the listing is assigned");
        assert_eq!(owned, files / WORKERS);
        assert_eq!(src.parquet_footer_reads(), owned, "worker {worker}");
        reported_files += stats.total_files;
        for morsel in &morsels {
            for batch in src.read_morsel(morsel, 1000).unwrap() {
                let batch = batch.compact();
                ids.extend(
                    (0..batch.num_rows).map(|r| match batch.columns[0].get_scalar(r) {
                        ScalarValue::Int64(v) => v,
                        other => panic!("unexpected {other:?}"),
                    }),
                );
            }
        }
    }
    assert!(listings.iter().all(|listing| *listing == listings[0]));
    assert_eq!(listings[0].len(), files);
    assert_eq!(reported_files, files);
    ids.sort_unstable();
    assert_eq!(ids, (0..1200).collect::<Vec<_>>());

    // Filters every worker holds prune the listing before owners are chosen.
    let src = IcebergTableSource::open("t", &dir, None).unwrap();
    let mut listed = 0;
    let (morsels, _) = src
        .plan_worker_files(
            goose_vector::ScanPlanRequest::new(None, &[col("id").lt(lit(250_i64))], 1024)
                .with_drivers(4),
            0,
            &mut |files| {
                listed = files.len();
                Some(vec![true; files.len()])
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(listed, 3);
    assert_eq!(src.parquet_footer_reads(), 3);
    assert!(!morsels.is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}
