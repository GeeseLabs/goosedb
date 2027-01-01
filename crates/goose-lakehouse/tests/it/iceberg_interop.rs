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
use std::path::PathBuf;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use goose_io::PreadFile;
use goose_io::TableSource;
use goose_io::child_uri;
use goose_io::write_parquet_file;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::DriverSinkWriter;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::ParquetWriterIcebergExt as _;
use goose_lakehouse::PartitionConfig;
use goose_lakehouse::PartitionTransform;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::SinkFormat;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::commit_sink;
use goose_lakehouse::iceberg::manifest::DataFileEntry;
use goose_lakehouse::iceberg::manifest::ManifestEntry;
use goose_lakehouse::iceberg::manifest::ManifestListEntry;
use goose_lakehouse::iceberg::manifest::read_manifest_file;
use goose_lakehouse::iceberg::manifest::read_manifest_list;
use goose_lakehouse::iceberg::manifest::write_manifest_file;
use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
use goose_lakehouse::iceberg::metadata::IcebergBounds;
use goose_lakehouse::iceberg::metadata::IcebergField;
use goose_lakehouse::iceberg::metadata::IcebergSchema;
use goose_lakehouse::iceberg::metadata::IcebergSnapshot;
use goose_lakehouse::iceberg::metadata::IcebergTableMetadata;
use goose_lakehouse::iceberg::metadata::PartitionField;
use goose_lakehouse::iceberg::metadata::PartitionSpec;
use goose_lakehouse::iceberg::metadata::path_to_file_uri;
use goose_lakehouse::iceberg::metadata::resolve_iceberg_path_with_location;
use goose_lakehouse::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use goose_lakehouse::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use goose_lakehouse::staging_dir_for;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::ScanPlanStats;
use goose_vector::Vector;
use goose_vector::source::TableStorage;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

struct Wrapped(Arc<dyn TableSource>);

impl TableSource for Wrapped {
    fn as_any(&self) -> &dyn std::any::Any {
        panic!("storage inspection must use TableSource")
    }

    fn storage(&self) -> TableStorage<'_> {
        self.0.storage()
    }

    fn partition_columns(&self) -> Vec<String> {
        self.0.partition_columns()
    }

    fn statistics_version(&self) -> Option<String> {
        self.0.statistics_version()
    }

    fn supports_distributed_scan(&self) -> bool {
        self.0.supports_distributed_scan()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        self.0.encode_stage_source(filters)
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema(&self) -> &Schema {
        self.0.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.0.estimated_size_bytes()
    }

    fn plan_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.0.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.0.read_morsel(morsel, batch_size)
    }
}

fn check_wrapped_storage(inner: IcebergTableSource) {
    let inner = Arc::new(inner);
    let wrapped = Wrapped(inner.clone());
    let source: &dyn TableSource = &wrapped;
    assert_eq!(goose_io::source_format_name(source), "iceberg");
    assert_eq!(
        goose_io::source_partition_columns(source),
        inner.partition_columns()
    );
    assert!(source.supports_distributed_scan());
    assert!(source.append_options().unwrap().is_none());
    assert_eq!(source.statistics_version(), inner.statistics_version());
    let TableStorage::Iceberg {
        location,
        metadata_location,
        active_snapshot_id,
        current_snapshot_id,
        format_version,
    } = source.storage()
    else {
        panic!("missing Iceberg storage");
    };
    assert_eq!(location, inner.table_location());
    assert_eq!(metadata_location, inner.metadata_location());
    assert_eq!(active_snapshot_id, inner.active_snapshot_id());
    assert_eq!(current_snapshot_id, inner.current_snapshot_id());
    assert_eq!(format_version, inner.format_version());
}

fn unique_dir(tag: &str) -> PathBuf {
    let nanos = goose_ir::GlobalContext::current()
        .now_system_time()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "goose-iceberg-interop-{tag}-{}-{nanos}",
        std::process::id()
    ))
}

fn scan_all_rows(
    src: &dyn TableSource,
    projection: Option<&[usize]>,
    filters: &[Expr],
) -> Vec<Vec<ScalarValue>> {
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            projection, filters, 4096,
        ))
        .unwrap();
    let mut rows = Vec::new();
    for m in &morsels {
        for batch in src.read_morsel(m, 1024).unwrap() {
            let compact = batch.compact();
            for r in 0..compact.num_rows {
                rows.push(compact.get_row(r));
            }
        }
    }
    rows
}

#[test]
fn writer_embeds_parquet_field_ids_absolute_uris_and_spec_metadata() {
    let dir = PathBuf::from(format!("writer-spec-{}", goose_io::new_run_id()));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("val", DataType::Float64, true),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(2),
                    ScalarValue::Int32(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("us".into()),
                    ScalarValue::Utf8("eu".into()),
                    ScalarValue::Utf8("us".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(10.0),
                    ScalarValue::Float64(20.0),
                    ScalarValue::Null(DataType::Float64),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    // Test v3 write via DriverSinkWriter + commit_sink
    let mut cfg = SinkConfig::new(&dir);
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = SinkWriteMode::Overwrite;
    cfg.partition_by = vec!["region".into()];
    let staging = staging_dir_for(&dir, "interop_run_1");
    let mut writer = DriverSinkWriter::new(cfg.clone(), (*schema).clone(), &staging, 0, 0).unwrap();
    writer.write_batch(&batch).unwrap();
    let outcome = writer.finish().unwrap();
    let summary = commit_sink(&cfg, &schema, vec![outcome]).unwrap();
    assert_eq!(summary.format_version, Some(3));
    assert_eq!(summary.rows_written, 3);

    check_wrapped_storage(IcebergTableSource::open("regions", &dir, None).unwrap());

    // Inspect metadata.json for spec-required fields & file:// URIs
    let meta_raw = std::fs::read_to_string(dir.join("metadata/v1.metadata.json")).unwrap();
    let meta_json: serde_json::Value = serde_json::from_str(&meta_raw).unwrap();
    assert!(
        meta_json["location"]
            .as_str()
            .unwrap()
            .starts_with("file:///")
    );
    assert_eq!(meta_json["refs"]["main"]["type"], "branch");
    assert_eq!(
        meta_json["refs"]["main"]["snapshot-id"],
        summary.snapshot_id.unwrap()
    );
    assert!(meta_json["snapshot-log"].as_array().unwrap().len() == 1);
    assert!(meta_json["properties"].is_object());
    assert!(
        meta_json["snapshots"][0]["manifest-list"]
            .as_str()
            .unwrap()
            .starts_with("file:///")
    );

    // Inspect manifest-list and manifest entries for file:// URIs and column stats
    let meta = IcebergTableMetadata::load_from_table_dir(&dir).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let ml_path =
        resolve_iceberg_path_with_location(&dir, Some(&meta.location), &snap.manifest_list);
    let mlist = read_manifest_list(&ml_path).unwrap();
    assert_eq!(mlist.len(), 1);
    assert!(mlist[0].manifest_path.starts_with("file:///"));
    assert!(mlist[0].partitions.as_ref().is_some_and(|p| p.len() == 1));

    let m_path =
        resolve_iceberg_path_with_location(&dir, Some(&meta.location), &mlist[0].manifest_path);
    let entries = read_manifest_file(&m_path).unwrap();
    assert_eq!(entries.len(), 2);
    for entry in &entries {
        assert!(entry.data_file.file_path.starts_with("file:///"));
        assert!(!entry.data_file.column_sizes.is_empty());
        assert!(!entry.data_file.value_counts.is_empty());
        let pq_path = resolve_iceberg_path_with_location(
            &dir,
            Some(&meta.location),
            &entry.data_file.file_path,
        );
        let reader = SerializedFileReader::new(PreadFile::open(&pq_path).unwrap()).unwrap();
        let cols = reader.metadata().file_metadata().schema_descr().columns();
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[0].self_type().get_basic_info().id(), 1);
        assert_eq!(cols[1].self_type().get_basic_info().id(), 2);
        assert_eq!(cols[2].self_type().get_basic_info().id(), 3);
    }

    // Relocate the table to a new directory and verify moved-table fallback resolution works!
    let moved = PathBuf::from(format!("writer-spec-moved-{}", goose_io::new_run_id()));
    std::fs::rename(&dir, &moved).unwrap();
    let moved_src = IcebergTableSource::open_location(
        "moved",
        moved.to_str().unwrap(),
        None,
        Default::default(),
    )
    .unwrap();
    assert!(moved_src.table_dir().is_absolute());
    assert_eq!(moved_src.partition_columns(), vec!["region".to_string()]);
    let rows = scan_all_rows(&moved_src, None, &[]);
    assert_eq!(rows.len(), 3);

    // Also test v2 positional delete Parquet file carries reserved Iceberg field IDs
    let v2_dir = unique_dir("v2-pos-del");
    IcebergTableWriter::write_table(&v2_dir, &schema, &[batch], None, 1024, &[(0, vec![1])])
        .unwrap();
    let del_path = v2_dir.join("data/deletes-00000.parquet");
    let del_reader = SerializedFileReader::new(PreadFile::open(&del_path).unwrap()).unwrap();
    let del_cols = del_reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .columns();
    assert_eq!(
        del_cols[0].self_type().get_basic_info().id(),
        POS_DELETE_FILE_PATH_FIELD_ID
    );
    assert_eq!(
        del_cols[1].self_type().get_basic_info().id(),
        POS_DELETE_POS_FIELD_ID
    );

    let _ = std::fs::remove_dir_all(&moved);
    let _ = std::fs::remove_dir_all(&v2_dir);
}

#[test]
fn reader_handles_external_schema_evolution_name_mapping_and_catalog_free_discovery() {
    let dir = unique_dir("external-evolved");
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let table_uri = path_to_file_uri(&dir).unwrap();

    // File 1: older schema with:
    // - field_id=1 named "id" as Int32 (will be promoted to Int64)
    // - field_id=2 named "legacy_label" (will be renamed to "label")
    // - field_id=3 named "dropped_col" (will be dropped from current schema)
    // - reordered vs current schema: (legacy_label, dropped_col, id)
    // - missing field_id=4 ("score", added nullable) and field_id=5 ("tier", v3 initial-default)
    // - missing field_id=6 ("region", identity partition omitted from Parquet!)
    let old_schema = Arc::new(Schema::new(vec![
        Field::new("legacy_label", DataType::Utf8, true),
        Field::new("dropped_col", DataType::Utf8, true),
        Field::new("id", DataType::Int32, false),
    ]));
    let old_batch = RowVector::new(
        Arc::clone(&old_schema),
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("alpha".into()),
                    ScalarValue::Utf8("beta".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("trash1".into()),
                    ScalarValue::Utf8("trash2".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int32,
                &[ScalarValue::Int32(10), ScalarValue::Int32(20)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let f1_rel = "data/file1.parquet";
    write_parquet_file_with_field_ids(
        &dir.join(f1_rel),
        &old_schema,
        &[2, 3, 1],
        &[old_batch],
        1024,
    )
    .unwrap();

    // File 2: legacy external Parquet file WITHOUT any `PARQUET:field_id`s, mapped via
    // `schema.name-mapping.default` (`old_id` -> 1, `old_lbl` -> 2, `score_f32` -> 4 promoted
    // Float32->Float64)
    let legacy_schema = Arc::new(Schema::new(vec![
        Field::new("old_id", DataType::Int64, false),
        Field::new("old_lbl", DataType::Utf8, true),
        Field::new("score_f32", DataType::Float32, true),
        Field::new("tier", DataType::Utf8, true),
    ]));
    let legacy_batch = RowVector::new(
        Arc::clone(&legacy_schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(30)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("gamma".into())]).unwrap(),
            Vector::from_scalars(&DataType::Float32, &[ScalarValue::Float32(12.5)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("old field".into())])
                .unwrap(),
        ],
    )
    .unwrap();
    let f2_rel = "data/file2.parquet";
    write_parquet_file(&dir.join(f2_rel), &legacy_schema, &[legacy_batch], 1024).unwrap();

    // Current evolved Iceberg v3 schema (with an unrelated nested field in an older unused schema
    // to verify complex JSON types in historical schemas never break metadata parsing!).
    let old_unused_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "int".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 99,
                name: "nested_meta".into(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "struct",
                    "fields": [{"id": 100, "name": "k", "required": false, "type": "string"}]
                }))
                .unwrap(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let cur_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 1,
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
                name: "label".into(),
                required: false,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 4,
                name: "score".into(),
                required: false,
                ty: "double".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 5,
                name: "tier".into(),
                required: true,
                ty: "string".into(),
                initial_default: serde_json::json!("gold"),
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 6,
                name: "region".into(),
                required: false,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let part_spec = PartitionSpec {
        spec_id: 0,
        fields: vec![PartitionField {
            source_id: Some(6),
            source_ids: None,
            field_id: 1000,
            name: "region".into(),
            transform: "identity".into(),
        }],
    };

    // Verify single-slash local file URIs such as `file:/abs/path`.
    let java_uri_f1 = format!("file:{}", dir.join(f1_rel).display());
    let f2_uri = child_uri(&table_uri, f2_rel);
    let m_rel = "metadata/m1.avro";
    let entries = vec![
        ManifestEntry {
            status: 1,
            snapshot_id: Some(10),
            sequence_number: None, // inherited from manifest
            file_sequence_number: None,
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: java_uri_f1,
                file_format: "PARQUET".into(),
                partition: HashMap::from([("region".into(), Some(ScalarValue::Utf8("us".into())))]),
                record_count: 2,
                file_size_in_bytes: std::fs::metadata(dir.join(f1_rel)).unwrap().len() as i64,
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
        },
        ManifestEntry {
            status: 1,
            snapshot_id: Some(10),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: f2_uri,
                file_format: "PARQUET".into(),
                partition: HashMap::from([("region".into(), Some(ScalarValue::Utf8("eu".into())))]),
                record_count: 1,
                file_size_in_bytes: std::fs::metadata(dir.join(f2_rel)).unwrap().len() as i64,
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
        },
    ];
    write_manifest_file(&dir.join(m_rel), &cur_schema, Some(&part_spec), &entries).unwrap();
    let ml_rel = "metadata/snap-10-ml.avro";
    write_manifest_list_with_meta(
        &dir.join(ml_rel),
        &[ManifestListEntry {
            manifest_path: child_uri(&table_uri, m_rel),
            manifest_length: std::fs::metadata(dir.join(m_rel)).unwrap().len() as i64,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 10,
            added_files_count: Some(2),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(3),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            first_row_id: Some(0),
        }],
        3,
        10,
        None,
        1,
    )
    .unwrap();

    let mut props = HashMap::new();
    props.insert(
        "schema.name-mapping.default".into(),
        serde_json::json!([
            {"field-id": 1, "names": ["old_id"]},
            {"field-id": 2, "names": ["old_lbl"]},
            {"field-id": 4, "names": ["score_f32"]},
            {"field-id": 3, "names": ["tier"]}
        ])
        .to_string(),
    );

    let meta = IcebergTableMetadata {
        format_version: 3,
        table_uuid: "00000000-0000-4000-8000-000000000001".into(),
        location: table_uri.clone(),
        last_sequence_number: 1,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 100,
        current_schema_id: 1,
        schemas: vec![old_unused_schema, cur_schema],
        default_spec_id: 0,
        partition_specs: vec![part_spec],
        properties: props,
        current_snapshot_id: Some(10),
        snapshots: vec![IcebergSnapshot {
            snapshot_id: 10,
            parent_snapshot_id: None,
            sequence_number: 1,
            timestamp_ms: 1_700_000_000_000,
            manifest_list: child_uri(&table_uri, ml_rel),
            schema_id: Some(1),
            summary: std::collections::BTreeMap::new(),
            first_row_id: Some(0),
            added_rows: Some(3),
        }],
        next_row_id: Some(3),
        extra: HashMap::new(),
    };
    // Write `00002-<uuid>.metadata.json` without a `version-hint.text` file.
    std::fs::write(
        dir.join("metadata/00002-abcd1234-0000-4000-8000-000000000002.metadata.json"),
        serde_json::to_vec_pretty(&meta).unwrap(),
    )
    .unwrap();

    let src = IcebergTableSource::open("ext_evolved", &dir, None).unwrap();
    let mut rows = scan_all_rows(&src, None, &[]);
    rows.sort_by(|a, b| a[0].cmp(&b[0]));
    assert_eq!(
        rows,
        vec![
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Utf8("alpha".into()),
                ScalarValue::Null(DataType::Float64),
                ScalarValue::Utf8("gold".into()),
                ScalarValue::Utf8("us".into()),
            ],
            vec![
                ScalarValue::Int64(20),
                ScalarValue::Utf8("beta".into()),
                ScalarValue::Null(DataType::Float64),
                ScalarValue::Utf8("gold".into()),
                ScalarValue::Utf8("us".into()),
            ],
            vec![
                ScalarValue::Int64(30),
                ScalarValue::Utf8("gamma".into()),
                ScalarValue::Float64(12.5),
                ScalarValue::Utf8("gold".into()),
                ScalarValue::Utf8("eu".into()),
            ],
        ]
    );

    // Filter pushdown on promoted column (`id > 15`) + unprojected filter on renamed column (`label
    // = 'beta'`)
    let filter_promoted = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: goose_ir::ColumnId::UNBOUND,
            qualifier: None,
            name: "id".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(15))),
        data_type: DataType::Boolean,
    };
    let mut filtered = scan_all_rows(&src, Some(&[0, 1, 4]), &[filter_promoted]);
    filtered.sort_by(|a, b| a[0].cmp(&b[0]));
    assert_eq!(
        filtered,
        vec![
            vec![
                ScalarValue::Int64(20),
                ScalarValue::Utf8("beta".into()),
                ScalarValue::Utf8("us".into()),
            ],
            vec![
                ScalarValue::Int64(30),
                ScalarValue::Utf8("gamma".into()),
                ScalarValue::Utf8("eu".into()),
            ],
        ]
    );

    let filter_renamed = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: goose_ir::ColumnId::UNBOUND,
            qualifier: None,
            name: "label".into(),
            data_type: DataType::Utf8,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Utf8("beta".into()))),
        data_type: DataType::Boolean,
    };
    // Project only `id` (unprojected filter column `label`!)
    let unproj_filtered = scan_all_rows(&src, Some(&[0]), &[filter_renamed]);
    assert_eq!(unproj_filtered, vec![vec![ScalarValue::Int64(20)]]);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reader_handles_equality_deletes_and_pos_deletes_with_extra_columns() {
    let dir = unique_dir("eq-and-pos-deletes");
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let table_uri = path_to_file_uri(&dir).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("tag", DataType::Utf8, true),
    ]));
    // Data file 1 (seq=1): rows (1, "a"), (2, NULL), (3, "c"), (4, "d")
    let b1 = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(2),
                    ScalarValue::Int32(3),
                    ScalarValue::Int32(4),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("a".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("c".into()),
                    ScalarValue::Utf8("d".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let d1_rel = "data/d1.parquet";
    write_parquet_file_with_field_ids(&dir.join(d1_rel), &schema, &[1, 2], &[b1], 1024).unwrap();
    let d1_uri = child_uri(&table_uri, d1_rel);

    // Data file 2 (seq=2): re-inserts (1, "a") at seq=2 — MUST NOT be deleted by eq_del at seq=2!
    let b2 = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".into())]).unwrap(),
        ],
    )
    .unwrap();
    let d2_rel = "data/d2.parquet";
    write_parquet_file_with_field_ids(&dir.join(d2_rel), &schema, &[1, 2], &[b2], 1024).unwrap();
    let d2_uri = child_uri(&table_uri, d2_rel);

    // Equality delete file (seq=2, equality_ids=[1, 2]): deletes (1, "a") AND (2, NULL) (testing
    // NULL == NULL!)
    let eq_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[ScalarValue::Int32(1), ScalarValue::Int32(2)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("a".into()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let eq_rel = "data/eq_del.parquet";
    write_parquet_file_with_field_ids(&dir.join(eq_rel), &schema, &[1, 2], &[eq_batch], 1024)
        .unwrap();
    let eq_uri = child_uri(&table_uri, eq_rel);

    // The position delete file at sequence 2 includes the optional `row` column.
    // Delete row 2 (`id=3`) from d1.
    let pos_schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
        Field::new("extra_row_col", DataType::Utf8, true),
    ]));
    let pos_batch = RowVector::new(
        Arc::clone(&pos_schema),
        vec![
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(d1_uri.clone())]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(2)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("ignored".into())]).unwrap(),
        ],
    )
    .unwrap();
    let pos_rel = "data/pos_del.parquet";
    write_parquet_file_with_field_ids(
        &dir.join(pos_rel),
        &pos_schema,
        &[
            POS_DELETE_FILE_PATH_FIELD_ID,
            POS_DELETE_POS_FIELD_ID,
            2_147_483_544,
        ],
        &[pos_batch],
        1024,
    )
    .unwrap();
    let pos_uri = child_uri(&table_uri, pos_rel);

    let ice_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "int".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "tag".into(),
                required: false,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let empty_spec = PartitionSpec {
        spec_id: 0,
        fields: Vec::new(),
    };

    let data_m_rel = "metadata/data_m.avro";
    write_manifest_file(
        &dir.join(data_m_rel),
        &ice_schema,
        Some(&empty_spec),
        &[
            ManifestEntry {
                status: 1,
                snapshot_id: Some(1),
                sequence_number: Some(1),
                file_sequence_number: Some(1),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 0,
                    file_path: d1_uri,
                    file_format: "PARQUET".into(),
                    partition: HashMap::new(),
                    record_count: 4,
                    file_size_in_bytes: std::fs::metadata(dir.join(d1_rel)).unwrap().len() as i64,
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
            },
            ManifestEntry {
                status: 1,
                snapshot_id: Some(2),
                sequence_number: Some(2),
                file_sequence_number: Some(2),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 0,
                    file_path: d2_uri,
                    file_format: "PARQUET".into(),
                    partition: HashMap::new(),
                    record_count: 1,
                    file_size_in_bytes: std::fs::metadata(dir.join(d2_rel)).unwrap().len() as i64,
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
            },
        ],
    )
    .unwrap();

    let del_m_rel = "metadata/del_m.avro";
    write_manifest_file(
        &dir.join(del_m_rel),
        &ice_schema,
        Some(&empty_spec),
        &[
            ManifestEntry {
                status: 1,
                snapshot_id: Some(2),
                sequence_number: Some(2),
                file_sequence_number: Some(2),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 2,
                    file_path: eq_uri,
                    file_format: "PARQUET".into(),
                    partition: HashMap::new(),
                    record_count: 2,
                    file_size_in_bytes: std::fs::metadata(dir.join(eq_rel)).unwrap().len() as i64,
                    column_sizes: HashMap::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    nan_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                    split_offsets: Vec::new(),
                    equality_ids: vec![1, 2],
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            },
            ManifestEntry {
                status: 1,
                snapshot_id: Some(2),
                sequence_number: Some(2),
                file_sequence_number: Some(2),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 1,
                    file_path: pos_uri,
                    file_format: "PARQUET".into(),
                    partition: HashMap::new(),
                    record_count: 1,
                    file_size_in_bytes: std::fs::metadata(dir.join(pos_rel)).unwrap().len() as i64,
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
            },
        ],
    )
    .unwrap();

    let ml_rel = "metadata/ml.avro";
    write_manifest_list_with_meta(
        &dir.join(ml_rel),
        &[
            ManifestListEntry {
                manifest_path: child_uri(&table_uri, data_m_rel),
                manifest_length: std::fs::metadata(dir.join(data_m_rel)).unwrap().len() as i64,
                partition_spec_id: 0,
                content: 0,
                sequence_number: 2,
                min_sequence_number: 1,
                added_snapshot_id: 2,
                added_files_count: Some(2),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(5),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: None,
                first_row_id: None,
            },
            ManifestListEntry {
                manifest_path: child_uri(&table_uri, del_m_rel),
                manifest_length: std::fs::metadata(dir.join(del_m_rel)).unwrap().len() as i64,
                partition_spec_id: 0,
                content: 1,
                sequence_number: 2,
                min_sequence_number: 2,
                added_snapshot_id: 2,
                added_files_count: Some(2),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(3),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: None,
                first_row_id: None,
            },
        ],
        2,
        2,
        None,
        2,
    )
    .unwrap();

    let meta = IcebergTableMetadata {
        format_version: 2,
        table_uuid: "00000000-0000-4000-8000-000000000002".into(),
        location: table_uri.clone(),
        last_sequence_number: 2,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 2,
        current_schema_id: 0,
        schemas: vec![ice_schema],
        default_spec_id: 0,
        partition_specs: vec![empty_spec],
        properties: HashMap::new(),
        current_snapshot_id: Some(2),
        snapshots: vec![IcebergSnapshot {
            snapshot_id: 2,
            parent_snapshot_id: None,
            sequence_number: 2,
            timestamp_ms: 1_700_000_000_000,
            manifest_list: child_uri(&table_uri, ml_rel),
            schema_id: Some(0),
            summary: std::collections::BTreeMap::new(),
            first_row_id: None,
            added_rows: None,
        }],
        next_row_id: None,
        extra: HashMap::new(),
    };
    let meta_path = dir.join("metadata/00002-eqdel.metadata.json");
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();

    // Open directly via metadata.json path too!
    let src = IcebergTableSource::open("eq_del_tbl", &meta_path, None).unwrap();
    let mut rows = scan_all_rows(&src, None, &[]);
    rows.sort_by(|a, b| a[0].cmp(&b[0]));
    // Surviving rows:
    // - from d1 (seq=1): (4, "d") only! ((1,"a") & (2,NULL) eq-deleted; (3,"c") pos-deleted)
    // - from d2 (seq=2): (1, "a") survives because d2.seq (2) is NOT < eq_del.seq (2)!
    assert_eq!(
        rows,
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Utf8("a".into())],
            vec![ScalarValue::Int32(4), ScalarValue::Utf8("d".into())],
        ]
    );

    // Empty projection (`COUNT(*)`) must STILL evaluate equality deletes & position deletes!
    let count_rows = scan_all_rows(&src, Some(&[]), &[]);
    assert_eq!(count_rows.len(), 2);

    // A schema-only commit drops the equality key 'tag' and promotes/renames 'id'.
    // Current scans use the new schema and must still load the dropped key by ID.
    let mut evolved = meta.clone();
    let mut cur = evolved.current_schema().unwrap().clone();
    cur.schema_id += 1;
    cur.fields.truncate(1);
    cur.fields[0].name = "new_id".into();
    cur.fields[0].ty = "long".into();
    evolved.current_schema_id = cur.schema_id;
    evolved.schemas.push(cur);
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&evolved).unwrap()).unwrap();
    let current = IcebergTableSource::open("current", &meta_path, None).unwrap();
    assert_eq!(current.schema().len(), 1);
    assert_eq!(current.field_ids(), vec![1]);
    let mut result = scan_all_rows(&current, None, &[]);
    result.sort();
    assert_eq!(
        result,
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(4)]]
    );
    assert_eq!(scan_all_rows(&current, Some(&[]), &[]).len(), 2);
    let historical = IcebergTableSource::open("historical", &meta_path, Some(2)).unwrap();
    assert_eq!(historical.schema().len(), 2);
    check_wrapped_storage(historical);

    // Rewrite the newer file first. The older, untouched file still needs both deletes.
    // Only rewriting that older file makes the unscoped position file and equality file obsolete.
    let cfg = goose_lakehouse::DataCompactionConfig {
        target_file_size_bytes: 1,
        force_rewrite_all: true,
        ..Default::default()
    };
    for (rel, remaining_deletes) in [(d2_rel, 2), (d1_rel, 0)] {
        let mut plan = goose_lakehouse::plan_data_compaction(&dir, &cfg).unwrap();
        plan.groups
            .retain(|g| g.input_file_paths.iter().any(|p| p.ends_with(rel)));
        assert_eq!(plan.groups.len(), 1);
        let g = &plan.groups[0];
        let run_id = goose_io::new_run_id();
        let task = goose_lakehouse::CompactionGroupTask {
            table_dir: dir.clone(),
            table_location: None,
            base_metadata_location: None,
            storage_credentials: Vec::new(),
            base_snapshot_id: plan.base_snapshot_id,
            group_id: g.group_id,
            partition_spec_id: g.partition_spec_id,
            input_file_paths: g.input_file_paths.clone(),
            target_file_size_bytes: 1,
            sort_by: vec![],
            encoder: cfg.encoder.clone(),
            staging_dir: staging_dir_for(&dir, &run_id),
            run_id,
            worker_id: 0,
        };
        let output = goose_lakehouse::execute_compaction_group(&task).unwrap();
        goose_lakehouse::commit_data_compaction(&plan, vec![output]).unwrap();
        let src = IcebergTableSource::open("partial", &dir, None).unwrap();
        assert_eq!(src.delete_file_count(), remaining_deletes);
        let mut result = scan_all_rows(&src, None, &[]);
        result.sort();
        assert_eq!(
            result,
            vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(4)]]
        );
    }

    // Partitioned v3 Puffin DV check with year transform
    let dv_dir = unique_dir("v3-dv-year");
    let date_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("dt", DataType::Date32, false),
    ]));
    let date_batch = RowVector::new(
        Arc::clone(&date_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[ScalarValue::Int32(1), ScalarValue::Int32(2)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Date32,
                &[ScalarValue::Date32(19000), ScalarValue::Date32(19001)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    IcebergTableWriter::write_table_v3(
        &dv_dir,
        &date_schema,
        &[date_batch],
        Some(PartitionConfig {
            source_col: "dt".into(),
            partition_field_name: "dt_year".into(),
            transform: PartitionTransform::Year,
        }),
        1024,
        &[(0, vec![0])],
    )
    .unwrap();
    let dv_src = IcebergTableSource::open("dv_year", &dv_dir, None).unwrap();
    let dv_rows = scan_all_rows(&dv_src, None, &[]);
    assert_eq!(
        dv_rows,
        vec![vec![ScalarValue::Int32(2), ScalarValue::Date32(19001)]]
    );

    let _ = Path::new(&dir);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dv_dir);
}

#[test]
fn local_uris_and_timestamp_defaults_are_unambiguous() {
    use goose_lakehouse::iceberg::metadata::parse_iceberg_default_value;
    use goose_lakehouse::iceberg::metadata::resolve_iceberg_path;
    let dir = unique_dir("uri # % 中文");
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["x y", "x%20y", "#数据"] {
        let path = dir.join(name);
        std::fs::write(&path, name).unwrap();
    }
    for name in ["x y", "x%20y", "#数据"] {
        let path = dir.join(name);
        assert_eq!(
            resolve_iceberg_path(&dir, &path_to_file_uri(&path).unwrap()),
            path.canonicalize().unwrap()
        );
    }
    let parse =
        |s: &str| parse_iceberg_default_value(&serde_json::json!(s), &DataType::TimestampMicros);
    assert_eq!(
        parse("1970-01-01T01:00:00.123456+01:00").unwrap(),
        ScalarValue::TimestampMicros(123456)
    );
    assert!(parse("1970-02-31T00:00:00").is_err());
    assert!(parse("1970-01-01T00:00:00.1junk").is_err());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn all_parquet_decimal_encodings_preserve_nulls_sign_and_row_group_bounds() {
    use goose_io::ParquetTableSource;
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::data_type::FixedLenByteArray;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = unique_dir("decimal-physical");
    std::fs::create_dir_all(&dir).unwrap();
    for (name, physical) in [
        ("i32", "INT32"),
        ("i64", "INT64"),
        ("fixed", "FIXED_LEN_BYTE_ARRAY(4)"),
        ("bytes", "BYTE_ARRAY"),
    ] {
        let path = dir.join(format!("{name}.parquet"));
        let message = parse_message_type(&format!(
            "message r {{ OPTIONAL {physical} d (DECIMAL(9,2)); }}"
        ))
        .unwrap();
        let mut writer = SerializedFileWriter::new(
            std::fs::File::create(&path).unwrap(),
            Arc::new(message),
            Default::default(),
        )
        .unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let levels = Some(&[1, 0, 1][..]);
        match column.untyped() {
            ColumnWriter::Int32ColumnWriter(w) => {
                w.write_batch(&[-129, 258], levels, None).unwrap()
            }
            ColumnWriter::Int64ColumnWriter(w) => {
                w.write_batch(&[-129, 258], levels, None).unwrap()
            }
            ColumnWriter::FixedLenByteArrayColumnWriter(w) => w
                .write_batch(
                    &[-129i32, 258].map(|c| FixedLenByteArray::from(c.to_be_bytes().to_vec())),
                    levels,
                    None,
                )
                .unwrap(),
            ColumnWriter::ByteArrayColumnWriter(w) => w
                .write_batch(
                    &[-129i128, 258]
                        .map(|c| ByteArray::from(goose_ir::decimal::minimal_be_bytes(c))),
                    levels,
                    None,
                )
                .unwrap(),
            _ => unreachable!(),
        };
        column.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();

        let source = ParquetTableSource::open(name, vec![path.clone()]).unwrap();
        let expected = vec![
            ScalarValue::Decimal128(-129, 9, 2),
            ScalarValue::Null(DataType::Decimal(9, 2)),
            ScalarValue::Decimal128(258, 9, 2),
        ];
        let (morsels, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 10))
            .unwrap();
        let mut rows = Vec::new();
        for m in morsels {
            for b in source.read_morsel(&m, 2).unwrap() {
                let b = b.compact();
                for i in 0..b.num_rows {
                    rows.push(b.column(0).get_scalar(i));
                }
            }
        }
        assert_eq!(rows, expected, "{name}");
        let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
        let stats = goose_io::test_utils::parquet_reader::extract_rg_stats(
            reader.metadata().row_group(0),
            source.schema(),
        );
        let stats = stats[0].as_ref().unwrap();
        assert_eq!(stats.min.as_ref(), Some(&expected[0]), "{name}");
        assert_eq!(stats.max.as_ref(), Some(&expected[2]), "{name}");
        assert_eq!(stats.null_count, Some(1));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn iceberg_decimal_identity_partition_and_bounds_round_trip() {
    let dir = unique_dir("decimal-iceberg");
    let dt = DataType::Decimal(38, 9);
    let schema = Arc::new(Schema::new(vec![Field::new("price", dt.clone(), true)]));
    let large = ScalarValue::Decimal128(98765432109876543210987654321098765, 38, 9);
    let small = ScalarValue::Decimal128(-129, 38, 9);
    let expected = vec![small.clone(), large.clone()];
    let col = Vector::from_scalars(&dt, &expected).unwrap();
    let batch = RowVector::new(schema.clone(), vec![col]).unwrap();
    IcebergTableWriter::write_table_v3(
        &dir,
        &schema,
        &[batch],
        Some(PartitionConfig {
            source_col: "price".into(),
            partition_field_name: "price_part".into(),
            transform: PartitionTransform::Identity,
        }),
        2,
        &[],
    )
    .unwrap();
    let source = IcebergTableSource::open("prices", &dir, None).unwrap();
    let mut got = Vec::new();
    for m in source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 2))
        .unwrap()
        .0
    {
        for b in source.read_morsel(&m, 2).unwrap() {
            for i in 0..b.num_rows {
                got.push(b.column(0).get_scalar(i));
            }
        }
    }
    got.sort();
    assert_eq!(got, expected);
    use goose_lakehouse::iceberg::manifest::decode_iceberg_bound;
    use goose_lakehouse::iceberg::manifest::encode_iceberg_bound;
    for value in &expected {
        let bytes = encode_iceberg_bound(value).unwrap();
        assert_eq!(decode_iceberg_bound(&bytes, &dt).as_ref(), Some(value));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn shredded_variant_merges_residual_objects_and_nested_arrays() {
    use parquet::basic::LogicalType;
    use parquet::basic::Repetition;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::Int32Type;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::Type;
    let fields = parquet::schema::parser::parse_message_type(
        "message fields {
        REQUIRED BINARY metadata;
        OPTIONAL BINARY value;
        OPTIONAL GROUP typed_value {
            REQUIRED GROUP tags {
                OPTIONAL GROUP typed_value (LIST) {
                    REPEATED GROUP list {
                        REQUIRED GROUP element {
                            OPTIONAL BINARY value;
                            OPTIONAL INT32 typed_value;
                        }
                    }
                }
            }
            REQUIRED GROUP absent { OPTIONAL INT32 typed_value; }
            REQUIRED GROUP present { OPTIONAL BINARY value; }
        }
    }",
    )
    .unwrap();
    let variant = Type::group_type_builder("payload")
        .with_logical_type(Some(LogicalType::variant(Some(1))))
        .with_repetition(Repetition::REQUIRED)
        .with_fields(fields.get_fields().to_vec())
        .build()
        .unwrap();
    let schema = Type::group_type_builder("root")
        .with_fields(vec![Arc::new(variant)])
        .build()
        .unwrap();
    let mut bytes = vec![];
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    // Sorted dictionary: absent, present, tags, x. The residual object is {"x": true}.
    for (data, defs, reps) in [
        (
            vec![[&[1, 4, 0, 6, 13, 17, 18][..], b"absentpresenttagsx"].concat()],
            None,
            None,
        ),
        (vec![vec![2, 1, 3, 0, 1, 4]], Some(vec![1]), None),
        (
            vec![vec![0], vec![5, b'z']],
            Some(vec![3, 4, 4]),
            Some(vec![0, 1, 1]),
        ),
    ] {
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<ByteArrayType>()
            .write_batch(
                &data.into_iter().map(ByteArray::from).collect::<Vec<_>>(),
                defs.as_deref(),
                reps.as_deref(),
            )
            .unwrap();
        col.close().unwrap();
    }
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<Int32Type>()
        .write_batch(&[4], Some(&[4, 3, 3]), Some(&[0, 1, 1]))
        .unwrap();
    col.close().unwrap();
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<Int32Type>()
        .write_batch(&[], Some(&[1]), None)
        .unwrap();
    col.close().unwrap();
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<ByteArrayType>()
        .write_batch(&[ByteArray::from(vec![0])], Some(&[2]), None)
        .unwrap();
    col.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    let table = goose_io::ParquetTableSource::from_bytes("shredded", bytes.into()).unwrap();
    assert_eq!(
        scan_all_rows(&table, Some(&[0]), &[]),
        vec![vec![ScalarValue::Variant(
            goose_ir::variant::parse_json(r#"{"x":true,"tags":[4,null,"z"],"present":null}"#)
                .unwrap()
        )]]
    );
}

/// Writes two RowGroups of `(id, full)` and removes the `id` statistics from the
/// second one, as a writer that skips statistics for some RowGroups would.
fn write_partial_stats_parquet(path: &Path) {
    use parquet::column::writer::ColumnWriter;
    use parquet::file::metadata::ParquetMetaDataWriter;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let message =
        parse_message_type("message r { OPTIONAL INT64 id; OPTIONAL INT64 full; }").unwrap();
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut writer = SerializedFileWriter::new(
        std::fs::File::create(path).unwrap(),
        Arc::new(message),
        Arc::new(props),
    )
    .unwrap();
    // Each RowGroup lists `(non-null values, definition levels)` for `id` and then `full`.
    let both_present: [(&[i64], &[i16]); 2] = [(&[1, 2, 3], &[1, 1, 1]), (&[1, 2, 3], &[1, 1, 1])];
    let with_null: [(&[i64], &[i16]); 2] = [(&[100, 200], &[1, 0, 1]), (&[4, 5], &[1, 0, 1])];
    for columns in [both_present, with_null] {
        let mut group = writer.next_row_group().unwrap();
        for (values, levels) in columns {
            let mut column = group.next_column().unwrap().unwrap();
            let ColumnWriter::Int64ColumnWriter(w) = column.untyped() else {
                unreachable!()
            };
            w.write_batch(values, Some(levels), None).unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
    }
    let mut metadata = writer.close().unwrap().into_builder();
    let mut groups = metadata.take_row_groups();
    let mut second = groups.pop().unwrap().into_builder();
    let mut columns = second.take_columns();
    columns[0] = columns[0]
        .clone()
        .into_builder()
        .clear_statistics()
        .build()
        .unwrap();
    groups.push(second.set_column_metadata(columns).build().unwrap());
    let metadata = metadata.set_row_groups(groups).build();
    // Keep the generated pages and replace only the footer.
    let mut bytes = std::fs::read(path).unwrap();
    let end = bytes.len() - 8;
    let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    bytes.truncate(end - footer_len);
    ParquetMetaDataWriter::new(&mut bytes, &metadata)
        .finish()
        .unwrap();
    std::fs::write(path, bytes).unwrap();
}

fn int64_filter(column: &str, op: BinaryOp, value: i64) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(goose_ir::col(column)),
        op,
        right: Box::new(goose_ir::lit(ScalarValue::Int64(value))),
        data_type: DataType::Boolean,
    }
}

#[test]
fn manifest_omits_bounds_when_a_row_group_lacks_statistics() {
    use goose_lakehouse::iceberg::manifest::encode_iceberg_bound;
    use goose_lakehouse::iceberg::writer::IcebergCommitMode;
    use goose_lakehouse::iceberg::writer::IcebergStagedFile;

    let dir = unique_dir("partial-row-group-stats");
    std::fs::create_dir_all(&dir).unwrap();
    let staged_path = dir.join("staged.parquet");
    write_partial_stats_parquet(&staged_path);
    let reader = SerializedFileReader::new(PreadFile::open(&staged_path).unwrap()).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), 2);
    assert!(
        reader
            .metadata()
            .row_group(0)
            .column(0)
            .statistics()
            .is_some()
    );
    assert!(
        reader
            .metadata()
            .row_group(1)
            .column(0)
            .statistics()
            .is_none()
    );
    assert!(
        reader
            .metadata()
            .row_group(1)
            .column(1)
            .statistics()
            .is_some()
    );
    drop(reader);

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("full", DataType::Int64, true),
    ]);
    let table = dir.join("table");
    IcebergTableWriter::commit_parquet_files(
        &table,
        &schema,
        &[],
        &[IcebergStagedFile {
            bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
            staged_path,
            relative_name: "part.parquet".into(),
            partition_values: HashMap::new(),
            rows_written: 6,
            remote_uri: None,
            precomputed_stats: None,
        }],
        IcebergCommitMode::Overwrite,
        2,
    )
    .unwrap();

    let meta = IcebergTableMetadata::load_from_table_dir(&table).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let ml_path =
        resolve_iceberg_path_with_location(&table, Some(&meta.location), &snap.manifest_list);
    let mlist = read_manifest_list(&ml_path).unwrap();
    let m_path =
        resolve_iceberg_path_with_location(&table, Some(&meta.location), &mlist[0].manifest_path);
    let entries = read_manifest_file(&m_path).unwrap();
    assert_eq!(entries.len(), 1);
    let file = &entries[0].data_file;
    let (id, full) = (1, 2);
    // The second RowGroup's `id` values (100, NULL, 200) are not covered by the
    // first RowGroup's statistics, so no bound or null count may be published.
    assert!(!file.lower_bounds.contains_key(&id));
    assert!(!file.upper_bounds.contains_key(&id));
    assert!(!file.null_value_counts.contains_key(&id));
    assert_eq!(
        file.lower_bounds.get(&full),
        encode_iceberg_bound(&ScalarValue::Int64(1)).as_ref()
    );
    assert_eq!(
        file.upper_bounds.get(&full),
        encode_iceberg_bound(&ScalarValue::Int64(5)).as_ref()
    );
    assert_eq!(file.null_value_counts.get(&full), Some(&1));
    assert_eq!(file.value_counts.get(&id), Some(&6));

    let source = IcebergTableSource::open("partial", &table, None).unwrap();
    for (filter, expected) in [
        (int64_filter("id", BinaryOp::Gt, 50), 2),
        (int64_filter("id", BinaryOp::Eq, 200), 1),
        (goose_ir::is_null(goose_ir::col("id")), 1),
        (int64_filter("full", BinaryOp::Gt, 4), 1),
        (int64_filter("full", BinaryOp::Gt, 5), 0),
    ] {
        let rows = scan_all_rows(&source, None, std::slice::from_ref(&filter));
        assert_eq!(rows.len(), expected, "{filter:?}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_error_if_exists_preserves_existing_table() {
    use goose_io::credentials::StorageCredentials;
    use goose_lakehouse::iceberg::writer::IcebergStagedFile;

    let dir = unique_dir("local-error-if-exists");
    let table = dir.join("table");
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let batch = |value| {
        RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(value)]).unwrap()],
        )
        .unwrap()
    };
    std::fs::create_dir_all(&dir).unwrap();
    let staged_file = |name: &str, value| {
        let path = dir.join(name);
        write_parquet_file(&path, &schema, &[batch(value)], 10).unwrap();
        IcebergStagedFile {
            bytes_written: std::fs::metadata(&path).unwrap().len(),
            staged_path: path,
            relative_name: name.to_owned(),
            partition_values: HashMap::new(),
            rows_written: 1,
            remote_uri: None,
            precomputed_stats: None,
        }
    };
    let location = table.to_str().unwrap();
    let commit = |file: &IcebergStagedFile| {
        IcebergTableWriter::commit_parquet_files_location(
            location,
            &schema,
            &[],
            std::slice::from_ref(file),
            SinkWriteMode::ErrorIfExists,
            2,
            &StorageCredentials::default(),
        )
    };
    commit(&staged_file("first.parquet", 1)).unwrap();
    let metadata_files = || {
        let mut names: Vec<_> = std::fs::read_dir(table.join("metadata"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = metadata_files();

    let second = staged_file("second.parquet", 2);
    let error = commit(&second).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::CasConflict);
    assert!(
        second.staged_path.exists(),
        "a rejected commit must not adopt staged files"
    );
    assert_eq!(metadata_files(), before);
    let source = IcebergTableSource::open("existing", &table, None).unwrap();
    assert_eq!(
        scan_all_rows(&source, None, &[]),
        vec![vec![ScalarValue::Int64(1)]]
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn equality_delete_decoding_respects_container_memory_limit() {
    let dir = unique_dir("eq-delete-memory-limit");
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let table_uri = path_to_file_uri(&dir).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let keep_payload = format!("keep-{}", "x".repeat(120));
    let drop_payload = format!("drop-0000-{}", "y".repeat(120));
    let data_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[ScalarValue::Int32(1), ScalarValue::Int32(2)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8(drop_payload.clone()),
                    ScalarValue::Utf8(keep_payload.clone()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let d_rel = "data/d1.parquet";
    write_parquet_file_with_field_ids(&dir.join(d_rel), &schema, &[1, 2], &[data_batch], 1024)
        .unwrap();
    let d_uri = child_uri(&table_uri, d_rel);

    // Build an equality-delete file with 5,000 unique 130-byte strings (~900 KiB decoded).
    let eq_count = 5_000usize;
    let eq_schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        false,
    )]));
    let mut eq_values = Vec::with_capacity(eq_count);
    for i in 0..eq_count {
        eq_values.push(ScalarValue::Utf8(format!(
            "drop-{i:04}-{}",
            "y".repeat(120)
        )));
    }
    let eq_batch = RowVector::new(
        Arc::clone(&eq_schema),
        vec![Vector::from_scalars(&DataType::Utf8, &eq_values).unwrap()],
    )
    .unwrap();
    let eq_rel = "data/eq_del.parquet";
    write_parquet_file_with_field_ids(&dir.join(eq_rel), &eq_schema, &[2], &[eq_batch], 2048)
        .unwrap();
    let eq_uri = child_uri(&table_uri, eq_rel);

    let ice_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "int".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "payload".into(),
                required: true,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let empty_spec = PartitionSpec {
        spec_id: 0,
        fields: Vec::new(),
    };

    let data_m_rel = "metadata/data_m.avro";
    write_manifest_file(
        &dir.join(data_m_rel),
        &ice_schema,
        Some(&empty_spec),
        &[ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: d_uri,
                file_format: "PARQUET".into(),
                partition: HashMap::new(),
                record_count: 2,
                file_size_in_bytes: std::fs::metadata(dir.join(d_rel)).unwrap().len() as i64,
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
        }],
    )
    .unwrap();
    let del_m_rel = "metadata/del_m.avro";
    write_manifest_file(
        &dir.join(del_m_rel),
        &ice_schema,
        Some(&empty_spec),
        &[ManifestEntry {
            status: 1,
            snapshot_id: Some(2),
            sequence_number: Some(2),
            file_sequence_number: Some(2),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 2,
                file_path: eq_uri,
                file_format: "PARQUET".into(),
                partition: HashMap::new(),
                record_count: eq_count as i64,
                file_size_in_bytes: std::fs::metadata(dir.join(eq_rel)).unwrap().len() as i64,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                split_offsets: Vec::new(),
                equality_ids: vec![2],
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        }],
    )
    .unwrap();
    let ml_rel = "metadata/snap-2.avro";
    write_manifest_list_with_meta(
        &dir.join(ml_rel),
        &[
            ManifestListEntry {
                manifest_path: child_uri(&table_uri, data_m_rel),
                manifest_length: std::fs::metadata(dir.join(data_m_rel)).unwrap().len() as i64,
                partition_spec_id: 0,
                content: 0,
                sequence_number: 1,
                min_sequence_number: 1,
                added_snapshot_id: 1,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(2),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: None,
                first_row_id: None,
            },
            ManifestListEntry {
                manifest_path: child_uri(&table_uri, del_m_rel),
                manifest_length: std::fs::metadata(dir.join(del_m_rel)).unwrap().len() as i64,
                partition_spec_id: 0,
                content: 1,
                sequence_number: 2,
                min_sequence_number: 2,
                added_snapshot_id: 2,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(eq_count as i64),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: None,
                first_row_id: None,
            },
        ],
        2,
        2,
        None,
        2,
    )
    .unwrap();
    let meta = serde_json::json!({
        "format-version": 2,
        "table-uuid": "11111111-2222-3333-4444-555555555555",
        "location": table_uri,
        "last-sequence-number": 2,
        "last-updated-ms": 1700000000000i64,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [ice_schema],
        "default-spec-id": 0,
        "partition-specs": [empty_spec],
        "last-partition-id": 999,
        "properties": {},
        "current-snapshot-id": 2,
        "snapshots": [{
            "snapshot-id": 2,
            "sequence-number": 2,
            "timestamp-ms": 1700000000000i64,
            "manifest-list": child_uri(&table_uri, ml_rel),
            "summary": {"operation": "delete"},
            "schema-id": 0
        }]
    });
    std::fs::write(
        dir.join("metadata/v1.metadata.json"),
        serde_json::to_vec_pretty(&meta).unwrap(),
    )
    .unwrap();
    std::fs::write(dir.join("metadata/version-hint.text"), "1").unwrap();

    // Under a tight ContainerMemory budget (160 KiB cgroup -> 128 KiB 80% budget), decoding
    // and spilling the ~900 KiB equality-delete set (2 x 64 KiB partitions + 16 KiB writer
    // buffer > 128 KiB) must fail cleanly with MemoryLimitExceeded.
    let tight = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(160 * 1024))
        .build();
    let err = {
        let _guard = tight.enter();
        let source = IcebergTableSource::open("eq_tight", &dir, None).unwrap();
        source.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4))
    };
    let err = err.expect_err("expected MemoryLimitExceeded under tight ContainerMemory");
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);

    // Under an unconstrained context, the exact same table scans cleanly and filters row 1.
    let unconstrained = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .build();
    let rows = {
        let _guard = unconstrained.enter();
        let source = IcebergTableSource::open("eq_ok", &dir, None).unwrap();
        scan_all_rows(&source, None, &[])
    };
    assert_eq!(
        rows,
        vec![vec![ScalarValue::Int32(2), ScalarValue::Utf8(keep_payload)]]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn id_less_partially_idd_and_explicit_empty_name_mapping_follow_iceberg_spec() {
    use goose_lakehouse::iceberg::manifest::DataFileEntry;
    use goose_lakehouse::iceberg::manifest::ManifestEntry;
    use goose_lakehouse::iceberg::manifest::write_manifest_file_with_version;
    use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
    use goose_lakehouse::iceberg::metadata::IcebergField;
    use goose_lakehouse::iceberg::metadata::IcebergSchema;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

    let write_table = |tag: &str,
                       format_version: u8,
                       parquet_batch: arrow_array::RecordBatch,
                       iceberg_fields_json: serde_json::Value,
                       properties: serde_json::Value| {
        let dir = unique_dir(tag);
        let table = dir.join("table");
        let data_dir = table.join("data");
        let meta_dir = table.join("metadata");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&meta_dir).unwrap();

        let pq_path = data_dir.join("legacy.parquet");
        {
            let file = std::fs::File::create(&pq_path).unwrap();
            let mut writer = ArrowWriter::try_new(file, parquet_batch.schema(), None).unwrap();
            writer.write(&parquet_batch).unwrap();
            writer.close().unwrap();
        }
        let file_size = std::fs::metadata(&pq_path).unwrap().len() as i64;
        let ice_fields: Vec<IcebergField> =
            serde_json::from_value(iceberg_fields_json.clone()).unwrap();
        let ice_schema = IcebergSchema {
            identifier_field_ids: Vec::new(),
            schema_type: "struct".into(),
            schema_id: 0,
            fields: ice_fields,
        };
        let entry = ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: (format_version >= 3).then_some(0),
            data_file: DataFileEntry {
                content: 0,
                file_path: pq_path.to_string_lossy().to_string(),
                file_format: "PARQUET".into(),
                partition: HashMap::new(),
                record_count: parquet_batch.num_rows() as i64,
                file_size_in_bytes: file_size,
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
        let m_path = meta_dir.join("m0.avro");
        write_manifest_file_with_version(&m_path, &ice_schema, None, &[entry], format_version)
            .unwrap();
        let m_len = std::fs::metadata(&m_path).unwrap().len() as i64;
        let ml_path = meta_dir.join("snap-1-ml.avro");
        write_manifest_list_with_meta(
            &ml_path,
            &[ManifestListEntry {
                manifest_path: m_path.to_string_lossy().to_string(),
                manifest_length: m_len,
                partition_spec_id: 0,
                content: 0,
                sequence_number: 1,
                min_sequence_number: 1,
                added_snapshot_id: 1,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(parquet_batch.num_rows() as i64),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: None,
                first_row_id: (format_version >= 3).then_some(0),
            }],
            format_version,
            1,
            None,
            1,
        )
        .unwrap();
        let mut meta = serde_json::json!({
            "format-version": format_version,
            "table-uuid": "00000000-0000-0000-0000-000000000010",
            "location": table.to_string_lossy(),
            "last-sequence-number": 1,
            "last-updated-ms": 1,
            "last-column-id": 3,
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": iceberg_fields_json
            }],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "properties": properties,
            "current-snapshot-id": 1,
            "snapshots": [{
                "snapshot-id": 1,
                "sequence-number": 1,
                "timestamp-ms": 1,
                "manifest-list": ml_path.to_string_lossy(),
                "summary": {"operation": "append"},
                "schema-id": 0
            }],
            "snapshot-log": [{"timestamp-ms": 1, "snapshot-id": 1}]
        });
        if format_version >= 3 {
            meta["next-row-id"] = serde_json::json!(parquet_batch.num_rows());
        }
        std::fs::write(meta_dir.join("v1.metadata.json"), meta.to_string()).unwrap();
        std::fs::write(meta_dir.join("version-hint.text"), "1").unwrap();
        let source = IcebergTableSource::open(tag, &table, None).unwrap();
        let rows = scan_all_rows(&source, None, &[]);
        std::fs::remove_dir_all(dir).unwrap();
        rows
    };

    // Reproducer A: Drop + re-add same column name (`secret` id=2 -> dropped -> id=3 with v3
    // default) on an ID-less Parquet file without name-mapping must NOT resurrect the dropped
    // column.
    let batch_a = arrow_array::RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("secret", arrow_schema::DataType::Utf8, true),
        ])),
        vec![
            Arc::new(arrow_array::Int32Array::from(vec![1])),
            Arc::new(arrow_array::StringArray::from(vec!["old_secret"])),
        ],
    )
    .unwrap();
    let rows_a = write_table(
        "p0-1-drop-readd",
        3,
        batch_a,
        serde_json::json!([
            {"id": 1, "name": "id", "required": true, "type": "int"},
            {"id": 3, "name": "secret", "required": false, "type": "string", "initial-default": "REDACTED"}
        ]),
        serde_json::json!({}),
    );
    assert_eq!(
        rows_a,
        vec![vec![
            ScalarValue::Int32(1),
            ScalarValue::Utf8("REDACTED".into()),
        ]]
    );

    // Reproducer B: Column rename (`amount` -> `total_amount`, id=2) on an ID-less Parquet file
    // without name-mapping resolves via 1-based positional fallback ID (col 1 -> id 2).
    let batch_b = arrow_array::RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("amount", arrow_schema::DataType::Int32, true),
        ])),
        vec![
            Arc::new(arrow_array::Int32Array::from(vec![1])),
            Arc::new(arrow_array::Int32Array::from(vec![500])),
        ],
    )
    .unwrap();
    let rows_b = write_table(
        "p0-1-rename-positional",
        2,
        batch_b,
        serde_json::json!([
            {"id": 1, "name": "id", "required": true, "type": "int"},
            {"id": 2, "name": "total_amount", "required": false, "type": "int"}
        ]),
        serde_json::json!({}),
    );
    assert_eq!(
        rows_b,
        vec![vec![ScalarValue::Int32(1), ScalarValue::Int32(500)]]
    );

    // Reproducer C: Explicit name-mapping where `field-id` is omitted must NOT collapse to
    // empty and fall back to matching by name or positional ID.
    let batch_c = arrow_array::RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, true),
            arrow_schema::Field::new("secret", arrow_schema::DataType::Utf8, true),
        ])),
        vec![
            Arc::new(arrow_array::Int32Array::from(vec![1])),
            Arc::new(arrow_array::StringArray::from(vec!["top_secret"])),
        ],
    )
    .unwrap();
    let rows_c = write_table(
        "p0-1-explicit-empty-mapping",
        2,
        batch_c,
        serde_json::json!([
            {"id": 1, "name": "id", "required": false, "type": "int"},
            {"id": 2, "name": "secret", "required": false, "type": "string"}
        ]),
        serde_json::json!({
            "schema.name-mapping.default": r#"[{"names":["secret"]}]"#
        }),
    );
    assert_eq!(
        rows_c,
        vec![vec![
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Null(DataType::Utf8),
        ]]
    );

    // Partially-ID'd Parquet file: `id` has field_id=1, `extra` has NO field_id.
    // Even with a name-mapping entry for `extra` -> 2, ID-less columns in a file that embeds
    // field IDs must be ignored.
    let mut id_meta = HashMap::new();
    id_meta.insert(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string());
    let batch_d = arrow_array::RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false)
                .with_metadata(id_meta),
            arrow_schema::Field::new("extra", arrow_schema::DataType::Utf8, true),
        ])),
        vec![
            Arc::new(arrow_array::Int32Array::from(vec![7])),
            Arc::new(arrow_array::StringArray::from(vec!["ignored"])),
        ],
    )
    .unwrap();
    let rows_d = write_table(
        "p0-1-partially-idd",
        2,
        batch_d,
        serde_json::json!([
            {"id": 1, "name": "id", "required": true, "type": "int"},
            {"id": 2, "name": "extra", "required": false, "type": "string"}
        ]),
        serde_json::json!({
            "schema.name-mapping.default": r#"[{"names":["extra"],"field-id":2}]"#
        }),
    );
    assert_eq!(
        rows_d,
        vec![vec![
            ScalarValue::Int32(7),
            ScalarValue::Null(DataType::Utf8),
        ]]
    );
}

#[test]
fn adapted_iceberg_morsel_streams_incrementally_via_cursor() {
    use goose_lakehouse::iceberg::manifest::DataFileEntry;
    use goose_lakehouse::iceberg::manifest::ManifestEntry;
    use goose_lakehouse::iceberg::manifest::write_manifest_file_with_version;
    use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
    use goose_lakehouse::iceberg::metadata::IcebergField;
    use goose_lakehouse::iceberg::metadata::IcebergSchema;
    use goose_vector::MorselPoll;

    let dir = unique_dir("adapted-streaming-cursor");
    let table = dir.join("table");
    let data_dir = table.join("data");
    let meta_dir = table.join("metadata");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&meta_dir).unwrap();

    // Write a single-row-group Parquet file with 25 rows for schema (id INT).
    let file_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let ids: Vec<ScalarValue> = (0..25).map(ScalarValue::Int32).collect();
    let batch = RowVector::new(
        file_schema.clone(),
        vec![Vector::from_scalars(&DataType::Int32, &ids).unwrap()],
    )
    .unwrap();
    let pq_path = data_dir.join("d0.parquet");
    write_parquet_file(&pq_path, &file_schema, &[batch], 100).unwrap();
    let file_size = std::fs::metadata(&pq_path).unwrap().len() as i64;

    // Evolved table schema adds a nullable `tag` column -> forces `IcebergAdaptedMorsel`.
    let ice_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "int".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "tag".into(),
                required: false,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let entry = ManifestEntry {
        status: 1,
        snapshot_id: Some(1),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: None,
        data_file: DataFileEntry {
            content: 0,
            file_path: pq_path.to_string_lossy().to_string(),
            file_format: "PARQUET".into(),
            partition: HashMap::new(),
            record_count: 25,
            file_size_in_bytes: file_size,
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
    let m_path = meta_dir.join("m0.avro");
    write_manifest_file_with_version(&m_path, &ice_schema, None, &[entry], 2).unwrap();
    let m_len = std::fs::metadata(&m_path).unwrap().len() as i64;
    let ml_path = meta_dir.join("snap-1-ml.avro");
    write_manifest_list_with_meta(
        &ml_path,
        &[ManifestListEntry {
            manifest_path: m_path.to_string_lossy().to_string(),
            manifest_length: m_len,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(25),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            first_row_id: None,
        }],
        2,
        1,
        None,
        1,
    )
    .unwrap();
    let meta_json = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000011",
        "location": table.to_string_lossy(),
        "last-sequence-number": 1,
        "last-updated-ms": 1,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "int"},
                {"id": 2, "name": "tag", "required": false, "type": "string"}
            ]
        }],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "current-snapshot-id": 1,
        "snapshots": [{
            "snapshot-id": 1,
            "sequence-number": 1,
            "timestamp-ms": 1,
            "manifest-list": ml_path.to_string_lossy(),
            "summary": {"operation": "append"},
            "schema-id": 0
        }],
        "snapshot-log": [{"timestamp-ms": 1, "snapshot-id": 1}]
    })
    .to_string();
    std::fs::write(meta_dir.join("v1.metadata.json"), meta_json).unwrap();
    std::fs::write(meta_dir.join("version-hint.text"), "1").unwrap();

    let source = IcebergTableSource::open("adapted_cursor", &table, None).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert_eq!(morsels.len(), 1);
    let mut cursor = source
        .open_morsel_cursor(&morsels[0], 8, 1024 * 1024)
        .unwrap()
        .expect("adapted Iceberg morsel must open a streaming cursor");

    let mut batch_sizes = Vec::new();
    let mut seen_ids = Vec::new();
    loop {
        match cursor.poll_next_batch().unwrap() {
            MorselPoll::Batch(rv) => {
                assert!(
                    rv.num_rows <= 8,
                    "batch exceeded batch_size: {}",
                    rv.num_rows
                );
                batch_sizes.push(rv.num_rows);
                for r in 0..rv.num_rows {
                    seen_ids.push(rv.columns[0].get_scalar(r));
                    assert_eq!(
                        rv.columns[1].get_scalar(r),
                        ScalarValue::Null(DataType::Utf8)
                    );
                }
            }
            MorselPoll::PendingIo { .. } => continue,
            MorselPoll::Done => break,
        }
    }
    assert_eq!(batch_sizes, vec![8, 8, 8, 1]);
    assert_eq!(seen_ids, ids);
    std::fs::remove_dir_all(dir).unwrap();
}

fn write_avro_zigzag(out: &mut Vec<u8>, v: i64) {
    let mut u = ((v << 1) ^ (v >> 63)) as u64;
    while u >= 0x80 {
        out.push((u as u8 & 0x7F) | 0x80);
        u >>= 7;
    }
    out.push(u as u8);
}

fn write_avro_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_avro_zigzag(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

fn build_raw_ocf(
    schema_json: &str,
    block_count: i64,
    declared_len: i64,
    payload: &[u8],
) -> Vec<u8> {
    let sync = [0xABu8; 16];
    let mut out = Vec::new();
    out.extend_from_slice(b"Obj\x01");
    write_avro_zigzag(&mut out, 1);
    write_avro_bytes(&mut out, b"avro.schema");
    write_avro_bytes(&mut out, schema_json.as_bytes());
    write_avro_zigzag(&mut out, 0);
    out.extend_from_slice(&sync);
    write_avro_zigzag(&mut out, block_count);
    write_avro_zigzag(&mut out, declared_len);
    out.extend_from_slice(payload);
    out.extend_from_slice(&sync);
    out
}

#[test]
fn avro_ocf_rejects_zero_byte_amplification_trailing_bytes_and_truncated_blocks() {
    let dir = unique_dir("avro-ocf-hardening");
    std::fs::create_dir_all(&dir).unwrap();

    // 1. Zero-wire-byte array element amplification (5-byte block claiming 16M null-field records).
    let mut null_fields = Vec::new();
    for i in 0..64 {
        null_fields.push(format!(r#"{{"name":"f{i}","type":"null"}}"#));
    }
    let bomb_schema = format!(
        r#"{{"type":"record","name":"manifest_entry","fields":[{{"name":"pad","type":{{"type":"array","items":{{"type":"record","name":"z","fields":[{}]}}}}}}]}}"#,
        null_fields.join(",")
    );
    let mut bomb_payload = Vec::new();
    write_avro_zigzag(&mut bomb_payload, 16_777_216);
    write_avro_zigzag(&mut bomb_payload, 0);
    let bomb_path = dir.join("bomb.avro");
    std::fs::write(
        &bomb_path,
        build_raw_ocf(&bomb_schema, 1, bomb_payload.len() as i64, &bomb_payload),
    )
    .unwrap();
    let err = read_manifest_file(&bomb_path).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);

    // 2. Non-zero block object count with empty payload.
    let empty_block_path = dir.join("empty_block.avro");
    std::fs::write(
        &empty_block_path,
        build_raw_ocf(
            r#"{"type":"record","name":"empty","fields":[]}"#,
            1_000_000,
            0,
            &[],
        ),
    )
    .unwrap();
    let err = read_manifest_file(&empty_block_path).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);

    // 3. Trailing unconsumed bytes inside an OCF block.
    let trailing_path = dir.join("trailing.avro");
    let mut trailing_payload = Vec::new();
    write_avro_zigzag(&mut trailing_payload, 42);
    trailing_payload.extend_from_slice(&[0xDE, 0xAD]);
    std::fs::write(
        &trailing_path,
        build_raw_ocf(
            r#"{"type":"record","name":"single","fields":[{"name":"x","type":"int"}]}"#,
            1,
            trailing_payload.len() as i64,
            &trailing_payload,
        ),
    )
    .unwrap();
    let err = read_manifest_file(&trailing_path).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);

    // 4. Truncated file declaring a 256 MiB block must fail immediately without OOM.
    let trunc_path = dir.join("truncated_huge.avro");
    std::fs::write(
        &trunc_path,
        build_raw_ocf(
            r#"{"type":"record","name":"single","fields":[{"name":"x","type":"int"}]}"#,
            1,
            256 * 1024 * 1024,
            &[0x01, 0x02],
        ),
    )
    .unwrap();
    let err = read_manifest_file(&trunc_path).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn decode_iceberg_bound_requires_exact_fixed_widths() {
    use goose_lakehouse::iceberg::manifest::decode_iceberg_bound;

    // Valid exact lengths still decode.
    assert_eq!(
        decode_iceberg_bound(&[1], &DataType::Boolean),
        Some(ScalarValue::Boolean(true))
    );
    assert_eq!(
        decode_iceberg_bound(&7i32.to_le_bytes(), &DataType::Int32),
        Some(ScalarValue::Int32(7))
    );
    assert_eq!(
        decode_iceberg_bound(&7i64.to_le_bytes(), &DataType::Int64),
        Some(ScalarValue::Int64(7))
    );
    assert_eq!(
        decode_iceberg_bound(&1.5f32.to_le_bytes(), &DataType::Float32),
        Some(ScalarValue::Float32(1.5))
    );
    assert_eq!(
        decode_iceberg_bound(&2.5f64.to_le_bytes(), &DataType::Float64),
        Some(ScalarValue::Float64(2.5))
    );

    // Oversized / mismatched widths must return None instead of truncating prefix bytes.
    assert_eq!(decode_iceberg_bound(&[1, 0], &DataType::Boolean), None);
    assert_eq!(
        decode_iceberg_bound(&4_294_967_297i64.to_le_bytes(), &DataType::Int32),
        None
    );
    assert_eq!(
        decode_iceberg_bound(&4_294_967_297i64.to_le_bytes(), &DataType::Date32),
        None
    );
    assert_eq!(
        decode_iceberg_bound(&1.5f64.to_le_bytes(), &DataType::Float32),
        None
    );
    assert_eq!(decode_iceberg_bound(&[0u8; 9], &DataType::Int64), None);
    assert_eq!(
        decode_iceberg_bound(&[0u8; 9], &DataType::TimestampMicros),
        None
    );
    assert_eq!(decode_iceberg_bound(&[0u8; 9], &DataType::Float64), None);
}

#[test]
fn manifest_entry_count_overflow_does_not_bypass_truncation_check() {
    use goose_io::credentials::StorageCredentials;
    use goose_io::object_store::ObjectStore;
    use goose_io::opendal_store::OpenDalObjectStore;
    use goose_lakehouse::iceberg::manifest::write_manifest_file_to_bytes;
    use goose_lakehouse::iceberg::manifest::write_manifest_list_to_bytes;
    use goose_lakehouse::iceberg::metadata::IcebergField;
    use goose_lakehouse::iceberg::metadata::IcebergSchema;

    let dir = unique_dir("overflow-count-table");
    let meta_dir = dir.join("metadata");
    std::fs::create_dir_all(&meta_dir).unwrap();
    let base = dir.to_string_lossy().to_string();
    let ice_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![IcebergField {
            doc: None,
            id: 1,
            name: "id".into(),
            required: false,
            ty: "int".into(),
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        }],
    };
    let manifest_bytes = write_manifest_file_to_bytes(&ice_schema, None, &[], 2).unwrap();
    let manifest_path = meta_dir.join("m0.avro");
    let ml_path = meta_dir.join("snap-1-ml.avro");
    let meta_path = meta_dir.join("v1.metadata.json");
    std::fs::write(&manifest_path, &manifest_bytes).unwrap();
    let ml_entry = ManifestListEntry {
        manifest_path: manifest_path.to_string_lossy().to_string(),
        manifest_length: manifest_bytes.len() as i64,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        // Wraps to 0 in 32-bit signed arithmetic if summed as i32.
        added_files_count: Some(i32::MAX),
        existing_files_count: Some(i32::MAX),
        deleted_files_count: Some(2),
        added_rows_count: Some(0),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: None,
        first_row_id: None,
    };
    let ml_bytes = write_manifest_list_to_bytes(&[ml_entry], 2, 1, None, 1).unwrap();
    std::fs::write(&ml_path, ml_bytes).unwrap();
    let metadata_json = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000001",
        "location": base,
        "last-sequence-number": 1,
        "last-updated-ms": 1,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": false, "type": "int"}]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "current-snapshot-id": 1,
        "snapshots": [{
            "snapshot-id": 1,
            "sequence-number": 1,
            "timestamp-ms": 1,
            "manifest-list": ml_path.to_string_lossy(),
            "summary": {"operation": "append"},
            "schema-id": 0
        }],
        "snapshot-log": [{"timestamp-ms": 1, "snapshot-id": 1}]
    })
    .to_string();
    std::fs::write(&meta_path, metadata_json).unwrap();

    let store: Arc<dyn ObjectStore> = Arc::new(OpenDalObjectStore::new());
    let source = IcebergTableSource::open_with_store(
        "overflow",
        meta_path.to_str().unwrap(),
        None,
        store,
        StorageCredentials::default(),
    )
    .unwrap();
    let err = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rewrite_manifests_preserves_existing_null_origin_and_dropped_decimal_partition() {
    use goose_lakehouse::iceberg::compact::rewrite_manifests;
    use goose_lakehouse::iceberg::manifest::DataFileEntry;
    use goose_lakehouse::iceberg::manifest::ManifestEntry;
    use goose_lakehouse::iceberg::manifest::write_manifest_file_with_version;
    use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
    use goose_lakehouse::iceberg::metadata::IcebergField;
    use goose_lakehouse::iceberg::metadata::IcebergSchema;
    use goose_lakehouse::iceberg::metadata::PartitionField;
    use goose_lakehouse::iceberg::metadata::PartitionSpec;

    let dir = unique_dir("rewrite-existing-and-dropped-decimal");
    let table = dir.join("table");
    let data_dir = table.join("data");
    let meta_dir = table.join("metadata");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&meta_dir).unwrap();

    // Write a tiny Parquet file matching schema 0 (id INT, price DECIMAL(10, 2)).
    let p_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("price", DataType::Decimal(10, 2), true),
    ]));
    let batch = RowVector::new(
        p_schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)]).unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(10, 2),
                &[ScalarValue::Decimal128(12345, 10, 2)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let data_file_path = data_dir.join("f1.parquet");
    write_parquet_file(&data_file_path, &p_schema, &[batch], 10).unwrap();
    let file_size = std::fs::metadata(&data_file_path).unwrap().len() as i64;

    let schema0 = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "int".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "price".into(),
                required: false,
                ty: "decimal(10, 2)".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let spec0 = PartitionSpec {
        spec_id: 0,
        fields: vec![PartitionField {
            source_id: Some(2),
            source_ids: None,
            field_id: 1000,
            name: "price".into(),
            transform: "identity".into(),
        }],
    };

    // Manifest has an EXISTING entry (status = 0) with snapshot_id = None,
    // sequence_number = Some(0), file_sequence_number = None under a snapshot 2 manifest.
    let mut part = HashMap::new();
    part.insert(
        "price".to_string(),
        Some(ScalarValue::Decimal128(12345, 10, 2)),
    );
    let entry = ManifestEntry {
        status: 0,
        snapshot_id: None,
        sequence_number: Some(0),
        file_sequence_number: None,
        first_row_id: None,
        data_file: DataFileEntry {
            content: 0,
            file_path: data_file_path.to_string_lossy().to_string(),
            file_format: "PARQUET".into(),
            partition: part,
            record_count: 1,
            file_size_in_bytes: file_size,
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
    let m0_path = meta_dir.join("m0.avro");
    write_manifest_file_with_version(&m0_path, &schema0, Some(&spec0), &[entry], 2).unwrap();
    let m0_len = std::fs::metadata(&m0_path).unwrap().len() as i64;
    let ml_path = meta_dir.join("snap-2-ml.avro");
    write_manifest_list_with_meta(
        &ml_path,
        &[ManifestListEntry {
            manifest_path: m0_path.to_string_lossy().to_string(),
            manifest_length: m0_len,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 2,
            min_sequence_number: 0,
            added_snapshot_id: 2,
            added_files_count: Some(0),
            existing_files_count: Some(1),
            deleted_files_count: Some(0),
            added_rows_count: Some(0),
            existing_rows_count: Some(1),
            deleted_rows_count: Some(0),
            partitions: None,
            first_row_id: None,
        }],
        2,
        2,
        None,
        2,
    )
    .unwrap();

    // Active schema 1 dropped `price`, and default partition spec 1 is unpartitioned.
    let meta_json = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000002",
        "location": table.to_string_lossy(),
        "last-sequence-number": 2,
        "last-updated-ms": 2,
        "last-column-id": 2,
        "current-schema-id": 1,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "int"},
                    {"id": 2, "name": "price", "required": false, "type": "decimal(10, 2)"}
                ]
            },
            {
                "type": "struct",
                "schema-id": 1,
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "int"}
                ]
            }
        ],
        "default-spec-id": 1,
        "partition-specs": [
            {
                "spec-id": 0,
                "fields": [
                    {"source-id": 2, "field-id": 1000, "name": "price", "transform": "identity"}
                ]
            },
            {
                "spec-id": 1,
                "fields": []
            }
        ],
        "last-partition-id": 1000,
        "current-snapshot-id": 2,
        "snapshots": [{
            "snapshot-id": 2,
            "sequence-number": 2,
            "timestamp-ms": 2,
            "manifest-list": ml_path.to_string_lossy(),
            "summary": {"operation": "replace"},
            "schema-id": 1
        }],
        "snapshot-log": [{"timestamp-ms": 2, "snapshot-id": 2}]
    })
    .to_string();
    std::fs::write(meta_dir.join("v1.metadata.json"), meta_json).unwrap();
    std::fs::write(meta_dir.join("version-hint.text"), "1").unwrap();

    // P1-4 write side: rewrite_manifests must resolve dropped `price` from historical schemas.
    rewrite_manifests(&table, 8 * 1024 * 1024).unwrap();

    // P1-3 & P1-4 read side: rewritten manifest has user_metadata["schema"] = schema 1 (no
    // `price`), yet reading it must decode `price` from Avro decimal logicalType AND preserve
    // None origin fields.
    let meta = IcebergTableMetadata::load_from_table_dir(&table).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let new_ml =
        resolve_iceberg_path_with_location(&table, Some(&meta.location), &snap.manifest_list);
    let list = read_manifest_list(&new_ml).unwrap();
    assert_eq!(list.len(), 1);
    let new_m =
        resolve_iceberg_path_with_location(&table, Some(&meta.location), &list[0].manifest_path);
    let entries = read_manifest_file(&new_m).unwrap();
    assert_eq!(entries.len(), 1);
    let rewritten = &entries[0];
    assert_eq!(rewritten.status, 0);
    assert_eq!(
        rewritten.snapshot_id, None,
        "EXISTING entry must not inherit rewritten manifest snapshot_id"
    );
    assert_eq!(rewritten.sequence_number, Some(0));
    assert_eq!(
        rewritten.file_sequence_number, None,
        "EXISTING entry must not inherit rewritten manifest file_sequence_number"
    );
    assert_eq!(
        rewritten.data_file.partition.get("price"),
        Some(&Some(ScalarValue::Decimal128(12345, 10, 2)))
    );

    // Table must remain readable end-to-end.
    let source = IcebergTableSource::open("dropped_dec", &table, None).unwrap();
    assert_eq!(
        scan_all_rows(&source, None, &[]),
        vec![vec![ScalarValue::Int32(1)]]
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn equality_delete_filters_unprojected_key_with_extra_delete_file_columns() {
    let dir = unique_dir("eq-del-unprojected-extra-cols");
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let table_uri = path_to_file_uri(&dir).unwrap();

    let data_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("secret_key", DataType::Utf8, false),
        Field::new("payload", DataType::Int64, false),
    ]));
    let data_batch = RowVector::new(
        Arc::clone(&data_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(2),
                    ScalarValue::Int32(3),
                    ScalarValue::Int32(4),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("k1".into()),
                    ScalarValue::Utf8("k2".into()),
                    ScalarValue::Utf8("k3".into()),
                    ScalarValue::Utf8("k4".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(100),
                    ScalarValue::Int64(200),
                    ScalarValue::Int64(300),
                    ScalarValue::Int64(400),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let data_rel = "data/d1.parquet";
    write_parquet_file_with_field_ids(
        &dir.join(data_rel),
        &data_schema,
        &[1, 2, 3],
        &[data_batch],
        1024,
    )
    .unwrap();
    let data_uri = child_uri(&table_uri, data_rel);

    // Equality delete file includes `secret_key` (field_id=2) PLUS two extra unreferenced columns.
    let eq_schema = Arc::new(Schema::new(vec![
        Field::new("extra_prefix", DataType::Utf8, true),
        Field::new("secret_key", DataType::Utf8, false),
        Field::new("extra_flag", DataType::Boolean, true),
    ]));
    let eq_batch = RowVector::new(
        Arc::clone(&eq_schema),
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("audit-a".into()),
                    ScalarValue::Utf8("audit-b".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("k2".into()),
                    ScalarValue::Utf8("k4".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Boolean,
                &[ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let eq_rel = "data/eq_del_extra.parquet";
    write_parquet_file_with_field_ids(
        &dir.join(eq_rel),
        &eq_schema,
        &[99, 2, 100],
        &[eq_batch],
        1024,
    )
    .unwrap();
    let eq_uri = child_uri(&table_uri, eq_rel);

    let ice_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "int".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "secret_key".into(),
                required: true,
                ty: "string".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 3,
                name: "payload".into(),
                required: true,
                ty: "long".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let spec = PartitionSpec {
        spec_id: 0,
        fields: vec![],
    };

    let data_m_rel = "metadata/m-data.avro";
    write_manifest_file(
        &dir.join(data_m_rel),
        &ice_schema,
        Some(&spec),
        &[ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: data_uri,
                file_format: "PARQUET".into(),
                partition: HashMap::new(),
                record_count: 4,
                file_size_in_bytes: std::fs::metadata(dir.join(data_rel)).unwrap().len() as i64,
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
        }],
    )
    .unwrap();

    let del_m_rel = "metadata/m-del.avro";
    write_manifest_file(
        &dir.join(del_m_rel),
        &ice_schema,
        Some(&spec),
        &[ManifestEntry {
            status: 1,
            snapshot_id: Some(2),
            sequence_number: Some(2),
            file_sequence_number: Some(2),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 2,
                file_path: eq_uri,
                file_format: "PARQUET".into(),
                partition: HashMap::new(),
                record_count: 2,
                file_size_in_bytes: std::fs::metadata(dir.join(eq_rel)).unwrap().len() as i64,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                split_offsets: Vec::new(),
                equality_ids: vec![2],
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        }],
    )
    .unwrap();

    let ml_rel = "metadata/ml.avro";
    write_manifest_list_with_meta(
        &dir.join(ml_rel),
        &[
            ManifestListEntry {
                manifest_path: child_uri(&table_uri, data_m_rel),
                manifest_length: std::fs::metadata(dir.join(data_m_rel)).unwrap().len() as i64,
                partition_spec_id: 0,
                content: 0,
                sequence_number: 1,
                min_sequence_number: 1,
                added_snapshot_id: 1,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(4),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: None,
                first_row_id: None,
            },
            ManifestListEntry {
                manifest_path: child_uri(&table_uri, del_m_rel),
                manifest_length: std::fs::metadata(dir.join(del_m_rel)).unwrap().len() as i64,
                partition_spec_id: 0,
                content: 1,
                sequence_number: 2,
                min_sequence_number: 2,
                added_snapshot_id: 2,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(2),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: None,
                first_row_id: None,
            },
        ],
        2,
        2,
        None,
        2,
    )
    .unwrap();

    let meta = IcebergTableMetadata {
        format_version: 2,
        table_uuid: "00000000-0000-4000-8000-000000000099".into(),
        location: table_uri.clone(),
        last_sequence_number: 2,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 3,
        current_schema_id: 0,
        schemas: vec![ice_schema],
        default_spec_id: 0,
        partition_specs: vec![spec],
        properties: HashMap::new(),
        current_snapshot_id: Some(2),
        snapshots: vec![IcebergSnapshot {
            snapshot_id: 2,
            parent_snapshot_id: None,
            sequence_number: 2,
            timestamp_ms: 1_700_000_000_000,
            manifest_list: child_uri(&table_uri, ml_rel),
            summary: std::collections::BTreeMap::new(),
            schema_id: Some(0),
            first_row_id: None,
            added_rows: None,
        }],
        next_row_id: None,
        extra: HashMap::new(),
    };
    let meta_path = dir.join("metadata/00001-eqdel.metadata.json");
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();

    let source = IcebergTableSource::open("eq_unprojected", &meta_path, None).unwrap();

    // Project ONLY `payload` (col 2): equality-delete key `secret_key` (col 1) is neither
    // projected nor in WHERE, yet rows with k2 and k4 must be filtered out.
    let mut rows = scan_all_rows(&source, Some(&[2]), &[]);
    rows.sort_by_key(|r| match &r[0] {
        ScalarValue::Int64(v) => *v,
        other => panic!("unexpected scalar {other:?}"),
    });
    assert_eq!(
        rows,
        vec![vec![ScalarValue::Int64(100)], vec![ScalarValue::Int64(300)],]
    );

    // Filter only on `payload >= 200` with projection `[2]`: only row 3 (300) survives.
    let filter = goose_ir::col("payload").gte(goose_ir::lit(200i64));
    let filtered = scan_all_rows(&source, Some(&[2]), &[filter]);
    assert_eq!(filtered, vec![vec![ScalarValue::Int64(300)]]);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn decode_iceberg_bound_widens_schema_evolution_bounds_and_prunes_manifests() {
    use goose_lakehouse::iceberg::manifest::decode_iceberg_bound;

    // Legacy 4-byte Int32 and Float32 bounds must widen losslessly into Int64 and Float64.
    assert_eq!(
        decode_iceberg_bound(&42i32.to_le_bytes(), &DataType::Int64),
        Some(ScalarValue::Int64(42))
    );
    assert_eq!(
        decode_iceberg_bound(&i32::MIN.to_le_bytes(), &DataType::Int64),
        Some(ScalarValue::Int64(i64::from(i32::MIN)))
    );
    assert_eq!(
        decode_iceberg_bound(&1.5f32.to_le_bytes(), &DataType::Float64),
        Some(ScalarValue::Float64(1.5))
    );
    assert_eq!(
        decode_iceberg_bound(&(-3.25f32).to_le_bytes(), &DataType::Float64),
        Some(ScalarValue::Float64(-3.25))
    );
    // Non-4/8 widths are still rejected.
    assert_eq!(decode_iceberg_bound(&[0u8; 3], &DataType::Int64), None);
    assert_eq!(decode_iceberg_bound(&[0u8; 5], &DataType::Int64), None);
    assert_eq!(decode_iceberg_bound(&[0u8; 3], &DataType::Float64), None);
    assert_eq!(decode_iceberg_bound(&[0u8; 5], &DataType::Float64), None);

    // End-to-end manifest pruning on a pre-evolution file whose manifest bounds are 4-byte
    // INT32 / FLOAT32 while the current table schema evolved to INT64 / FLOAT64.
    let dir = unique_dir("iceberg-evolved-bound-pruning");
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let table_uri = path_to_file_uri(&dir).unwrap();

    // Point the manifest at a non-existent data file: if manifest pruning succeeds using
    // widened 4-byte bounds, the scan returns 0 rows without opening the file; if decoding
    // returned None, the scan would try to open the file and fail.
    let missing_uri = child_uri(&table_uri, "data/pruned-legacy-file.parquet");
    let evolved_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_type: "struct".into(),
        schema_id: 1,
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
                ty: "double".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let spec = PartitionSpec {
        spec_id: 0,
        fields: vec![],
    };
    let mut lower = HashMap::new();
    let mut upper = HashMap::new();
    lower.insert(1, 1i32.to_le_bytes().to_vec());
    upper.insert(1, 10i32.to_le_bytes().to_vec());
    lower.insert(2, 1.0f32.to_le_bytes().to_vec());
    upper.insert(2, 2.0f32.to_le_bytes().to_vec());

    let m_rel = "metadata/m0.avro";
    write_manifest_file(
        &dir.join(m_rel),
        &evolved_schema,
        Some(&spec),
        &[ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: missing_uri,
                file_format: "PARQUET".into(),
                partition: HashMap::new(),
                record_count: 10,
                file_size_in_bytes: 128,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::from([(2, 0)]),
                lower_bounds: lower,
                upper_bounds: upper,
                split_offsets: Vec::new(),
                equality_ids: Vec::new(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        }],
    )
    .unwrap();

    let ml_rel = "metadata/ml.avro";
    write_manifest_list_with_meta(
        &dir.join(ml_rel),
        &[ManifestListEntry {
            manifest_path: child_uri(&table_uri, m_rel),
            manifest_length: std::fs::metadata(dir.join(m_rel)).unwrap().len() as i64,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(10),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            first_row_id: None,
        }],
        1,
        1,
        None,
        1,
    )
    .unwrap();

    let meta = IcebergTableMetadata {
        format_version: 2,
        table_uuid: "00000000-0000-4000-8000-000000000101".into(),
        location: table_uri.clone(),
        last_sequence_number: 1,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 2,
        current_schema_id: 1,
        schemas: vec![evolved_schema],
        default_spec_id: 0,
        partition_specs: vec![spec],
        properties: HashMap::new(),
        current_snapshot_id: Some(1),
        snapshots: vec![IcebergSnapshot {
            snapshot_id: 1,
            parent_snapshot_id: None,
            sequence_number: 1,
            timestamp_ms: 1_700_000_000_000,
            manifest_list: child_uri(&table_uri, ml_rel),
            summary: std::collections::BTreeMap::new(),
            schema_id: Some(1),
            first_row_id: None,
            added_rows: None,
        }],
        next_row_id: None,
        extra: HashMap::new(),
    };
    let meta_path = dir.join("metadata/00001-evolved.metadata.json");
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();

    let source = IcebergTableSource::open("evolved_bounds", &meta_path, None).unwrap();
    let id_filter = goose_ir::col("id").gt(goose_ir::lit(100i64));
    assert!(scan_all_rows(&source, None, &[id_filter]).is_empty());

    let score_filter = goose_ir::col("score").gt(goose_ir::lit(10.0f64));
    assert!(scan_all_rows(&source, None, &[score_filter]).is_empty());

    std::fs::remove_dir_all(dir).unwrap();
}

/// Values of `id`, `u uuid`, `f fixed[8]`, `n timestamp_ns` and `z timestamptz_ns` as an
/// external writer stores them.
type StoredRow = (
    i64,
    Option<[u8; 16]>,
    Option<[u8; 8]>,
    Option<i64>,
    Option<i64>,
);

const STORED_LOW: [StoredRow; 3] = [
    (
        1,
        Some([0; 16]),
        Some([0; 8]),
        Some(i64::MIN),
        Some(-1_000_000_001),
    ),
    (2, None, None, None, None),
    (3, Some([0x7f; 16]), Some([0x7f; 8]), Some(-1), Some(1_999)),
];
const STORED_HIGH: [StoredRow; 2] = [
    (
        4,
        Some([0x80; 16]),
        Some([0x80; 8]),
        Some(1_700_000_000_123_456_789),
        Some(1_700_000_000_123_456_789),
    ),
    (
        5,
        Some([0xff; 16]),
        Some([0xff; 8]),
        Some(i64::MAX),
        Some(i64::MAX),
    ),
];
const DEFAULT_UUID: &str = "f79c3e09-677c-4bbd-a479-3f349cb785e7";

fn text(value: &str) -> ScalarValue {
    ScalarValue::Utf8(value.into())
}

fn stored_fields(version: i32) -> Vec<IcebergField> {
    let field = |id, name: &str, ty: &str, default: Option<&str>| IcebergField {
        id,
        name: name.into(),
        required: id == 1,
        ty: ty.into(),
        doc: None,
        initial_default: serde_json::json!(default),
        write_default: serde_json::Value::Null,
    };
    let mut fields = vec![
        field(1, "id", "long", None),
        field(2, "u", "uuid", None),
        field(3, "f", "fixed[8]", None),
    ];
    if version >= 3 {
        fields.extend([
            field(4, "n", "timestamp_ns", None),
            field(5, "z", "timestamptz_ns", None),
            // Data files predate these columns.
            field(6, "du", "uuid", Some(&DEFAULT_UUID.to_uppercase())),
            field(7, "df", "fixed[2]", Some("00fF")),
            field(
                8,
                "dn",
                "timestamp_ns",
                Some("1969-12-31T23:59:59.999999999"),
            ),
        ]);
    }
    fields
}

/// Writes one row group for each two rows. Format 2 files leave the UUID column without an
/// annotation, as older writers do.
fn write_stored_parquet(path: &Path, version: i32, rows: &[StoredRow]) {
    use parquet::data_type::DataType as ParquetType;
    use parquet::data_type::FixedLenByteArray;
    use parquet::data_type::FixedLenByteArrayType;
    use parquet::data_type::Int64Type;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::file::writer::SerializedRowGroupWriter;
    use parquet::schema::parser::parse_message_type;

    fn column<T: ParquetType>(
        group: &mut SerializedRowGroupWriter<'_, std::fs::File>,
        values: Vec<Option<T::T>>,
    ) {
        let levels: Vec<i16> = values.iter().map(|v| i16::from(v.is_some())).collect();
        let values: Vec<_> = values.into_iter().flatten().collect();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<T>()
            .write_batch(&values, Some(&levels), None)
            .unwrap();
        column.close().unwrap();
    }
    let (annotation, nanos) = if version >= 3 {
        (
            "(UUID)",
            "OPTIONAL INT64 n (TIMESTAMP(NANOS,false)) = 4; \
             OPTIONAL INT64 z (TIMESTAMP(NANOS,true)) = 5;",
        )
    } else {
        ("", "")
    };
    let message = format!(
        "message r {{ OPTIONAL INT64 id = 1; \
         OPTIONAL FIXED_LEN_BYTE_ARRAY(16) u {annotation} = 2; \
         OPTIONAL FIXED_LEN_BYTE_ARRAY(8) f = 3; {nanos} }}"
    );
    let mut writer = SerializedFileWriter::new(
        std::fs::File::create(path).unwrap(),
        Arc::new(parse_message_type(&message).unwrap()),
        Default::default(),
    )
    .unwrap();
    let fixed = |bytes: &[u8]| FixedLenByteArray::from(bytes.to_vec());
    for rows in rows.chunks(2) {
        let mut group = writer.next_row_group().unwrap();
        column::<Int64Type>(&mut group, rows.iter().map(|r| Some(r.0)).collect());
        column::<FixedLenByteArrayType>(
            &mut group,
            rows.iter().map(|r| r.1.map(|v| fixed(&v))).collect(),
        );
        column::<FixedLenByteArrayType>(
            &mut group,
            rows.iter().map(|r| r.2.map(|v| fixed(&v))).collect(),
        );
        if version >= 3 {
            column::<Int64Type>(&mut group, rows.iter().map(|r| r.3).collect());
            column::<Int64Type>(&mut group, rows.iter().map(|r| r.4).collect());
        }
        group.close().unwrap();
    }
    writer.close().unwrap();
}

/// A manifest entry with the bounds and null counts the specification asks for.
fn stored_entry(
    dir: &Path,
    version: i32,
    name: &str,
    rows: &[StoredRow],
    equality_ids: &[i32],
) -> ManifestEntry {
    let path = dir.join("data").join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    write_stored_parquet(&path, version, rows);
    let mut lower_bounds = HashMap::new();
    let mut upper_bounds = HashMap::new();
    let mut null_value_counts = HashMap::from([(1, 0)]);
    let mut bound = |id, values: Vec<Option<Vec<u8>>>| {
        null_value_counts.insert(id, values.iter().filter(|v| v.is_none()).count() as i64);
        // The rows of a file are ordered by each column.
        let mut present = values.into_iter().flatten();
        if let Some(first) = present.next() {
            upper_bounds.insert(id, present.last().unwrap_or_else(|| first.clone()));
            lower_bounds.insert(id, first);
        }
    };
    bound(2, rows.iter().map(|r| r.1.map(|v| v.to_vec())).collect());
    bound(3, rows.iter().map(|r| r.2.map(|v| v.to_vec())).collect());
    if version >= 3 {
        let nanos = |v: i64| v.to_le_bytes().to_vec();
        bound(4, rows.iter().map(|r| r.3.map(nanos)).collect());
        bound(5, rows.iter().map(|r| r.4.map(nanos)).collect());
    }
    let mut entry = parquet_entry(&path, rows.len(), equality_ids);
    entry.data_file.value_counts = (1..=5).map(|id| (id, rows.len() as i64)).collect();
    entry.data_file.null_value_counts = null_value_counts;
    entry.data_file.lower_bounds = lower_bounds;
    entry.data_file.upper_bounds = upper_bounds;
    entry
}

fn parquet_entry(path: &Path, rows: usize, equality_ids: &[i32]) -> ManifestEntry {
    ManifestEntry {
        status: 1,
        snapshot_id: Some(1),
        sequence_number: Some(if equality_ids.is_empty() { 1 } else { 2 }),
        file_sequence_number: Some(if equality_ids.is_empty() { 1 } else { 2 }),
        first_row_id: None,
        data_file: DataFileEntry {
            content: if equality_ids.is_empty() { 0 } else { 2 },
            file_path: path_to_file_uri(path).unwrap(),
            file_format: "PARQUET".into(),
            partition: HashMap::new(),
            record_count: rows as i64,
            file_size_in_bytes: std::fs::metadata(path).unwrap().len() as i64,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: equality_ids.to_vec(),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

/// Publishes `entries` as the single snapshot of an unpartitioned table.
fn publish_stored_table(dir: &Path, version: i32, entries: &[ManifestEntry]) {
    publish_table(dir, version, entries, stored_fields(version));
}

fn publish_table(dir: &Path, version: i32, entries: &[ManifestEntry], fields: Vec<IcebergField>) {
    let location = path_to_file_uri(dir).unwrap();
    let schema = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: 0,
        identifier_field_ids: Vec::new(),
        fields,
    };
    let spec = PartitionSpec {
        spec_id: 0,
        fields: vec![],
    };
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let mut lists = Vec::new();
    for content in [0, 1] {
        let entries: Vec<_> = entries
            .iter()
            .filter(|e| i32::from(e.data_file.content != 0) == content)
            .cloned()
            .collect();
        let Some(first) = entries.first() else {
            continue;
        };
        let name = format!("metadata/m{content}.avro");
        write_manifest_file(&dir.join(&name), &schema, Some(&spec), &entries).unwrap();
        let rows = entries.iter().map(|e| e.data_file.record_count).sum();
        lists.push(ManifestListEntry {
            manifest_path: child_uri(&location, &name),
            manifest_length: std::fs::metadata(dir.join(&name)).unwrap().len() as i64,
            partition_spec_id: 0,
            content,
            sequence_number: 2,
            min_sequence_number: first.sequence_number.unwrap(),
            added_snapshot_id: 1,
            added_files_count: Some(entries.len() as i32),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(rows),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            first_row_id: (version >= 3 && content == 0).then_some(0),
        });
    }
    let list = "metadata/list.avro";
    write_manifest_list_with_meta(&dir.join(list), &lists, version as u8, 1, None, 2).unwrap();
    let rows: i64 = entries.iter().map(|e| e.data_file.record_count).sum();
    let metadata = IcebergTableMetadata {
        format_version: version,
        table_uuid: "00000000-0000-4000-8000-000000000102".into(),
        location: location.clone(),
        last_sequence_number: 2,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 8,
        current_schema_id: 0,
        schemas: vec![schema],
        default_spec_id: 0,
        partition_specs: vec![spec],
        properties: HashMap::new(),
        current_snapshot_id: (!entries.is_empty()).then_some(1),
        snapshots: if entries.is_empty() {
            vec![]
        } else {
            vec![IcebergSnapshot {
                snapshot_id: 1,
                parent_snapshot_id: None,
                sequence_number: 2,
                timestamp_ms: 1_700_000_000_000,
                manifest_list: child_uri(&location, list),
                summary: std::collections::BTreeMap::from([("operation".into(), "append".into())]),
                schema_id: Some(0),
                first_row_id: (version >= 3).then_some(0),
                added_rows: (version >= 3).then_some(rows.try_into().unwrap()),
            }]
        },
        next_row_id: (version >= 3).then_some(rows),
        extra: HashMap::new(),
    };
    std::fs::write(
        dir.join("metadata/v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
}

/// Sorted `id` values that pass `filter`, with the counts of pruned files and row groups.
fn filtered_ids(source: &IcebergTableSource, filter: Expr) -> (Vec<i64>, usize, usize) {
    let filters = [filter];
    let (_, stats) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            &filters,
            4096,
        ))
        .unwrap();
    let mut ids: Vec<_> = scan_all_rows(source, Some(&[0]), &filters)
        .into_iter()
        .map(|row| match row[0] {
            ScalarValue::Int64(id) => id,
            ref other => panic!("unexpected id {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    (ids, stats.pruned_files, stats.pruned_row_groups)
}

#[test]
fn nanosecond_survivors_block_copy_on_write_and_nested_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let high = stored_entry(dir.path(), 3, "high.parquet", &STORED_HIGH, &[]);
    let mut request = goose_lakehouse::iceberg::IcebergDmlRequest::new(1);
    request
        .deleted_positions
        .insert(high.data_file.file_path.clone(), vec![1]);
    publish_stored_table(dir.path(), 3, &[high]);
    let error = goose_lakehouse::iceberg::commit_iceberg_dml_location(
        dir.path().to_str().unwrap(),
        request,
        &Default::default(),
    )
    .unwrap_err();
    assert!(error.message.contains("nanosecond"), "{error}");

    let mut meta = IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    assert_eq!(meta.current_snapshot_id, Some(1));
    let fields = &mut meta.schemas[0].fields;
    fields.truncate(4);
    fields[3].ty = serde_json::from_value(serde_json::json!({
        "type": "struct", "fields": [{"id": 5, "name": "events", "required": false,
            "type": {"type": "list", "element-id": 6, "element-required": false,
                "element": {"type": "map", "key-id": 7, "key": "string",
                    "value-id": 8, "value": "timestamptz_ns", "value-required": false}}}]
    }))
    .unwrap();
    std::fs::write(
        dir.path().join("metadata/v1.metadata.json"),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    let error = goose_lakehouse::iceberg::plan_data_compaction(
        dir.path(),
        &goose_lakehouse::iceberg::DataCompactionConfig {
            force_rewrite_all: true,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(error.message.contains("nanosecond"), "{error}");
}

#[test]
fn external_uuid_fixed_and_nanosecond_columns_read_filter_and_prune() {
    let column = goose_ir::col;
    let uuid = |byte: &str| {
        let part = |len: usize| byte.repeat(len);
        let parts = [part(4), part(2), part(2), part(2), part(6)];
        goose_ir::lit(text(&parts.join("-")))
    };
    let fixed = |byte: u8| goose_ir::lit(ScalarValue::Binary(vec![byte; 8]));
    let micros = |value| goose_ir::lit(ScalarValue::TimestampMicros(value));

    for version in [2, 3] {
        let dir = unique_dir(&format!("stored-types-v{version}"));
        let low = stored_entry(&dir, version, "low.parquet", &STORED_LOW, &[]);
        let high = stored_entry(&dir, version, "high.parquet", &STORED_HIGH, &[]);
        publish_stored_table(&dir, version, &[low, high]);
        let source = IcebergTableSource::open("stored", &dir, None).unwrap();

        // Nanoseconds round down, also before 1970.
        let mut rows = scan_all_rows(&source, None, &[]);
        rows.sort_by_key(|row| row[0].clone());
        let null = |ty| ScalarValue::Null(ty);
        let expected = [
            (
                text("00000000-0000-0000-0000-000000000000"),
                ScalarValue::Binary(vec![0; 8]),
                ScalarValue::TimestampMicros(-9_223_372_036_854_776),
                ScalarValue::TimestampMicros(-1_000_001),
            ),
            (
                null(DataType::Utf8),
                null(DataType::Binary),
                null(DataType::TimestampMicros),
                null(DataType::TimestampMicros),
            ),
            (
                text("7f7f7f7f-7f7f-7f7f-7f7f-7f7f7f7f7f7f"),
                ScalarValue::Binary(vec![0x7f; 8]),
                ScalarValue::TimestampMicros(-1),
                ScalarValue::TimestampMicros(1),
            ),
            (
                text("80808080-8080-8080-8080-808080808080"),
                ScalarValue::Binary(vec![0x80; 8]),
                ScalarValue::TimestampMicros(1_700_000_000_123_456),
                ScalarValue::TimestampMicros(1_700_000_000_123_456),
            ),
            (
                text("ffffffff-ffff-ffff-ffff-ffffffffffff"),
                ScalarValue::Binary(vec![0xff; 8]),
                ScalarValue::TimestampMicros(9_223_372_036_854_775),
                ScalarValue::TimestampMicros(9_223_372_036_854_775),
            ),
        ];
        assert_eq!(rows.len(), expected.len());
        for ((row, (u, f, n, z)), id) in rows.iter().zip(expected).zip(1..) {
            let mut want = vec![ScalarValue::Int64(id), u, f];
            if version >= 3 {
                want.extend([
                    n,
                    z,
                    text(DEFAULT_UUID),
                    ScalarValue::Binary(vec![0x00, 0xff]),
                    ScalarValue::TimestampMicros(-1),
                ]);
            }
            assert_eq!(row, &want);
        }

        // Each case names the surviving ids, the files its manifest bounds skip, and the row
        // groups its Parquet statistics skip in the other file.
        let mut cases = vec![
            (column("u").eq(uuid("80")), vec![4], 1, 0),
            (column("u").gt(uuid("7f")), vec![4, 5], 1, 0),
            (column("u").lt(uuid("7f")), vec![1], 1, 1),
            (column("u").eq(uuid("7f")), vec![3], 1, 1),
            (column("u").eq(uuid("90")), vec![], 1, 0),
            (column("f").eq(fixed(0x80)), vec![4], 1, 0),
            (column("f").gt(fixed(0x80)), vec![5], 1, 0),
            (column("f").lte(fixed(0)), vec![1], 1, 1),
            (column("f").gt(fixed(0xff)), vec![], 2, 0),
            (goose_ir::is_null(column("u")), vec![2], 1, 1),
        ];
        if version >= 3 {
            cases.extend([
                (column("n").eq(micros(-1)), vec![3], 1, 1),
                (column("n").lt(micros(-1)), vec![1], 1, 1),
                (
                    column("n").gte(micros(1_700_000_000_123_456)),
                    vec![4, 5],
                    1,
                    0,
                ),
                (column("n").eq(micros(9_223_372_036_854_775)), vec![5], 1, 0),
                (column("z").eq(micros(1)), vec![3], 1, 1),
                (column("z").lte(micros(-1_000_001)), vec![1], 1, 1),
                (column("z").gt(micros(9_223_372_036_854_775)), vec![], 2, 0),
            ]);
        }
        for (filter, ids, files, groups) in cases {
            let label = format!("v{version} {filter:?}");
            assert_eq!(
                filtered_ids(&source, filter),
                (ids, files, groups),
                "{label}"
            );
        }

        // A skipped file is never opened.
        std::fs::remove_file(dir.join("data/low.parquet")).unwrap();
        let source = IcebergTableSource::open("stored", &dir, None).unwrap();
        assert_eq!(filtered_ids(&source, column("u").gt(uuid("7f"))).0, [4, 5]);
        assert_eq!(filtered_ids(&source, column("f").gt(fixed(0x7f))).0, [4, 5]);
        if version >= 3 {
            assert_eq!(filtered_ids(&source, column("n").gt(micros(-1))).0, [4, 5]);
            assert_eq!(filtered_ids(&source, column("z").gt(micros(1))).0, [4, 5]);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn stored_type_bounds_require_exact_lengths_and_never_hide_rows() {
    let fields = stored_fields(3);
    let types = [
        DataType::Int64,
        DataType::Utf8,
        DataType::Binary,
        DataType::TimestampMicros,
        DataType::TimestampMicros,
    ];
    for (index, width) in [(1, 16), (2, 8), (3, 8), (4, 8)] {
        for len in [0, 1, 4, 7, 8, 9, 15, 16, 17] {
            let decoded = fields[index].decode_bound(&vec![0x11; len], &types[index]);
            assert_eq!(decoded.is_some(), len == width, "{index} {len}");
        }
    }

    // Written bounds contain every nanosecond of their microsecond.
    let nanos = |micros, upper| {
        let bytes = fields[3].encode_bound(&ScalarValue::TimestampMicros(micros), upper);
        i64::from_le_bytes(bytes.unwrap().try_into().unwrap())
    };
    assert_eq!((nanos(-1, false), nanos(-1, true)), (-1_000, -1));
    assert_eq!((nanos(2, false), nanos(2, true)), (2_000, 2_999));
    assert_eq!(nanos(i64::MIN.div_euclid(1_000), false), i64::MIN);
    assert_eq!(nanos(i64::MAX / 1_000, true), i64::MAX);
    let short = ScalarValue::Binary(vec![0; 7]);
    assert_eq!(fields[2].encode_bound(&short, false), None);
    assert_eq!(fields[1].encode_bound(&text("not-a-uuid"), true), None);

    // Bounds of another length are ignored, although they would exclude every row.
    let dir = unique_dir("stored-types-bad-bounds");
    let mut entry = stored_entry(&dir, 3, "low.parquet", &STORED_LOW, &[]);
    for id in 2..=5 {
        let file = &mut entry.data_file;
        file.lower_bounds.insert(id, vec![0xff; 5]);
        file.upper_bounds.insert(id, vec![0xff; 5]);
    }
    publish_stored_table(&dir, 3, &[entry]);
    let source = IcebergTableSource::open("stored", &dir, None).unwrap();
    let lit = goose_ir::lit;
    for filter in [
        goose_ir::col("u").lt(lit(text("00000000-0000-0000-0000-000000000001"))),
        goose_ir::col("f").lt(lit(ScalarValue::Binary(vec![1; 8]))),
        goose_ir::col("n").lt(lit(ScalarValue::TimestampMicros(-1))),
        goose_ir::col("z").lt(lit(ScalarValue::TimestampMicros(0))),
    ] {
        assert_eq!(filtered_ids(&source, filter).0, [1]);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn equality_deletes_match_stored_types_and_reject_nanoseconds() {
    let keys = [STORED_LOW[2], STORED_HIGH[1]];
    for (key, expected) in [(2, Some(3)), (3, Some(3)), (4, None), (5, None)] {
        let dir = unique_dir("stored-types-deletes");
        let entries = [
            stored_entry(&dir, 3, "low.parquet", &STORED_LOW, &[]),
            stored_entry(&dir, 3, "high.parquet", &STORED_HIGH, &[]),
            stored_entry(&dir, 3, "delete.parquet", &keys, &[key]),
        ];
        publish_stored_table(&dir, 3, &entries);
        let source = IcebergTableSource::open("stored", &dir, None).unwrap();
        let rows = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 4096))
            .and_then(|(morsels, _)| {
                let mut rows = 0;
                for morsel in &morsels {
                    for batch in source.read_morsel(morsel, 64)? {
                        rows += batch.compact().num_rows;
                    }
                }
                Ok(rows)
            });
        match (rows, expected) {
            (Ok(rows), Some(expected)) => assert_eq!(rows, expected, "key {key}"),
            (Err(error), None) => {
                assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
                assert!(error.message.contains("nanosecond"), "{}", error.message);
            }
            (rows, _) => panic!("unexpected result for key {key}: {rows:?}"),
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn appends_store_uuid_fixed_and_nanosecond_values_in_their_iceberg_types() {
    use parquet::basic::LogicalType;
    use parquet::basic::TimeUnit;

    let dir = unique_dir("stored-types-append");
    publish_stored_table(&dir, 3, &[]);
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("u", DataType::Utf8, true),
        Field::new("f", DataType::Binary, true),
        Field::new("n", DataType::TimestampMicros, true),
        Field::new("z", DataType::TimestampMicros, true),
        Field::new("du", DataType::Utf8, true),
        Field::new("df", DataType::Binary, true),
        Field::new("dn", DataType::TimestampMicros, true),
    ]);
    let partition = |column: &str, name: &str, transform| PartitionConfig {
        source_col: column.into(),
        partition_field_name: name.into(),
        transform,
    };
    // Partition values use the stored form: 16 bytes for a UUID, microseconds for a bucket of
    // nanoseconds.
    let metadata_path = dir.join("metadata/v1.metadata.json");
    let mut metadata = IcebergTableMetadata::load_from_table_dir(&dir).unwrap();
    metadata.partition_specs[0].fields = [
        (2, "u_id", "identity"),
        (2, "u_bucket", "bucket[16]"),
        (3, "f_id", "identity"),
        (4, "n_bucket", "bucket[16]"),
    ]
    .into_iter()
    .zip(1000..)
    .map(|((source_id, name, transform), field_id)| PartitionField {
        source_id: Some(source_id),
        source_ids: None,
        field_id,
        name: name.into(),
        transform: transform.into(),
    })
    .collect();
    std::fs::write(&metadata_path, serde_json::to_vec(&metadata).unwrap()).unwrap();

    let options = IcebergTableSource::open("stored", &dir, None)
        .unwrap()
        .write_options()
        .unwrap();
    assert_eq!(
        options.iceberg_partitions,
        [
            partition("u", "u_id", PartitionTransform::Identity),
            partition("u", "u_bucket", PartitionTransform::Bucket(16)),
            partition("f", "f_id", PartitionTransform::Identity),
            partition("n", "n_bucket", PartitionTransform::Bucket(16)),
        ]
    );
    let mut config = SinkConfig::new(&dir);
    config.format = SinkFormat::Iceberg;
    config.write_mode = SinkWriteMode::Append;
    config.iceberg_partitions = options.iceberg_partitions;
    config.iceberg_temporal_columns = options.iceberg_temporal_columns;
    config.iceberg_base_spec = options.iceberg_base_spec.map(|b| *b);
    let batch = |rows: &[Vec<ScalarValue>]| {
        let columns = schema
            .fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let values: Vec<_> = rows.iter().map(|row| row[index].clone()).collect();
                Vector::from_scalars(&field.data_type, &values).unwrap()
            })
            .collect();
        RowVector::new(Arc::new(schema.clone()), columns).unwrap()
    };
    let append = |rows: &[Vec<ScalarValue>]| {
        let batch = batch(rows);
        let staging = staging_dir_for(&dir, &goose_io::new_run_id());
        let mut writer = DriverSinkWriter::new(config.clone(), schema.clone(), &staging, 0, 0)?;
        writer.write_batch(&batch)?;
        let outcome = writer.finish()?;
        commit_sink(&config, &schema, vec![outcome])
    };
    let row = |id, u: &str, f: Vec<u8>, n: i64| {
        vec![
            ScalarValue::Int64(id),
            text(u),
            ScalarValue::Binary(f),
            ScalarValue::TimestampMicros(n),
            ScalarValue::TimestampMicros(-1),
            text(u),
            ScalarValue::Binary(vec![1, 2]),
            ScalarValue::TimestampMicros(0),
        ]
    };
    let nulls = std::iter::once(ScalarValue::Int64(2))
        .chain(
            schema.fields[1..]
                .iter()
                .map(|field| ScalarValue::Null(field.data_type.clone())),
        )
        .collect::<Vec<_>>();
    let time = 1_510_871_468_000_001;
    let valid = row(1, DEFAULT_UUID, vec![7; 8], time);
    let staged = goose_lakehouse::iceberg::stage_dml_batches_to_parquet(
        &goose_lakehouse::iceberg::DmlStagingMetadata::from_metadata(&metadata).unwrap(),
        &[batch(std::slice::from_ref(&valid))],
        dir.to_str().unwrap(),
        &Default::default(),
    )
    .unwrap();
    assert_eq!(
        staged.files()[0].partition_values["u_bucket"],
        Some(ScalarValue::Int32(12))
    );
    // UUID text is stored in one form, whatever its case.
    append(&[
        row(1, &DEFAULT_UUID.to_uppercase(), vec![7; 8], time),
        nulls.clone(),
    ])
    .unwrap();

    // Values outside the stored type fail before anything is published.
    for (index, invalid) in [
        (1, text("f79c3e09677c4bbda4793f349cb785e7")),
        (2, ScalarValue::Binary(vec![7; 9])),
        (3, ScalarValue::TimestampMicros(i64::MAX / 1_000 + 1)),
        (4, ScalarValue::TimestampMicros(i64::MIN)),
    ] {
        let mut row = valid.clone();
        row[index] = invalid;
        let error = append(&[row]).unwrap_err();
        assert_eq!(
            error.code,
            goose_ir::ErrorCode::InvalidSql,
            "column {index}"
        );
    }

    let source = IcebergTableSource::open("stored", &dir, None).unwrap();
    assert_eq!(source.snapshots().len(), 1);
    let mut rows = scan_all_rows(&source, None, &[]);
    rows.sort_by_key(|row| row[0].clone());
    assert_eq!(rows, [valid, nulls]);
    let filter = goose_ir::col("u").eq(goose_ir::lit(text(DEFAULT_UUID)));
    assert_eq!(filtered_ids(&source, filter), (vec![1], 1, 0));

    let files = source.data_files();
    let file = files
        .iter()
        .find(|file| file.partition["u_id"].is_some())
        .unwrap();
    assert_eq!(file.partition["u_id"], Some(text(DEFAULT_UUID)));
    assert_eq!(
        file.partition["f_id"],
        Some(ScalarValue::Binary(vec![7; 8]))
    );
    // The specification publishes the hashes 1488055340 and -1207196810 of these values.
    assert_eq!(file.partition["u_bucket"], Some(ScalarValue::Int32(12)));
    assert_eq!(file.partition["n_bucket"], Some(ScalarValue::Int32(6)));
    let uuid = goose_ir::types::decode_hex(&DEFAULT_UUID.replace('-', "")).unwrap();
    let bounds = |id| (&file.lower_bounds[&id][..], &file.upper_bounds[&id][..]);
    assert_eq!(bounds(2), (&uuid[..], &uuid[..]));
    assert_eq!(bounds(3), (&[7; 8][..], &[7; 8][..]));
    let nanos = time * 1_000;
    assert_eq!(
        bounds(4),
        (&nanos.to_le_bytes()[..], &(nanos + 999).to_le_bytes()[..])
    );

    let path = resolve_iceberg_path_with_location(&dir, None, &file.file_path);
    let reader = SerializedFileReader::new(PreadFile::open(&path).unwrap()).unwrap();
    let columns = reader.metadata().file_metadata().schema_descr();
    let logical = |index| columns.column(index).logical_type_ref().cloned();
    assert_eq!(logical(1), Some(LogicalType::Uuid));
    assert_eq!(columns.column(1).type_length(), 16);
    assert_eq!(logical(2), None);
    assert_eq!(columns.column(2).type_length(), 8);
    let timestamp = |utc| Some(LogicalType::timestamp(utc, TimeUnit::NANOS));
    assert_eq!(logical(3), timestamp(false));
    assert_eq!(logical(4), timestamp(true));

    // Rewriting the files would drop nanoseconds that this engine does not read.
    let error = goose_lakehouse::iceberg::plan_data_compaction(
        &dir,
        &goose_lakehouse::iceberg::DataCompactionConfig {
            force_rewrite_all: true,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    assert!(error.message.contains("nanosecond"), "{}", error.message);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn nested_iceberg_table_preserves_typed_parquet_schema_order_ids_and_constraints() {
    use goose_io::credentials::StorageCredentials;
    use goose_ir::variant::parse_json;
    use goose_lakehouse::iceberg::IcebergDmlRequest;
    use goose_lakehouse::iceberg::commit_iceberg_dml_location;
    use goose_lakehouse::iceberg::compact::CompactionRun;

    let dir = unique_dir("nested-typed-writes");
    std::fs::create_dir_all(dir.join("metadata")).unwrap();

    // Schema matching #1009: struct<b: int32, a: string> (b before a!), map<int32, string>,
    // list<int32>.
    let ice_schema = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: 0,
        identifier_field_ids: Vec::new(),
        fields: vec![
            IcebergField {
                id: 1,
                name: "id".into(),
                required: true,
                ty: "long".into(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 2,
                name: "s".into(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "struct",
                    "fields": [
                        {"id": 3, "name": "b", "required": false, "type": "int"},
                        {"id": 4, "name": "a", "required": true, "type": "string"}
                    ]
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 5,
                name: "m".into(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "map",
                    "key-id": 6,
                    "key": "int",
                    "value-id": 7,
                    "value": "string",
                    "value-required": false
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 8,
                name: "l".into(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "list",
                    "element-id": 9,
                    "element": "int",
                    "element-required": true
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let meta_json = serde_json::json!({
        "format-version": 3,
        "table-uuid": "00000000-0000-0000-0000-000000001009",
        "location": path_to_file_uri(&dir).unwrap(),
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 9,
        "current-schema-id": 0,
        "schemas": [ice_schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "next-row-id": 0
    });
    std::fs::write(
        dir.join("metadata").join("v1.metadata.json"),
        serde_json::to_vec_pretty(&meta_json).unwrap(),
    )
    .unwrap();
    std::fs::write(dir.join("metadata").join("version-hint.text"), "1").unwrap();

    let ir_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Variant, true),
        Field::new("m", DataType::Variant, true),
        Field::new("l", DataType::Variant, true),
    ]));
    let var = |s: &str| ScalarValue::Variant(parse_json(s).unwrap());
    let batch = RowVector::new(
        Arc::clone(&ir_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    var(r#"{"a":"x","b":1}"#),
                    var(r#"{"a":"y","b":null}"#),
                    ScalarValue::Null(DataType::Variant),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    var(r#"{"1":"one"}"#),
                    // Also accept key-value pair array syntax for strong-typed maps.
                    var(r#"[[10,"ten"]]"#),
                    ScalarValue::Null(DataType::Variant),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    var("[1,2,3]"),
                    var("[]"),
                    ScalarValue::Null(DataType::Variant),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    // 1. Append via DriverSinkWriter + commit_sink (`INSERT INTO` path).
    let mut cfg = SinkConfig::new(&dir);
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = SinkWriteMode::Append;
    let staging = staging_dir_for(&dir, "nested_insert_1");
    let mut writer =
        DriverSinkWriter::new(cfg.clone(), (*ir_schema).clone(), &staging, 0, 0).unwrap();
    writer.write_batch(&batch).unwrap();
    let outcome = writer.finish().unwrap();
    let summary = commit_sink(&cfg, &ir_schema, vec![outcome]).unwrap();
    assert_eq!(summary.rows_written, 3);

    // Inspect the written Parquet schema directly: exact PARQUET:field_id, declared struct order
    // (b BEFORE a!), native MAP<INT32, UTF8>, native LIST<INT32>, and leaf manifest stats.
    let inspect_parquet_file = |file_path: &Path| {
        let reader = SerializedFileReader::new(PreadFile::open(file_path).unwrap()).unwrap();
        let descr = reader.metadata().file_metadata().schema_descr();
        let root_fields = descr.root_schema().get_fields();
        assert_eq!(root_fields[0].name(), "id");
        assert_eq!(root_fields[0].get_basic_info().id(), 1);
        assert_eq!(root_fields[1].name(), "s");
        assert_eq!(root_fields[1].get_basic_info().id(), 2);
        let s_children: Vec<_> = root_fields[1]
            .get_fields()
            .iter()
            .map(|f| (f.name().to_owned(), f.get_basic_info().id()))
            .collect();
        assert_eq!(
            s_children,
            vec![("b".to_owned(), 3), ("a".to_owned(), 4)],
            "struct field declaration order (b before a) and nested field IDs must be preserved"
        );
        assert_eq!(root_fields[2].name(), "m");
        assert_eq!(root_fields[2].get_basic_info().id(), 5);
        assert_eq!(
            root_fields[2].get_basic_info().logical_type_ref(),
            Some(&parquet::basic::LogicalType::Map)
        );
        let m_kv = root_fields[2].get_fields()[0].get_fields();
        assert_eq!(m_kv[0].get_basic_info().id(), 6);
        assert_eq!(m_kv[0].get_physical_type(), parquet::basic::Type::INT32);
        assert_eq!(m_kv[1].get_basic_info().id(), 7);
        assert_eq!(root_fields[3].name(), "l");
        assert_eq!(root_fields[3].get_basic_info().id(), 8);
        assert_eq!(
            root_fields[3].get_basic_info().logical_type_ref(),
            Some(&parquet::basic::LogicalType::List)
        );
        let l_elem = &root_fields[3].get_fields()[0].get_fields()[0];
        assert_eq!(l_elem.get_basic_info().id(), 9);
        assert_eq!(l_elem.get_physical_type(), parquet::basic::Type::INT32);
    };

    let src = IcebergTableSource::open("nested", &dir, None).unwrap();
    let files = src.data_files();
    assert_eq!(files.len(), 1);
    let data_file_path = resolve_iceberg_path_with_location(&dir, None, &files[0].file_path);
    inspect_parquet_file(&data_file_path);
    for leaf_id in [1, 3, 4, 6, 7, 9] {
        assert!(
            files[0].column_sizes.contains_key(&leaf_id),
            "missing column_sizes for leaf {leaf_id}"
        );
        assert!(
            files[0].value_counts.contains_key(&leaf_id),
            "missing value_counts for leaf {leaf_id}"
        );
    }
    // Non-repeated leaves (id, s.b, s.a) carry bounds; repeated list/map leaves omit bounds.
    for non_rep in [1, 3, 4] {
        assert!(files[0].lower_bounds.contains_key(&non_rep));
        assert!(files[0].upper_bounds.contains_key(&non_rep));
    }
    for rep in [6, 7, 9] {
        assert!(!files[0].lower_bounds.contains_key(&rep));
        assert!(!files[0].upper_bounds.contains_key(&rep));
    }

    // 2. Fail-closed constraint checks: required struct child, required list element, unknown key,
    //    duplicate typed map key.
    for (label, s_val, m_val, l_val) in [
        (
            "required struct child null",
            var(r#"{"b":1,"a":null}"#),
            var(r#"{"1":"ok"}"#),
            var("[1]"),
        ),
        (
            "unknown struct field",
            var(r#"{"b":1,"a":"x","extra":9}"#),
            var(r#"{"1":"ok"}"#),
            var("[1]"),
        ),
        (
            "required list element null",
            var(r#"{"b":1,"a":"x"}"#),
            var(r#"{"1":"ok"}"#),
            var("[1,null]"),
        ),
        (
            "duplicate typed int map key",
            var(r#"{"b":1,"a":"x"}"#),
            var(r#"{"01":"a","1":"b"}"#),
            var("[1]"),
        ),
    ] {
        let bad = RowVector::new(
            Arc::clone(&ir_schema),
            vec![
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(99)]).unwrap(),
                Vector::from_scalars(&DataType::Variant, &[s_val]).unwrap(),
                Vector::from_scalars(&DataType::Variant, &[m_val]).unwrap(),
                Vector::from_scalars(&DataType::Variant, &[l_val]).unwrap(),
            ],
        )
        .unwrap();
        let bad_staging = staging_dir_for(&dir, &format!("nested_bad_{}", goose_io::new_run_id()));
        let mut w =
            DriverSinkWriter::new(cfg.clone(), (*ir_schema).clone(), &bad_staging, 0, 0).unwrap();
        let err = w
            .write_batch(&bad)
            .and_then(|()| w.finish().map(|_| ()))
            .unwrap_err();
        assert_eq!(
            err.code,
            goose_ir::ErrorCode::InvalidSql,
            "{label}: expected InvalidSql, got {err}"
        );
    }

    // 3. Staged DML UPDATE (preserving _row_id) + OPTIMIZE compaction round-trip.
    let creds = StorageCredentials::default();
    let loc = dir.to_str().unwrap().to_owned();
    let dml_meta = goose_lakehouse::iceberg::DmlStagingMetadata::from_table_source(
        &src,
        &loc,
        &creds,
        &goose_ir::WriteOriginWire::default(),
    )
    .unwrap();
    let dml_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Variant, true),
        Field::new("m", DataType::Variant, true),
        Field::new("l", DataType::Variant, true),
        Field::new("_row_id", DataType::Int64, true),
    ]));
    let updated_row = RowVector::new(
        dml_schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(2)]).unwrap(),
            Vector::from_scalars(&DataType::Variant, &[var(r#"{"b":42,"a":"updated"}"#)]).unwrap(),
            Vector::from_scalars(&DataType::Variant, &[var(r#"{"20":"twenty"}"#)]).unwrap(),
            Vector::from_scalars(&DataType::Variant, &[var("[7,8]")]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
        ],
    )
    .unwrap();
    let staged = goose_lakehouse::iceberg::stage_dml_batches_with_row_ids(
        &dml_meta,
        &[updated_row],
        &loc,
        &creds,
    )
    .unwrap();
    let (added_files, _guard) = staged.into_files_with_guard();
    let mut dml_req = IcebergDmlRequest::new(src.current_snapshot_id().unwrap());
    dml_req.base_schema_id = Some(src.current_schema_id());
    dml_req
        .deleted_positions
        .insert(files[0].file_path.clone(), vec![1]);
    dml_req.added_files = added_files;
    let dml_res = commit_iceberg_dml_location(&loc, dml_req, &creds).unwrap();
    assert!(dml_res.committed);

    // Force-compact the table (absorbing the Puffin DV + merging both files into one typed file).
    let compact_cfg = goose_lakehouse::DataCompactionConfig {
        force_rewrite_all: true,
        ..Default::default()
    };
    let plan = goose_lakehouse::plan_data_compaction(&dir, &compact_cfg).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let run = CompactionRun::start(&dir, true).unwrap().unwrap();
    let task = goose_lakehouse::CompactionGroupTask {
        table_dir: plan.table_dir.clone(),
        table_location: plan.table_location.clone(),
        base_metadata_location: plan.base_metadata_location.clone(),
        storage_credentials: Vec::new(),
        base_snapshot_id: plan.base_snapshot_id,
        group_id: plan.groups[0].group_id,
        partition_spec_id: plan.groups[0].partition_spec_id,
        input_file_paths: plan.groups[0].input_file_paths.clone(),
        target_file_size_bytes: compact_cfg.target_file_size_bytes,
        sort_by: Vec::new(),
        encoder: compact_cfg.encoder.clone(),
        staging_dir: run.staging_dir().to_path_buf(),
        run_id: run.run_id().into(),
        worker_id: 0,
    };
    let compact_out = goose_lakehouse::execute_compaction_group(&task).unwrap();
    let compact_report = goose_lakehouse::commit_data_compaction(&plan, vec![compact_out]).unwrap();
    assert_eq!(compact_report.files_rewritten, 2);

    let final_src = IcebergTableSource::open("nested_final", &dir, None).unwrap();
    assert_eq!(final_src.data_files().len(), 1);
    let compacted_path =
        resolve_iceberg_path_with_location(&dir, None, &final_src.data_files()[0].file_path);
    inspect_parquet_file(&compacted_path);
    let mut rows = scan_all_rows(&final_src, None, &[]);
    rows.sort_by_key(|r| r[0].clone());
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0], ScalarValue::Int64(1));
    assert_eq!(rows[1][0], ScalarValue::Int64(2));
    assert_eq!(rows[1][1], var(r#"{"a":"updated","b":42}"#));
    assert_eq!(rows[1][2], var(r#"{"20":"twenty"}"#));
    assert_eq!(rows[1][3], var("[7,8]"));
    assert_eq!(rows[2][0], ScalarValue::Int64(3));
    assert_eq!(rows[2][1], ScalarValue::Null(DataType::Variant));

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn iceberg_variant_groups_roundtrip_at_every_depth() {
    use goose_ir::VariantBuilder;
    use parquet::basic::LogicalType;
    use parquet::basic::Repetition;
    use parquet::basic::Type;

    let dir = tempfile::tempdir().unwrap();
    let fields = serde_json::from_value(serde_json::json!([
        {"id":1,"name":"v","required":false,"type":"variant"},
        {"id":2,"name":"s","required":false,"type":{"type":"struct","fields":[
            {"id":3,"name":"x","required":true,"type":"variant"}]}},
        {"id":4,"name":"l","required":false,"type":{"type":"list","element-id":5,"element":"variant","element-required":true}},
        {"id":6,"name":"m","required":false,"type":{"type":"map","key-id":7,"key":"string","value-id":8,"value":"variant","value-required":true}}
    ])).unwrap();
    publish_table(dir.path(), 3, &[], fields);
    let schema = Arc::new(Schema::from_fields(
        ["v", "s", "l", "m"].map(|n| Field::new(n, DataType::Variant, true)),
    ));
    let mut value = VariantBuilder::new();
    value.begin_array();
    value.add_decimal128(123456789012345678901, 7);
    value.add_binary(&[0, 255]).unwrap();
    value.add_timestamp_micros(-9999);
    value.add_i64((1 << 53) + 1);
    value.add_json_null();
    value.end_array().unwrap();
    let value = value.finish().unwrap();
    let mut object = VariantBuilder::new();
    object.begin_object();
    object.add_string("x").unwrap();
    object.add_value(value.as_ref()).unwrap();
    object.end_object().unwrap();
    let object = object.finish().unwrap();
    let columns = [
        (value.clone(), "null"),
        (object.clone(), r#"{"x":null}"#),
        (value, "[null]"),
        (object, r#"{"x":null}"#),
    ]
    .map(|(v, json)| {
        Vector::from_scalars(
            &DataType::Variant,
            &[
                ScalarValue::Variant(v),
                ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap()),
                ScalarValue::Null(DataType::Variant),
            ],
        )
        .unwrap()
    });
    let batch = RowVector::new(schema.clone(), columns.into()).unwrap();
    let mut cfg = SinkConfig::new(dir.path());
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = SinkWriteMode::Append;
    let stage = staging_dir_for(dir.path(), "variant");
    let mut writer = DriverSinkWriter::new(cfg.clone(), (*schema).clone(), &stage, 0, 0).unwrap();
    writer.write_batch(&batch).unwrap();
    commit_sink(&cfg, &schema, vec![writer.finish().unwrap()]).unwrap();
    let source = IcebergTableSource::open("v", dir.path(), None).unwrap();
    let file = &source.data_files()[0];
    let path = resolve_iceberg_path_with_location(dir.path(), None, &file.file_path);
    let reader = SerializedFileReader::new(PreadFile::open(&path).unwrap()).unwrap();
    let desc = reader.metadata().file_metadata().schema_descr();
    let roots = desc.root_schema().get_fields();
    for (id, group) in [
        (1, &roots[0]),
        (3, &roots[1].get_fields()[0]),
        (5, &roots[2].get_fields()[0].get_fields()[0]),
        (8, &roots[3].get_fields()[0].get_fields()[1]),
    ] {
        assert_eq!(group.get_basic_info().id(), id);
        assert_eq!(
            group.get_basic_info().logical_type_ref(),
            Some(&LogicalType::variant(Some(1)))
        );
        assert_eq!(group.get_fields().len(), 2);
        for (child, name) in group.get_fields().iter().zip(["metadata", "value"]) {
            assert_eq!(child.name(), name);
            assert_eq!(child.get_physical_type(), Type::BYTE_ARRAY);
            assert_eq!(child.get_basic_info().repetition(), Repetition::REQUIRED);
            assert!(!child.get_basic_info().has_id());
        }
    }
    assert_eq!(
        scan_all_rows(&source, None, &[]),
        (0..3).map(|row| batch.get_row(row)).collect::<Vec<_>>()
    );
}

#[test]
fn iceberg_variant_reads_legacy_json_and_sql_null() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, true)]));
    let mut fields: Vec<IcebergField> = serde_json::from_value(serde_json::json!([
        {"id":1,"name":"v","required":false,"type":"string"}
    ]))
    .unwrap();
    let values = [
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"n":9007199254740993}"#).unwrap()),
        ScalarValue::Variant(goose_ir::VariantValue::json_null()),
        ScalarValue::Null(DataType::Variant),
    ];
    let batch = RowVector::new(
        schema.clone(),
        vec![Vector::from_scalars(&DataType::Variant, &values).unwrap()],
    )
    .unwrap();
    let mut writer =
        goose_io::StreamingParquetWriter::new_with_field_ids(&path, &schema, Some(&[1]), 64)
            .unwrap();
    writer.set_iceberg_types(&fields).unwrap();
    writer.write_batch(&batch).unwrap();
    writer.finish().unwrap();
    let reader = SerializedFileReader::new(PreadFile::open(&path).unwrap()).unwrap();
    let desc = reader.metadata().file_metadata().schema_descr();
    assert_eq!(
        desc.column(0).logical_type_ref(),
        Some(&parquet::basic::LogicalType::Json)
    );
    fields[0].ty = "variant".into();
    publish_table(
        dir.path(),
        3,
        &[parquet_entry(&path, values.len(), &[])],
        fields,
    );
    let source = IcebergTableSource::open("legacy", dir.path(), None).unwrap();
    assert_eq!(scan_all_rows(&source, None, &[]), values.map(|v| vec![v]));
}

#[test]
fn iceberg_nested_equality_delete_uses_evolved_field_ids() {
    let dir = tempfile::tempdir().unwrap();
    let fields = |name: &str, ty: &str| -> Vec<IcebergField> {
        serde_json::from_value(serde_json::json!([
            {"id":1,"name":"s","required":false,"type":{"type":"struct","fields":[
                {"id":2,"name":name,"required":false,"type":ty}]}},
            {"id":3,"name":"label","required":true,"type":"int"}
        ]))
        .unwrap()
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Variant, true),
        Field::new("label", DataType::Int32, false),
    ]));
    let mut entries = Vec::new();
    for (file, name, ty, keys, ids) in [
        ("old", "before", "int", &[1, 2][..], &[][..]),
        ("new", "id", "long", &[2, 3][..], &[][..]),
        ("delete", "key", "long", &[2][..], &[2][..]),
    ] {
        let path = dir.path().join(format!("{file}.parquet"));
        let mut writer =
            goose_io::StreamingParquetWriter::new_with_field_ids(&path, &schema, Some(&[1, 3]), 64)
                .unwrap();
        writer.set_iceberg_types(&fields(name, ty)).unwrap();
        let objects = keys
            .iter()
            .map(|key| {
                ScalarValue::Variant(
                    goose_ir::variant::parse_json(&format!(r#"{{"{name}":{key}}}"#)).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let labels = keys
            .iter()
            .copied()
            .map(ScalarValue::Int32)
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Variant, &objects).unwrap(),
                Vector::from_scalars(&DataType::Int32, &labels).unwrap(),
            ],
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
        writer.finish().unwrap();
        entries.push(parquet_entry(&path, keys.len(), ids));
    }
    publish_table(dir.path(), 3, &entries, fields("id", "long"));
    let source = IcebergTableSource::open("nested", dir.path(), None).unwrap();
    let mut rows = scan_all_rows(&source, Some(&[1]), &[]);
    rows.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(
        rows,
        vec![vec![ScalarValue::Int32(1)], vec![ScalarValue::Int32(3)]]
    );

    // Reusing the name after dropping the key must not expose its old values.
    let mut metadata = IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    let mut current = metadata.current_schema().unwrap().clone();
    current.schema_id += 1;
    let goose_iceberg_spec::IcebergType::Struct { fields } = &mut current.fields[0].ty else {
        panic!("expected struct")
    };
    fields[0].id = 4;
    metadata.current_schema_id = current.schema_id;
    metadata.schemas.push(current);
    let path = dir.path().join("metadata/v2.metadata.json");
    std::fs::write(&path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let source = IcebergTableSource::open("dropped", &path, None).unwrap();
    let mut visible = scan_all_rows(&source, None, &[]);
    visible.sort_by(|a, b| a[1].cmp(&b[1]));
    let empty = ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"id":null}"#).unwrap());
    assert_eq!(
        visible,
        rows.into_iter()
            .map(|row| vec![empty.clone(), row[0].clone()])
            .collect::<Vec<_>>()
    );
}

#[test]
fn puffin_bitmap_reservation_rolls_back_on_rejection() {
    use goose_lakehouse::iceberg::decode_deletion_vector_v1;
    use goose_lakehouse::iceberg::decode_deletion_vector_v1_for_host;
    use goose_lakehouse::iceberg::encode_deletion_vector_v1;

    let blob = encode_deletion_vector_v1(&(0..8192).step_by(2).collect::<Vec<_>>()).unwrap();
    struct FullPool;
    impl goose_vector::eval_memory::EvalMemoryTracker for FullPool {
        fn try_reserve(&self, bytes: usize) -> exn::Result<(), goose_vector::VectorError> {
            assert!(bytes >= 8192);
            Err(goose_vector::VectorError::new(
                goose_ir::ErrorCode::MemoryLimitExceeded,
                "query pool full",
            )
            .into())
        }
        fn release(&self, _: usize) {
            panic!("failed reservation released")
        }
    }
    {
        let _scope = goose_vector::eval_memory::EvalMemoryScope::enter(Arc::new(FullPool));
        let err = decode_deletion_vector_v1(&blob).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    }
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(128 << 10))
        .build();
    let memory = goose_vector::ContainerMemory::current_for_host(&host).unwrap();
    let held = memory.data_limit() - blob.len() + 1;
    memory.try_reserve(held, "other readers").unwrap();
    let err = decode_deletion_vector_v1_for_host(&blob, &host).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(memory.data_active(), held);
    memory.release(held);
    assert_eq!(
        decode_deletion_vector_v1_for_host(&blob, &host)
            .unwrap()
            .len(),
        4096
    );
    assert_eq!(memory.data_active(), 0);
}
