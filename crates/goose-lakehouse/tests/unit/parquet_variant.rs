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

use std::fs::File;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::RecordBatch;
use arrow_array::StructArray;
use arrow_schema::DataType as ArrowDataType;
use goose_io::IoError;
use goose_io::TableSource;
use goose_ir::DataType;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
/// Writes a nested Parquet fixture containing `STRUCT`, `LIST`, and `MAP` columns for
/// end-to-end integration tests.
fn write_nested_parquet_fixture(path: &std::path::Path) -> exn::Result<(), IoError> {
    use arrow_array::BooleanArray;
    use arrow_array::Int64Array;
    use arrow_array::StringArray;
    use arrow_array::builder::Int64Builder;
    use arrow_array::builder::ListBuilder;
    use arrow_array::builder::MapBuilder;
    use arrow_array::builder::StringBuilder;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Fields as ArrowFields;
    use arrow_schema::Schema as ArrowSchema;
    use parquet::arrow::ArrowWriter;

    let id_col: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));

    // profile: STRUCT<id: INT64, name: UTF8, active: BOOLEAN>
    let prof_fields = ArrowFields::from(vec![
        ArrowField::new("id", ArrowDataType::Int64, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
        ArrowField::new("active", ArrowDataType::Boolean, false),
    ]);
    let prof_struct = StructArray::try_new(
        prof_fields.clone(),
        vec![
            Arc::new(Int64Array::from(vec![101, 102, 103])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("alice"), Some("bob"), None])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![true, false, true])) as ArrayRef,
        ],
        None,
    )
    .map_err(|e| IoError::internal(format!("StructArray build error: {e}")))?;

    // tags: LIST<UTF8>
    let mut list_builder = ListBuilder::new(StringBuilder::new());
    list_builder.values().append_value("rust");
    list_builder.values().append_value("olap");
    list_builder.append(true);
    list_builder.values().append_value("sql");
    list_builder.append(true);
    list_builder.append(false); // SQL NULL row
    let tags_col: ArrayRef = Arc::new(list_builder.finish());

    // attrs: MAP<UTF8, INT64>
    let mut map_builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    map_builder.keys().append_value("tier");
    map_builder.values().append_value(1);
    map_builder.keys().append_value("score");
    map_builder.values().append_value(95);
    map_builder
        .append(true)
        .map_err(|e| IoError::internal(e.to_string()))?;

    map_builder.keys().append_value("tier");
    map_builder.values().append_value(2);
    map_builder
        .append(true)
        .map_err(|e| IoError::internal(e.to_string()))?;

    map_builder.keys().append_value("tier");
    map_builder.values().append_value(3);
    map_builder
        .append(true)
        .map_err(|e| IoError::internal(e.to_string()))?;
    let attrs_col: ArrayRef = Arc::new(map_builder.finish());

    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int64, false),
        ArrowField::new("profile", ArrowDataType::Struct(prof_fields), true),
        ArrowField::new("tags", tags_col.data_type().clone(), true),
        ArrowField::new("attrs", attrs_col.data_type().clone(), true),
    ]));

    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![id_col, Arc::new(prof_struct), tags_col, attrs_col],
    )
    .map_err(|e| IoError::internal(format!("RecordBatch build error: {e}")))?;

    let file = File::create(path).map_err(|e| {
        IoError::internal(format!(
            "Failed to create nested parquet fixture {}: {e}",
            path.display()
        ))
    })?;
    let mut writer = ArrowWriter::try_new(file, schema, None)
        .map_err(|e| IoError::internal(format!("ArrowWriter error: {e}")))?;
    writer
        .write(&rb)
        .map_err(|e| IoError::internal(format!("ArrowWriter write error: {e}")))?;
    writer
        .close()
        .map_err(|e| IoError::internal(format!("ArrowWriter close error: {e}")))?;
    Ok(())
}

#[test]
fn iceberg_path_projection_rebinds_renames_defaults_and_physical_ordinals() {
    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    write_nested_parquet_fixture(&path).unwrap();
    let reader = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
    let meta = reader.metadata();
    let field = serde_json::from_value(serde_json::json!({
        "id":10, "name":"profile","required":false,"type":{"type":"struct","fields":[
            {"id":11,"name":"renamed_id","type":"long","required":true},
            {"id":12,"name":"label","type":"string","required":false},
            {"id":13,"name":"new_flag","type":"boolean","required":false,"initial-default":true}
        ]}
    }))
    .unwrap();
    let names = [("id", 11), ("name", 12)]
        .into_iter()
        .map(|(name, id)| {
            (
                goose_lakehouse::test_utils::iceberg::metadata::child_mapping_key(10, name),
                id,
            )
        })
        .collect();
    let mut cache = goose_lakehouse::test_utils::parquet_variant::ArrowScanCache::default();
    let full = cache
        .select_iceberg_children(meta, 1, 1, &field, Some(&Arc::new(names)))
        .unwrap();
    assert_eq!(full, [1, 2]);
    let projected = cache
        .projected_iceberg(
            meta,
            &[(
                1,
                vec![vec!["label".into()], vec!["new_flag".into()]].into(),
            )],
        )
        .unwrap();
    let (layout, leaves) = projected.inner.projection(1).unwrap();
    assert_eq!(leaves, &[2]);
    use goose_lakehouse::test_utils::iceberg_evolution;
    let iceberg_evolution::Layout::Struct(children) = layout else {
        panic!("expected struct")
    };
    assert!(matches!(&children[0],(key,iceberg_evolution::Child::Present(0,_)) if key=="label"));
    assert!(
        matches!(&children[1],(key,iceberg_evolution::Child::Missing(v)) if key=="new_flag" && v.as_ref() == goose_ir::variant::VariantRef::Boolean(true))
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn nested_parquet_fixture_contains_variant_columns() {
    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    write_nested_parquet_fixture(&path).unwrap();
    let source = goose_io::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
    assert_eq!(source.schema().len(), 4);
    assert!(
        source.schema().fields()[1..]
            .iter()
            .all(|field| field.data_type == goose_ir::DataType::Variant)
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn nested_parquet_distinguishes_fixed_binary_from_uuid_annotations() {
    use goose_ir::variant::VariantRef;
    use parquet::data_type::FixedLenByteArray;
    use parquet::data_type::FixedLenByteArrayType;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    let schema = Arc::new(
        parse_message_type(
            "message root {
                REQUIRED GROUP nested {
                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) plain;
                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                    REQUIRED GROUP items (LIST) {
                        REPEATED GROUP list {
                            REQUIRED GROUP element {
                                REQUIRED FIXED_LEN_BYTE_ARRAY(16) plain;
                                REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                            }
                        }
                    }
                    REQUIRED GROUP lookup (MAP) {
                        REPEATED GROUP key_value {
                            REQUIRED FIXED_LEN_BYTE_ARRAY(16) key (UUID);
                            REQUIRED GROUP value {
                                REQUIRED FIXED_LEN_BYTE_ARRAY(16) plain;
                                REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                            }
                        }
                    }
                }
            }",
        )
        .unwrap(),
    );
    let mut writer = SerializedFileWriter::new(
        File::create(&path).unwrap(),
        schema,
        Arc::new(WriterProperties::builder().build()),
    )
    .unwrap();
    let bytes: Vec<u8> = (0..16).collect();
    let value = FixedLenByteArray::from(bytes.clone());
    let mut group = writer.next_row_group().unwrap();
    for index in 0..7 {
        let mut column = group.next_column().unwrap().unwrap();
        let (def_levels, rep_levels) = if index < 2 {
            (None, None)
        } else {
            (Some(&[1][..]), Some(&[0][..]))
        };
        column
            .typed::<FixedLenByteArrayType>()
            .write_batch(std::slice::from_ref(&value), def_levels, rep_levels)
            .unwrap();
        column.close().unwrap();
    }
    group.close().unwrap();
    writer.close().unwrap();

    let source = goose_io::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
        .unwrap();
    let first = source.read_morsel(&morsels[0], 1).unwrap()[0].get_row(0);
    let goose_ir::ScalarValue::Variant(nested) = &first[0] else {
        panic!("missing struct")
    };
    let nested = nested.as_ref();
    let uuid = "00010203-0405-0607-0809-0a0b0c0d0e0f";
    let list_item = nested.get_field("items").unwrap().get_index(0).unwrap();
    let map_value = nested.get_field("lookup").unwrap().get_field(uuid).unwrap();
    for object in [nested, list_item, map_value] {
        assert!(matches!(object.get_field("plain"), Some(VariantRef::Binary(v)) if v == bytes));
        assert!(matches!(object.get_field("uuid"), Some(VariantRef::String(s)) if s == uuid));
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn scan_field_hints_respect_output_order_predicates_and_duplicate_roots() {
    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    write_nested_parquet_fixture(&path).unwrap();
    let source = goose_io::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
    let predicate = goose_ir::Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::VariantGetFieldStr,
        args: vec![goose_ir::col("profile"), goose_ir::lit("name")],
        data_type: DataType::Utf8,
    }
    .eq(goose_ir::lit("bob"));

    for (projection, profile_output, reset, whole_root) in [
        (Some(&[1, 0][..]), 0, false, false),
        (Some(&[1, 0, 1][..]), 0, false, true),
        (None, 1, false, false),
        (None, 1, true, true),
    ] {
        let (mut splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                projection,
                std::slice::from_ref(&predicate),
                8,
            ))
            .unwrap();
        let mut rows = Vec::new();
        for split in &mut splits {
            let goose_io::IoMorsel::Custom(inner) = split else {
                panic!("expected a Parquet split");
            };
            let hint = Arc::get_mut(inner).unwrap();
            hint.project_variant_paths(&[(profile_output, Arc::from([vec!["id".to_owned()]]))]);
            if reset {
                hint.project_variant_paths(&[]);
            }
            for batch in source.read_morsel(split, 8).unwrap() {
                let batch = batch.compact();
                rows.extend((0..batch.num_rows).map(|row| batch.get_row(row)));
            }
        }
        assert_eq!(rows.len(), 1);
        let goose_ir::ScalarValue::Variant(profile) = &rows[0][profile_output] else {
            panic!("expected the projected profile");
        };
        let profile = profile.as_ref();
        assert!(matches!(
            profile.get_field("id"),
            Some(goose_ir::variant::VariantRef::Int(102))
        ));
        assert!(profile.get_field("name").is_some());
        assert_eq!(profile.get_field("active").is_some(), whole_root);
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn sparse_struct_filter_does_not_drop_fields_from_projected_variant() {
    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    write_nested_parquet_fixture(&path).unwrap();
    let source = goose_io::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
    let predicate = goose_ir::Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::VariantGetFieldStr,
        args: vec![goose_ir::col("profile"), goose_ir::lit("name")],
        data_type: DataType::Utf8,
    }
    .eq(goose_ir::lit("bob"));
    let read = |projection: &[usize]| {
        let (morsels, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(projection),
                std::slice::from_ref(&predicate),
                1,
            ))
            .unwrap();
        morsels
            .iter()
            .flat_map(|morsel| source.read_morsel(morsel, 1).unwrap())
            .map(|batch| batch.compact().get_row(0))
            .collect::<Vec<_>>()
    };
    assert_eq!(read(&[0]), [vec![goose_ir::ScalarValue::Int64(2)]]);
    let projected = read(&[1]);
    assert_eq!(projected.len(), 1);
    let goose_ir::ScalarValue::Variant(profile) = &projected[0][0] else {
        panic!("missing profile")
    };
    assert!(matches!(
        profile.as_ref().get_field("id"),
        Some(goose_ir::variant::VariantRef::Int(102))
    ));
    assert!(matches!(
        profile.as_ref().get_field("active"),
        Some(goose_ir::variant::VariantRef::Boolean(false))
    ));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn nested_legacy_timestamps_reject_arrow_nanosecond_overflow() {
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::Int96;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    let schema = Arc::new(
        parse_message_type("message root { REQUIRED GROUP nested { REQUIRED INT96 legacy; } }")
            .unwrap(),
    );
    let mut writer = SerializedFileWriter::new(
        File::create(&path).unwrap(),
        schema,
        Arc::new(WriterProperties::builder().build()),
    )
    .unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let mut column = rg.next_column().unwrap().unwrap();
    let ColumnWriter::Int96ColumnWriter(values) = column.untyped() else {
        unreachable!()
    };
    let mut valid = Int96::new();
    valid.set_data(10_500, 0, 2_440_588);
    let mut overflow = Int96::new();
    overflow.set_data(0, 0, 2_600_000);
    values.write_batch(&[valid, overflow], None, None).unwrap();
    column.close().unwrap();
    rg.close().unwrap();
    writer.close().unwrap();

    let source = goose_io::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
        .unwrap();
    let (ok, bad) = (&morsels[0], &morsels[1]);
    let first = source.read_morsel(ok, 1).unwrap()[0].get_row(0);
    let goose_ir::ScalarValue::Variant(value) = &first[0] else {
        panic!("missing struct")
    };
    assert!(matches!(
        value.as_ref().get_field("legacy"),
        Some(goose_ir::variant::VariantRef::TimestampMicros(10))
    ));
    let error = source.read_morsel(bad, 1).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Overflow);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn parquet_reader_nested_windows_obey_admission_and_byte_limit() {
    struct Refuse;
    impl goose_vector::eval_memory::EvalMemoryTracker for Refuse {
        fn try_reserve(&self, _: usize) -> exn::Result<(), goose_vector::VectorError> {
            Err(goose_vector::VectorError::new(
                goose_ir::ErrorCode::MemoryLimitExceeded,
                "no headroom",
            )
            .into())
        }
        fn release(&self, _: usize) {
            panic!("failed reservation released")
        }
    }
    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    write_nested_parquet_fixture(&path).unwrap();
    let table = goose_io::ParquetTableSource::open("nested", vec![path.clone()]).unwrap();
    let (splits, _) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 128))
        .unwrap();
    assert_eq!(splits.len(), 1);
    let mut reader = table
        .open_morsel_cursor(&splits[0], 128, 1)
        .unwrap()
        .unwrap();
    {
        let _scope = goose_vector::eval_memory::EvalMemoryScope::enter(Arc::new(Refuse));
        assert!(
            matches!(reader.poll_next_batch(), Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded)
        );
    }
    let expected = table.read_morsel(&splits[0], 128).unwrap();
    for i in 0..3 {
        let goose_vector::MorselPoll::Batch(row) = reader.poll_next_batch().unwrap() else {
            panic!("missing row")
        };
        assert_eq!(row.num_rows, 1);
        assert_eq!(row.get_row(0), expected[0].get_row(i));
    }
    assert!(matches!(
        reader.poll_next_batch().unwrap(),
        goose_vector::MorselPoll::Done
    ));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn scalar_query_on_nested_parquet_uses_page_index_pruning() {
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    // Nested group precedes `id` so `id` is root column 1 but physical leaf column 2.
    let schema = Arc::new(
        parse_message_type(
            "message root { \
                REQUIRED GROUP payload { REQUIRED INT64 a; REQUIRED INT64 b; } \
                REQUIRED INT64 id; \
            }",
        )
        .unwrap(),
    );
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .build();
    let mut writer =
        SerializedFileWriter::new(File::create(&path).unwrap(), schema, Arc::new(props)).unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let rows: Vec<i64> = (0..2048).collect();
    for _ in 0..3 {
        let mut col = rg.next_column().unwrap().unwrap();
        col.typed::<Int64Type>()
            .write_batch(&rows, None, None)
            .unwrap();
        col.close().unwrap();
    }
    rg.close().unwrap();
    writer.close().unwrap();

    let source = goose_io::ParquetTableSource::open("nested_page_idx", vec![path.clone()]).unwrap();
    let filter = [goose_ir::col("id").eq(goose_ir::lit(1500_i64))];
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[1]),
            &filter,
            4096,
        ))
        .unwrap();
    let planned_rows: usize = morsels.iter().map(|m| m.estimated_rows()).sum();
    assert!(
        planned_rows > 0 && planned_rows <= 256,
        "PageIndex must prune non-matching pages on pure-scalar query over nested Parquet (got {planned_rows} planned rows)"
    );
    let mut values = Vec::new();
    for m in &morsels {
        for batch in source.read_morsel(m, 1024).unwrap() {
            for r in batch.active_indices() {
                values.push(batch.get_row(r)[0].clone());
            }
        }
    }
    assert!(
        values.contains(&goose_ir::ScalarValue::Int64(1500)),
        "expected id=1500 in surviving page rows, got {values:?}"
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn iceberg_and_parquet_leaf_projection_skip_untouched_siblings_with_filters_and_shared_morsels() {
    use std::collections::HashMap;

    use arrow_array::Int32Array;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_array::StringArray;
    use arrow_array::StructArray;
    use arrow_buffer::NullBuffer;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Fields as ArrowFields;
    use arrow_schema::Schema as ArrowSchema;
    use goose_lakehouse::iceberg::manifest::DataFileEntry;
    use goose_lakehouse::iceberg::manifest::ManifestEntry;
    use goose_lakehouse::iceberg::manifest::ManifestListEntry;
    use goose_lakehouse::iceberg::manifest::write_manifest_file;
    use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
    use goose_lakehouse::iceberg::metadata::IcebergField;
    use goose_lakehouse::iceberg::metadata::IcebergSchema;
    use goose_lakehouse::iceberg::metadata::path_to_file_uri;
    use parquet::arrow::ArrowWriter;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let fid = |f: ArrowField, id: i32| {
        f.with_metadata(std::collections::HashMap::from([(
            "PARQUET:field_id".to_owned(),
            id.to_string(),
        )]))
    };
    let s_fields = ArrowFields::from(vec![
        Arc::new(fid(ArrowField::new("b", ArrowDataType::Int32, true), 3)),
        Arc::new(fid(ArrowField::new("a", ArrowDataType::Utf8, true), 4)),
        Arc::new(fid(
            ArrowField::new("unused_blob", ArrowDataType::Utf8, true),
            5,
        )),
    ]);
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        fid(ArrowField::new("id", ArrowDataType::Int64, false), 1),
        fid(
            ArrowField::new("s", ArrowDataType::Struct(s_fields.clone()), true),
            2,
        ),
    ]));
    let s_arr = StructArray::try_new(
        s_fields,
        vec![
            Arc::new(Int32Array::from(vec![Some(1), None, Some(0)])),
            Arc::new(StringArray::from(vec![Some("x"), Some("y"), Some("")])),
            Arc::new(StringArray::from(vec![
                Some("BIG_UNUSED_PAYLOAD_1"),
                Some("BIG_UNUSED_PAYLOAD_2"),
                Some("BIG_UNUSED_PAYLOAD_3"),
            ])),
        ],
        Some(NullBuffer::from(vec![true, true, false])),
    )
    .unwrap();
    let rb = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3])), Arc::new(s_arr)],
    )
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let meta_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&meta_dir).unwrap();
    let pq_path = data_dir.join("part-0.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&pq_path).unwrap(), arrow_schema, None).unwrap();
    writer.write(&rb).unwrap();
    writer.close().unwrap();

    // Corrupt `unused_blob`'s Parquet column chunk bytes in-place so any code path that tries
    // to decode the untouched sibling column fails immediately with a decode error.
    {
        let mut raw = std::fs::read(&pq_path).unwrap();
        let reader =
            SerializedFileReader::new(goose_io::PreadFile::open(&pq_path).unwrap()).unwrap();
        let rg = reader.metadata().row_group(0);
        let col = rg
            .columns()
            .iter()
            .find(|c| c.column_path().parts().last().map(String::as_str) == Some("unused_blob"))
            .unwrap();
        let (off, len) = col.byte_range();
        for b in &mut raw[off as usize..(off + len) as usize] {
            *b ^= 0xFF;
        }
        std::fs::write(&pq_path, &raw).unwrap();
    }

    // 1. ParquetMorsel: `WHERE s IS NOT NULL` + `WHERE s['b'] IS NOT NULL` + shared `Arc`
    //    (`with_variant_paths`).
    let pq_source = goose_io::ParquetTableSource::open("pq", vec![pq_path.clone()]).unwrap();
    let is_not_null = goose_ir::Expr::IsNotNull(Box::new(goose_ir::col("s")));
    let field_a_eq_x = goose_ir::Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::VariantGetFieldStr,
        args: vec![goose_ir::col("s"), goose_ir::lit("a")],
        data_type: DataType::Utf8,
    }
    .eq(goose_ir::lit("x"));
    // Negative control: reading the full unprojected `s` struct MUST fail because `unused_blob`
    // bytes are corrupted.
    {
        let (full_splits, _) = pq_source
            .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[1]), &[], 8))
            .unwrap();
        assert!(
            pq_source.read_morsel(&full_splits[0], 8).is_err(),
            "corrupted `unused_blob` column must trigger a decode error when unprojected"
        );
    }

    for (filter, expect_a) in [(&is_not_null, false), (&field_a_eq_x, true)] {
        let (mut splits, _) = pq_source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[1]),
                std::slice::from_ref(filter),
                8,
            ))
            .unwrap();
        let goose_io::IoMorsel::Custom(split) = &mut splits[0] else {
            panic!("expected custom parquet morsel");
        };
        let _keep_shared = Arc::clone(split);
        assert!(Arc::get_mut(split).is_none(), "split must be shared");
        let updated = split
            .with_variant_paths(&[(0, Arc::from([vec!["b".to_owned()]]))])
            .expect("with_variant_paths must clone shared ParquetMorsel");
        *split = updated;
        let batches = pq_source.read_morsel(&splits[0], 8).unwrap();
        let rows: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                let c = b.compact();
                (0..c.num_rows).map(move |r| c.get_row(r))
            })
            .collect();
        let mut non_null_rows = 0usize;
        for row in rows {
            match &row[0] {
                goose_ir::ScalarValue::Null(_) => {}
                goose_ir::ScalarValue::Variant(v) => {
                    non_null_rows += 1;
                    assert!(
                        v.as_ref().get_field("unused_blob").is_none(),
                        "untouched sibling `unused_blob` must NOT be decoded on ParquetMorsel"
                    );
                    assert_eq!(
                        v.as_ref().get_field("a").is_some(),
                        expect_a,
                        "sibling `a` should only be decoded when referenced by filter"
                    );
                }
                other => panic!("unexpected value: {other:?}"),
            }
        }
        assert!(non_null_rows > 0);
    }

    // 2. IcebergAdaptedMorsel: same checks (`WHERE s['a'] = 'x'` & `WHERE s IS NOT NULL` + shared
    //    `Arc`).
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
                        {"id": 4, "name": "a", "required": false, "type": "string"},
                        {"id": 5, "name": "unused_blob", "required": false, "type": "string"}
                    ]
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let table_uri = path_to_file_uri(dir.path()).unwrap();
    let data_uri = path_to_file_uri(&pq_path).unwrap();
    let manifest_path = meta_dir.join("m1.avro");
    let manifest_uri = path_to_file_uri(&manifest_path).unwrap();
    let entry = DataFileEntry {
        content: 0,
        file_path: data_uri,
        file_format: "PARQUET".into(),
        partition: HashMap::new(),
        record_count: 3,
        file_size_in_bytes: std::fs::metadata(&pq_path).unwrap().len() as i64,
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
    };
    write_manifest_file(
        &manifest_path,
        &ice_schema,
        None,
        &[ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: entry,
        }],
    )
    .unwrap();
    let ml_path = meta_dir.join("snap-1.avro");
    let ml_uri = path_to_file_uri(&ml_path).unwrap();
    write_manifest_list_with_meta(
        &ml_path,
        &[ManifestListEntry {
            manifest_path: manifest_uri,
            manifest_length: std::fs::metadata(&manifest_path).unwrap().len() as i64,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(3),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: Some(Vec::new()),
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
        "table-uuid": "00000000-0000-0000-0000-000000001009",
        "location": table_uri,
        "last-sequence-number": 1,
        "last-updated-ms": 1,
        "last-column-id": 5,
        "current-schema-id": 0,
        "schemas": [ice_schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": 1,
        "snapshots": [{
            "snapshot-id": 1,
            "sequence-number": 1,
            "timestamp-ms": 1,
            "manifest-list": ml_uri,
            "summary": {"operation": "append"},
            "schema-id": 0
        }]
    });
    std::fs::write(
        meta_dir.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&meta_json).unwrap(),
    )
    .unwrap();
    std::fs::write(meta_dir.join("version-hint.text"), "1").unwrap();

    let ice_source = goose_lakehouse::IcebergTableSource::open("ice", dir.path(), None).unwrap();
    for (filter, expect_a) in [(&is_not_null, false), (&field_a_eq_x, true)] {
        let (mut splits, _) = ice_source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[1]),
                std::slice::from_ref(filter),
                8,
            ))
            .unwrap();
        let goose_io::IoMorsel::Custom(split) = &mut splits[0] else {
            panic!("expected IcebergAdaptedMorsel");
        };
        let _keep_shared = Arc::clone(split);
        assert!(Arc::get_mut(split).is_none());
        let updated = split
            .with_variant_paths(&[(0, Arc::from([vec!["b".to_owned()]]))])
            .expect("with_variant_paths must clone shared IcebergAdaptedMorsel");
        *split = updated;
        let batches = ice_source.read_morsel(&splits[0], 8).unwrap();
        let rows: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                let c = b.compact();
                (0..c.num_rows).map(move |r| c.get_row(r))
            })
            .collect();
        let mut non_null_rows = 0usize;
        for row in rows {
            match &row[0] {
                goose_ir::ScalarValue::Null(_) => {}
                goose_ir::ScalarValue::Variant(v) => {
                    non_null_rows += 1;
                    assert!(
                        v.as_ref().get_field("unused_blob").is_none(),
                        "untouched sibling `unused_blob` must NOT be decoded on IcebergAdaptedMorsel"
                    );
                    assert_eq!(
                        v.as_ref().get_field("a").is_some(),
                        expect_a,
                        "sibling `a` should only be decoded when referenced by filter"
                    );
                }
                other => panic!("unexpected value: {other:?}"),
            }
        }
        assert!(non_null_rows > 0);
    }
}
