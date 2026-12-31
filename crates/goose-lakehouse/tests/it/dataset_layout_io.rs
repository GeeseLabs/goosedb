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

//! CSV and JSONL datasets keep their Hive layout and schema like Parquet datasets do.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::TextFormat;
use goose_io::TextScanOptions;
use goose_io::TextTableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::DriverSinkWriter;
use goose_lakehouse::SinkConfig;
use goose_lakehouse::SinkFormat;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::commit_sink;
use goose_lakehouse::open_any_location_for_host;
use goose_lakehouse::staging_dir_for;
use goose_vector::IoError;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::Vector;

type Files = BTreeMap<String, String>;

const TEXT: [(SinkFormat, TextFormat, &str); 2] = [
    (SinkFormat::Csv, TextFormat::Csv, "csv"),
    (SinkFormat::Jsonl, TextFormat::Jsonl, "jsonl"),
];

/// The content of a file with the given rows of one or two named columns.
fn text(format: TextFormat, names: &[&str], rows: &[&[&str]]) -> String {
    let mut out = String::new();
    if format == TextFormat::Csv {
        out = names.join(",") + "\n";
    }
    for row in rows {
        if format == TextFormat::Csv {
            out += &row.join(",");
        } else {
            let fields = names.iter().zip(*row).map(|(name, value)| {
                if value.parse::<i64>().is_ok() {
                    format!("\"{name}\":{value}")
                } else {
                    format!("\"{name}\":\"{value}\"")
                }
            });
            out += &format!("{{{}}}", fields.collect::<Vec<_>>().join(","));
        }
        out.push('\n');
    }
    out
}

fn put(root: &Path, relative: &str, content: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

fn files(root: &Path) -> Files {
    let mut files = Files::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let relative = path.strip_prefix(root).unwrap().to_str().unwrap();
                let content = std::fs::read(&path).unwrap();
                files.insert(
                    relative.to_owned(),
                    String::from_utf8_lossy(&content).into_owned(),
                );
            }
        }
    }
    files
}

fn open(root: &Path) -> exn::Result<TextTableSource, IoError> {
    let location = vec![root.to_str().unwrap().to_owned()];
    TextTableSource::open_locations("t", location, StorageCredentials::default())
}

fn rows(source: &dyn TableSource, filters: &[Expr]) -> Vec<Vec<ScalarValue>> {
    let request = ScanPlanRequest::new(None, filters, 64);
    let mut rows = Vec::new();
    for morsel in source.plan_morsels(request).unwrap().0 {
        for batch in source.read_morsel(&morsel, 64).unwrap() {
            rows.extend((0..batch.num_rows).map(|row| batch.get_row(row)));
        }
    }
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

fn id_and_p(id: i64, p: &str) -> Vec<ScalarValue> {
    vec![ScalarValue::Int64(id), ScalarValue::Utf8(p.into())]
}

fn schema(id: DataType) -> Schema {
    Schema::new(vec![
        Field::new("id", id, true),
        Field::new("p", DataType::Utf8, true),
    ])
}

fn append(
    root: &Path,
    format: SinkFormat,
    schema: &Schema,
    row: Option<Vec<ScalarValue>>,
) -> exn::Result<goose_lakehouse::SinkCommitSummary, IoError> {
    let config = SinkConfig {
        format,
        write_mode: SinkWriteMode::Append,
        ..SinkConfig::new(root)
    };
    let staging = staging_dir_for(root, &goose_io::new_run_id());
    let mut writer = DriverSinkWriter::new(config.clone(), schema.clone(), staging, 0, 0)?;
    if let Some(row) = row {
        let columns = row
            .iter()
            .zip(schema.fields())
            .map(|(value, field)| {
                Vector::from_scalars(&field.data_type, std::slice::from_ref(value)).unwrap()
            })
            .collect();
        let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
        writer.write_batch(&batch)?;
    }
    commit_sink(&config, schema, vec![writer.finish()?])
}

#[test]
fn text_appends_keep_path_only_partitions_and_the_schema() {
    for (sink, format, ext) in TEXT {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("t");
        for (id, p) in [("1", "A"), ("2", "B")] {
            let content = text(format, &["id"], &[&[id]]);
            put(&root, &format!("p={p}/part-00000.{ext}"), &content);
        }
        let row = || Some(id_and_p(3, "C"));
        append(&root, sink.clone(), &schema(DataType::Int64), row()).unwrap();
        let before = files(&root);
        let (added, content) = before
            .iter()
            .find(|(name, _)| name.contains("p=C/"))
            .unwrap();
        assert_eq!(content, &text(format, &["id"], &[&["3"]]), "{added}");

        let source = open(&root).unwrap();
        assert_eq!(source.partition_columns(), ["p"]);
        assert_eq!(source.physical_schema().len(), 1);
        let expected = [id_and_p(1, "A"), id_and_p(2, "B"), id_and_p(3, "C")];
        assert_eq!(rows(&source, &[]), expected);

        // Nothing to add, or rows of another type: the dataset stays as it is.
        append(&root, sink.clone(), &schema(DataType::Int64), None).unwrap();
        assert_eq!(files(&root), before);
        let wrong = vec![ScalarValue::Utf8("x".into()), ScalarValue::Utf8("A".into())];
        let extra = Schema::new(vec![Field::new("other", DataType::Int64, true)]);
        for (schema, row) in [
            (schema(DataType::Utf8), wrong),
            (extra, vec![ScalarValue::Int64(4)]),
        ] {
            let error = append(&root, sink.clone(), &schema, Some(row)).unwrap_err();
            assert_eq!(error.code, ErrorCode::TypeMismatch, "{ext}: {error}");
            assert_eq!(files(&root), before);
        }
    }
}

#[test]
fn text_files_without_a_partition_column_get_the_path_value() {
    for (_, format, ext) in TEXT {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let both = text(format, &["id", "p"], &[&["1", "A"]]);
        put(root, &format!("p=A/part-00000.{ext}"), &both);
        let bare = text(format, &["id"], &[&["2"]]);
        put(root, &format!("p=B/part-00000.{ext}"), &bare);
        let source = open(root).unwrap();
        assert_eq!(source.partition_columns(), ["p"]);
        let expected = [id_and_p(1, "A"), id_and_p(2, "B")];
        assert_eq!(rows(&source, &[]), expected);

        // Workers read the same rows.
        let wire = source.encode_stage_source(&[]).unwrap().unwrap();
        let decode = |wire: &[u8]| {
            goose_lakehouse::test_utils::stage_scan::decode_stage_source(
                "t",
                source.schema(),
                wire,
                Vec::new(),
            )
            .unwrap()
        };
        assert_eq!(rows(&*decode(&wire), &[]), expected);

        // The path value of a physical column prunes files like that of a virtual one.
        let filters = [goose_ir::col_ref(source.schema().field(1)).eq(goose_ir::lit("B"))];
        assert_eq!(rows(&source, &filters), [id_and_p(2, "B")]);
        let wire = source.encode_stage_source(&filters).unwrap().unwrap();
        assert_eq!(rows(&*decode(&wire), &[]), [id_and_p(2, "B")]);
    }
}

#[test]
fn text_datasets_reject_inconsistent_partition_paths() {
    let content = "id\n1\n";
    for paths in [
        ["p=A/p=B/part-00000.csv", "p=A/p=C/part-00000.csv"],
        ["p=A/part-00000.csv", "p=B/q=1/part-00000.csv"],
        ["p=A/q=1/part-00000.csv", "q=1/p=A/part-00000.csv"],
    ] {
        let dir = tempfile::tempdir().unwrap();
        for path in paths {
            put(dir.path(), path, content);
        }
        let error = open(dir.path()).err().expect("inconsistent hierarchy");
        assert_eq!(error.code, ErrorCode::InvalidSql, "{paths:?}: {error}");
        let location = vec![dir.path().to_str().unwrap().to_owned()];
        let declared = TextTableSource::open_locations_with_schema(
            "t",
            location,
            Some(TextFormat::Csv),
            TextScanOptions::default(),
            schema(DataType::Int64),
            StorageCredentials::default(),
        );
        let error = declared.err().expect("inconsistent hierarchy");
        assert_eq!(error.code, ErrorCode::InvalidSql, "{paths:?}: {error}");
    }
}

#[test]
fn an_empty_partitioned_parquet_table_keeps_its_partition_columns() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("t");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("p,1", DataType::Utf8, true),
        Field::new("q", DataType::Int64, true),
    ]);
    let config = SinkConfig {
        format: SinkFormat::Parquet,
        partition_by: vec!["q".to_owned(), "p,1".to_owned()],
        ..SinkConfig::new(&root)
    };
    commit_sink(&config, &schema, Vec::new()).unwrap();
    let location = vec![root.to_str().unwrap().to_owned()];
    let source =
        ParquetTableSource::open_locations("t", location, StorageCredentials::default()).unwrap();
    assert_eq!(source.partition_columns(), ["q", "p,1"]);
    assert_eq!(source.schema().len(), 3);
    assert!(rows(&source, &[]).is_empty());

    // Direct single-file open and object-store key open recover the same footer layout.
    let part = std::fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|e| e.to_str()) == Some("parquet"))
        .unwrap();
    let direct = ParquetTableSource::open("t", vec![part.clone()]).unwrap();
    assert_eq!(direct.partition_columns(), ["q", "p,1"]);
    let store = Arc::new(goose_io::LocalFileStore::default());
    let via_store = ParquetTableSource::open_keys_with_object_store(
        "t",
        vec![part.to_str().unwrap().to_owned()],
        store,
        Default::default(),
    )
    .unwrap();
    assert_eq!(via_store.partition_columns(), ["q", "p,1"]);
}

#[test]
fn local_hash_filenames_are_preserved_for_goose_and_compressed_text() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    // 1. Native `.goose` directory containing a literal `#` in a filename reads both files.
    let goose_dir = root.join("native_dir");
    std::fs::create_dir_all(&goose_dir).unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    for (name, val) in [("a.goose", 1i64), ("b#1.goose", 2i64)] {
        let path = goose_dir.join(name);
        let config = SinkConfig {
            format: SinkFormat::Goose,
            ..SinkConfig::new(&path)
        };
        let staging = staging_dir_for(&path, &goose_io::new_run_id());
        let mut writer =
            DriverSinkWriter::new(config.clone(), schema.clone(), staging, 0, 0).unwrap();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(val)]).unwrap()],
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
        commit_sink(&config, &schema, vec![writer.finish().unwrap()]).unwrap();
    }
    let host = goose_ir::GlobalContext::current();
    let source = open_any_location_for_host(
        &host,
        "t",
        goose_dir.to_str().unwrap(),
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(
        rows(&*source, &[]),
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]]
    );

    // 2. Local compressed text file containing `#` keeps `.gz` compression detection across both
    //    `open_any_location_for_host` and `TextTableSource`.
    let gz_path = root.join("report#1.csv.gz");
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut encoder, b"id\n7\n").unwrap();
    std::fs::write(&gz_path, encoder.finish().unwrap()).unwrap();
    let text_source = open_any_location_for_host(
        &host,
        "gz_t",
        gz_path.to_str().unwrap(),
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(rows(&*text_source, &[]), vec![vec![ScalarValue::Int64(7)]]);
}

#[test]
fn text_hive_partition_columns_honor_column_type_overrides() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("zips");
    put(&root, "zip=02139/part-0.csv", "id\n1\n");
    put(&root, "zip=00700/part-0.csv", "id\n2\n");

    let options = TextScanOptions {
        column_types: BTreeMap::from([("zip".to_owned(), DataType::Utf8)]),
        ..TextScanOptions::default()
    };
    let source = TextTableSource::open_locations_with_options(
        "zips",
        vec![root.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        options,
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(
        rows(&source, &[]),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("02139".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("00700".into())],
        ]
    );

    // Invalid non-null Hive value against an explicit override fails closed instead of silently
    // turning into NULL.
    let bad_root = dir.path().join("bad_zips");
    put(&bad_root, "zip=abc/part-0.csv", "id\n1\n");
    let bad_opts = TextScanOptions {
        column_types: BTreeMap::from([("zip".to_owned(), DataType::Int64)]),
        ..TextScanOptions::default()
    };
    let err = TextTableSource::open_locations_with_options(
        "bad_zips",
        vec![bad_root.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        bad_opts,
        StorageCredentials::default(),
    )
    .err()
    .expect("non-integer Hive value must fail under explicit INT64 override");
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
}

#[test]
fn canonical_and_sql_type_names_do_not_mix() {
    use DataType::*;
    let canonical = TextScanOptions::parse_canonical_type;
    let sql = TextScanOptions::parse_sql_type;
    let either = TextScanOptions::parse_column_type;
    for data_type in [
        Boolean,
        Int8,
        Int16,
        Int32,
        Int64,
        UInt8,
        UInt16,
        UInt32,
        UInt64,
        Float32,
        Float64,
        Utf8,
        Binary,
        Date32,
        TimestampMicros,
        Variant,
        Null,
        Decimal(38, 10),
    ] {
        let name = data_type.to_string();
        assert_eq!(canonical(&name).unwrap(), data_type);
        assert_eq!(either(&name).unwrap(), data_type);
        if data_type != Null {
            assert_eq!(sql(data_type.sql_name().as_ref()).unwrap(), data_type);
        }
    }
    for (name, expected) in [
        ("INT8", Int64),
        ("INT4", Int32),
        ("INT2", Int16),
        ("TINYINT", Int8),
        ("FLOAT", Float64),
        ("FLOAT8", Float64),
        ("double  precision", Float64),
        ("FLOAT4", Float32),
        ("REAL", Float32),
        ("BYTEA", Binary),
        ("NUMERIC(10, 2)", Decimal(10, 2)),
        ("JSON", Variant),
    ] {
        assert!(canonical(name).is_err(), "{name}");
        assert_eq!(sql(name).unwrap(), expected, "{name}");
        assert_eq!(either(name).unwrap(), expected, "{name}");
    }
    assert_eq!(either("Int8").unwrap(), Int8);
    for name in ["", "Int9", "Decimal(39,0)", "Decimal(4,5)", "int8 "] {
        assert!(canonical(name).is_err(), "{name:?}");
    }

    // Scan options that travel to a worker keep an 8-bit column.
    let options = TextScanOptions {
        column_types: BTreeMap::from([("id".to_owned(), Int8)]),
        positional_column_types: vec![Int8, Float32],
        ..TextScanOptions::default()
    };
    let wire = serde_json::to_string(&options).unwrap();
    assert_eq!(
        serde_json::from_str::<TextScanOptions>(&wire).unwrap(),
        options
    );
}

#[test]
fn hive_column_type_overrides_handle_binary_variant_and_null() {
    let dir = tempfile::tempdir().unwrap();

    // Valid Binary override (`\xdead`) decodes as ScalarValue::Binary, not Utf8.
    let bin_ok = dir.path().join("bin_ok");
    put(&bin_ok, "k=%5Cxdead/part-0.csv", "id\n1\n");
    let src = TextTableSource::open_locations_with_options(
        "bin_ok",
        vec![bin_ok.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            column_types: BTreeMap::from([("k".to_owned(), DataType::Binary)]),
            ..TextScanOptions::default()
        },
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(
        rows(&src, &[]),
        vec![vec![
            ScalarValue::Int64(1),
            ScalarValue::Binary(vec![0xde, 0xad]),
        ]]
    );

    // Invalid Binary override fails closed with InvalidSql instead of falling back to Utf8.
    let bin_bad = dir.path().join("bin_bad");
    put(&bin_bad, "k=not-hex/part-0.csv", "id\n1\n");
    let err = TextTableSource::open_locations_with_options(
        "bin_bad",
        vec![bin_bad.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            column_types: BTreeMap::from([("k".to_owned(), DataType::Binary)]),
            ..TextScanOptions::default()
        },
        StorageCredentials::default(),
    )
    .err()
    .expect("invalid binary Hive override must fail closed");
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");

    // Variant override decodes JSON object and plain string into ScalarValue::Variant.
    let var_ok = dir.path().join("var_ok");
    put(&var_ok, "v=%7B%22a%22%3A1%7D/part-0.csv", "id\n1\n");
    put(&var_ok, "v=plain/part-0.csv", "id\n2\n");
    let src = TextTableSource::open_locations_with_options(
        "var_ok",
        vec![var_ok.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            column_types: BTreeMap::from([("v".to_owned(), DataType::Variant)]),
            ..TextScanOptions::default()
        },
        StorageCredentials::default(),
    )
    .unwrap();
    let got = rows(&src, &[]);
    assert_eq!(got.len(), 2);
    assert!(matches!(got[0][1], ScalarValue::Variant(_)));
    assert!(matches!(got[1][1], ScalarValue::Variant(_)));

    // Null override rejects any non-null path string and accepts only __HIVE_DEFAULT_PARTITION__.
    let null_bad = dir.path().join("null_bad");
    put(&null_bad, "n=abc/part-0.csv", "id\n1\n");
    let err = TextTableSource::open_locations_with_options(
        "null_bad",
        vec![null_bad.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            column_types: BTreeMap::from([("n".to_owned(), DataType::Null)]),
            ..TextScanOptions::default()
        },
        StorageCredentials::default(),
    )
    .err()
    .expect("non-null value for DataType::Null Hive override must fail closed");
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");

    let null_ok = dir.path().join("null_ok");
    put(
        &null_ok,
        "n=__HIVE_DEFAULT_PARTITION__/part-0.csv",
        "id\n1\n",
    );
    let src = TextTableSource::open_locations_with_options(
        "null_ok",
        vec![null_ok.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            column_types: BTreeMap::from([("n".to_owned(), DataType::Null)]),
            ..TextScanOptions::default()
        },
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(
        rows(&src, &[]),
        vec![vec![
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Null),
        ]]
    );
}

#[test]
fn text_append_locks_declared_schema_for_values_and_hive_partitions() {
    for (sink, format, ext) in TEXT {
        let dir = tempfile::tempdir().unwrap();
        // Existing file has numeric text "123", but catalog declared `code: Utf8`.
        let utf8_root = dir.path().join("utf8_code");
        let content = text(format, &["code"], &[&["123"]]);
        put(&utf8_root, &format!("part-00000.{ext}"), &content);
        let declared_utf8 = Schema::new(vec![Field::new("code", DataType::Utf8, true)]);
        let incoming_int = Schema::new(vec![Field::new("code", DataType::Int64, true)]);

        let run_append = |root: &Path, declared: Schema, incoming: &Schema, val: ScalarValue| {
            let config = SinkConfig {
                format: sink.clone(),
                write_mode: SinkWriteMode::Append,
                declared_schema: Some(declared),
                ..SinkConfig::new(root)
            };
            let staging = staging_dir_for(root, &goose_io::new_run_id());
            let mut writer =
                DriverSinkWriter::new(config.clone(), incoming.clone(), staging, 0, 0)?;
            let batch = RowVector::new(
                Arc::new(incoming.clone()),
                vec![Vector::from_scalars(&incoming.field(0).data_type, &[val]).unwrap()],
            )
            .unwrap();
            writer.write_batch(&batch)?;
            commit_sink(&config, incoming, vec![writer.finish()?])
        };

        // Declared Utf8 accepts Utf8 and rejects Int64 despite numeric sample "123".
        run_append(
            &utf8_root,
            declared_utf8.clone(),
            &declared_utf8,
            ScalarValue::Utf8("456".into()),
        )
        .unwrap();
        let err = run_append(
            &utf8_root,
            declared_utf8.clone(),
            &incoming_int,
            ScalarValue::Int64(789),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch, "{ext}: {err}");

        // Declared Int64 is locked: appending Utf8 or Int32 must fail instead of widening.
        let int_root = dir.path().join("int_code");
        put(&int_root, &format!("part-00000.{ext}"), &content);
        let declared_int = Schema::new(vec![Field::new("code", DataType::Int64, true)]);
        let incoming_i32 = Schema::new(vec![Field::new("code", DataType::Int32, true)]);
        let err = run_append(
            &int_root,
            declared_int.clone(),
            &incoming_i32,
            ScalarValue::Int32(7),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch, "{ext}: {err}");
        let err = run_append(
            &int_root,
            declared_int,
            &declared_utf8,
            ScalarValue::Utf8("abc".into()),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch, "{ext}: {err}");
    }

    // Numeric-looking Hive partition `zip=02139` honors declared Utf8 during append.
    let dir = tempfile::tempdir().unwrap();
    let zip_root = dir.path().join("zips");
    put(&zip_root, "zip=02139/part-00000.csv", "id\n1\n");
    let zip_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("zip", DataType::Utf8, true),
    ]);
    let config = SinkConfig {
        format: SinkFormat::Csv,
        write_mode: SinkWriteMode::Append,
        declared_schema: Some(zip_schema.clone()),
        ..SinkConfig::new(&zip_root)
    };
    let staging = staging_dir_for(&zip_root, &goose_io::new_run_id());
    let mut writer =
        DriverSinkWriter::new(config.clone(), zip_schema.clone(), staging, 0, 0).unwrap();
    let batch = RowVector::new(
        Arc::new(zip_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(2)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("00700".into())]).unwrap(),
        ],
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    commit_sink(&config, &zip_schema, vec![writer.finish().unwrap()]).unwrap();
    assert!(
        files(&zip_root)
            .keys()
            .any(|name| name.starts_with("zip=00700/"))
    );
}

#[test]
fn ignore_errors_disables_physical_hive_pruning_on_conflicting_records() {
    let dir = tempfile::tempdir().unwrap();
    put(dir.path(), "p=A/part-0.csv", "id,p\n1,B\n");
    let options = TextScanOptions {
        ignore_errors: true,
        ..TextScanOptions::default()
    };
    let source = TextTableSource::open_locations_with_options(
        "t",
        vec![dir.path().to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        options,
        StorageCredentials::default(),
    )
    .unwrap();
    let filters = [goose_ir::col_ref(source.schema().field(1)).eq(goose_ir::lit("B"))];
    assert_eq!(rows(&source, &filters), vec![id_and_p(1, "B")]);
    let wire = source.encode_stage_source(&filters).unwrap().unwrap();
    let decoded = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "t",
        source.schema(),
        &wire,
        Vec::new(),
    )
    .unwrap();
    assert_eq!(rows(&*decoded, &[]), vec![id_and_p(1, "B")]);
}

#[test]
fn jsonl_physical_hive_variant_declines_leaf_and_field_projection() {
    let dir = tempfile::tempdir().unwrap();
    put(
        dir.path(),
        "p=%7B%22a%22%3A1%7D/part-0.jsonl",
        "{\"id\":1}\n",
    );
    put(
        dir.path(),
        "p=%7B%22a%22%3A2%7D/part-0.jsonl",
        "{\"id\":2,\"p\":{\"a\":2}}\n",
    );
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("p", DataType::Variant, true),
    ]);
    let source = TextTableSource::open_locations_with_schema(
        "t",
        vec![dir.path().to_str().unwrap().to_owned()],
        Some(TextFormat::Jsonl),
        TextScanOptions::default(),
        schema,
        StorageCredentials::default(),
    )
    .unwrap();
    let morsels = source
        .plan_morsels(ScanPlanRequest::new(None, &[], 64))
        .unwrap()
        .0;
    assert_eq!(morsels.len(), 2);
    let leaf = goose_vector::VariantLeaf {
        output: 1,
        path: Arc::from([String::from("a")]),
        text: false,
    };
    let field_paths: Vec<(usize, Arc<[Vec<String>]>)> =
        vec![(1, Arc::from([vec![String::from("a")]]))];
    for morsel in &morsels {
        let goose_vector::IoMorsel::Custom(custom) = morsel else {
            panic!("expected custom TextMorsel");
        };
        assert!(
            custom
                .with_variant_leaves(std::slice::from_ref(&leaf))
                .is_none(),
            "physical Hive Variant column must decline JSONL leaf extraction"
        );
        let projected = custom.with_variant_paths(&field_paths).unwrap();
        let projected_morsel = goose_vector::IoMorsel::Custom(projected);
        let batches = source.read_morsel(&projected_morsel, 64).unwrap();
        assert_eq!(batches.len(), 1);
        assert!(!batches[0].get_row(0)[1].is_null());
    }
    let got = rows(&source, &[]);
    assert_eq!(got.len(), 2);
    assert!(matches!(got[0][1], ScalarValue::Variant(_)));
    assert!(matches!(got[1][1], ScalarValue::Variant(_)));
}

#[test]
fn headerless_csv_aligns_non_trailing_physical_hive_columns() {
    let dir = tempfile::tempdir().unwrap();
    put(dir.path(), "p=A/part-0.csv", "1\n");
    put(dir.path(), "p=B/part-0.csv", "B,2\n");
    let gz_path = dir.path().join("p=C/part-0.csv.gz");
    std::fs::create_dir_all(gz_path.parent().unwrap()).unwrap();
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut enc, b"3\n").unwrap();
    std::fs::write(&gz_path, enc.finish().unwrap()).unwrap();

    let schema = Schema::new(vec![
        Field::new("p", DataType::Utf8, true),
        Field::new("id", DataType::Int64, true),
    ]);
    let options = TextScanOptions {
        has_header: Some(false),
        ..TextScanOptions::default()
    };
    let source = TextTableSource::open_locations_with_schema(
        "t",
        vec![dir.path().to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        options,
        schema,
        StorageCredentials::default(),
    )
    .unwrap();
    let expected = vec![
        vec![ScalarValue::Utf8("A".into()), ScalarValue::Int64(1)],
        vec![ScalarValue::Utf8("B".into()), ScalarValue::Int64(2)],
        vec![ScalarValue::Utf8("C".into()), ScalarValue::Int64(3)],
    ];
    // Fixed-stripe path (`csv_positions`) + sequential path (`.csv.gz` via `output.rs`).
    assert_eq!(rows(&source, &[]), expected);

    // Deferred local scan path (`deferred_scan.rs`).
    let mut deferred_rows = Vec::new();
    let (scan_morsels, _) = source
        .plan_local_morsels(ScanPlanRequest::new(None, &[], 64).with_drivers(1))
        .unwrap();
    match scan_morsels {
        goose_vector::ScanMorsels::Fixed(morsels) => {
            for morsel in morsels {
                for batch in source.read_morsel(&morsel, 64).unwrap() {
                    deferred_rows.extend((0..batch.num_rows).map(|r| batch.get_row(r)));
                }
            }
        }
        goose_vector::ScanMorsels::Deferred(cursor) => {
            while let Some((morsel, _)) = cursor.next(0, usize::MAX, &|| false).unwrap() {
                for batch in source.read_morsel(&morsel, 64).unwrap() {
                    deferred_rows.extend((0..batch.num_rows).map(|r| batch.get_row(r)));
                }
            }
        }
    }
    deferred_rows.sort_by_key(|row| format!("{row:?}"));
    assert_eq!(deferred_rows, expected);
}

#[test]
fn concurrent_append_layout_change_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("t");
    let schema = schema(DataType::Int64);
    let config = SinkConfig {
        format: SinkFormat::Csv,
        write_mode: SinkWriteMode::Append,
        ..SinkConfig::new(&root)
    };
    let staging = staging_dir_for(&root, &goose_io::new_run_id());
    let mut writer = DriverSinkWriter::new(config.clone(), schema.clone(), staging, 0, 0).unwrap();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(2)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("B".into())]).unwrap(),
        ],
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    let outcome = writer.finish().unwrap();

    // Another writer concurrently establishes a partitioned dataset before commit.
    put(&root, "p=A/part-00000.csv", "id,p\n1,A\n");
    let before = files(&root);
    let err = commit_sink(&config, &schema, vec![outcome]).unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");
    assert_eq!(files(&root), before);
}

#[test]
fn case_insensitive_hive_key_canonicalizes_and_uses_v2_stage_header() {
    let dir = tempfile::tempdir().unwrap();
    put(dir.path(), "P=A/part-0.csv", "id,p\n1,A\n");
    put(dir.path(), "P=B/part-0.csv", "id\n2\n");
    let source = open(dir.path()).unwrap();
    assert_eq!(source.partition_columns(), ["p"]);
    let wire = source.encode_stage_source(&[]).unwrap().unwrap();
    assert_eq!(
        wire[0], 2,
        "physical_hive_values must emit v2 stage scan header"
    );
    let decoded = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "t",
        source.schema(),
        &wire,
        Vec::new(),
    )
    .unwrap();
    assert_eq!(
        rows(&*decoded, &[]),
        vec![id_and_p(1, "A"), id_and_p(2, "B")]
    );

    // Unpartitioned scan without physical_hive_values stays on v1 header.
    let plain = tempfile::tempdir().unwrap();
    put(plain.path(), "part-0.csv", "id\n1\n");
    let plain_src = open(plain.path()).unwrap();
    let plain_wire = plain_src.encode_stage_source(&[]).unwrap().unwrap();
    assert_eq!(plain_wire[0], 1);
}

#[test]
fn empty_partitioned_text_file_preserves_partition_layout_on_append() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    put(&root, "p=A/empty.jsonl", "");
    append(
        &root,
        SinkFormat::Jsonl,
        &schema(DataType::Int64),
        Some(id_and_p(1, "B")),
    )
    .unwrap();
    let after = files(&root);
    assert!(
        after.keys().any(|name| name.starts_with("p=B/")),
        "append to empty partitioned JSONL must route under p=B/, got {after:?}"
    );
    let missing_p = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    let err = append(
        &root,
        SinkFormat::Jsonl,
        &missing_p,
        Some(vec![ScalarValue::Int64(2)]),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_append_validates_against_existing_keys_excluding_staged_uploads() {
    use std::collections::HashMap;

    use crate::remote_storage::mock_s3;

    let state = Arc::new(mock_s3::MockS3Server::new(HashMap::from([(
        "events/part-00000.csv".to_owned(),
        b"id\n1\n".to_vec(),
    )])));
    let (addr, shutdown, handle) = mock_s3::start(state.clone(), "layout-bucket", None).await;
    tokio::task::spawn_blocking(move || {
        let mut cfg = HashMap::new();
        cfg.insert("s3.endpoint".into(), format!("http://{addr}"));
        cfg.insert("s3.region".into(), "us-east-1".into());
        cfg.insert("s3.access-key-id".into(), "fixture-access-key".into());
        cfg.insert("s3.secret-access-key".into(), "fixture-secret-key".into());
        cfg.insert("s3.path-style-access".into(), "true".into());
        let credentials =
            StorageCredentials::from_properties("s3://layout-bucket".to_owned(), cfg).unwrap();

        let location = "s3://layout-bucket/events";
        let wrong_schema = Schema::new(vec![Field::new("id", DataType::Utf8, true)]);
        let config = SinkConfig {
            format: SinkFormat::Csv,
            write_mode: SinkWriteMode::Append,
            credentials,
            ..SinkConfig::new(location)
        };
        let staging =
            goose_lakehouse::sink::staging_dir_for_location(location, &goose_io::new_run_id());
        let mut writer =
            DriverSinkWriter::new(config.clone(), wrong_schema.clone(), staging, 0, 0).unwrap();
        let batch = RowVector::new(
            Arc::new(wrong_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("oops".into())]).unwrap(),
            ],
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
        let outcome = writer.finish().unwrap();
        assert_eq!(outcome.staged_files.len(), 1);

        // Commit must validate against only pre-existing `events/part-00000.csv` (Int64) without
        // sampling the newly staged Utf8 upload, reject with TypeMismatch, and sweep the upload.
        let err = commit_sink(&config, &wrong_schema, vec![outcome]).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");
        let keys: Vec<String> = state.objects.read().unwrap().keys().cloned().collect();
        assert_eq!(keys, vec!["events/part-00000.csv".to_owned()]);
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    let _ = handle.await;
}

#[test]
fn text_append_enforces_sound_variant_decimal_and_signedness_rules() {
    let dir = tempfile::tempdir().unwrap();
    let run_append = |root: &Path, format: SinkFormat, incoming: &Schema, val: ScalarValue| {
        let config = SinkConfig {
            format,
            write_mode: SinkWriteMode::Append,
            ..SinkConfig::new(root)
        };
        let staging = staging_dir_for(root, &goose_io::new_run_id());
        let mut writer = DriverSinkWriter::new(config.clone(), incoming.clone(), staging, 0, 0)?;
        let batch = RowVector::new(
            Arc::new(incoming.clone()),
            vec![Vector::from_scalars(&incoming.field(0).data_type, &[val]).unwrap()],
        )
        .unwrap();
        writer.write_batch(&batch)?;
        commit_sink(&config, incoming, vec![writer.finish()?])
    };

    // 1. Int64 CSV rejects Variant, fractional Decimal(10, 2), and UInt64.
    let int_csv = dir.path().join("int_csv");
    put(&int_csv, "part-00000.csv", "v\n1\n");
    let var_val = ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":1}"#).unwrap());
    for (dt, val) in [
        (DataType::Variant, var_val.clone()),
        (
            DataType::Decimal(10, 2),
            ScalarValue::Decimal128(1234, 10, 2),
        ),
        (DataType::UInt64, ScalarValue::UInt64(u64::MAX)),
    ] {
        let sch = Schema::new(vec![Field::new("v", dt, true)]);
        let err = run_append(&int_csv, SinkFormat::Csv, &sch, val).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");
    }

    // 2. UInt64 CSV rejects signed Int64, but accepts UInt32.
    let u64_csv = dir.path().join("u64_csv");
    put(&u64_csv, "part-00000.csv", "v\n10000000000000000000\n");
    let i64_sch = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let err = run_append(&u64_csv, SinkFormat::Csv, &i64_sch, ScalarValue::Int64(-1)).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");
    let u32_sch = Schema::new(vec![Field::new("v", DataType::UInt32, true)]);
    run_append(&u64_csv, SinkFormat::Csv, &u32_sch, ScalarValue::UInt32(42)).unwrap();

    // 3. Float64 CSV accepts fractional Decimal(10, 2), and Utf8 CSV accepts Variant.
    let f64_csv = dir.path().join("f64_csv");
    put(&f64_csv, "part-00000.csv", "v\n1.5\n");
    let dec_sch = Schema::new(vec![Field::new("v", DataType::Decimal(10, 2), true)]);
    run_append(
        &f64_csv,
        SinkFormat::Csv,
        &dec_sch,
        ScalarValue::Decimal128(250, 10, 2),
    )
    .unwrap();
    let utf8_csv = dir.path().join("utf8_csv");
    put(&utf8_csv, "part-00000.csv", "v\nhello\n");
    let var_sch = Schema::new(vec![Field::new("v", DataType::Variant, true)]);
    run_append(&utf8_csv, SinkFormat::Csv, &var_sch, var_val.clone()).unwrap();

    // 4. JSONL Variant accepts Int64/Utf8, while JSONL Int64/Utf8 reject Variant.
    let var_jsonl = dir.path().join("var_jsonl");
    put(
        &var_jsonl,
        "part-00000.jsonl",
        "{\"v\":{\"a\":1}}\n{\"v\":2}\n",
    );
    run_append(
        &var_jsonl,
        SinkFormat::Jsonl,
        &i64_sch,
        ScalarValue::Int64(3),
    )
    .unwrap();
    let utf8_sch = Schema::new(vec![Field::new("v", DataType::Utf8, true)]);
    run_append(
        &var_jsonl,
        SinkFormat::Jsonl,
        &utf8_sch,
        ScalarValue::Utf8("ok".into()),
    )
    .unwrap();
    let int_jsonl = dir.path().join("int_jsonl");
    put(&int_jsonl, "part-00000.jsonl", "{\"v\":1}\n");
    let err = run_append(&int_jsonl, SinkFormat::Jsonl, &var_sch, var_val).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");

    // 5. Wide fractional Decimal(18, 2) is rejected into sampled Float64 CSV (lossy >53-bit), and
    //    JSONL WideInteger (Decimal(20, 0)) rejects Decimal(20, 0) appends.
    let wide_dec_sch = Schema::new(vec![Field::new("v", DataType::Decimal(18, 2), true)]);
    let err = run_append(
        &f64_csv,
        SinkFormat::Csv,
        &wide_dec_sch,
        ScalarValue::Decimal128(900_719_925_474_099_201, 18, 2),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");

    let wide_int_jsonl = dir.path().join("wide_int_jsonl");
    put(
        &wide_int_jsonl,
        "part-00000.jsonl",
        "{\"v\":-1}\n{\"v\":10000000000000000000}\n",
    );
    let dec20_sch = Schema::new(vec![Field::new("v", DataType::Decimal(20, 0), true)]);
    let err = run_append(
        &wide_int_jsonl,
        SinkFormat::Jsonl,
        &dec20_sch,
        ScalarValue::Decimal128(-10_000_000_000_000_000_000, 20, 0),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");
}

#[test]
fn narrow_decimal_partitions_declared_empty_and_strict_edges_are_enforced() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Narrow Decimal(10, 2) stored physically as Int64 formats Hive directory as `p=1.23/`.
    let dec_root = dir.path().join("narrow_dec");
    let dec_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("p", DataType::Decimal(10, 2), false),
    ]);
    let dec_cfg = SinkConfig {
        format: SinkFormat::Csv,
        partition_by: vec!["p".to_owned()],
        ..SinkConfig::new(&dec_root)
    };
    let staging = staging_dir_for(&dec_root, &goose_io::new_run_id());
    let mut writer =
        DriverSinkWriter::new(dec_cfg.clone(), dec_schema.clone(), staging, 0, 0).unwrap();
    let narrow_p = Vector::from_scalars(
        &DataType::Decimal(10, 2),
        &[ScalarValue::Decimal128(123, 10, 2)],
    )
    .unwrap()
    .try_narrow_decimal_to_i64()
    .unwrap();
    let batch = RowVector::new_with_rows(
        Arc::new(dec_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            narrow_p,
        ],
        1,
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    commit_sink(&dec_cfg, &dec_schema, vec![writer.finish().unwrap()]).unwrap();
    let dec_files = files(&dec_root);
    let dec_body = dec_files
        .iter()
        .find_map(|(name, body)| name.starts_with("p=1.23/").then_some(body.as_str()))
        .unwrap_or_else(|| {
            panic!("narrow Decimal(10, 2) partition must format as p=1.23/, got {dec_files:?}")
        });
    assert_eq!(
        dec_body, "id,p\n1,1.23\n",
        "narrow Decimal(10, 2) column body must format as scaled decimal, not raw Int64"
    );
    let dec_src = TextTableSource::open_locations_with_schema(
        "dec_t",
        vec![dec_root.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions::default(),
        dec_schema.clone(),
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(
        rows(&dec_src, &[]),
        vec![vec![
            ScalarValue::Int64(1),
            ScalarValue::Decimal128(123, 10, 2),
        ]]
    );

    // 2. Empty directory + 0-byte unpartitioned JSONL still enforce declared_schema types & NOT
    //    NULL.
    let empty_root = dir.path().join("empty_declared");
    std::fs::create_dir_all(&empty_root).unwrap();
    put(&empty_root, "part-00000.jsonl", "");
    let declared = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("p", DataType::Utf8, false),
    ]);
    let nullable_incoming = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("p", DataType::Utf8, true),
    ]);
    let cfg = SinkConfig {
        format: SinkFormat::Jsonl,
        write_mode: SinkWriteMode::Append,
        declared_schema: Some(declared.clone()),
        ..SinkConfig::new(&empty_root)
    };
    let staging = staging_dir_for(&empty_root, &goose_io::new_run_id());
    let mut w =
        DriverSinkWriter::new(cfg.clone(), nullable_incoming.clone(), staging, 0, 0).unwrap();
    let b = RowVector::new(
        Arc::new(nullable_incoming.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("A".into())]).unwrap(),
        ],
    )
    .unwrap();
    w.write_batch(&b).unwrap();
    let err = commit_sink(&cfg, &nullable_incoming, vec![w.finish().unwrap()]).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");

    // 3. Missing `staged_layout` on non-empty built-in directory append fails closed with
    //    CasConflict.
    let missing_layout_root = dir.path().join("missing_layout");
    let cfg_plain = SinkConfig {
        format: SinkFormat::Csv,
        write_mode: SinkWriteMode::Append,
        ..SinkConfig::new(&missing_layout_root)
    };
    let staging = staging_dir_for(&missing_layout_root, &goose_io::new_run_id());
    let mut w = DriverSinkWriter::new(cfg_plain.clone(), declared.clone(), staging, 0, 0).unwrap();
    let b = RowVector::new(
        Arc::new(declared.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("A".into())]).unwrap(),
        ],
    )
    .unwrap();
    w.write_batch(&b).unwrap();
    let mut outcome = w.finish().unwrap();
    outcome.staged_layout = None;
    let err = commit_sink(&cfg_plain, &declared, vec![outcome]).unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");

    // 4. Ambiguous headerless CSV partial Hive partition omission fails closed.
    let ambig_root = dir.path().join("ambig_csv");
    put(&ambig_root, "p=A/q=B/part-0.csv", "1,B\n");
    let three_col = Schema::new(vec![
        Field::new("p", DataType::Utf8, true),
        Field::new("id", DataType::Int64, true),
        Field::new("q", DataType::Utf8, true),
    ]);
    let ambig_src = TextTableSource::open_locations_with_schema(
        "ambig",
        vec![ambig_root.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            has_header: Some(false),
            ..TextScanOptions::default()
        },
        three_col,
        StorageCredentials::default(),
    )
    .unwrap();
    let err = ambig_src
        .plan_morsels(ScanPlanRequest::new(None, &[], 64))
        .expect_err("ambiguous headerless CSV width must fail closed");
    assert_eq!(err.code, ErrorCode::DataCorruption, "{err}");

    // 5. Float Hive override rejects numeric overflow `1e999`, accepts explicit `inf`.
    let ovf_root = dir.path().join("float_ovf");
    put(&ovf_root, "f=1e999/part-0.csv", "id\n1\n");
    let err = TextTableSource::open_locations_with_options(
        "ovf",
        vec![ovf_root.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            column_types: BTreeMap::from([("f".to_owned(), DataType::Float64)]),
            ..TextScanOptions::default()
        },
        StorageCredentials::default(),
    )
    .err()
    .expect("1e999 float overflow Hive override must fail closed");
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");

    let inf_root = dir.path().join("float_inf");
    put(&inf_root, "f=inf/part-0.csv", "id\n1\n");
    let inf_src = TextTableSource::open_locations_with_options(
        "inf",
        vec![inf_root.to_str().unwrap().to_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            column_types: BTreeMap::from([("f".to_owned(), DataType::Float64)]),
            ..TextScanOptions::default()
        },
        StorageCredentials::default(),
    )
    .unwrap();
    let inf_rows = rows(&inf_src, &[]);
    assert_eq!(inf_rows.len(), 1);
    assert!(matches!(inf_rows[0][1], ScalarValue::Float64(v) if v.is_infinite()));
}

#[test]
fn cas_generic_protects_reserved_partition_property_and_shared_location_purge() {
    use goose_io::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY;
    use goose_ir::WriteOriginWire;
    use goose_lakehouse::FormatRegistry;
    use goose_lakehouse::PurgeOutcome;
    use goose_lakehouse::iceberg::s3_cas_catalog::GenericTableRegistration;
    use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;

    let dir = tempfile::tempdir().unwrap();
    let wh_path = dir.path().join("wh");
    std::fs::create_dir_all(&wh_path).unwrap();
    let catalog =
        S3CasCatalogAdapter::open(wh_path.to_str().unwrap(), StorageCredentials::default())
            .unwrap();
    let ns = vec!["s".to_owned()];
    catalog.create_namespace(&ns, BTreeMap::new()).unwrap();

    let tbl_dir = wh_path.join("s").join("events");
    let cfg = SinkConfig {
        format: SinkFormat::Parquet,
        partition_by: vec!["p".to_owned()],
        ..SinkConfig::new(&tbl_dir)
    };
    commit_sink(&cfg, &schema(DataType::Int64), Vec::new()).unwrap();
    append(
        &tbl_dir,
        SinkFormat::Parquet,
        &schema(DataType::Int64),
        Some(id_and_p(1, "eu")),
    )
    .unwrap();

    let bound = catalog
        .bind_generic_write(&ns, "events", tbl_dir.to_str().unwrap(), "parquet", false)
        .unwrap();

    // User WITH (...) properties cannot set reserved `goose.partition_columns`.
    let bad_props = BTreeMap::from([(
        CAS_PARTITION_COLUMNS_PROPERTY.to_owned(),
        Some("[\"id\"]".to_owned()),
    )]);
    let err = catalog
        .preflight_generic_sink(&bound, &bad_props, &WriteOriginWire::Adhoc)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");

    let ok_props = BTreeMap::from([("owner_team".to_owned(), Some("core".to_owned()))]);
    catalog
        .publish_generic_sink_with_layout(
            &bound,
            "parquet",
            tbl_dir.to_str().unwrap(),
            Some(&schema(DataType::Int64)),
            &["p".to_owned()],
            &ok_props,
            &WriteOriginWire::Adhoc,
        )
        .unwrap();

    // Direct property updates/removals cannot mutate or strip `goose.partition_columns`.
    let err = catalog
        .update_generic_table_properties_with_origin(
            &ns,
            "events",
            None,
            BTreeMap::from([(
                CAS_PARTITION_COLUMNS_PROPERTY.to_owned(),
                "[\"id\"]".to_owned(),
            )]),
            &[],
            &WriteOriginWire::Adhoc,
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");

    let err = catalog
        .update_generic_table_properties_with_origin(
            &ns,
            "events",
            None,
            BTreeMap::new(),
            &[CAS_PARTITION_COLUMNS_PROPERTY.to_owned()],
            &WriteOriginWire::Adhoc,
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");

    // Registering a second catalog alias pointing at the same warehouse directory blocks PURGE
    // until only one table owns the location.
    catalog
        .register_generic_table(
            &ns,
            "events_alias",
            GenericTableRegistration {
                format: "parquet",
                location: tbl_dir.to_str().unwrap(),
                credentials: StorageCredentials::default(),
                origin: &WriteOriginWire::Adhoc,
            },
            &FormatRegistry::default(),
        )
        .unwrap();

    let err = catalog
        .drop_generic_table_with_outcome(&ns, "events_alias", true, &WriteOriginWire::Adhoc)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
    assert!(tbl_dir.exists());

    assert_eq!(
        catalog
            .drop_generic_table_with_outcome(&ns, "events_alias", false, &WriteOriginWire::Adhoc)
            .unwrap(),
        PurgeOutcome::NotRequested
    );
    let purged = catalog
        .drop_generic_table_with_outcome(&ns, "events", true, &WriteOriginWire::Adhoc)
        .unwrap();
    assert!(matches!(purged, PurgeOutcome::Purged { files_deleted } if files_deleted >= 1));
    assert!(!tbl_dir.exists());
}
