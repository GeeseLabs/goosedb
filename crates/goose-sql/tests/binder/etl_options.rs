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

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_sql::SchemaProvider;
use goose_sql::SqlError;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

struct OptionsCatalog {
    tables: HashMap<String, Schema>,
    custom_formats: Vec<String>,
}

impl SchemaProvider for OptionsCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.tables.get(name).cloned()
    }

    fn has_custom_format(&self, name: &str) -> bool {
        self.custom_formats.iter().any(|d| d == name)
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        Some(format!("/tmp/warehouse/{name}"))
    }
}

fn options_catalog() -> OptionsCatalog {
    let table = |cols: &[&str]| {
        Schema::new(
            cols.iter()
                .map(|c| Field::new(*c, DataType::Int64, true))
                .collect(),
        )
    };
    OptionsCatalog {
        tables: HashMap::from([
            ("part_tbl".into(), table(&["Region", "day", "DAY", "ts"])),
            (
                "col_tbl".into(),
                table(&["Mixed", "mixed", "ID", "Say \"hi\""]),
            ),
            ("plain_tbl".into(), table(&["id", "val"])),
        ]),
        custom_formats: vec!["columnar_test".into()],
    }
}

fn bind_sink(sql: &str, catalog: &OptionsCatalog) -> SinkSpec {
    match sql_to_plan(sql, catalog) {
        Ok(SqlStatement::Sink { ref spec, .. }) => (**spec).clone(),
        Ok(other) => panic!("{sql}: expected Sink, got {other:?}"),
        Err(err) => panic!("{sql}: {err}"),
    }
}

fn bind_invalid(sql: &str, catalog: &OptionsCatalog) -> SqlError {
    let err = sql_to_plan(sql, catalog).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{sql}: {err:?}");
    (*err).clone()
}

#[test]
fn copy_targets_infer_the_format_from_the_last_extension() {
    for (target, format) in [
        ("out.parquet", Some(SinkFormat::Parquet)),
        ("out.pq", Some(SinkFormat::Parquet)),
        ("out.PQ", Some(SinkFormat::Parquet)),
        ("out", None),
        ("dir/", None),
        ("dir.with.dots/out", None),
        ("archive.csv.gz", None),
        ("out.tsv", None),
        ("out.avro", None),
        ("out.json", None),
        ("out.unknown", None),
        ("x.CSV", Some(SinkFormat::Csv)),
        ("s3://bucket/x.csv?versionId=1", Some(SinkFormat::Csv)),
        ("s3://b/out.parquet/?v=1", Some(SinkFormat::Parquet)),
        ("file.csv#part", Some(SinkFormat::Csv)),
        ("x.parquet?name=y.csv", Some(SinkFormat::Parquet)),
        ("a.jsonl", Some(SinkFormat::Jsonl)),
        ("b.NDJSON", Some(SinkFormat::Jsonl)),
        ("  warehouse/db.goose/  ", Some(SinkFormat::Goose)),
    ] {
        assert_eq!(SinkFormat::infer_from_path(target), format, "{target}");
    }

    let catalog = options_catalog();
    for bad in [
        "COPY (SELECT 1 AS a) TO 'out.tsv'",
        "COPY (SELECT 1 AS a) TO 'out.avro'",
        "COPY (SELECT 1 AS a) TO 'out.json'",
        "COPY (SELECT 1 AS a) TO 'out.csv.gz'",
        "COPY (SELECT 1 AS a) TO 'out.unknown'",
        "COPY (SELECT 1 AS a) TO 'out_dir'",
    ] {
        let err = bind_invalid(bad, &catalog);
        assert!(
            err.to_string().contains("FORMAT"),
            "{bad}: unexpected error: {err}"
        );
    }
    let explicit = bind_sink(
        "COPY (SELECT 1 AS a) TO 'out.tsv' WITH (FORMAT csv)",
        &catalog,
    );
    assert_eq!(explicit.format, SinkFormat::Csv);
}

#[test]
fn goose_sinks_reject_partitions_and_other_formats_reject_goose_targets() {
    let error = |format: SinkFormat, target: &str, has_partitions: bool| {
        let error = format
            .validate_persistent_target(target, has_partitions)
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::InvalidSql);
        error.to_string()
    };
    assert_eq!(
        error(SinkFormat::Memory, "t.parquet", false),
        "Use CREATE TEMP TABLE for in-memory tables"
    );
    assert_eq!(
        error(SinkFormat::Goose, "t.goose", true),
        "PARTITION BY is unsupported for Goose tables"
    );
    assert!(error(SinkFormat::Parquet, "db/T.GOOSE", false).starts_with("A .goose target"));
    SinkFormat::Goose
        .validate_persistent_target("t.goose", false)
        .unwrap();
    SinkFormat::Goose
        .validate_persistent_target("t.parquet", false)
        .unwrap();
    SinkFormat::Parquet
        .validate_persistent_target("t.parquet", true)
        .unwrap();
    SinkFormat::Csv
        .validate_persistent_target("t.csv", false)
        .unwrap();
}

#[test]
fn partition_columns_resolve_once_with_identifier_case_rules() {
    let catalog = options_catalog();
    let spec = bind_sink(
        r#"COPY part_tbl TO '/tmp/out' WITH (FORMAT PARQUET, PARTITION_BY (region, REGION, "DAY", ts))"#,
        &catalog,
    );
    assert_eq!(spec.partition_by, ["Region", "DAY", "ts"]);

    let err = sql_to_plan(
        "COPY part_tbl TO '/tmp/out' WITH (FORMAT PARQUET, PARTITION_BY (day))",
        &catalog,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::AmbiguousColumn);
    assert_eq!(err.message, "Ambiguous PARTITION_BY column 'day'");

    let err = bind_invalid(
        r#"COPY part_tbl TO '/tmp/out' WITH (FORMAT PARQUET, PARTITION_BY ("region"))"#,
        &catalog,
    );
    assert_eq!(
        err.message,
        "PARTITION_BY column 'region' not found in query output schema [Region, day, DAY, ts]"
    );

    let typo = bind_invalid(
        "COPY part_tbl TO '/tmp/out' WITH (FORMAT PARQUET, PARTITION_BY (regin))",
        &catalog,
    );
    assert!(typo.message.contains("Did you mean 'Region'?"), "{typo}");
}

#[test]
fn scalar_options_validate_numbers_modes_and_names() {
    let catalog = options_catalog();
    let spec = bind_sink(
        "COPY plain_tbl TO '/tmp/out.goose' WITH (FORMAT GOOSE, \
         ROW_GROUP_ROWS 1024, row_group_size '4KiB', max_file_size '1MiB', \
         compression '  ZSTD ', overwrite = true)",
        &catalog,
    );
    assert_eq!(spec.options.row_group_rows, Some(1024));
    assert_eq!(spec.options.target_row_group_bytes, Some(4096));
    assert_eq!(spec.options.max_file_size_bytes, Some(1 << 20));
    assert_eq!(spec.options.compression.as_deref(), Some("zstd"));
    assert_eq!(
        bind_sink("COPY plain_tbl TO '/tmp/out.goose'", &catalog).write_mode,
        SinkWriteMode::ErrorIfExists
    );
    assert_eq!(spec.write_mode, SinkWriteMode::Overwrite);

    for (raw, mode) in [
        ("TRUE", SinkWriteMode::Overwrite),
        ("FALSE", SinkWriteMode::ErrorIfExists),
    ] {
        let spec = bind_sink(
            &format!("COPY plain_tbl TO '/tmp/out.parquet' WITH (OVERWRITE {raw})"),
            &catalog,
        );
        assert_eq!(spec.write_mode, mode, "{raw}");
    }

    let ice = bind_sink(
        "CREATE TABLE ice_out USING ICEBERG WITH (format_version = 3, 'write.format.default' = ' GOOSE ') AS SELECT id FROM plain_tbl",
        &catalog,
    );
    assert_eq!(ice.options.format_version, Some(3));
    assert_eq!(
        ice.options.iceberg_data_format,
        Some(goose_ir::IcebergDataFormat::Goose)
    );
    assert!(ice.options.format_options.is_empty());

    let csv = bind_sink(
        "COPY plain_tbl TO '/tmp/out.csv' WITH (FORMAT csv, delimiter = '|', header = false, quote = '''')",
        &catalog,
    );
    assert_eq!(
        csv.options.csv,
        goose_ir::CsvSinkOptions {
            delimiter: b'|',
            header: false,
            quote: b'\'',
        }
    );
    assert!(csv.options.format_options.is_empty());

    for (sql, expected_prefix) in [
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (header = true)",
            "Option 'header' requires FORMAT CSV",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.csv' WITH (FORMAT csv, delimiter = '|', quote = '|')",
            "CSV 'delimiter' and 'quote' cannot be the same byte",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (row_group_rows 0)",
            "Option 'row_group_rows' must be > 0",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (target_column_chunk_bytes '-5')",
            "Invalid integer for option 'target_column_chunk_bytes': '-5'",
        ),
        (
            "CREATE TABLE bad_v USING ICEBERG WITH (format_version = 4) AS SELECT id FROM plain_tbl",
            "Unsupported Iceberg format_version '4'; expected 2 or 3",
        ),
        (
            "CREATE TABLE bad_df USING ICEBERG WITH ('write.format.default' = 'orc') AS SELECT id FROM plain_tbl",
            "Unsupported Iceberg write.format.default 'orc'; expected 'parquet' or 'goose'",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (data_format 'goose')",
            "Option 'write.format.default' requires FORMAT ICEBERG",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (overwrite 'maybe')",
            "OVERWRITE expects true or false",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (write_mode 'overwrite')",
            "Unsupported COPY option 'write_mode'; use 'overwrite'",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (mode 'overwrite')",
            "Unsupported COPY option 'mode'; use 'overwrite'",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (max_file_bytes 1024)",
            "Unsupported COPY option 'max_file_bytes'; use 'max_file_size'",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (target_row_group_bytes 4096)",
            "Unsupported COPY option 'target_row_group_bytes'; use 'row_group_size'",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (stripe_rows 1024)",
            "Unsupported COPY option 'stripe_rows'; use 'row_group_rows'",
        ),
        (
            "CREATE TABLE bad_iv USING ICEBERG WITH (iceberg_version = 3) AS SELECT id FROM plain_tbl",
            "Unsupported CREATE TABLE option 'iceberg_version'; use 'format_version'",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (encoding 'plain')",
            "Table-level 'encoding'",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (compression '   ')",
            "Option 'compression' cannot be empty",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.goose' WITH (FORMAT GOOSE, TABLE 'events')",
            "Single .goose files contain one table; TABLE option is unsupported. Write separate .goose files per table",
        ),
        (
            "COPY plain_tbl TO '/tmp/out.parquet' WITH (profile 'bogus')",
            "Unsupported encoder profile 'bogus'",
        ),
    ] {
        let err = bind_invalid(sql, &catalog);
        assert!(
            err.message.starts_with(expected_prefix),
            "{sql}: expected '{expected_prefix}', got '{}'",
            err.message
        );
    }
}

#[test]
fn column_options_parse_quoted_names_and_resolve_against_the_output() {
    let catalog = options_catalog();
    let spec = bind_sink(
        r#"COPY col_tbl TO '/tmp/out.parquet' WITH (
            'encoding."Mixed"' 'PLAIN ',
            COMPRESSION.id 'Snappy',
            'encoding."Say ""hi"""' 'rle'
        )"#,
        &catalog,
    );
    let options = &spec.options.column_options;
    assert_eq!(options["Mixed"].encoding.as_deref(), Some("plain"));
    assert_eq!(options["ID"].compression.as_deref(), Some("snappy"));
    assert_eq!(options["ID"].encoding, None);
    assert_eq!(options["Say \"hi\""].encoding.as_deref(), Some("rle"));
    assert!(!options.contains_key("mixed"));

    for (sql, expected) in [
        (
            r#"COPY col_tbl TO '/tmp/out.parquet' WITH ('encoding."abc' 'plain')"#,
            "Unclosed quoted column option name",
        ),
        (
            r#"COPY col_tbl TO '/tmp/out.parquet' WITH ('encoding."a"b"' 'plain')"#,
            "Invalid quoted column option name",
        ),
        (
            "COPY col_tbl TO '/tmp/out.parquet' WITH (encoding.id '  ')",
            "Column option name and value must be nonempty",
        ),
        (
            "COPY col_tbl TO '/tmp/out.parquet' WITH (encoding.nope 'plain')",
            "Unknown column 'nope' in write options",
        ),
        (
            "COPY col_tbl TO '/tmp/out.parquet' WITH (encoding.id 'plain', encoding.ID 'rle')",
            "Duplicate column write option for 'ID'",
        ),
    ] {
        let err = bind_invalid(sql, &catalog);
        assert_eq!(err.message, expected, "{sql}");
    }

    let typo = bind_invalid(
        "COPY col_tbl TO '/tmp/out.parquet' WITH (encoding.Mixd 'plain')",
        &catalog,
    );
    assert!(typo.message.contains("Did you mean 'Mixed'?"), "{typo}");

    let ambig = sql_to_plan(
        "COPY col_tbl TO '/tmp/out.parquet' WITH (encoding.mixed 'plain')",
        &catalog,
    )
    .unwrap_err();
    assert_eq!(ambig.code, ErrorCode::AmbiguousColumn);
    assert_eq!(ambig.message, "Ambiguous column 'mixed' in write options");

    for (target, fmt) in [("/tmp/out.csv", "CSV"), ("/tmp/out.jsonl", "JSONL")] {
        let err = bind_invalid(
            &format!("COPY col_tbl TO '{target}' WITH (FORMAT {fmt}, compression.ID 'zstd')"),
            &catalog,
        );
        assert!(
            err.message
                .ends_with("does not support column ENCODING/COMPRESSION"),
            "{err}"
        );
    }
}

#[test]
fn unknown_options_fail_for_builtin_formats_and_pass_to_custom_drivers() {
    let catalog = options_catalog();
    let dup = bind_invalid(
        "COPY plain_tbl TO '/tmp/out.parquet' WITH (Marker 'x', MARKER 'y')",
        &catalog,
    );
    assert_eq!(dup.message, "Duplicate COPY option 'marker'");

    let sql = "COPY plain_tbl TO '/tmp/out.parquet' WITH (Marker 'x')";
    let err = bind_invalid(sql, &catalog);
    assert_eq!(err.message, "Unsupported COPY option 'marker'");
    assert!(err.span.is_some());

    let spec = bind_sink(
        "COPY plain_tbl TO '/tmp/out.custom' WITH (FORMAT columnar_test, Marker 'x', level '9')",
        &catalog,
    );
    assert_eq!(
        spec.options.format_options,
        BTreeMap::from([
            ("level".to_owned(), "9".to_owned()),
            ("marker".to_owned(), "x".to_owned()),
        ])
    );
}
