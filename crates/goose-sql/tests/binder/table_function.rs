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

//! Table function arguments, as handed to the schema provider.

use std::cell::RefCell;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;
use goose_sql::IcebergMetadataTable;
use goose_sql::ResolvedTableSource;
use goose_sql::ScanFileFormat;
use goose_sql::SchemaProvider;
use goose_sql::SqlError;
use goose_sql::TABLE_FUNCTIONS;
use goose_sql::TableFunctionSpec;
use goose_sql::TimeTravel;
use goose_sql::sql_to_plan;

#[derive(Default)]
struct Recorder(RefCell<Vec<TableFunctionSpec>>);

impl SchemaProvider for Recorder {
    fn table_schema(&self, _: &str) -> Option<Schema> {
        None
    }

    fn resolve_table_function(
        &self,
        spec: &TableFunctionSpec,
    ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
        self.0.borrow_mut().push(spec.clone());
        let schema = Schema::new(vec![Field::new("x", DataType::Int64, true)]);
        Ok(Some(ResolvedTableSource::new("resolved", schema)))
    }
}

fn spec(sql: &str) -> TableFunctionSpec {
    let recorder = Recorder::default();
    sql_to_plan(sql, &recorder).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    let mut specs = recorder.0.into_inner();
    assert_eq!(specs.len(), 1, "{sql}");
    specs.remove(0)
}

fn error(sql: &str) -> SqlError {
    match sql_to_plan(sql, &Recorder::default()) {
        Ok(statement) => panic!("{sql}: expected an error, got {statement:?}"),
        Err(error) => (*error).clone(),
    }
}

#[test]
fn integer_ranges_accept_the_full_signed_domain() {
    for (call, inclusive, start, stop, step) in [
        ("range(3)", false, 0, 3, 1),
        ("generate_series(3)", true, 0, 3, 1),
        ("range(5, 1, -2)", false, 5, 1, -2),
        (
            "generate_series(-9223372036854775808, 9223372036854775807, 9223372036854775807)",
            true,
            i64::MIN,
            i64::MAX,
            i64::MAX,
        ),
    ] {
        assert_eq!(
            spec(&format!("SELECT * FROM {call}")),
            TableFunctionSpec::Range {
                inclusive,
                start,
                stop,
                step,
                unit: None,
            },
            "{call}"
        );
    }
}

#[test]
fn temporal_range_steps_keep_sign_and_fraction() {
    for (step, amount, unit) in [
        ("", 1, "day"),
        (", INTERVAL '1 month'", 1, "month"),
        (", -INTERVAL '12 hour'", -12, "hour"),
        (", INTERVAL -0.5 DAY", -43_200_000_000, "microsecond"),
        (", INTERVAL (0.5) DAY", 43_200_000_000, "microsecond"),
    ] {
        let sql = format!(
            "SELECT * FROM range(TIMESTAMP '1970-01-01 00:00:00', TIMESTAMP '1970-01-02 00:00:00'{step})"
        );
        assert_eq!(
            spec(&sql),
            TableFunctionSpec::Range {
                inclusive: false,
                start: 0,
                stop: 86_400_000_000,
                step: amount,
                unit: Some(unit.to_owned()),
            },
            "{sql}"
        );
    }
}

#[test]
fn range_diagnostics() {
    for (call, message) in [
        ("range()", "range() requires one to three arguments"),
        (
            "range(1, 2, 3, 4)",
            "range() requires one to three arguments",
        ),
        ("range(1, 2, 0)", "Range step must be nonzero"),
        (
            "range(1, DATE '2024-01-01')",
            "range() requires matching integer or timestamp bounds",
        ),
        (
            "range(1.5)",
            "range() requires matching integer or timestamp bounds",
        ),
        (
            "range(DATE '2024-01-01', DATE '2024-01-02', 1)",
            "Timestamp range step must be an INTERVAL",
        ),
        (
            "range(DATE '2024-01-01', DATE '2024-01-02', INTERVAL '1 month 1 day')",
            "A stride cannot mix calendar months with fixed durations",
        ),
        (
            "range(DATE '2024-01-01', DATE '2024-01-02', INTERVAL '1 day -24 hour')",
            "Range step must be nonzero",
        ),
        (
            "generate_series(-9223372036854775808::BIGINT, 9223372036854775807)",
            "generate_series() requires constant arguments",
        ),
    ] {
        let sql = format!("SELECT * FROM {call}");
        let error = error(&sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert_eq!(error.message, message, "{sql}");
    }
}

#[test]
fn csv_options_are_normalized() {
    assert_eq!(
        spec(
            "SELECT * FROM read_csv(PATH => 'f.csv', delimiter => ';', header => false,
                 null => ['NA', ''], types => {'n': 'BIGINT'}, sample_size => 10)"
        ),
        TableFunctionSpec::File {
            format: ScanFileFormat::Csv,
            location: "f.csv".to_owned(),
            time_travel: None,
            options: goose_sql::FileScanOptions {
                delimiter: Some(b';'),
                header: Some(false),
                sample_size: Some(10),
                null_strings: vec!["NA".to_owned(), String::new()],
                column_types: vec![("n".to_owned(), goose_ir::DataType::Int64)],
                ..Default::default()
            },
        }
    );
}

#[test]
fn iceberg_selectors_reach_the_provider() {
    for (call, time_travel) in [
        ("read_iceberg('p')", None),
        ("read_iceberg('p', 0)", Some(TimeTravel::SnapshotId(0))),
        (
            "read_iceberg('p', snapshot => 9223372036854775807)",
            Some(TimeTravel::SnapshotId(i64::MAX)),
        ),
        (
            "read_iceberg('p', tag => 'v1')",
            Some(TimeTravel::Tag("v1".to_owned())),
        ),
        (
            "read_iceberg('p') AT (VERSION => 4)",
            Some(TimeTravel::SnapshotId(4)),
        ),
    ] {
        assert_eq!(
            spec(&format!("SELECT * FROM {call}")),
            TableFunctionSpec::File {
                format: ScanFileFormat::Iceberg,
                location: "p".to_owned(),
                time_travel,
                options: Default::default(),
            },
            "{call}"
        );
    }
    for (call, metadata_table) in [
        (
            "iceberg_snapshots('lake.core.orders')",
            IcebergMetadataTable::Snapshots,
        ),
        ("iceberg_history('orders')", IcebergMetadataTable::History),
        (
            "iceberg_files('./warehouse/orders')",
            IcebergMetadataTable::Files,
        ),
        (
            "iceberg_manifests(target => 'lake.core.orders')",
            IcebergMetadataTable::Manifests,
        ),
        (
            "iceberg_partitions(path => 's3://bucket/orders')",
            IcebergMetadataTable::Partitions,
        ),
    ] {
        let expected_target = match metadata_table {
            IcebergMetadataTable::Snapshots | IcebergMetadataTable::Manifests => "lake.core.orders",
            IcebergMetadataTable::History => "orders",
            IcebergMetadataTable::Files => "./warehouse/orders",
            IcebergMetadataTable::Partitions => "s3://bucket/orders",
        };
        assert_eq!(
            spec(&format!("SELECT * FROM {call}")),
            TableFunctionSpec::IcebergMetadata {
                table: expected_target.to_owned(),
                metadata_table,
            },
            "{call}"
        );
    }
    assert_eq!(
        spec("SELECT * FROM iceberg_diff('p', NULL, 7)"),
        TableFunctionSpec::IcebergDiff {
            location: "p".to_owned(),
            from_snapshot_id: None,
            to_snapshot_id: Some(7),
        }
    );
    assert_eq!(
        spec("SELECT * FROM iceberg_diff(target => 'p', from_version => 2, to_version => 9)"),
        TableFunctionSpec::IcebergDiff {
            location: "p".to_owned(),
            from_snapshot_id: Some(2),
            to_snapshot_id: Some(9),
        }
    );
}

#[test]
fn table_functions_registry_ssot_and_removed_aliases() {
    for entry in TABLE_FUNCTIONS {
        let call = match entry.name {
            "range" | "generate_series" => format!("{}(3)", entry.name),
            "sample" => "sample('tpch', 'nation')".to_owned(),
            "sample_datasets" => "sample_datasets()".to_owned(),
            "sample_queries" => "sample_queries('tpch')".to_owned(),
            "iceberg_diff" => "iceberg_diff('tbl', 1, 2)".to_owned(),
            other => format!("{other}('tbl')"),
        };
        let _ = spec(&format!("SELECT * FROM {call}"));
    }

    for (removed, replacement) in [
        ("iceberg_scan('p')", "read_iceberg"),
        ("read_json('p')", "read_jsonl"),
        ("read_ndjson('p')", "read_jsonl"),
        ("iceberg_snapshot('p')", "iceberg_snapshots"),
    ] {
        let err = error(&format!("SELECT * FROM {removed}"));
        assert_eq!(err.code, ErrorCode::InvalidSql, "{removed}");
        assert!(
            err.message
                .contains(&format!("Did you mean '{replacement}'?")),
            "{removed}: {}",
            err.message
        );
    }
}

#[test]
fn metadata_suffix_lookup_hints_and_time_travel_capability_errors() {
    for (bad_ref, expected_hint) in [
        (
            "lake.core.orders.snapshots",
            "Use iceberg_snapshots('lake.core.orders')",
        ),
        ("sales.files", "Use iceberg_files('sales')"),
        ("sales.manifests", "Use iceberg_manifests('sales')"),
        ("sales.history", "Use iceberg_history('sales')"),
        ("sales.partitions", "Use iceberg_partitions('sales')"),
        ("\"orders$snapshots\"", "Use iceberg_snapshots('orders')"),
        (
            "\"lake.core.orders$files\"",
            "Use iceberg_files('lake.core.orders')",
        ),
        (
            "'./warehouse/orders$manifests'",
            "Use iceberg_manifests('./warehouse/orders')",
        ),
    ] {
        let sql = format!("SELECT * FROM {bad_ref}");
        let err = error(&sql);
        assert_eq!(err.code, ErrorCode::TableNotFound, "{sql}");
        assert!(
            err.message.contains(expected_hint),
            "{sql}: expected '{expected_hint}' in '{}'",
            err.message
        );
    }

    for (sql, expected_msg) in [
        (
            "SELECT * FROM read_parquet('p.parquet') AT (VERSION => 1)",
            "Table 'read_parquet' (format 'parquet') does not support time travel (AT)",
        ),
        (
            "SELECT * FROM read_jsonl('p.jsonl') AT (VERSION => 1)",
            "Table 'read_jsonl' (format 'jsonl') does not support time travel (AT)",
        ),
        (
            "SELECT * FROM iceberg_snapshots('orders') AT (VERSION => 1)",
            "Table 'iceberg_snapshots' (format 'table_function') does not support time travel (AT)",
        ),
        (
            "SELECT * FROM range(5) AT (VERSION => 1)",
            "Table 'range' (format 'table_function') does not support time travel (AT)",
        ),
        (
            "WITH c AS (SELECT 1 AS x) SELECT * FROM c AT (VERSION => 1)",
            "Table 'c' (format 'cte') does not support time travel (AT)",
        ),
    ] {
        let err = error(sql);
        assert_eq!(err.code, ErrorCode::InvalidSql, "{sql}");
        assert_eq!(err.message, expected_msg, "{sql}");
    }
}

#[test]
fn file_function_diagnostics() {
    for (call, message) in [
        (
            "read_csv()",
            "read_csv() requires at least one path or URI argument",
        ),
        (
            "read_csv('')",
            "read_csv() requires a non-empty path or URI string",
        ),
        (
            "read_csv('a', 'b')",
            "read_csv() received unexpected positional argument #2",
        ),
        (
            "read_csv('a', path => 'b')",
            "Duplicate read_csv() option 'uri'",
        ),
        (
            "read_csv('a', delimiter => '')",
            "'delimiter' requires a single-byte string",
        ),
        ("read_csv('a', header => 1)", "'header' requires a boolean"),
        (
            "read_csv('a', columns => {'a': 'INT', 'A': 'INT'})",
            "Duplicate column override 'A' in 'columns'",
        ),
        (
            "read_parquet('a', delimiter => ',')",
            "read_parquet() does not support named argument 'delimiter'",
        ),
        (
            "read_iceberg('a', snapshot_id => -1)",
            "read_iceberg() option 'snapshot_id' must be non-negative",
        ),
        (
            "read_iceberg('a', 1, branch => 'main')",
            "read_iceberg() cannot combine multiple Iceberg time-travel selectors",
        ),
        (
            "iceberg_diff('a', -1)",
            "iceberg_diff() option 'from_snapshot_id' must be >= 0 or NULL",
        ),
        (
            "iceberg_snapshots()",
            "iceberg_snapshots() requires at least one path or URI argument",
        ),
        (
            "iceberg_snapshots('a', 'b')",
            "iceberg_snapshots() received unexpected positional argument #2",
        ),
        (
            "iceberg_snapshots('a', bogus => 'x')",
            "iceberg_snapshots() does not support named argument 'bogus'",
        ),
        (
            "read_parqet('a')",
            "Unsupported table function 'read_parqet'. Did you mean 'read_parquet'?",
        ),
    ] {
        let sql = format!("SELECT * FROM {call}");
        assert_eq!(error(&sql).message, message, "{sql}");
    }
}
