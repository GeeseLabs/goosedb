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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_sql::ResolvedTableSource;
use goose_sql::ScanFileFormat;
use goose_sql::SchemaProvider;
use goose_sql::SqlError;
use goose_sql::TableFunctionSpec;
use goose_sql::TimeTravel;
use goose_sql::sql_to_plan;
use goose_sql::validate_sql_syntax;

struct IcebergCatalog {
    expected: TableFunctionSpec,
}

impl SchemaProvider for IcebergCatalog {
    fn table_schema(&self, _name: &str) -> Option<Schema> {
        None
    }

    fn resolve_table_function(
        &self,
        spec: &TableFunctionSpec,
    ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
        assert_eq!(spec, &self.expected);
        Ok(Some(ResolvedTableSource::new(
            "orders",
            Schema::new(vec![Field::new("id", DataType::Int64, false)]),
        )))
    }
}

#[test]
fn iceberg_at_selectors_bind_tables_and_read_iceberg() {
    for (clause, time_travel) in [
        ("AT (VERSION => 42)", TimeTravel::SnapshotId(42)),
        (
            "AT (TIMESTAMP => TIMESTAMP '1970-01-01 00:00:01.234')",
            TimeTravel::TimestampMs(1234),
        ),
        ("AT (BRANCH => 'dev')", TimeTravel::Branch("dev".into())),
        ("AT (TAG => 'v1')", TimeTravel::Tag("v1".into())),
    ] {
        let table_catalog = IcebergCatalog {
            expected: TableFunctionSpec::IcebergSnapshot {
                table: "orders".into(),
                time_travel: time_travel.clone(),
            },
        };
        sql_to_plan(
            &format!("SELECT o.id FROM orders {clause} AS o"),
            &table_catalog,
        )
        .unwrap();

        let fn_catalog = IcebergCatalog {
            expected: TableFunctionSpec::File {
                format: ScanFileFormat::Iceberg,
                location: "./warehouse/orders".into(),
                time_travel: Some(time_travel),
                options: Default::default(),
            },
        };
        sql_to_plan(
            &format!("SELECT o.id FROM read_iceberg('./warehouse/orders') {clause} AS o"),
            &fn_catalog,
        )
        .unwrap();
    }
}

#[test]
fn time_travel_keywords_remain_identifiers_and_implicit_aliases() {
    validate_sql_syntax("SELECT system_time, system_version FROM system_time").unwrap();
    validate_sql_syntax("SELECT system_version FROM system_version").unwrap();
    validate_sql_syntax("SELECT system_time.id FROM orders system_time").unwrap();
    validate_sql_syntax("SELECT system_version.id FROM orders system_version").unwrap();
    validate_sql_syntax("SELECT at.id FROM orders at").unwrap();
}

#[test]
fn aliased_snapshot_scans_preserve_extreme_versions_and_floor_negative_times() {
    for (clause, time_travel) in [
        (
            "AT (VERSION => 9223372036854775807)",
            TimeTravel::SnapshotId(i64::MAX),
        ),
        (
            "AT (TIMESTAMP => TIMESTAMP '1969-12-31 23:59:59.999999')",
            TimeTravel::TimestampMs(-1),
        ),
    ] {
        let catalog = IcebergCatalog {
            expected: TableFunctionSpec::IcebergSnapshot {
                table: "orders".into(),
                time_travel,
            },
        };
        let from = format!("FROM orders {clause} AS o(k)");
        sql_to_plan(&format!("SELECT o.k {from}"), &catalog).unwrap();
        assert!(sql_to_plan(&format!("SELECT o.id {from}"), &catalog).is_err());
    }
}
