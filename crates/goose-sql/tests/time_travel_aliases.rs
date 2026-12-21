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
use goose_sql::SchemaProvider;
use goose_sql::SqlError;
use goose_sql::TableFunctionSpec;
use goose_sql::sql_to_plan;
use goose_sql::validate_sql_syntax;

struct IcebergCatalog {
    snapshot_id: Option<i64>,
    timestamp_ms: Option<i64>,
}

impl SchemaProvider for IcebergCatalog {
    fn table_schema(&self, _name: &str) -> Option<Schema> {
        None
    }

    fn resolve_table_function(
        &self,
        spec: &TableFunctionSpec,
    ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
        assert_eq!(
            spec,
            &TableFunctionSpec::IcebergSnapshot {
                table: "orders".into(),
                snapshot_id: self.snapshot_id,
                timestamp_ms: self.timestamp_ms,
            }
        );
        Ok(Some(ResolvedTableSource::new(
            "orders",
            Schema::new(vec![Field::new("id", DataType::Int64, false)]),
        )))
    }
}

#[test]
fn iceberg_time_travel_aliases_select_the_same_snapshot() {
    for prefix in ["FOR ", ""] {
        for (clause, snapshot_id, timestamp_ms) in [
            ("SYSTEM_VERSION AS OF 42", Some(42), None),
            ("VERSION AS OF 42", Some(42), None),
            (
                "SYSTEM_TIME AS OF TIMESTAMP '1970-01-01 00:00:01.234'",
                None,
                Some(1234),
            ),
            (
                "TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:01.234'",
                None,
                Some(1234),
            ),
        ] {
            let sql = format!("SELECT o.id FROM orders {prefix}{clause} AS o");
            let catalog = IcebergCatalog {
                snapshot_id,
                timestamp_ms,
            };
            sql_to_plan(&sql, &catalog).unwrap();
        }
    }
}

#[test]
fn time_travel_keywords_remain_identifiers_and_implicit_aliases() {
    validate_sql_syntax("SELECT system_time, system_version FROM system_time").unwrap();
    validate_sql_syntax("SELECT system_version FROM system_version").unwrap();
    validate_sql_syntax("SELECT system_time.id FROM orders system_time").unwrap();
    validate_sql_syntax("SELECT system_version.id FROM orders system_version").unwrap();
}

#[test]
fn aliased_snapshot_scans_preserve_extreme_versions_and_floor_negative_times() {
    for (clause, snapshot_id, timestamp_ms) in [
        ("VERSION AS OF 9223372036854775807", Some(i64::MAX), None),
        (
            "FOR SYSTEM_VERSION AS OF 9223372036854775807",
            Some(i64::MAX),
            None,
        ),
        (
            "TIMESTAMP AS OF TIMESTAMP '1969-12-31 23:59:59.999999'",
            None,
            Some(-1),
        ),
        (
            "FOR SYSTEM_TIME AS OF TIMESTAMP '1969-12-31 23:59:59.999999'",
            None,
            Some(-1),
        ),
    ] {
        let catalog = IcebergCatalog {
            snapshot_id,
            timestamp_ms,
        };
        let from = format!("FROM orders {clause} AS o(k)");
        sql_to_plan(&format!("SELECT o.k {from}"), &catalog).unwrap();
        assert!(sql_to_plan(&format!("SELECT o.id {from}"), &catalog).is_err());
    }
}
