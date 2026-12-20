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

use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use api::sql::*;
use goose_cli::test_utils as api;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;

fn local(warehouse: &str) -> LocalSql {
    let db = Database::open(warehouse, DatabaseOptions::default()).unwrap();
    Arc::into_inner(LocalSql::new(&db).unwrap()).unwrap()
}

#[test]
fn local_catalog_retains_component_names_and_invalidates_on_changes() {
    let sql = local(":memory:");
    sql.edit_workspace("use sample", &mut io::sink()).unwrap();
    let before = sql.catalog_snapshot();
    assert!(before.columns_by_table.contains_key("sample.tpch.nation"));
    assert!(!before.tables.iter().any(|name| name == "nation"));
    sql.edit_workspace(".workspace reset", &mut io::sink())
        .unwrap();
    let output = sql
        .execute(
            r#"CREATE TEMP TABLE "literal.dot" AS SELECT 42 AS n"#,
            false,
            &AtomicBool::new(false),
        )
        .unwrap();
    assert!(output.sink_summary.is_some());
    assert!(sql.catalog.lock().is_none());
    let after = sql.catalog_snapshot();
    assert_eq!(after.columns_by_table[r#""literal.dot""#], ["n"]);
    assert_eq!(after.tables.len(), before.tables.len() + 1);
    sql.execute("SELECT 1", false, &AtomicBool::new(false))
        .unwrap();
    assert!(sql.catalog.lock().is_some());
}

#[test]
fn interrupted_submission_preserves_the_session_before_explain_or_execution() {
    let sql = local(":memory:");
    for explain in [true, false] {
        let result = sql.execute(
            "CREATE TEMP TABLE t AS SELECT 1",
            explain,
            &AtomicBool::new(true),
        );
        assert!(matches!(result, Err(error) if error.is_interrupted()));
        assert_eq!(sql.session.progress().phase, "idle");
    }
}

#[test]
fn embedded_warehouse_kind_and_explain_display() {
    let catalog = local("https://catalog.example");
    assert!(matches!(
        catalog.baseline.catalogs["main"],
        goose_io::workspace::CatalogSpec::IcebergRest { .. }
    ));
    let sql = local(":memory:");
    for mode in ["EXPLAIN", "EXPLAIN VERBOSE", "EXPLAIN ANALYZE"] {
        let query = format!("{mode} SELECT 'https://example.invalid/data?view=fixture' AS uri");
        let result = sql.execute(&query, true, &AtomicBool::new(false)).unwrap();
        assert!(result.plans.is_empty());
        let text = result.explain_text.unwrap();
        assert!(!text.contains("view=fixture"), "{text}");
    }
}
