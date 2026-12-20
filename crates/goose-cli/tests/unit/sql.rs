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

#[test]
fn sql_use_switches_session_catalog_and_namespace_and_rejects_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let analytics = dir.path().join("analytics");
    std::fs::create_dir_all(&analytics).unwrap();
    std::fs::write(dir.path().join("root_items.csv"), "id\n10\n20\n").unwrap();
    std::fs::write(analytics.join("events.csv"), "id\n1\n2\n3\n").unwrap();

    let sql = local(":memory:");
    let mut spec = sql.session.workspace();
    spec.catalogs.insert(
        "lake".to_owned(),
        goose_io::workspace::CatalogSpec::Directory {
            uri: dir.path().to_string_lossy().into_owned(),
            auth: None,
            read_only: true,
            limits: None,
            description: None,
        },
    );
    sql.session.set_workspace(&spec).unwrap();
    let cancel = AtomicBool::new(false);

    // Initially no non-default catalog is active.
    assert_eq!(sql.session.current_catalog(), None);
    assert_eq!(sql.session.current_namespace(), None);

    // `USE lake` switches default catalog so `root_items` resolves unqualified.
    sql.execute("USE lake", false, &cancel).unwrap();
    assert_eq!(sql.session.current_catalog().as_deref(), Some("lake"));
    assert_eq!(sql.session.current_namespace(), None);
    let out = sql
        .execute("SELECT COUNT(*) FROM root_items", false, &cancel)
        .unwrap();
    assert_eq!(out.total_rows, 1);

    // `USE lake.analytics` switches both catalog and namespace so `events` resolves unqualified.
    sql.execute("USE lake.analytics", false, &cancel).unwrap();
    assert_eq!(sql.session.current_catalog().as_deref(), Some("lake"));
    assert_eq!(
        sql.session.current_namespace().as_deref(),
        Some("analytics")
    );
    let out = sql
        .execute("SELECT COUNT(*) FROM events", false, &cancel)
        .unwrap();
    assert_eq!(out.total_rows, 1);

    // `USE memory` returns to the default in-memory catalog.
    sql.execute("USE memory", false, &cancel).unwrap();
    assert_eq!(sql.session.current_catalog(), None);
    assert_eq!(sql.session.current_namespace(), None);

    // Unknown catalog returns a clear diagnostic listing available catalogs.
    let err = sql
        .execute("USE nonexistent", false, &cancel)
        .err()
        .expect("unknown catalog should fail");
    let msg = err.to_string();
    assert!(
        msg.contains("Catalog 'nonexistent' does not exist"),
        "{msg}"
    );
    assert!(msg.contains("lake"), "{msg}");
}

#[test]
fn file_warehouse_use_memory_clears_baseline_main_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    std::fs::create_dir_all(&warehouse).unwrap();
    let sql = local(warehouse.to_str().unwrap());
    let cancel = AtomicBool::new(false);

    // File-backed warehouse starts with `main` as its baseline default catalog.
    assert_eq!(sql.session.current_catalog().as_deref(), Some("main"));

    // `workspace::edit` must delegate `USE memory` so baseline `main` is actually cleared.
    let mut out = Vec::new();
    let handled = sql.edit_workspace("USE memory", &mut out).unwrap();
    assert!(!handled, "USE memory should delegate to SQL engine");
    sql.execute("USE memory", false, &cancel).unwrap();
    assert_eq!(sql.session.current_catalog(), None);
    assert_eq!(sql.session.current_namespace(), None);

    // Switching to a workspace catalog and back to `memory` clears both workspace default and
    // baseline `main`.
    let spec: goose_io::workspace::WorkspaceSpec = toml::from_str(
        "version = 1\n[defaults]\ncatalog = \"demo\"\n[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
    )
    .unwrap();
    sql.session.set_workspace(&spec).unwrap();
    assert_eq!(sql.session.current_catalog().as_deref(), Some("demo"));
    assert!(!sql.edit_workspace("USE memory", &mut out).unwrap());
    sql.execute("USE memory", false, &cancel).unwrap();
    assert_eq!(sql.session.current_catalog(), None);
    assert_eq!(sql.session.workspace().defaults.catalog, None);
}
