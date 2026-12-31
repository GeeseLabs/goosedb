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
    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let db = Database::open(warehouse, DatabaseOptions::default()).unwrap();
    Arc::into_inner(LocalSql::new(&ctx, &db).unwrap()).unwrap()
}

#[test]
fn local_catalog_retains_component_names_and_invalidates_on_changes() {
    let sql = local(":memory:");
    sql.edit_workspace("use sample", &mut io::sink()).unwrap();
    let before = sql.catalog_snapshot();
    assert!(before.columns_by_table.contains_key("sample.tpch.nation"));
    assert!(!before.tables.iter().any(|name| name == "nation"));
    sql.execute("USE memory", false, &AtomicBool::new(false))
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
fn read_only_sql_verbs_preserve_catalog_cache_while_ddl_invalidates() {
    let sql = local(":memory:");
    let cancel = AtomicBool::new(false);

    sql.execute(
        "CREATE TEMP TABLE ro_items (cat VARCHAR, metric VARCHAR, val INT)",
        false,
        &cancel,
    )
    .unwrap();
    sql.execute(
        "INSERT INTO ro_items VALUES ('a', 'x', 10), ('b', 'y', 20)",
        false,
        &cancel,
    )
    .unwrap();

    let _ = sql.catalog_snapshot();
    assert!(sql.catalog.lock().is_some());

    for query in [
        "SELECT * FROM ro_items",
        "FROM ro_items LIMIT 5",
        "-- comment\nFROM ro_items",
        "/* block */ WITH cte AS (SELECT 1 AS n) SELECT * FROM cte",
        "VALUES (1, 'a'), (2, 'b')",
        "PIVOT ro_items ON metric USING SUM(val) GROUP BY cat",
        "UNPIVOT (SELECT 'a' AS cat, 1 AS x, 2 AS y) ON x, y INTO NAME k VALUE v",
        "SHOW TABLES",
        "DESCRIBE ro_items",
        "DESC ro_items",
        "EXPLAIN SELECT * FROM ro_items",
        "SUMMARIZE ro_items",
    ] {
        sql.execute(query, false, &cancel).unwrap();
        assert!(
            sql.catalog.lock().is_some(),
            "read-only query must not invalidate catalog cache: {query}"
        );
    }

    sql.execute(
        "CREATE TEMP TABLE ro_items_2 AS SELECT 1 AS n",
        false,
        &cancel,
    )
    .unwrap();
    assert!(sql.catalog.lock().is_none());

    let _ = sql.catalog_snapshot();
    assert!(sql.catalog.lock().is_some());
    sql.execute("DROP TABLE ro_items_2", false, &cancel)
        .unwrap();
    assert!(sql.catalog.lock().is_none());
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
        goose_lakehouse::workspace::CatalogSpec::IcebergRest { .. }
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
        goose_lakehouse::workspace::CatalogSpec::Directory {
            uri: dir.path().to_string_lossy().into_owned(),
            auth: None,
            read_only: true,
            limits: None,
            description: None,
        },
    );
    sql.session.apply_workspace_spec(&spec).unwrap();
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
    let spec: goose_lakehouse::workspace::WorkspaceSpec = toml::from_str(
        "version = 1\n[defaults]\ncatalog = \"demo\"\n[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
    )
    .unwrap();
    sql.session.apply_workspace_spec(&spec).unwrap();
    assert_eq!(sql.session.current_catalog().as_deref(), Some("demo"));
    assert!(!sql.edit_workspace("USE memory", &mut out).unwrap());
    sql.execute("USE memory", false, &cancel).unwrap();
    assert_eq!(sql.session.current_catalog(), None);
    assert_eq!(sql.session.workspace().defaults.catalog, None);
}

#[test]
fn csv_copy_from_lossless_types_ctas_nullable_and_goose_copy_append_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    std::fs::create_dir_all(&warehouse).unwrap();

    // 1. COPY tbl FROM './a.csv' preserves leading zeros in VARCHAR and exact DECIMAL(18, 4).
    let a_csv = dir.path().join("a.csv");
    std::fs::write(
        &a_csv,
        "zip,amount\n02139,123456789012.3456\n00501,999999999999.9999\n",
    )
    .unwrap();
    let sql = local(warehouse.to_str().unwrap());
    let cancel = AtomicBool::new(false);
    sql.execute(
        "CREATE TABLE orders (zip VARCHAR, amount DECIMAL(18, 4))",
        false,
        &cancel,
    )
    .unwrap();
    sql.execute(
        &format!("COPY orders FROM '{}'", a_csv.display()),
        false,
        &cancel,
    )
    .unwrap();
    let out = sql
        .execute(
            "SELECT zip, CAST(amount AS VARCHAR) FROM orders ORDER BY zip",
            false,
            &cancel,
        )
        .unwrap();
    let rows: Vec<_> = out
        .batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
        .collect();
    assert_eq!(
        rows,
        vec![
            vec![
                goose_ir::ScalarValue::Utf8("00501".into()),
                goose_ir::ScalarValue::Utf8("999999999999.9999".into()),
            ],
            vec![
                goose_ir::ScalarValue::Utf8("02139".into()),
                goose_ir::ScalarValue::Utf8("123456789012.3456".into()),
            ],
        ]
    );

    // 2. Direct CSV query preserves 23-digit order IDs distinctly under GROUP BY and supports
    //    `read_csv(..., columns => {...})`.
    let ids_csv = dir.path().join("ids.csv");
    std::fs::write(
        &ids_csv,
        "order_no,code,amount\n12345678901234567890123,\"01234\",10.25\n12345678901234567890124,+8613800138000,20.50\n",
    )
    .unwrap();
    let grouped = sql
        .execute(
            &format!(
                "SELECT order_no, COUNT(*) AS n FROM '{}' GROUP BY order_no ORDER BY order_no",
                ids_csv.display()
            ),
            false,
            &cancel,
        )
        .unwrap();
    let g_rows: Vec<_> = grouped
        .batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
        .collect();
    assert_eq!(g_rows.len(), 2);
    assert_eq!(
        g_rows[0][0],
        goose_ir::ScalarValue::Utf8("12345678901234567890123".into())
    );
    assert_eq!(
        g_rows[1][0],
        goose_ir::ScalarValue::Utf8("12345678901234567890124".into())
    );

    let typed = sql
        .execute(
            &format!(
                "SELECT amount FROM read_csv('{}', columns => {{'amount': 'DECIMAL(10, 2)'}}) ORDER BY amount",
                ids_csv.display()
            ),
            false,
            &cancel,
        )
        .unwrap();
    assert_eq!(
        typed.batches[0].get_row(0)[0],
        goose_ir::ScalarValue::Decimal128(1025, 10, 2)
    );

    // 3. CTAS from non-null CSV leaves columns nullable so later rows with NULL append cleanly.
    let day1 = dir.path().join("day1.csv");
    let day2 = dir.path().join("day2.csv");
    std::fs::write(&day1, "id,label\n1,alpha\n").unwrap();
    std::fs::write(&day2, "label,id\n,2\n").unwrap();
    sql.execute(
        &format!("CREATE TABLE daily AS SELECT * FROM '{}'", day1.display()),
        false,
        &cancel,
    )
    .unwrap();
    sql.execute(
        &format!(
            "INSERT INTO daily BY NAME SELECT * FROM '{}'",
            day2.display()
        ),
        false,
        &cancel,
    )
    .unwrap();
    let daily = sql
        .execute("SELECT id, label FROM daily ORDER BY id", false, &cancel)
        .unwrap();
    let d_rows: Vec<_> = daily
        .batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
        .collect();
    assert_eq!(
        d_rows,
        vec![
            vec![
                goose_ir::ScalarValue::Int64(1),
                goose_ir::ScalarValue::Utf8("alpha".into()),
            ],
            vec![
                goose_ir::ScalarValue::Int64(2),
                goose_ir::ScalarValue::Null(goose_ir::DataType::Utf8),
            ],
        ]
    );

    // 4. `INSERT INTO ... BY NAME` aligns by CSV header column name.
    let initial = dir.path().join("people_init.csv");
    let append = dir.path().join("people_reordered.csv");
    std::fs::write(&initial, "id,first,last\n1,Ada,Lovelace\n").unwrap();
    std::fs::write(&append, "id,last,first\n2,Hopper,Grace\n").unwrap();
    sql.execute(
        &format!(
            "CREATE TABLE people AS SELECT * FROM '{}'",
            initial.display()
        ),
        false,
        &cancel,
    )
    .unwrap();
    sql.execute(
        &format!(
            "INSERT INTO people BY NAME SELECT * FROM '{}'",
            append.display()
        ),
        false,
        &cancel,
    )
    .unwrap();
    let people = sql
        .execute(
            "SELECT id, first, last FROM people ORDER BY id",
            false,
            &cancel,
        )
        .unwrap();
    let p_rows: Vec<_> = people
        .batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
        .collect();
    assert_eq!(
        p_rows,
        vec![
            vec![
                goose_ir::ScalarValue::Int64(1),
                goose_ir::ScalarValue::Utf8("Ada".into()),
                goose_ir::ScalarValue::Utf8("Lovelace".into()),
            ],
            vec![
                goose_ir::ScalarValue::Int64(2),
                goose_ir::ScalarValue::Utf8("Grace".into()),
                goose_ir::ScalarValue::Utf8("Hopper".into()),
            ],
        ]
    );

    // 5. `read_csv(..., columns => {'missing': 'VARCHAR'})` fails closed on unknown column names.
    let unknown_col_err = sql
        .execute(
            &format!(
                "SELECT * FROM read_csv('{}', columns => {{'order_id': 'VARCHAR'}})",
                ids_csv.display()
            ),
            false,
            &cancel,
        )
        .err()
        .expect("unknown column override should fail");
    assert!(
        unknown_col_err.message.contains("order_id")
            && unknown_col_err.message.contains("order_no"),
        "{unknown_col_err}"
    );

    // 6. `INSERT INTO ... BY NAME SELECT * FROM './m.csv'` preserves DECIMAL(18, 2), leading-zero
    //    VARCHAR ('02139'), and trailing-zero VARCHAR ('1.10') under reordered CSV headers without
    //    float64 precision loss.
    let metrics_csv = dir.path().join("m.csv");
    std::fs::write(
        &metrics_csv,
        "amount,rate,zip\n99999999999999.99,1.10,02139\n",
    )
    .unwrap();
    sql.execute(
        "CREATE TABLE metrics (zip VARCHAR, rate VARCHAR, amount DECIMAL(18, 2))",
        false,
        &cancel,
    )
    .unwrap();
    sql.execute(
        &format!(
            "INSERT INTO metrics BY NAME SELECT * FROM '{}'",
            metrics_csv.display()
        ),
        false,
        &cancel,
    )
    .unwrap();
    let metrics = sql
        .execute(
            "SELECT zip, rate, CAST(amount AS VARCHAR) FROM metrics",
            false,
            &cancel,
        )
        .unwrap();
    let m_rows: Vec<_> = metrics
        .batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
        .collect();
    assert_eq!(
        m_rows,
        vec![vec![
            goose_ir::ScalarValue::Utf8("02139".into()),
            goose_ir::ScalarValue::Utf8("1.10".into()),
            goose_ir::ScalarValue::Utf8("99999999999999.99".into()),
        ]]
    );
}

#[test]
fn connect_cancels_inflight_remote_http_check_immediately() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    // Accept the HTTP connection and hold it open without replying so `check_connection()`
    // would otherwise block until its 45s transport timeout.
    let (addr, accepted_rx, hold_tx) = rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
        let (hold_tx, hold_rx) = std::sync::mpsc::channel::<()>();
        tokio::spawn(async move {
            if let Ok((_socket, _)) = listener.accept().await {
                let _ = accepted_tx.send(());
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = hold_rx.recv();
                })
                .await;
            }
        });
        (addr, accepted_rx, hold_tx)
    });

    let cancel = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(asyncband::event::ManualResetEvent::new());
    let cancel_bg = Arc::clone(&cancel);
    let notify_bg = Arc::clone(&notify);
    let handle = rt.handle().clone();
    let target = format!("http://{addr}");
    let (done_tx, done_rx) = std::sync::mpsc::channel();

    let join = std::thread::spawn(move || {
        let _guard = handle.enter();
        let ctx = goose_ir::GlobalContext::isolated().build();
        let res = open_connection_cancellable(&ctx, &target, &cancel_bg, &notify_bg);
        let _ = done_tx.send(res);
    });

    accepted_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("check_connection must establish HTTP connection");
    cancel.store(true, Ordering::Release);
    notify.set();

    let result = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("cancelling in-flight .connect must abort promptly instead of blocking");
    let _ = hold_tx.send(());
    join.join().unwrap();

    let err = result.expect_err("cancelled .connect must return an interrupted error");
    assert!(
        err.is_interrupted(),
        "expected interrupted error, got: {err}"
    );
}
