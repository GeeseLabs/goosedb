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

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::TenantTag;
use goose_lakehouse::test_utils::sink::lock::lock_sink_target;
use goose_lakehouse::workspace::CatalogSpec;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::SelectivityVector;

use crate::prelude::*;

fn rows(session: &Session, sql: &str) -> Vec<Vec<ScalarValue>> {
    session
        .query(sql, &[])
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .0
        .iter()
        .flat_map(|batch| (0..batch.num_rows).map(move |i| batch.get_row(i)))
        .collect()
}

#[test]
fn binding_errors_locate_the_original_script_after_parameter_substitution() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let sql = "SELECT 1;\r\n SELECT '市', $value, abs(不存在)";
    let result = session.query(
        sql,
        &[("value", ScalarValue::Utf8("long parameter value".into()))],
    );
    let err = result.err().expect("unknown column");
    let span = err.sql_error.as_ref().unwrap().span.unwrap();
    assert_eq!(&sql[span.start..span.end], "不存在");
    assert_eq!(span.line_column(sql), Some((2, 26)));
    let script = "SELECT 1;\n  SELECT CASE WHEN TRUE THEN 42 ELSE '错' END";
    let err = session
        .execute_sql_script(script)
        .err()
        .expect("incompatible case results");
    let diagnostic = err.sql_error.as_ref().unwrap();
    let span = diagnostic.span.unwrap();
    let other = diagnostic.related_span.unwrap();
    assert_eq!(&script[span.start..span.end], "'错'");
    assert_eq!(&script[other.start..other.end], "42");
}

#[test]
fn apply_workspace_enters_the_database_runtime_from_a_plain_thread() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = Arc::new(db.session(Default::default()).unwrap());
    let spec = WorkspaceSpec::parse("[catalogs.ref]\ntype='sample'\ndataset='tpch'").unwrap();
    let mounts = |spec: &WorkspaceSpec| spec.catalogs.keys().cloned().collect::<Vec<_>>();
    let expected = mounts(&spec);
    assert!(!expected.is_empty());
    assert_ne!(mounts(&session.workspace()), expected);
    let worker = session.clone();
    std::thread::spawn(move || {
        let ambient = GlobalContext::current();
        assert!(!ambient.is_isolated());
        worker.apply_workspace_spec(&spec).unwrap();
        assert!(Arc::ptr_eq(&GlobalContext::current(), &ambient));
        assert_eq!(mounts(&worker.workspace()), mounts(&spec));
        assert_eq!(rows(&worker, "SELECT 1"), [vec![ScalarValue::Int64(1)]]);
    })
    .join()
    .unwrap();
    assert_eq!(mounts(&session.workspace()), expected);
}

#[test]
fn streams_on_one_session_have_independent_lifetimes() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let mut first = session
        .query("SELECT * FROM sample.tpch.lineitem", &[])
        .unwrap();
    let cancel = first.cancel_handle();
    let next = session
        .query("SELECT $x; SELECT $x + 1", &[("x", ScalarValue::Int64(41))])
        .unwrap();
    assert!(first.next_batch().unwrap().is_some());
    cancel.cancel();
    assert_eq!(first.next_batch().unwrap_err().code, ErrorCode::Cancelled);
    drop(first);
    cancel.cancel();
    assert_eq!(session.progress().phase, "running");
    assert_eq!(
        next.collect_with_profile().unwrap().0[0].get_row(0),
        [ScalarValue::Int64(42)]
    );
}

#[test]
fn lazy_stream_pins_only_its_bound_sources() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let register = |name, value| {
        let schema = Arc::new(Schema::new(vec![Field::non_null("x", DataType::Int64)]));
        let owner = Arc::downgrade(&schema);
        let column = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(value)]).unwrap();
        session
            .register(name, [RowVector::new(schema, vec![column]).unwrap()])
            .unwrap();
        owner
    };
    let unused = register("unused", 1);
    register("bound", 2);
    let pending = session.query("SELECT x FROM bound", &[]).unwrap();
    assert!(unused.upgrade().is_some());
    register("unused", 3);
    register("bound", 4);
    assert!(unused.upgrade().is_none());
    assert_eq!(
        rows(&session, "SELECT x FROM bound"),
        [[ScalarValue::Int64(4)]]
    );
    drop(session);
    assert_eq!(
        pending.collect_with_profile().unwrap().0[0].get_row(0),
        [ScalarValue::Int64(2)]
    );
}

#[test]
fn missing_tables_suggest_visible_neighbors() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let s = db.session(Default::default()).unwrap();
    rows(&s, "CREATE TEMP TABLE receipts AS SELECT 1 AS id");
    for (sql, name, candidate, location) in [
        (
            "SELECT * FROM sample.tpch.lineite",
            "sample.tpch.lineite",
            "sample.tpch.lineitem",
            " at line 1, column 27",
        ),
        (
            "INSERT INTO receiptz VALUES (9)",
            "receiptz",
            "receipts",
            "",
        ),
        ("DROP TABLE receiptz", "receiptz", "receipts", ""),
        (
            "SELECT * FROM information_schema.columnz",
            "information_schema.columnz",
            "information_schema.columns",
            " at line 1, column 34",
        ),
    ] {
        let err = s.query(sql, &[]).err().unwrap();
        assert_eq!(err.code, ErrorCode::TableNotFound);
        assert_eq!(
            err.message,
            format!("Table '{name}' not found. Did you mean '{candidate}'?{location}")
        );
    }
    for (typo, col) in [
        ("tpch.lineite", 20),
        ("sample2.tpch.lineitem", 28),
        ("sample.tpchh.lineitem", 28),
    ] {
        let err = s
            .query(&format!("SELECT * FROM {typo}"), &[])
            .err()
            .unwrap();
        assert_eq!(
            err.message,
            format!(
                "Table '{typo}' not found. Did you mean 'sample.tpch.lineitem'? at line 1, column {col}"
            ),
            "{err}"
        );
    }
    let err = s.query("DESCRIBE receiptz", &[]).err().unwrap();
    assert!(err.message.ends_with("Did you mean 'receipts'?"));
    let err = s.query("SELECT * FROM lineitem", &[]).err().unwrap();
    assert_eq!(
        err.message,
        "Table 'lineitem' not found. Did you mean 'sample.tpch.lineitem'? at line 1, column 15"
    );
    let err = s.query("DROP TABLE nonexistent", &[]).err().unwrap();
    assert_eq!(err.message, "Table 'nonexistent' not found");
    s.set_workspace("[defaults]\ncatalog='sample.tpch'")
        .unwrap();
    let err = s.query("SELECT * FROM lineite", &[]).err().unwrap();
    assert_eq!(
        err.message,
        "Table 'lineite' not found. Did you mean 'sample.tpch.lineitem'? at line 1, column 15"
    );
}

#[test]
fn catalog_discovery_across_mounts_and_private_session_tables() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&root).unwrap();
    let ledger = root.join("ledger");
    std::fs::create_dir(&ledger).unwrap();
    let db = Database::open(ledger.to_str().unwrap(), Default::default()).unwrap();
    let s = db.session(Default::default()).unwrap();
    let folder = root.join("files");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(folder.join("orders.csv"), "id\n1\n").unwrap();
    let mut spec = s.workspace();
    spec.catalogs.insert(
        "files".into(),
        CatalogSpec::from_location(
            goose_lakehouse::mounts::MountKind::Directory,
            folder.to_string_lossy().into_owned(),
        )
        .unwrap(),
    );
    s.apply_workspace_spec(&spec).unwrap();
    let strings = |values: &[&str]| {
        values
            .iter()
            .map(|s| ScalarValue::Utf8((*s).to_string()))
            .collect::<Vec<_>>()
    };
    assert!(s.query("SHOW DATABASES", &[]).is_err());
    assert!(
        rows(&s, "SHOW CATALOGS")
            .iter()
            .any(|r| r[0] == ScalarValue::Utf8("memory".into()))
    );
    let samples = rows(&s, "SHOW SCHEMAS FROM sample");
    assert_eq!(
        samples,
        ["market", "telemetry", "tpch"].map(|ns| strings(&["sample", ns]))
    );
    assert!(rows(&s, "SHOW SCHEMAS").contains(&strings(&["main", "default"])));
    assert!(s.query("SHOW SCHEMAS IN missing", &[]).is_err());
    assert!(s.query("SHOW NAMESPACES IN missing", &[]).is_err());
    rows(&s, "CREATE TABLE posted AS SELECT 2 AS amount");
    rows(&s, "CREATE TEMP TABLE pending AS SELECT 3 AS amount");
    let names = rows(
        &s,
        "SELECT table_catalog, table_schema, table_name FROM information_schema.tables",
    );
    for expected in [
        ["main", "default", "posted"],
        ["files", "default", "orders"],
        ["memory", "default", "pending"],
        ["sample", "tpch", "nation"],
    ] {
        assert!(names.contains(&strings(&expected)), "{expected:?}");
    }
    assert!(!names.contains(&strings(&["memory", "default", "posted"])));
    let columns = rows(
        &s,
        "SELECT c.column_name, c.ordinal_position, c.data_type, c.is_nullable FROM information_schema.columns c JOIN information_schema.schemata s ON c.table_catalog = s.catalog_name AND c.table_schema = s.schema_name WHERE c.table_catalog = 'memory' AND c.table_name = 'pending' ORDER BY c.ordinal_position",
    );
    assert_eq!(columns.len(), 1);
    assert_eq!(
        &columns[0][..3],
        &[
            ScalarValue::Utf8("amount".into()),
            ScalarValue::Int64(1),
            ScalarValue::Utf8("BIGINT".into())
        ]
    );
    assert!(matches!(&columns[0][3], ScalarValue::Utf8(flag) if flag == "YES" || flag == "NO"));
    for (name, width) in [("schemata", 2), ("tables", 4), ("columns", 7)] {
        assert_eq!(
            rows(&s, &format!("DESCRIBE information_schema.{name}")).len(),
            width
        );
    }
    for sql in [
        "CREATE TEMP TABLE information_schema.foo AS SELECT 1",
        "INSERT INTO information_schema.tables SELECT 1",
        "DROP TABLE IF EXISTS INFORMATION_SCHEMA.columns",
    ] {
        let Err(err) = s.query(sql, &[]) else {
            panic!("Unexpected write: {sql}")
        };
        assert!(err.message.contains("read-only"), "{sql}: {err}");
    }
    s.set_workspace("[defaults]\ncatalog='sample.tpch'")
        .unwrap();
    let Err(error) = s.query("SELECT * FROM information_schema.missing", &[]) else {
        panic!("Unknown metadata view succeeded")
    };
    assert_eq!(error.code, ErrorCode::TableNotFound);
    rows(&s, "DROP TEMP TABLE pending");
    assert!(
        rows(
            &s,
            "SELECT table_name FROM information_schema.tables WHERE table_name = 'pending'"
        )
        .is_empty()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn embedded_sessions_share_durable_catalog_and_keep_parameters_and_temp_isolated() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let db = Database::open(":memory:", DatabaseOptions::default()).unwrap();
    let a = db.session(Default::default()).unwrap();
    let b = db.session(Default::default()).unwrap();
    let path = dir.display();
    rows(
        &a,
        &format!("CREATE TABLE saved USING PARQUET LOCATION '{path}' AS SELECT 7 AS n"),
    );
    assert_eq!(
        rows(&b, "SELECT n FROM saved"),
        vec![vec![ScalarValue::Int64(7)]]
    );
    a.execute_sql_script("CREATE TEMP TABLE tmp AS SELECT 1 AS v; SELECT v FROM tmp")
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert!(b.query("SELECT * FROM tmp", &[]).is_err());
    assert_eq!(
        rows(&a, "SELECT 1; SELECT 2"),
        vec![vec![ScalarValue::Int64(2)]]
    );
    let negative = a
        .query(
            "SELECT $n::VARCHAR, $n::BIGINT",
            &[("n", ScalarValue::Int64(i64::MIN))],
        )
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .0;
    assert_eq!(
        negative[0].get_row(0),
        [
            ScalarValue::Utf8(i64::MIN.to_string()),
            ScalarValue::Int64(i64::MIN)
        ]
    );
    let values = [
        ("s", ScalarValue::Utf8("O'Brien".into())),
        ("u", ScalarValue::UInt64(u64::MAX)),
        ("b", ScalarValue::Binary(vec![0, 255])),
    ];
    let (batches, _) = a
        .query("SELECT $s, $u, $b", &values)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert_eq!(batches[0].get_row(0), values.map(|(_, v)| v));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn read_only_sessions_confine_workspace_and_report_scan_progress() {
    let db = Database::open(":memory:", DatabaseOptions::default()).unwrap();
    let s = db
        .session(
            SessionOptions::new()
                .with_read_only(true)
                .with_tenant_id("analytics"),
        )
        .unwrap();
    assert_eq!(
        s.query("CREATE TEMP TABLE t AS SELECT 1", &[])
            .err()
            .unwrap()
            .code,
        ErrorCode::AccessDenied
    );
    for dsl in [
        r#"[catalogs.local]
type="directory"
uri="/tmp"
read_only=false"#,
        r#"secret x bearer { token = env("GOOSE_TOKEN") }"#,
        r#"secret x bearer { token = file("/tmp/token") }"#,
    ] {
        assert!(s.set_workspace(dsl).is_err());
    }
    s.query(
        "SELECT count(*) FROM sample.tpch.lineitem WHERE l_quantity > 0",
        &[],
    )
    .unwrap()
    .collect_with_profile()
    .unwrap();
    let p = s.progress();
    assert_eq!(p.phase, "succeeded");
    assert!(
        p.rows_scanned > 0 && p.bytes_scanned > 0 && p.splits_total > 0 && p.splits_done > 0,
        "{p:?}"
    );
    assert_eq!(
        db.query("SELECT 42", &[])
            .unwrap()
            .next_batch()
            .unwrap()
            .unwrap()
            .get_row(0),
        [ScalarValue::Int64(42)]
    );
}

#[test]
fn embedded_catalog_commits_concurrent_writes_and_publishes_drops() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let db = Database::open("", Default::default()).unwrap();
    let a = db.session(Default::default()).unwrap();
    let b = db.session(Default::default()).unwrap();
    rows(
        &a,
        &format!(
            "CREATE TABLE t USING PARQUET LOCATION '{}' AS SELECT 0 AS n",
            root.display()
        ),
    );
    a.set_workspace(
        r#"[catalogs.ref]
type="sample"
dataset="tpch""#,
    )
    .unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| rows(&a, "INSERT INTO t SELECT 1"));
        scope.spawn(|| rows(&b, "INSERT INTO t SELECT 2"));
    });
    assert_eq!(
        rows(&a, "SELECT SUM(n) FROM t"),
        vec![vec![ScalarValue::Int64(3)]]
    );
    drop(a.query("DROP TABLE t", &[]).unwrap());
    assert_eq!(a.progress().phase, "succeeded");
    assert!(b.query("SELECT * FROM t", &[]).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn embedded_eager_results_preserve_progress_and_literal_arguments() {
    let db = Database::open("sample://tpch", Default::default()).unwrap();
    let s = db.session(Default::default()).unwrap();
    let eager = s
        .query(
            "CREATE TEMP TABLE tmp AS SELECT n_nationkey FROM nation",
            &[],
        )
        .unwrap();
    let done = s.progress();
    assert_eq!(done.phase, "succeeded");
    assert!(
        done.rows_scanned > 0 && done.bytes_scanned > 0 && done.splits_done > 0,
        "{done:?}"
    );
    let lazy = s
        .query(
            "SELECT * FROM tmp LIMIT $n",
            &[("n", ScalarValue::Int64(1))],
        )
        .unwrap();
    drop(eager);
    assert_eq!(s.progress().phase, "running");
    assert_eq!(lazy.collect_with_profile().unwrap().0[0].num_rows, 1);
    assert!(
        s.query("SELECT $d", &[("d", ScalarValue::Decimal128(1, 3, -1))])
            .is_err()
    );
    assert!(!rows(&s, "SELECT 1").is_empty());
}

#[test]
fn remote_placement_resolves_sources_without_opening_catalogs() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    session
        .set_workspace(
            r#"[defaults]
read_only = true
[auth.sg_ro]
type="bearer"
token.literal="ro-token"
[auth.sg_alt]
type="bearer"
token.literal="alt-token"
[catalogs.prod]
type="remote"
endpoint="https://sg.example.com"
auth="sg_ro"
[catalogs.events]
type="remote"
endpoint="https://sg.example.com/"
auth="sg_ro"
[catalogs.alt_principal]
type="remote"
endpoint="https://sg.example.com"
auth="sg_alt"
[catalogs.archive]
type="remote"
endpoint="https://uk.example.com"
[catalogs.localdata]
type="directory"
uri="./private-files"
read_only=false"#,
        )
        .unwrap();
    for sql in [
        r#"WITH t AS (SELECT * FROM "prod".orders) SELECT * FROM t JOIN events.raw.x ON true"#,
        "SELECT (SELECT count(*) FROM prod.orders) WHERE EXISTS (SELECT 1 FROM events.x)",
        "SELECT 1 WHERE 2 IN (SELECT k FROM prod.orders)",
        "EXPLAIN ANALYZE SELECT * FROM (SELECT * FROM PROD.orders) t WHERE k = ?",
        "SHOW TABLES FROM prod",
        "DESCRIBE prod.orders",
        "FROM prod.orders WHERE id = $id",
    ] {
        let route = session.remote_route(sql).unwrap().unwrap();
        assert_eq!(route.endpoint, "https://sg.example.com", "{sql}");
        assert_eq!(route.auth.as_deref(), Some("sg_ro"), "{sql}");
        assert_eq!(
            WorkspaceSpec::placement_json(Some(&route)),
            r#"{"endpoint":"https://sg.example.com","auth":"sg_ro","workspace":{"version":1,"defaults":{"read_only":true},"limits":{}}}"#
        );
    }
    for sql in [
        "SELECT 'FROM prod.orders' /* JOIN prod.x */",
        "WITH prod AS (SELECT 1) SELECT * FROM prod",
        "SELECT * FROM localdata.orders",
        "SELECT * FROM sample.tpch.region",
    ] {
        assert!(session.remote_route(sql).unwrap().is_none(), "{sql}");
    }
    for (sql, reason) in [
        (
            "SELECT * FROM prod.orders JOIN archive.x ON true",
            "multiple remote",
        ),
        (
            "SELECT * FROM prod.orders JOIN alt_principal.x ON true",
            "multiple remote",
        ),
        (
            "SELECT * FROM prod.x UNION ALL SELECT * FROM localdata.x",
            "mixes local",
        ),
        (
            "SELECT * FROM prod.x JOIN 'local.csv' ON true",
            "mixes local",
        ),
        (
            "SELECT * FROM prod.x WHERE k IN (SELECT k FROM localdata.y)",
            "mixes local",
        ),
        (
            "SELECT sum(k) FILTER (WHERE EXISTS (SELECT 1 FROM prod.x)) FROM t",
            "mixes local",
        ),
        (
            "COPY (SELECT * FROM prod.orders) TO 'out.parquet'",
            "mixes local",
        ),
        ("INSERT INTO prod.orders SELECT 1", "read-only"),
        (
            "CREATE TEMP TABLE tmp AS SELECT * FROM prod.orders",
            "mixes local",
        ),
    ] {
        let err = session.remote_route(sql).unwrap_err();
        assert!(err.message.contains(reason), "{sql}: {err}");
    }
    // A raw embedded caller without a transport must not bind a different local table.
    assert!(
        session
            .query("SELECT * FROM prod.orders", &[])
            .err()
            .unwrap()
            .message
            .contains("coordinator 'https://sg.example.com'")
    );
}

#[test]
fn remote_placement_preserves_session_tables_namespace_and_previous_stream() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    rows(&session, "CREATE TEMP TABLE picks AS SELECT 7 AS id");
    session
        .set_workspace(
            r#"[defaults]
catalog="prod.sales"
[catalogs.prod]
type="remote"
endpoint="https://sg.example.com""#,
        )
        .unwrap();
    assert!(
        session
            .remote_route("SELECT * FROM picks")
            .unwrap()
            .is_none()
    );
    assert!(
        session
            .remote_route("SELECT * FROM orders JOIN picks ON true")
            .is_err()
    );
    let mut pending = session.query("SELECT * FROM picks", &[]).unwrap();
    let placement = rows(
        &session,
        "/* inspect */ EXPLAIN PLACEMENT SELECT * FROM orders WHERE id = $id",
    );
    assert_eq!(
        placement,
        [vec![ScalarValue::Utf8(
            r#"{"endpoint":"https://sg.example.com","workspace":{"version":1,"defaults":{"catalog":"prod.sales"},"limits":{}}}"#.into()
        )]]
    );
    assert_eq!(
        pending.next_batch().unwrap().unwrap().get_row(0),
        [ScalarValue::Int64(7)]
    );
    session.set_workspace("{}").unwrap();
    assert!(
        session
            .remote_route("SELECT * FROM prod.orders")
            .unwrap()
            .is_none()
    );
}

#[test]
fn remote_placement_handles_recursive_ctes_and_generator_table_functions() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    session
        .set_workspace(
            r#"[defaults]
catalog="prod.sales"
[catalogs.prod]
type="remote"
endpoint="https://sg.example.com""#,
        )
        .unwrap();
    // Recursive CTEs are self-contained and must not resolve their own name to the default remote
    // catalog.
    assert!(
        session
            .remote_route(
                "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r"
            )
            .unwrap()
            .is_none()
    );
    // Generator table functions (range / generate_series) do not touch client files and can join
    // remote catalogs.
    for sql in [
        "SELECT * FROM prod.orders JOIN range(0, 10) t(x) ON true",
        "SELECT * FROM prod.orders JOIN generate_series(1, 5) g(x) ON true",
    ] {
        let route = session.remote_route(sql).unwrap().unwrap();
        assert_eq!(route.endpoint, "https://sg.example.com", "{sql}");
    }
    // File-reading table functions remain strictly local and cannot mix with remote catalogs.
    assert!(
        session
            .remote_route(
                "SELECT * FROM prod.orders JOIN read_parquet('./local.parquet') p ON true"
            )
            .is_err()
    );
}

#[test]
fn context_sessions_preserve_the_database_tenant_and_read_only_posture() {
    let tenant = TenantTag::new("baseline", 310).unwrap();
    let ctx = SessionContext::new()
        .with_tenant(tenant.clone())
        .with_read_only(true);
    let db = Database::from_context(ctx);
    let session = db.session(Default::default()).unwrap();
    assert!(
        session
            .set_workspace(
                r#"[catalogs.local]
type="directory"
uri="/tmp"
read_only=false"#
            )
            .is_err()
    );
    assert_eq!(&session.tenant_for_test(), &tenant);
    let other = db
        .session(SessionOptions::new().with_tenant_id("analytics"))
        .unwrap();
    assert_eq!(other.tenant_for_test().id(), "analytics");
}

#[test]
fn embedded_open_validates_directory_and_cache_options() {
    for settings in [
        goose_io::CacheSettings {
            cache_dir: Some(PathBuf::new()),
            ..Default::default()
        },
        goose_io::CacheSettings {
            cache_block_bytes: 0,
            ..Default::default()
        },
    ] {
        assert!(Database::open("", DatabaseOptions::new().with_cache_settings(settings)).is_err());
    }
    let root = std::env::temp_dir();
    let db = Database::open(
        "",
        DatabaseOptions::new()
            .with_allow_local_paths(false)
            .with_allowed_local_roots(vec![root.clone()]),
    )
    .unwrap();
    assert!(
        db.baseline_location_policy_for_test()
            .local
            .check_path(&root)
            .is_err()
    );
    let db = Database::open(
        "",
        DatabaseOptions::new().with_allowed_local_roots(vec![root.clone()]),
    )
    .unwrap();
    assert!(
        db.baseline_location_policy_for_test()
            .local
            .check_path(&root)
            .is_ok()
    );
}

#[test]
fn parameter_binding_borrows_plain_statements_and_validates_names() {
    let arg = ("x", ScalarValue::Int64(42));
    let sql = "SELECT 1";
    assert!(matches!(
        bind_params_for_test(sql, &[]).unwrap(),
        std::borrow::Cow::Borrowed(_)
    ));
    assert!(matches!(
        bind_params_for_test(sql, std::slice::from_ref(&arg)).unwrap(),
        std::borrow::Cow::Borrowed(_)
    ));
    assert!(bind_params_for_test(sql, &[arg.clone(), arg]).is_err());
    assert!(bind_params_for_test(sql, &[("", ScalarValue::Int64(42))]).is_err());
    assert!(
        bind_params_for_test("SELECT $missing", &[])
            .unwrap_err()
            .to_string()
            .contains("Missing parameter")
    );
    // Colon-prefixed placeholders are no longer supported SQL parameter syntax.
    assert!(matches!(
        bind_params_for_test("SELECT :missing", &[]).unwrap(),
        std::borrow::Cow::Borrowed("SELECT :missing")
    ));
    let session = Database::open(":memory:", Default::default())
        .unwrap()
        .session(Default::default())
        .unwrap();
    assert!(session.query("SELECT 'unterminated", &[]).is_err());
    assert_eq!(
        session
            .query("SELECT 1; SELECT '$x;:x' -- $x", &[])
            .unwrap()
            .collect_with_profile()
            .unwrap()
            .0
            .iter()
            .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
            .collect::<Vec<_>>(),
        [vec![ScalarValue::Utf8("$x;:x".into())]]
    );
}

#[test]
fn table_budget_follows_catalog_changes() {
    let limit = 64 << 20;
    let db = Database::open(":memory:", Default::default()).unwrap();
    let default_session = db.session(Default::default()).unwrap();
    assert_eq!(
        default_session.remaining_table_bytes_for_test(),
        GlobalContext::current().default_memory_limit_bytes()
    );
    let s = db
        .session(SessionOptions::new().with_memory_limit_bytes(limit))
        .unwrap();
    assert_eq!(s.progress().phase, "idle");
    assert_eq!(s.remaining_table_bytes_for_test(), Some(limit));
    assert!(s.execute_sql_script(
        "CREATE TEMP TABLE kept AS SELECT * FROM sample.tpch.nation; SELECT * FROM missing_table",
    ).is_err());
    assert_eq!(s.progress().phase, "failed");
    let retained = s.remaining_table_bytes_for_test().unwrap();
    assert!(retained < limit, "{retained}");
    rows(&s, "DROP TABLE kept");
    assert_eq!(s.progress().phase, "succeeded");
    assert_eq!(s.remaining_table_bytes_for_test(), Some(limit));
    assert!(s.query("SELECT * FROM missing_table", &[]).is_err());
    assert_eq!(s.remaining_table_bytes_for_test(), Some(limit));
}

#[test]
fn writable_sessions_inherit_the_database_workspace_posture() {
    for allow_local_paths in [false, true] {
        let db = Database::open(
            ":memory:",
            DatabaseOptions::new().with_allow_local_paths(allow_local_paths),
        )
        .unwrap();
        let session = db.session(SessionOptions::default()).unwrap();
        assert_eq!(
            matches!(session.posture_for_test(), TrustPosture::TrustedHost),
            allow_local_paths
        );
        assert_eq!(rows(&session, "SELECT 1"), [vec![ScalarValue::Int64(1)]]);
    }
}

#[test]
fn instance_cache_records_parquet_hits_and_closes_on_last_handle() {
    use std::io::Read;
    use std::io::Write;
    use std::net::TcpListener;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = Database::open(
        "",
        DatabaseOptions::new()
            .with_scratch_dir(root.join("scratch"))
            .with_cache_settings(goose_io::CacheSettings {
                cache_dir: Some(root.join("scratch").join("cache")),
                // Keep the one-row fixture independent of free space on the host volume.
                cache_disk_bytes: 64 << 20,
                ..Default::default()
            }),
    )
    .unwrap();
    let global = db.global_for_test().clone();
    let stats = || {
        let _scope = global.enter();
        goose_io::caching::process_stats()
    };
    let path = root.join("data.parquet");
    let session = db.session(Default::default()).unwrap();
    rows(
        &session,
        &format!(
            "COPY (SELECT 6 AS n) TO '{}' WITH (FORMAT PARQUET)",
            path.display()
        ),
    );
    // 1. Local Parquet reads bypass the remote process object cache (no L1/L2 open or hits).
    let initial = stats().unwrap();
    for _ in 0..2 {
        assert_eq!(
            rows(
                &session,
                &format!("SELECT sum(n) FROM read_parquet('{}')", path.display())
            ),
            vec![vec![ScalarValue::Int64(6)]]
        );
    }
    let after_local = stats().unwrap();
    assert_eq!(after_local.startup_mode, "Unopened");
    assert_eq!(after_local.l1_hits, initial.l1_hits);
    assert_eq!(after_local.l2_hits, initial.l2_hits);
    assert_eq!(after_local.peak_disk_bytes, 0);

    // 2. Remote HTTP Parquet reads populate and hit the instance-scoped object cache.
    let payload = Arc::new(std::fs::read(&path).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let payload_bg = Arc::clone(&payload);
    let server = std::thread::spawn(move || {
        while !stop_bg.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut sock, _)) => {
                    let _ = sock.set_nonblocking(false);
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        continue;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let method = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().next())
                        .unwrap_or("GET");
                    let range = req.lines().find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case("range")
                            .then(|| v.trim().strip_prefix("bytes="))
                            .flatten()
                    });
                    let total = payload_bg.len();
                    if method == "HEAD" {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nAccept-Ranges: bytes\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
                        );
                        let _ = sock.write_all(hdr.as_bytes());
                    } else if let Some((s, e)) = range.and_then(|r| r.split_once('-')) {
                        let start = s.parse::<usize>().unwrap_or(0);
                        let end = e
                            .parse::<usize>()
                            .unwrap_or(total.saturating_sub(1))
                            .min(total.saturating_sub(1));
                        let slice = &payload_bg[start..=end];
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nETag: \"v1\"\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            slice.len()
                        );
                        let _ = sock.write_all(hdr.as_bytes());
                        let _ = sock.write_all(slice);
                    } else {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nAccept-Ranges: bytes\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
                        );
                        let _ = sock.write_all(hdr.as_bytes());
                        let _ = sock.write_all(&payload_bg);
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });

    let url = format!("http://{addr}/data.parquet");
    let query = || {
        assert_eq!(
            rows(
                &session,
                &format!("SELECT sum(n) FROM read_parquet('{url}')")
            ),
            vec![vec![ScalarValue::Int64(6)]]
        );
    };
    query();
    {
        let _scope = global.enter();
        goose_io::run_io(async {
            goose_io::caching::process_cache()
                .unwrap()
                .wait_for_scan_refills()
                .await;
        });
    }
    let cold = stats().unwrap();
    query();
    let warm = stats().unwrap();
    assert!(warm.l1_hits + warm.l2_hits > cold.l1_hits + cold.l2_hits);

    stop.store(true, Ordering::Relaxed);
    let _ = server.join();
    drop((session, db));
    assert!(stats().is_none());
    dir.close().unwrap();
}

#[test]
fn database_cache_lifetime_and_query_cancellation_are_instance_local() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let open = |name| {
        Database::open(
            "",
            DatabaseOptions::new()
                .with_scratch_dir(dir.join(name))
                .with_cache_settings(goose_io::CacheSettings {
                    cache_dir: Some(dir.join(name).join("cache")),
                    ..Default::default()
                }),
        )
        .unwrap()
    };
    let a = open("a");
    let b = open("b");
    let cache = |db: &Database| {
        let _scope = db.global_for_test().enter();
        goose_io::caching::process_cache().unwrap()
    };
    assert!(!Arc::ptr_eq(&cache(&a), &cache(&b)));
    let live = b.session(Default::default()).unwrap();
    let other = b.session(Default::default()).unwrap();
    drop(a);
    assert!(Arc::ptr_eq(&cache(&b), &cache(live.database_for_test())));
    drop(b);
    let mut stream = live
        .query("SELECT * FROM sample.tpch.lineitem", &[])
        .unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| live.cancel());
        scope.spawn(|| assert_eq!(rows(&other, "SELECT 42").len(), 1));
    });
    assert_eq!(stream.next_batch().unwrap_err().code, ErrorCode::Cancelled);
    assert_eq!(live.progress().phase, "cancelled");
    assert_eq!(rows(&live, "SELECT 1").len(), 1);
    assert_eq!(live.progress().phase, "succeeded");
    drop((live, other, stream));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn explicit_directory_mount_survives_restricted_workspace_updates() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("orders.csv"), "id\n7\n").unwrap();
    let db = Database::open(
        root.to_str().unwrap(),
        DatabaseOptions::new().with_allowed_local_roots(vec![root.clone()]),
    )
    .unwrap();
    let session = db.session(Default::default()).unwrap();
    assert!(matches!(
        session.posture_for_test(),
        TrustPosture::RemoteUntrusted
    ));
    session.set_workspace("[defaults]\ncatalog='main'").unwrap();
    assert_eq!(
        rows(&session, "SELECT id FROM orders"),
        [vec![ScalarValue::Int64(7)]]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn remote_placement_requires_one_writable_compute_for_the_entire_statement() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let bindings = r#"
[catalogs.prod]
type="remote"
endpoint="https://sg.example.com"
read_only=false
[catalogs.events]
type="remote"
endpoint="https://sg.example.com"
read_only=false
[catalogs.locked]
type="remote"
endpoint="https://sg.example.com"
[catalogs.archive]
type="remote"
endpoint="https://uk.example.com"
read_only=false
"#;
    session.set_workspace(bindings).unwrap();
    for sql in [
        "CREATE VIEW prod.v AS SELECT * FROM events.src",
        "DROP VIEW prod.v",
        "SHOW VIEWS FROM prod",
        "CREATE TABLE prod.t AS SELECT 1 AS id",
        "CREATE OR REPLACE TABLE prod.t AS SELECT * FROM events.src",
        "INSERT INTO prod.t SELECT * FROM events.src",
        "DROP TABLE prod.t",
        "OPTIMIZE TABLE prod.t",
        "SELECT * FROM locked.src",
    ] {
        let route = session.remote_route(sql).unwrap().unwrap();
        assert_eq!(route.endpoint, "https://sg.example.com", "{sql}");
        assert_eq!(route.workspace.defaults.read_only, None);
    }
    for (sql, reason) in [
        ("CREATE VIEW locked.v AS SELECT 1", "locked"),
        (
            "CREATE VIEW prod.v AS SELECT * FROM archive.src",
            "multiple remote",
        ),
        ("DROP TABLE locked.t", "locked"),
        ("INSERT INTO prod.t SELECT * FROM locked.src", "locked"),
        (
            "CREATE TABLE prod.t AS SELECT * FROM archive.src",
            "multiple remote",
        ),
        (
            "INSERT INTO prod.t SELECT * FROM sample.tpch.region",
            "mixes local",
        ),
        ("COPY prod.t TO 'out.parquet'", "mixes local"),
        ("COPY prod.t FROM 'in.parquet'", "mixes local"),
        ("CREATE TEMP TABLE t AS SELECT * FROM prod.t", "mixes local"),
    ] {
        let err = session.remote_route(sql).unwrap_err();
        assert!(err.message.contains(reason), "{sql}: {err}");
    }
    assert!(
        session
            .remote_route("CREATE TEMP TABLE t AS SELECT 1 AS i")
            .unwrap()
            .is_none()
    );
    session
        .set_workspace(&format!("[defaults]\nread_only=true\n{bindings}"))
        .unwrap();
    let err = session.remote_route("DROP TABLE prod.t").unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert!(err.message.contains("read-only"));
}

#[test]
fn database_open_defaults_memory_limit_to_80pct_capacity() {
    let cgroup_4g = 4usize << 30;
    let expected_4g = cgroup_4g / 100 * 80 + cgroup_4g % 100 * 80 / 100;
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(cgroup_4g))
        .build();

    let db = Database::open_for_host(&host, ":memory:", Default::default()).unwrap();
    assert_eq!(db.baseline_memory_limit_bytes_for_test(), Some(expected_4g));
    let session = db.session(Default::default()).unwrap();
    assert_eq!(session.remaining_table_bytes_for_test(), Some(expected_4g));

    let explicit = Database::open(
        ":memory:",
        DatabaseOptions::new()
            .with_host(host)
            .with_memory_limit_bytes(512 << 20),
    )
    .unwrap();
    assert_eq!(
        explicit.baseline_memory_limit_bytes_for_test(),
        Some(512 << 20)
    );

    let unbounded = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .build();
    let db_none = Database::open_for_host(&unbounded, ":memory:", Default::default()).unwrap();
    assert_eq!(db_none.baseline_memory_limit_bytes_for_test(), None);

    #[cfg(target_os = "linux")]
    {
        let bare = GlobalContext::isolated()
            .cgroup_memory_limit_bytes(None)
            .host_file("/proc/meminfo", b"MemTotal:       134217728 kB\n".to_vec())
            .build();
        let ram_128g = 128usize << 30;
        let expected_128g = ram_128g / 100 * 80 + ram_128g % 100 * 80 / 100;
        let db_bare = Database::open_for_host(&bare, ":memory:", Default::default()).unwrap();
        assert_eq!(
            db_bare.baseline_memory_limit_bytes_for_test(),
            Some(expected_128g)
        );

        let clamped = GlobalContext::isolated()
            .cgroup_memory_limit_bytes(Some(16usize << 30))
            .host_file("/proc/meminfo", b"MemTotal:       134217728 kB\n".to_vec())
            .build();
        let ram_16g = 16usize << 30;
        let expected_16g = ram_16g / 100 * 80 + ram_16g % 100 * 80 / 100;
        let db_clamped =
            Database::open(":memory:", DatabaseOptions::new().with_host(clamped)).unwrap();
        assert_eq!(
            db_clamped.baseline_memory_limit_bytes_for_test(),
            Some(expected_16g)
        );
    }
}

#[test]
fn session_and_workspace_deadlines_apply_to_each_query() {
    let clock = Arc::new(goose_ir::runtime::SimClock::default());
    let global = GlobalContext::isolated()
        .monotonic_clock(clock.clone())
        .build();
    let db = Database::open_for_host(&global, ":memory:", Default::default()).unwrap();
    for (session_ms, workspace_ms) in [(1, 10), (10, 1), (1, 1)] {
        let s = db
            .session(SessionOptions::new().with_timeout(Duration::from_millis(session_ms)))
            .unwrap();
        s.set_workspace(&format!("[limits]\ntimeout='{workspace_ms}ms'"))
            .unwrap();
        let mut stream = s.query("SELECT 1", &[]).unwrap();
        clock.advance_by(1_000_000);
        assert_eq!(stream.next_batch().unwrap_err().code, ErrorCode::Timeout);
        assert!(stream.next_batch().unwrap().is_none());
        assert_eq!(rows(&s, "SELECT 2").len(), 1);
    }
    let s = db
        .session(SessionOptions::new().with_timeout(Duration::ZERO))
        .unwrap();
    let err = s
        .query("CREATE TEMP TABLE t AS SELECT 1", &[])
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::Timeout);
}

#[test]
fn unreachable_rest_catalog_fails_creates_before_storage_publication() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let s = db.session(Default::default()).unwrap();
    s.set_workspace(
        "[catalogs.lake]\ntype='iceberg_rest'\nuri='http://127.0.0.1:1'\nread_only=false",
    )
    .unwrap();
    let path = std::env::temp_dir().join(goose_io::new_run_id());
    let location = path.display();
    for sql in [
        format!("CREATE TABLE lake.t (n BIGINT) USING ICEBERG LOCATION '{location}'"),
        format!("CREATE TABLE lake.t USING ICEBERG LOCATION '{location}' AS SELECT 1 AS n"),
    ] {
        let err = s.query(&sql, &[]).err().unwrap();
        assert_eq!(err.code, ErrorCode::Transport, "{err}");
        assert!(!path.exists());
    }
}

#[test]
fn retain_last_requires_snapshot_expiration() {
    let db = Database::open(":memory:", Default::default()).unwrap();
    for options in [
        "RETAIN_LAST 2",
        "DATA TRUE, RETAIN_LAST 1",
        "ALL TRUE, EXPIRE_SNAPSHOTS FALSE, RETAIN_LAST 5",
    ] {
        let err = db
            .query(&format!("OPTIMIZE t WITH ({options})"), &[])
            .err()
            .unwrap();
        assert_eq!(err.code, ErrorCode::InvalidSql);
        assert!(
            err.message
                .contains("RETAIN_LAST requires EXPIRE_SNAPSHOTS"),
            "{err}"
        );
    }
}

#[test]
fn first_create_reserves_the_name_before_writing_storage() {
    let root = tempfile::tempdir().unwrap();
    let first = root.path().join("first");
    let second = root.path().join("second");
    let db = Database::open("", Default::default()).unwrap();
    let a = db.session(Default::default()).unwrap();
    let b = db.session(Default::default()).unwrap();
    let create = |path: &std::path::Path| {
        format!(
            "CREATE TABLE t (n BIGINT) USING ICEBERG LOCATION '{}'",
            path.display()
        )
    };
    std::thread::scope(|scope| {
        let gate = lock_sink_target(&first).unwrap();
        let winner = scope.spawn(|| rows(&a, &create(&first)));
        let start = fastant::Instant::now();
        while a.progress().phase != "running" {
            assert!(!winner.is_finished() && start.elapsed() < Duration::from_secs(30));
            std::thread::yield_now();
        }
        let path = second.display();
        for sql in [
            create(&second),
            format!("CREATE TABLE t USING PARQUET LOCATION '{path}' AS SELECT 1 AS x"),
        ] {
            let error = b.query(&sql, &[]).err().expect("name is reserved");
            assert_eq!(error.code, ErrorCode::CasConflict);
            assert!(!second.exists());
        }
        drop(gate);
        winner.join().unwrap();
    });
    assert!(rows(&b, "SELECT n FROM t").is_empty());
    rows(&b, "DROP TABLE t");
    // The old directory still exists. A failed create must release its reservation.
    assert!(b.query(&create(&first), &[]).is_err());
    rows(&a, &create(&second));
}

#[test]
fn register_checks_non_null_fields_before_replacing_the_table() {
    let db = Database::open("", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::non_null("x", DataType::Int64)]));
    let batch = |v| RowVector::new(schema.clone(), vec![v]).unwrap();
    let values = Vector::from_scalars(
        &DataType::Int64,
        &[ScalarValue::Int64(7), ScalarValue::Null(DataType::Int64)],
    )
    .unwrap();
    let selected =
        batch(values.clone()).with_selection(SelectivityVector::from_sorted_u32_indices(2, &[0]));
    session.register("t", [selected.clone()]).unwrap();
    let dictionary = |code, mask| {
        Vector::from_dictionary(AlignedBuffer::from_slice(&[code]), values.clone(), mask).unwrap()
    };
    for invalid in [
        values.clone(),
        Vector::new_null(DataType::Int64, 1),
        dictionary(1, None),
        dictionary(0, Some(Bitmap::new_all_unset(1))),
    ] {
        let error = session
            .register("t", [selected.clone(), batch(invalid)])
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::TypeMismatch);
    }
    assert_eq!(rows(&session, "SELECT x FROM t"), [[ScalarValue::Int64(7)]]);
    session.register("t", [batch(dictionary(0, None))]).unwrap();
}

#[test]
fn concurrent_insert_and_create_or_replace_keeps_new_location() {
    let base = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&base).unwrap();
    for iter in 0..10 {
        let old_loc = base.join(format!("old_{iter}"));
        let new_loc = base.join(format!("new_{iter}"));
        let db = Database::open("", Default::default()).unwrap();
        let a = db.session(Default::default()).unwrap();
        let b = db.session(Default::default()).unwrap();
        rows(
            &a,
            &format!(
                "CREATE TABLE t USING PARQUET LOCATION '{}' AS SELECT 1 AS n",
                old_loc.display()
            ),
        );
        // Ensure both sessions have inherited the initial snapshot before racing.
        assert_eq!(
            rows(&a, "SELECT SUM(n) FROM t"),
            vec![vec![ScalarValue::Int64(1)]]
        );
        assert_eq!(
            rows(&b, "SELECT SUM(n) FROM t"),
            vec![vec![ScalarValue::Int64(1)]]
        );
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                rows(&a, "INSERT INTO t SELECT 100");
            });
            scope.spawn(|| {
                barrier.wait();
                rows(
                    &b,
                    &format!(
                        "CREATE OR REPLACE TABLE t USING PARQUET LOCATION '{}' AS SELECT 42 AS n",
                        new_loc.display()
                    ),
                );
            });
        });
        let reader = db.session(Default::default()).unwrap();
        let actual = rows(&reader, "SELECT n FROM t ORDER BY n");
        assert!(
            actual == vec![vec![ScalarValue::Int64(42)]]
                || actual == vec![vec![ScalarValue::Int64(42)], vec![ScalarValue::Int64(100)],],
            "iter {iter}: CREATE OR REPLACE at new location must not be lost (got {actual:?})"
        );
    }
    let _ = std::fs::remove_dir_all(base);
}

#[test]
fn concurrent_insert_and_drop_does_not_resurrect_table() {
    let base = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&base).unwrap();
    for iter in 0..10 {
        let loc = base.join(format!("tbl_{iter}"));
        let db = Database::open("", Default::default()).unwrap();
        let a = db.session(Default::default()).unwrap();
        let b = db.session(Default::default()).unwrap();
        rows(
            &a,
            &format!(
                "CREATE TABLE t USING PARQUET LOCATION '{}' AS SELECT 1 AS n",
                loc.display()
            ),
        );
        // Ensure both sessions have inherited the initial snapshot before racing.
        assert_eq!(
            rows(&a, "SELECT SUM(n) FROM t"),
            vec![vec![ScalarValue::Int64(1)]]
        );
        assert_eq!(
            rows(&b, "SELECT SUM(n) FROM t"),
            vec![vec![ScalarValue::Int64(1)]]
        );
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                // The INSERT may either finish before DROP or fail/race after DROP;
                // either way it must never resurrect the dropped table.
                let _ = a.query("INSERT INTO t SELECT 100", &[]);
            });
            scope.spawn(|| {
                barrier.wait();
                rows(&b, "DROP TABLE t");
            });
        });
        let reader = db.session(Default::default()).unwrap();
        assert!(
            reader.query("SELECT * FROM t", &[]).is_err(),
            "iter {iter}: non-purge DROP TABLE must not be silently dropped or resurrected"
        );
    }
    let _ = std::fs::remove_dir_all(base);
}

#[test]
fn untrusted_project_posture_confines_local_reads_and_blocks_writes_in_database_open() {
    let outer = tempfile::tempdir().unwrap();
    let project = outer.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    let inside_csv = project.join("inside.csv");
    let outside_csv = outer.path().join("outside_secret.csv");
    std::fs::write(&inside_csv, "id\n7\n").unwrap();
    std::fs::write(&outside_csv, "secret\n99\n").unwrap();

    // Workspace omits `defaults.read_only` (`None`); `UntrustedProject` must confine reads
    // to `project` and reject both outside reads and any write/COPY.
    let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(
        r#"
[tables.inside]
uri = "./inside.csv"
"#,
    )
    .unwrap();
    let db = Database::open(
        ":memory:",
        DatabaseOptions::new()
            .with_workspace_spec(spec)
            .with_trust_posture(goose_lakehouse::workspace::TrustPosture::UntrustedProject {
                root: project.clone(),
            }),
    )
    .unwrap();
    let session = db.session(SessionOptions::default()).unwrap();

    // Reading inside project root works.
    let inside_sql = format!("SELECT id FROM '{}'", inside_csv.display());
    assert_eq!(
        rows(&session, &inside_sql),
        vec![vec![ScalarValue::Int64(7)]]
    );

    // Reading outside project root via ad-hoc SQL is denied.
    let outside_sql = format!("SELECT secret FROM '{}'", outside_csv.display());
    let err = session
        .query(&outside_sql, &[])
        .err()
        .expect("UntrustedProject must deny reading files outside project root");
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");

    // Writes (COPY TO inside project) are denied because `defaults.read_only` was downgraded.
    let out_file = project.join("escape.parquet");
    let copy_sql = format!("COPY (SELECT 1 AS a) TO '{}'", out_file.display());
    let err = session
        .query(&copy_sql, &[])
        .err()
        .expect("UntrustedProject must deny writes even when defaults.read_only was omitted");
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");
    assert!(!out_file.exists());

    // Opening a local database directory inside the untrusted project root mounts `main`
    // cleanly in read-only mode (P1-4) and skips hidden/denied internal subdirs in SHOW TABLES
    // without failing the directory listing (P1-5).
    let wh_dir = project.join("warehouse");
    std::fs::create_dir_all(wh_dir.join("_goose_state")).unwrap();
    let db_wh = Database::open(
        wh_dir.to_str().unwrap(),
        DatabaseOptions::new().with_trust_posture(
            goose_lakehouse::workspace::TrustPosture::UntrustedProject {
                root: project.clone(),
            },
        ),
    )
    .unwrap();
    let wh_session = db_wh.session(SessionOptions::default()).unwrap();
    assert!(
        wh_session.query("SHOW TABLES", &[]).is_ok(),
        "SHOW TABLES must succeed in UntrustedProject local warehouse"
    );
    let err = wh_session
        .query("CREATE TABLE should_fail (id BIGINT)", &[])
        .err()
        .expect("UntrustedProject local warehouse must be read-only");
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");
}

#[test]
fn location_policy_remote_denials_survive_aliases_percent_encoding_and_workspace_override() {
    let dir = tempfile::tempdir().unwrap();
    let denied_local = dir.path().join("_goose_state");
    std::fs::create_dir_all(&denied_local).unwrap();

    let policy = goose_io::LocationPolicy::default()
        .with_denied_local_roots(vec![denied_local.clone()])
        .with_denied_remote_prefixes(vec![
            "s3://bucket/_goose_state".into(),
            "gs://gcs-bucket/_goose_state".into(),
            "az://cont@acct/_goose_state".into(),
            "https://internal.example.com/_goose_state".into(),
        ]);

    // Scheme aliases, percent-encoding, invalid escapes, HTTP default port & userinfo must
    // all fail-closed against denied remote prefixes (P0-2).
    for blocked in [
        "s3://bucket/_goose_state/job.parquet",
        "s3a://bucket/_goose_state/job.parquet",
        "s3n://bucket/%5fgoose_state/job.parquet",
        "s3://bucket/sub/..%2f_goose_state/job.parquet",
        "s3://bucket/%zz/bad.parquet",
        "gcs://gcs-bucket/_goose_state/x.parquet",
        "abfss://cont@acct.dfs.core.windows.net/_goose_state/x.parquet",
        "https://user:pass@internal.example.com:443/_goose_state/x.parquet?sig=1",
    ] {
        assert!(
            policy.check_read_path(blocked).is_err(),
            "expected denied remote URI to be blocked: {blocked}"
        );
    }
    assert!(
        policy
            .check_read_path("s3a://bucket/public/ok.parquet")
            .is_ok()
    );
    assert!(
        policy
            .check_read_path("https://internal.example.com/public/ok.parquet?sig=1")
            .is_ok()
    );

    // Applying a RemoteUntrusted workspace override (e.g. `[views.v]`) must preserve all
    // inherited coordinator denied local roots and remote prefixes (P0-1).
    let mut ctx = goose_session::SessionContext::new()
        .with_location_policy(policy)
        .with_restricted_runtime(true);
    let override_spec = goose_lakehouse::workspace::WorkspaceSpec::parse(
        r#"
[views.v]
sql = "SELECT 1 AS a"
"#,
    )
    .unwrap();
    ctx.apply_workspace(
        &override_spec,
        goose_lakehouse::workspace::TrustPosture::RemoteUntrusted,
    )
    .unwrap();
    assert!(
        ctx.location_policy()
            .check_read_path(&denied_local.join("secret.parquet").to_string_lossy())
            .is_err(),
        "RemoteUntrusted workspace override must preserve denied_local_roots"
    );
    assert!(
        ctx.location_policy()
            .check_read_path("s3a://bucket/%5fgoose_state/secret.parquet")
            .is_err(),
        "RemoteUntrusted workspace override must preserve denied_remote_prefixes"
    );
}

#[test]
fn ephemeral_sessions_release_host_and_reap_result_workers() {
    #[cfg(target_os = "linux")]
    fn live_threads() -> usize {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find_map(|line| line.strip_prefix("Threads:"))
                    .and_then(|v| v.trim().parse().ok())
            })
            .expect("read /proc/self/status Threads")
    }

    #[cfg(target_os = "linux")]
    let before = live_threads();

    // Repeated ephemeral SessionContext executions must drop their per-instance GlobalContext
    // (breaking the IoGlobalContext -> SpillGovernor host cycle) so ResultWorkers threads exit.
    for _ in 0..48 {
        let ctx = goose_session::SessionContext::with_config(
            goose_exec::ExecutionConfig::default().with_num_drivers(1),
        );
        let weak_host = Arc::downgrade(ctx.global_context());
        let db = Database::from_context(ctx.fork());
        let session = db.session(SessionOptions::default()).unwrap();
        let (batches, _) = session
            .query("SELECT * FROM (VALUES (1), (2), (3)) t(x)", &[])
            .unwrap()
            .collect_with_profile()
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(total_rows, 3);
        drop(session);
        drop(db);
        drop(ctx);
        assert!(
            weak_host.upgrade().is_none(),
            "ephemeral SessionContext leaked its GlobalContext and ResultWorkers thread"
        );
    }

    #[cfg(target_os = "linux")]
    {
        let after = live_threads();
        assert!(
            after <= before + 16,
            "ephemeral sessions leaked OS threads (before={before}, after={after})"
        );
    }
}
