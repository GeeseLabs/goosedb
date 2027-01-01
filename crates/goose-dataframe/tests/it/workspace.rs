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

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_dataframe::Database;
use goose_exec::ExecutionConfig;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_lakehouse::workspace::TrustPosture::*;
use goose_lakehouse::workspace::WorkspaceFormat;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_lakehouse::workspace::parse_str;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_sql::SchemaProvider;
use goose_vector::ScanByteBudget;

fn spec(src: &str) -> WorkspaceSpec {
    parse_str(&format!("version = 1\n{src}\n"), WorkspaceFormat::Toml).unwrap()
}

fn first(ctx: &mut SessionContext, sql: &str) -> ScalarValue {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected rows")
    };
    batches[0].get_row(0)[0].clone()
}

#[test]
fn external_files_views_and_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for i in [1, 2] {
        fs::write(
            root.join(format!("part{i}.csv")),
            format!("id|v\n{i}|text\n"),
        )
        .unwrap();
    }
    fs::write(root.join("test.json"), "{\"id\":4}\n").unwrap();
    fs::write(root.join("test.tsv"), "id\n5\n").unwrap();
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 7 AS id) TO '{}/data.parquet' WITH (FORMAT PARQUET)",
        root.display()
    ))
    .unwrap();
    let workspace = spec(
        r#"
[defaults]
catalog = "demo"

[catalogs.files]
type = "directory"
uri = "."

[catalogs.demo]
type = "sample"
dataset = "tpch"
sf = 0.01
seed = 2

[tables.pq]
uri = "data.parquet"
format = "parquet"

[tables.parts]
uri = "part*.csv"
format = { type = "csv", delimiter = "|", header = true }

[tables.listed]
uri = ["part1.csv", "part2.csv"]
format = { type = "csv", delimiter = "|" }

[tables.docs]
uri = "test.json"

[tables.tabbed]
uri = "."
format = "tsv"

[views.aggregate_v]
sql = "select sum(id) as n from detail_v"

[views.detail_v]
sql = "select id from parts union all select id from docs"

[views.region_v]
sql = "select * from region"
"#,
    );
    let db = Database::from_context(ctx);
    let session = db.session(Default::default()).unwrap();
    session
        .apply_workspace(&workspace, UntrustedProject { root: root.into() })
        .unwrap();
    assert_eq!(
        session.workspace_digest().unwrap(),
        workspace.canonical_digest()
    );
    for (sql, value) in [
        ("select id from pq", 7),
        ("select count(*) from listed", 2),
        ("select id from tabbed", 5),
        ("select id from files.test", 5),
        ("select count(*) from region_v", 5),
        ("select cast(n as bigint) from aggregate_v", 7),
        (
            "select count(*) from detail_v a join detail_v b on a.id=b.id",
            3,
        ),
        (
            "select count(*) from detail_v where id in (select id from detail_v)",
            3,
        ),
        (
            "select count(*) from information_schema.tables where table_type='VIEW'",
            3,
        ),
    ] {
        let stream = session
            .query(sql, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let SqlOutput::Rows { batches, .. } = stream.into_sql_output().unwrap() else {
            panic!()
        };
        assert_eq!(batches[0].get_row(0)[0], ScalarValue::Int64(value), "{sql}");
    }
    assert!(
        session
            .query("explain select * from aggregate_v", &[])
            .unwrap()
            .explain_text()
            .is_some()
    );
    assert!(
        session
            .query("describe aggregate_v", &[])
            .unwrap()
            .next_batch()
            .unwrap()
            .is_some()
    );
    assert!(
        session
            .catalog_metadata()
            .tables
            .contains_key(&vec!["detail_v".to_owned()])
    );
}

#[test]
fn view_validation_is_atomic_and_read_only() {
    let mut ctx = SessionContext::new();
    let valid = spec("[views.v]\nsql = 'with c as (select 3 as id) select * from c'");
    ctx.apply_workspace(&valid, TrustedHost).unwrap();
    for body in [
        "[views.a]\nsql = 'select * from b'\n[views.b]\nsql = 'select * from a'",
        "[views.v]\nsql = 'select (select count(*) from v)'",
        "[views.v]\nsql = 'select 1; drop table t'",
        "[views.v]\nsql = 'insert into t values (1)'",
        "[views.v]\nsql = 'create table t as select 1'",
        "[views.v]\nsql = 'select * from missing'",
    ] {
        assert!(
            ctx.apply_workspace(&spec(body), TrustedHost).is_err(),
            "{body}"
        );
        assert_eq!(
            ctx.workspace_digest(),
            Some(valid.canonical_digest().as_str())
        );
    }
    for sql in [
        "drop table v",
        "insert into v values(3)",
        "create or replace table v as select 1",
    ] {
        assert!(ctx.execute_etl_sql(sql).is_err(), "{sql}");
    }
    assert_eq!(first(&mut ctx, "select id from v"), ScalarValue::Int64(3));
    assert_eq!(
        first(&mut ctx, "show tables"),
        ScalarValue::Utf8("v".into())
    );
    ctx.apply_workspace(&WorkspaceSpec::default(), TrustedHost)
        .unwrap();
    assert!(ctx.execute_etl_sql("select * from v").is_err());
}

#[test]
fn posture_checked_before_credentials_or_readers() {
    let dir = tempfile::tempdir().unwrap();
    for posture in [
        RemoteUntrusted,
        UntrustedProject {
            root: dir.path().into(),
        },
    ] {
        for item in [
            "[auth.a]\ntype = 'bearer'\ntoken = { env = 'TOKEN' }",
            "[auth.a]\ntype = 'bearer'\ntoken = { file = 'missing' }",
            "[auth.a]\ntype = 'aws_chain'",
            "[catalogs.c]\ntype = 'directory'\nuri = '../outside'",
            "[tables.t]\nuri = 'file:///outside'",
            "[views.v]\nsql = \"select * from read_csv('/outside.csv')\"",
        ] {
            let mut ctx = SessionContext::new();
            let err = ctx
                .apply_workspace(&spec(item), posture.clone())
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::AccessDenied, "{item}: {err}");
        }
    }
}

#[test]
fn native_catalog_type_rejected_and_directory_goose_works() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("report.goose");
    let mut ctx = SessionContext::new();
    let rejected = format!(
        "version = 1\n[catalogs.report]\ntype = 'goose'\nuri = '{}'\nread_only = false\n",
        path.display()
    );
    assert!(parse_str(&rejected, WorkspaceFormat::Toml).is_err());

    let writer = spec(&format!(
        "[defaults]\ncatalog = 'report'\n[catalogs.report]\ntype = 'directory'\nuri = '{}'\nread_only = false",
        dir.path().display()
    ));
    ctx.apply_workspace(&writer, TrustedHost).unwrap();
    ctx.execute_etl_sql(
        "create table events(id bigint) using goose; insert into events values (4), (8)",
    )
    .unwrap();
    let reader = spec(
        "[catalogs.report]\ntype = 'directory'\nuri = '.'\n[views.totals]\nsql = 'select sum(id) as n from report.events'",
    );
    ctx.apply_workspace(
        &reader,
        UntrustedProject {
            root: dir.path().into(),
        },
    )
    .unwrap();
    assert_eq!(
        first(&mut ctx, "select n from totals"),
        ScalarValue::Int64(12)
    );
    assert!(ctx.execute_etl_sql("select * from events").is_err());
    assert!(
        ctx.execute_etl_sql("insert into report.events values (9)")
            .is_err()
    );

    // Auto-discovered UntrustedProject workspaces with read_only = false downgrade mounts to
    // read-only rather than rejecting the whole workspace.
    let writable_project = spec(
        "[defaults]\ncatalog = 'report'\nread_only = false\n[catalogs.report]\ntype = 'directory'\nuri = '.'\nread_only = false",
    );
    ctx.apply_workspace(
        &writable_project,
        UntrustedProject {
            root: dir.path().into(),
        },
    )
    .unwrap();
    assert_eq!(
        first(&mut ctx, "select sum(id) as n from report.events"),
        ScalarValue::Int64(12)
    );
    assert!(
        ctx.execute_etl_sql("insert into report.events values (10)")
            .is_err()
    );
}

#[test]
fn scan_ceiling_applies_to_view_execution() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.csv");
    fs::write(&path, format!("id\n{}", "42\n".repeat(1000))).unwrap();
    let mut ctx = SessionContext::new();
    let source = goose_lakehouse::open_any_location_for_host(
        ctx.global_context(),
        "events",
        path.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    ctx.register_table("events", source);
    ctx.apply_workspace(
        &spec("[limits]\nmax_scan = 8\n[views.v]\nsql = 'select * from events'"),
        TrustedHost,
    )
    .unwrap();
    let sql = "select * from v";
    let logical = ctx.query_logical_plan(sql).unwrap();
    let physical = ctx.physical_query_plan(&logical).unwrap();
    let caller = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(5000));
    let scope = caller.enter();
    for err in [
        ctx.execute_etl_sql(sql).unwrap_err(),
        ctx.execute_logical_plan(logical).unwrap_err(),
        ctx.execute_physical(&physical).unwrap_err(),
    ] {
        assert!(err.message.contains("max_scan_bytes 8"), "{err:?}");
    }
    assert_eq!(ScanByteBudget::current().remaining(), Some(5000));
    drop(scope);
    ctx.apply_workspace(&WorkspaceSpec::default(), TrustedHost)
        .unwrap();
    assert_eq!(
        first(&mut ctx, "select id from events"),
        ScalarValue::Int64(42)
    );
}

#[cfg(unix)]
#[test]
fn project_rejects_symlinks_outside_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("project");
    fs::create_dir(&root).unwrap();
    fs::write(dir.path().join("private.csv"), "id\n1\n").unwrap();
    std::os::unix::fs::symlink(dir.path(), root.join("escape")).unwrap();
    let mut ctx = SessionContext::new();
    for uri in ["escape/private.csv", "escape/*.csv"] {
        let workspace = spec(&format!("[tables.events]\nuri = '{uri}'"));
        let err = ctx
            .apply_workspace(&workspace, UntrustedProject { root: root.clone() })
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");
    }
}

fn register_row(ctx: &mut SessionContext, name: &str, sql: &str) {
    let SqlOutput::Rows {
        schema, batches, ..
    } = ctx.execute_etl_sql(sql).unwrap()
    else {
        panic!("expected rows")
    };
    ctx.register_memory(name, schema, batches);
}

#[test]
fn cached_views_follow_reordered_columns_and_reject_incompatible_schemas() {
    let mut ctx = SessionContext::new();
    register_row(&mut ctx, "t", "SELECT 1 AS a, 2 AS b");
    ctx.apply_workspace(
        &spec("[views.v]\nsql = 'SELECT a FROM t'\n[views.report]\nsql = 'SELECT a FROM v'"),
        TrustedHost,
    )
    .unwrap();

    register_row(&mut ctx, "t", "SELECT 20 AS b, 10 AS a");
    assert_eq!(first(&mut ctx, "SELECT a FROM v"), ScalarValue::Int64(10));
    assert_eq!(
        first(&mut ctx, "SELECT a FROM report"),
        ScalarValue::Int64(10)
    );
    for replacement in ["SELECT 20 AS b", "SELECT 'changed' AS a, 20 AS b"] {
        register_row(&mut ctx, "t", replacement);
        for query in [
            "SELECT a FROM v",
            "SELECT a FROM report",
            "SELECT (SELECT a FROM report)",
        ] {
            let err = ctx.execute_etl_sql(query).unwrap_err();
            assert_eq!(err.code, ErrorCode::TypeMismatch, "{replacement}: {err}");
            assert!(err.message.contains("schema changed"), "{err}");
        }
    }
    register_row(&mut ctx, "t", "SELECT 30 AS a, 40 AS b");
    assert_eq!(
        first(&mut ctx, "SELECT a FROM report"),
        ScalarValue::Int64(30)
    );
}

fn events_workspace(dir: &Path) -> WorkspaceSpec {
    let path = dir.join("events.csv");
    fs::write(&path, "id\n42\n").unwrap();
    spec(&format!(
        "[defaults]\nread_only = false\n[tables.events]\nuri = '{}'\n[views.report]\nsql = 'SELECT id FROM events'",
        path.display()
    ))
}

#[test]
fn workspace_cleanup_preserves_independent_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&events_workspace(dir.path()), TrustedHost)
        .unwrap();
    assert!(ctx.external_locations("events").is_some());
    register_row(&mut ctx, "events", "SELECT 77 AS id");
    assert!(ctx.external_locations("events").is_none());
    assert!(ctx.registered_table_location("events").is_none());
    let replacement = ctx.catalog()["events"].clone();

    ctx.apply_workspace(&WorkspaceSpec::default(), TrustedHost)
        .unwrap();
    assert!(Arc::ptr_eq(&replacement, &ctx.catalog()["events"]));
    assert_eq!(
        first(&mut ctx, "SELECT id FROM events"),
        ScalarValue::Int64(77)
    );
    assert!(ctx.view_schema("report").is_none());
}

#[test]
fn snapshot_restores_external_sources_and_dependent_views() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&events_workspace(dir.path()), TrustedHost)
        .unwrap();
    let mut restored = SessionContext::new().with_runtime_context(ctx.runtime_context());
    assert_eq!(restored.workspace_digest(), ctx.workspace_digest());
    assert_eq!(
        restored.external_locations("events"),
        ctx.external_locations("events")
    );
    assert!(Arc::ptr_eq(
        &restored.catalog()["events"],
        &ctx.catalog()["events"]
    ));
    ctx.apply_workspace(&WorkspaceSpec::default(), TrustedHost)
        .unwrap();
    assert_eq!(
        first(&mut restored, "SELECT id FROM report"),
        ScalarValue::Int64(42)
    );
    restored
        .apply_workspace(&WorkspaceSpec::default(), TrustedHost)
        .unwrap();
    assert!(!restored.catalog().contains_key("events"));
}

#[test]
fn failed_second_external_registration_rolls_back_the_whole_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    register_row(&mut ctx, "local_data", "SELECT 9 AS x");
    let original = events_workspace(dir.path());
    ctx.apply_workspace(&original, TrustedHost).unwrap();
    let catalog = ctx.catalog().clone();
    let report_schema = ctx.view_schema("report").unwrap().clone();
    fs::write(dir.path().join("broken.parquet"), b"bad").unwrap();
    let replacement = spec(&format!(
        r#"
[defaults]
read_only = true

[tables.first_table]
uri = '{0}/events.csv'

[tables.second_table]
uri = '{0}/broken.parquet'
"#,
        dir.path().display()
    ));
    let err = ctx.apply_workspace(&replacement, TrustedHost).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption, "{err}");
    assert_eq!(ctx.catalog().len(), catalog.len());
    for (name, source) in catalog {
        assert_eq!(ctx.catalog()[&name].schema(), source.schema());
        assert!(Arc::ptr_eq(&ctx.catalog()[&name], &source));
    }
    assert_eq!(ctx.view_schema("report"), Some(&report_schema));
    assert!(!ctx.is_read_only());
    assert_eq!(
        ctx.workspace_digest(),
        Some(original.canonical_digest().as_str())
    );
    assert_eq!(
        first(&mut ctx, "SELECT id FROM report"),
        ScalarValue::Int64(42)
    );
}

#[test]
fn view_order_uses_sql_identifier_resolution() {
    let mut ctx = SessionContext::new();
    for (name, reference) in [("Base", "Base"), ("Base", r#""Base""#), ("base", "BASE")] {
        let workspace = spec(&format!(
            "[views.{name}]\nsql = 'SELECT 1 AS id'\n[views.report]\nsql = 'SELECT id FROM {reference}'"
        ));
        ctx.apply_workspace(&workspace, TrustedHost).unwrap();
        assert_eq!(
            first(&mut ctx, "SELECT id FROM report"),
            ScalarValue::Int64(1)
        );
    }
    let quoted = spec(
        "[views.base]\nsql = 'SELECT 1 AS id'\n[views.report]\nsql = 'SELECT id FROM \"Base\"'",
    );
    assert_eq!(
        ctx.apply_workspace(&quoted, TrustedHost).unwrap_err().code,
        ErrorCode::TableNotFound
    );

    // Exact registered names win over folded names, even in a potential self-reference.
    register_row(&mut ctx, "Base", "SELECT 2 AS id");
    ctx.apply_workspace(
        &spec("[views.base]\nsql = 'SELECT id FROM Base'"),
        TrustedHost,
    )
    .unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT id FROM base"),
        ScalarValue::Int64(2)
    );
}

#[test]
fn view_only_workspace_lists_the_visible_memory_schema() {
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&spec("[views.answer]\nsql = 'SELECT 42 AS n'"), TrustedHost)
        .unwrap();
    let schemata = "SELECT count(*) FROM information_schema.schemata WHERE catalog_name='memory' AND schema_name='default'";
    let tables = "SELECT count(*) FROM information_schema.tables WHERE table_catalog='memory' AND table_schema='default' AND table_name='answer'";
    for sql in [schemata, tables] {
        assert_eq!(first(&mut ctx, sql), ScalarValue::Int64(1));
    }
    ctx.set_catalog_filter(|name, _, _, _| name != "answer");
    for sql in [schemata, tables] {
        assert_eq!(first(&mut ctx, sql), ScalarValue::Int64(0));
    }
}

#[test]
fn text_compression_requires_automatic_detection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.csv");
    fs::write(&path, "id\n42\n").unwrap();
    let mut ctx = SessionContext::new();
    for format in ["csv", "tsv", "jsonl"] {
        for mode in ["none", "gzip", "zstd"] {
            let workspace = spec(&format!(
                "[tables.events]\nuri = '{}'\nformat = {{ type = '{format}', compression = '{mode}' }}",
                path.display()
            ));
            let err = ctx.apply_workspace(&workspace, TrustedHost).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidSql);
            assert!(err.message.contains("compression"), "{err}");
        }
    }
    for option in ["", ", compression = 'auto'"] {
        let workspace = spec(&format!(
            "[tables.events]\nuri = '{}'\nformat = {{ type = 'csv'{option} }}",
            path.display()
        ));
        ctx.apply_workspace(&workspace, TrustedHost).unwrap();
        assert_eq!(
            first(&mut ctx, "SELECT id FROM events"),
            ScalarValue::Int64(42)
        );
    }
}

#[test]
fn workspace_views_share_each_statement_clock_across_utc_midnight() {
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(
        &spec(
            r#"
[views.stamp]
sql = 'SELECT CURRENT_TIMESTAMP AS ts, CURRENT_DATE AS d, NOW() AS n'
[views.anonymous]
sql = 'SELECT NOW()'
[views.nested]
sql = 'SELECT ts, d, n, CURRENT_TIMESTAMP AS nested_ts FROM stamp'
"#,
        ),
        TrustedHost,
    )
    .unwrap();

    for (micros, day) in [(86_399_999_999, 0), (86_400_000_001, 1)] {
        ctx = ctx.with_global_context(
            GlobalContext::builder_from_host()
                .fixed_time(UNIX_EPOCH + Duration::from_micros(micros))
                .build(),
        );
        let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(
            "SELECT s.ts, s.d, s.n, v.ts, v.d, v.n, v.nested_ts, CURRENT_TIMESTAMP, CURRENT_DATE, a.*
             FROM stamp s CROSS JOIN nested v CROSS JOIN anonymous a"
        ).unwrap() else { panic!("expected rows") };
        let ts = ScalarValue::TimestampMicros(micros as i64);
        let date = ScalarValue::Date32(day);
        assert_eq!(
            batches[0].get_row(0),
            vec![
                ts.clone(),
                date.clone(),
                ts.clone(),
                ts.clone(),
                date.clone(),
                ts.clone(),
                ts.clone(),
                ts.clone(),
                date,
                ts
            ]
        );
    }
}

#[test]
fn removing_directory_only_cleans_up_its_own_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("independent.parquet");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 17 AS id) TO '{}' WITH (FORMAT PARQUET)",
        path.display()
    ))
    .unwrap();
    let mut workspace = events_workspace(dir.path());
    workspace.catalogs = spec(&format!(
        "[catalogs.files]\ntype = 'directory'\nuri = '{}'\nread_only = false",
        dir.path().display()
    ))
    .catalogs;
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    ctx.execute_etl_sql("CREATE TABLE files.written USING PARQUET AS SELECT 1 AS id")
        .unwrap();
    assert!(ctx.catalog().contains_key("files.written"));
    ctx.register_parquet("events", vec![path.clone()]).unwrap();
    let source = ctx.catalog()["events"].clone();
    let target = ctx.sink_target("events").unwrap();
    assert_eq!(target.path, path.to_str().unwrap());
    ctx.apply_workspace(&WorkspaceSpec::default(), TrustedHost)
        .unwrap();
    assert!(!ctx.catalog().contains_key("files.written"));
    assert!(Arc::ptr_eq(&source, &ctx.catalog()["events"]));
    assert_eq!(ctx.sink_target("events"), Some(target));
    assert_eq!(
        first(&mut ctx, "SELECT id FROM events"),
        ScalarValue::Int64(17)
    );
}

#[test]
fn sample_procedure_cannot_bypass_workspace_view_dependencies() {
    let workspace = spec(
        r#"
[views.lineitem]
sql = 'SELECT * FROM sample.tpch.lineitem WHERE FALSE'
[views.report]
sql = "CALL sample_query('tpch', 1)"
"#,
    );
    let mut ctx = SessionContext::new();
    for error in [
        ctx.validate_workspace(&workspace, &TrustedHost)
            .unwrap_err(),
        ctx.apply_workspace(&workspace, TrustedHost).unwrap_err(),
    ] {
        assert_eq!(error.code, ErrorCode::InvalidSql);
        assert!(
            error.message.contains("views.report.sql") && error.message.contains("CALL"),
            "{error}"
        );
    }
}

#[test]
fn mounted_exact_spelling_precedes_folded_view() {
    let workspace = spec(
        r#"
[defaults]
catalog = "demo"
[catalogs.demo]
type = "sample"
dataset = "tpch"
[views.region]
sql = "SELECT count(*) AS n FROM REGION"
"#,
    );
    let mut ctx = SessionContext::new();
    ctx.validate_workspace(&workspace, &TrustedHost).unwrap();
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT n FROM region"),
        ScalarValue::Int64(5)
    );
}

#[test]
fn registered_table_shadows_view_until_unregistered() {
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(
        &spec("[views.v]\nsql = 'SELECT 1 AS id'\n[views.report]\nsql = 'SELECT id FROM v'"),
        TrustedHost,
    )
    .unwrap();
    let snapshot = ctx.runtime_context();
    for mut session in [ctx, SessionContext::new()] {
        register_row(&mut session, "v", "SELECT 42 AS id");
        session = session.with_runtime_context(snapshot.clone());
        assert!(session.view_schema("v").is_none());
        assert_eq!(
            first(&mut session, "SELECT id FROM v"),
            ScalarValue::Int64(42)
        );
        assert_eq!(
            first(&mut session, "SELECT id FROM report"),
            ScalarValue::Int64(42)
        );
        let SqlOutput::Rows { batches, .. } = session.execute_etl_sql("SHOW TABLES").unwrap()
        else {
            panic!("expected rows")
        };
        assert_eq!(batches[0].num_rows, 2);
        assert_eq!(batches[0].get_row(1)[0], ScalarValue::Utf8("v".into()));
        assert_eq!(
            batches[0].get_row(1)[1],
            ScalarValue::Utf8("default".into())
        );
        let metadata = "SELECT table_type FROM information_schema.tables WHERE table_name='v'";
        assert_eq!(
            first(&mut session, metadata),
            ScalarValue::Utf8("BASE TABLE".into())
        );
        session.unregister_table("v");
        assert_eq!(
            first(&mut session, metadata),
            ScalarValue::Utf8("VIEW".into())
        );
        assert_eq!(
            first(&mut session, "SELECT id FROM report"),
            ScalarValue::Int64(1)
        );
    }
}

#[test]
fn view_errors_identify_the_declaration_and_use_view_relative_locations() {
    let mut ctx = SessionContext::new();
    for (sql, parse) in [
        ("SELECT 1,\n  FROM", true),
        ("SELECT 1,\n  \"未知\" FROM good", false),
    ] {
        let mut workspace =
            spec("[views.good]\nsql = 'SELECT 1 AS id'\n[views.\"报表\"]\nsql = 'SELECT 1'");
        workspace.views.get_mut("报表").unwrap().sql = sql.into();
        let check = ctx.validate_workspace(&workspace, &TrustedHost);
        if parse {
            assert!(check.unwrap_err().message.contains("views.报表.sql"));
        } else {
            check.unwrap();
        }
        let err = ctx.apply_workspace(&workspace, TrustedHost).unwrap_err();
        assert!(
            err.message.contains("views.报表.sql") && err.message.contains("line 2, column"),
            "{err}"
        );
        assert!(err.sql_error.is_none());
    }
}

fn session_value(session: &goose_dataframe::Session, sql: &str) -> ScalarValue {
    let SqlOutput::Rows { batches, .. } =
        session.query(sql, &[]).unwrap().into_sql_output().unwrap()
    else {
        panic!("expected rows")
    };
    batches[0].get_row(0)[0].clone()
}

fn directory_workspace(path: &Path) -> WorkspaceSpec {
    spec(&format!(
        "[catalogs.files]\ntype = 'directory'\nuri = '{}'\nread_only = false",
        path.display()
    ))
}

#[test]
fn shared_refresh_keeps_replaced_external_tables_out_of_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    register_row(&mut ctx, "independent", "SELECT 9 AS id");
    ctx.apply_workspace(&events_workspace(dir.path()), TrustedHost)
        .unwrap();
    let db = Database::from_context(ctx);
    let inherited = db.session(Default::default()).unwrap();
    for view in [true, false] {
        let session = db.session(Default::default()).unwrap();
        let replacement = if view {
            spec("[views.events]\nsql = 'SELECT 7 AS id'")
        } else {
            WorkspaceSpec::default()
        };
        session.apply_workspace(&replacement, TrustedHost).unwrap();
        for i in 0..2 {
            // A local catalog mutation forces another synchronization.
            session
                .query(
                    &format!("CREATE TEMP TABLE local_{i} AS SELECT 1 AS n"),
                    &[],
                )
                .unwrap();
            let metadata = session.catalog_metadata();
            assert_eq!(metadata.tables.contains_key(&vec!["events".into()]), view);
            assert_eq!(
                session_value(&session, "SELECT id FROM independent"),
                ScalarValue::Int64(9)
            );
            if view {
                assert_eq!(
                    session_value(&session, "SELECT id FROM events"),
                    ScalarValue::Int64(7)
                );
                assert_eq!(
                    session_value(
                        &session,
                        "SELECT table_type FROM information_schema.tables WHERE table_name='events'"
                    ),
                    ScalarValue::Utf8("VIEW".into())
                );
            } else {
                assert!(session.query("SELECT * FROM events", &[]).is_err());
            }
        }
    }
    assert_eq!(
        session_value(&inherited, "SELECT id FROM events"),
        ScalarValue::Int64(42)
    );
}

#[test]
fn shared_refresh_respects_replaced_directory_mounts() {
    let old = tempfile::tempdir().unwrap();
    let new = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&directory_workspace(old.path()), TrustedHost)
        .unwrap();
    ctx.execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 1 AS id")
        .unwrap();
    fs::write(new.path().join("events.csv"), "id\n2\n").unwrap();
    let db = Database::from_context(ctx);
    let session = db.session(Default::default()).unwrap();
    session
        .apply_workspace(&directory_workspace(new.path()), TrustedHost)
        .unwrap();
    for i in 0..2 {
        session
            .query(
                &format!("CREATE TEMP TABLE local_{i} AS SELECT 1 AS n"),
                &[],
            )
            .unwrap();
        assert_eq!(
            session_value(&session, "SELECT id FROM files.events"),
            ScalarValue::Int64(2)
        );
        let metadata = session.catalog_metadata();
        assert!(
            metadata
                .tables
                .contains_key(&vec!["files".into(), "events".into()])
        );
        assert!(!metadata.tables.contains_key(&vec!["files.events".into()]));
    }
}

#[test]
fn sample_overwrites_preflight_all_workspace_destinations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("region.parquet");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 17 AS id) TO '{}' WITH (FORMAT PARQUET)",
        path.display()
    ))
    .unwrap();
    let sentinel = fs::read(&path).unwrap();
    for external in [true, false] {
        let workspace = if external {
            spec(&format!("[tables.region]\nuri = '{}'", path.display()))
        } else {
            spec("[views.region]\nsql = 'SELECT 23 AS id'")
        };
        ctx.apply_workspace(&workspace, TrustedHost).unwrap();
        let original = ctx.catalog().get("region").cloned();
        for (selection, location) in [
            ("table = 'region'", path.as_path()),
            ("tables = ('nation', 'region')", dir.path()),
        ] {
            let error = ctx.execute_etl_sql(&format!(
                "CALL load_sample('tpch', 0.01, {selection}, format = 'parquet', location = '{}', overwrite = true)", location.display()
            )).unwrap_err();
            assert!(
                error.message.contains("Workspace relation is read-only"),
                "{error}"
            );
            assert_eq!(fs::read(&path).unwrap(), sentinel);
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
            assert!(!ctx.catalog().contains_key("nation"));
            if let Some(source) = &original {
                assert!(Arc::ptr_eq(source, &ctx.catalog()["region"]));
            } else {
                assert!(ctx.view_schema("region").is_some());
            }
            assert_eq!(
                first(&mut ctx, "SELECT id FROM region"),
                ScalarValue::Int64(if external { 17 } else { 23 })
            );
        }
    }
}

#[test]
fn empty_goose_table_follows_its_directory_mount() {
    let old = tempfile::tempdir().unwrap();
    let new = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let mut original = directory_workspace(old.path());
    original.defaults.catalog = Some("files".into());
    ctx.apply_workspace(&original, TrustedHost).unwrap();
    ctx.execute_etl_sql("CREATE TABLE files.events (id BIGINT) USING GOOSE")
        .unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT count(*) FROM files.events"),
        ScalarValue::Int64(0)
    );
    ctx.execute_etl_sql("INSERT INTO files.events VALUES (1)")
        .unwrap();
    ctx.apply_workspace(&WorkspaceSpec::default(), TrustedHost)
        .unwrap();
    assert!(!ctx.catalog().contains_key("files.events"));
    assert!(ctx.sink_target("files.events").is_none());
    ctx.apply_workspace(&directory_workspace(new.path()), TrustedHost)
        .unwrap();
    assert!(ctx.execute_etl_sql("SELECT * FROM files.events").is_err());
    ctx.execute_etl_sql("CREATE TABLE files.events (id BIGINT) USING GOOSE")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO files.events VALUES (2)")
        .unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT id FROM files.events"),
        ScalarValue::Int64(2)
    );
    ctx.apply_workspace(&original, TrustedHost).unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT id FROM files.events"),
        ScalarValue::Int64(1)
    );
    ctx.execute_etl_sql("INSERT INTO events VALUES (3)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO files.events VALUES (4)")
        .unwrap();
    for name in ["files.events", "events"] {
        assert_eq!(
            first(&mut ctx, &format!("SELECT sum(id) FROM {name}")),
            ScalarValue::Int64(8)
        );
    }
}

#[test]
fn cancelled_query_does_not_cancel_workspace_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.parquet");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 11 AS id) TO '{}' WITH (FORMAT PARQUET)",
        path.display()
    ))
    .unwrap();
    let session = Database::from_context(ctx)
        .session(Default::default())
        .unwrap();
    let stream = session.query("SELECT 1", &[]).unwrap();
    session.cancel();
    drop(stream);
    session
        .apply_workspace(
            &spec(&format!("[tables.events]\nuri = '{}'", path.display())),
            TrustedHost,
        )
        .unwrap();
    assert_eq!(
        session_value(&session, "SELECT id FROM events"),
        ScalarValue::Int64(11)
    );
}

#[test]
fn workspace_view_dependencies_and_binding_fit_a_worker_stack() {
    std::thread::Builder::new().stack_size(2 * 1024 * 1024).spawn(|| {
        let mut ctx = SessionContext::new();
        let workspace = spec(&format!(
            "[views.report]\nsql = 'SELECT * FROM {}source_v{}'\n[views.source_v]\nsql = 'SELECT 5 AS id'",
            "(SELECT * FROM ".repeat(100), ") x".repeat(100)
        ));
        ctx.validate_workspace(&workspace, &TrustedHost).unwrap();
        ctx.apply_workspace(&workspace, TrustedHost).unwrap();
        assert_eq!(first(&mut ctx, "SELECT id FROM report"), ScalarValue::Int64(5));
    }).unwrap().join().unwrap();
}

#[test]
fn default_catalog_validation_uses_only_visible_mounts() {
    let mut host = SessionContext::new();
    host.apply_workspace(
        &spec("[catalogs.demo]\ntype = 'sample'\ndataset = 'tpch'"),
        TrustedHost,
    )
    .unwrap();
    let mut session = host.with_restricted_runtime(true);
    let select = spec("[defaults]\ncatalog = 'demo.main'");
    assert!(select.validate(RemoteUntrusted).is_err());
    session
        .validate_workspace(&select, &RemoteUntrusted)
        .unwrap();
    session.apply_workspace(&select, RemoteUntrusted).unwrap();
    let project = UntrustedProject { root: ".".into() };
    assert!(session.validate_workspace(&select, &project).is_err());
    assert!(session.apply_workspace(&select, project).is_err());
    spec("[defaults]\ncatalog = 'sample.tpch'")
        .validate(RemoteUntrusted)
        .unwrap();
}

#[test]
fn workspace_scans_debit_configured_host_and_each_distinct_caller_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.csv");
    fs::write(&path, format!("id\n{}", "42\n".repeat(1000))).unwrap();
    for caller in ["none", "host", "distinct"] {
        let remote = Arc::new(AtomicUsize::new(0));
        let bytes = remote.clone();
        let host = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(5000))
            .with_remote_charge(Some(Arc::new(move |n| {
                bytes.fetch_add(n, Ordering::Relaxed);
                Ok(())
            })));
        let mut ctx = SessionContext::with_config(ExecutionConfig {
            scan_byte_budget: host.clone(),
            ..Default::default()
        });
        let source = goose_lakehouse::open_any_location_for_host(
            ctx.global_context(),
            "events",
            path.to_str().unwrap(),
            Default::default(),
        )
        .unwrap();
        ctx.register_table("events", source);
        ctx.apply_workspace(&spec("[limits]\nmax_scan = 4000"), TrustedHost)
            .unwrap();
        let ambient =
            ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(7000));
        let _scope = match caller {
            "host" => Some(host.enter()),
            "distinct" => Some(ambient.enter()),
            _ => None,
        };
        let sql = "SELECT id FROM events";
        assert_eq!(first(&mut ctx, sql), ScalarValue::Int64(42));
        assert_eq!(host.remaining(), Some(1997));
        assert_eq!(remote.load(Ordering::Relaxed), 3003);
        if caller == "distinct" {
            assert_eq!(ambient.remaining(), Some(3997));
        }
        let err = ctx.execute_etl_sql(sql).unwrap_err();
        assert!(err.message.contains("max_scan_bytes"), "{err}");
        assert_eq!(host.remaining(), Some(1997));
        assert_eq!(remote.load(Ordering::Relaxed), 3003);
    }
}

#[test]
fn changing_default_catalog_redirects_reads_and_writes_after_shared_refresh() {
    for shared in [false, true] {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let workspace = |selected| {
            spec(&format!(
                "[defaults]\ncatalog = '{selected}'\n[catalogs.a]\ntype = 'directory'\nuri = '{}'\nread_only = false\n[catalogs.b]\ntype = 'directory'\nuri = '{}'\nread_only = false",
                a.path().display(),
                b.path().display()
            ))
        };
        let mut ctx = SessionContext::new();
        ctx.apply_workspace(&workspace("a"), TrustedHost).unwrap();
        ctx.execute_etl_sql("CREATE TABLE events USING PARQUET AS SELECT 1 AS id")
            .unwrap();
        ctx.execute_etl_sql("CREATE TABLE b.events USING PARQUET AS SELECT 2 AS id")
            .unwrap();
        let insert = "INSERT INTO events VALUES (3)";
        if shared {
            let db = Database::from_context(ctx);
            let session = db.session(Default::default()).unwrap();
            let other = db.session(Default::default()).unwrap();
            session
                .apply_workspace(&workspace("b"), TrustedHost)
                .unwrap();
            session
                .query("CREATE TEMP TABLE local_t AS SELECT 1", &[])
                .unwrap();
            assert_eq!(
                session_value(&session, "SELECT id FROM events"),
                ScalarValue::Int64(2)
            );
            session.query(insert, &[]).unwrap();
            other.query("INSERT INTO b.events VALUES (4)", &[]).unwrap();
            for (name, sum) in [("events", 9), ("b.events", 9), ("a.events", 1)] {
                assert_eq!(
                    session_value(&session, &format!("SELECT sum(id) FROM {name}")),
                    ScalarValue::Int64(sum)
                );
            }
        } else {
            ctx.apply_workspace(&workspace("b"), TrustedHost).unwrap();
            assert_eq!(
                first(&mut ctx, "SELECT id FROM events"),
                ScalarValue::Int64(2)
            );
            ctx.execute_etl_sql(insert).unwrap();
            assert_eq!(
                first(&mut ctx, "SELECT sum(id) FROM a.events"),
                ScalarValue::Int64(1)
            );
            assert_eq!(
                first(&mut ctx, "SELECT sum(id) FROM b.events"),
                ScalarValue::Int64(5)
            );
        }
    }
}

#[test]
fn removed_default_directory_can_be_replaced_by_a_view() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let mut workspace = directory_workspace(dir.path());
    workspace.defaults.catalog = Some("files".into());
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    ctx.execute_etl_sql("CREATE TABLE events USING PARQUET AS SELECT 1 AS id")
        .unwrap();
    let view = spec("[views.events]\nsql = 'SELECT 3 AS id'");
    workspace.views.clone_from(&view.views);
    for error in [
        ctx.validate_workspace(&workspace, &TrustedHost)
            .unwrap_err(),
        ctx.apply_workspace(&workspace, TrustedHost).unwrap_err(),
    ] {
        assert!(
            error
                .message
                .contains("conflicting workspace relation 'events'"),
            "{error}"
        );
    }
    ctx.validate_workspace(&view, &TrustedHost).unwrap();
    ctx.apply_workspace(&view, TrustedHost).unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT id FROM events"),
        ScalarValue::Int64(3)
    );
}

#[test]
fn folded_view_dependencies_keep_their_identity_with_or_without_statement_time() {
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(
        &spec(
            "[views.base]\nsql = 'SELECT 1 AS id'\n[views.report]\nsql = 'SELECT * FROM Base'\n[views.timed]\nsql = 'SELECT *, NOW() AS ts FROM Base'",
        ),
        TrustedHost,
    )
    .unwrap();
    for present in [false, true, false] {
        if present {
            register_row(&mut ctx, "Base", "SELECT 2 AS id");
            assert_eq!(
                first(&mut ctx, "SELECT id FROM Base"),
                ScalarValue::Int64(2)
            );
        } else {
            ctx.unregister_table("Base");
        }
        for name in ["report", "timed"] {
            let sql = format!("SELECT id FROM {name}");
            if present {
                assert_eq!(
                    ctx.execute_etl_sql(&sql).unwrap_err().code,
                    ErrorCode::TypeMismatch
                );
            } else {
                assert_eq!(first(&mut ctx, &sql), ScalarValue::Int64(1));
            }
        }
    }
}

#[test]
fn sample_overwrite_cannot_replace_external_storage_under_another_name() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("region");
    fs::create_dir(&root).unwrap();
    let path = root.join("sentinel.parquet");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 17 AS id) TO '{}' WITH (FORMAT PARQUET)",
        path.display()
    ))
    .unwrap();
    let sentinel = fs::read(&path).unwrap();
    for uri in [&path, &root, &root.join("*.parquet")] {
        ctx.apply_workspace(
            &spec(&format!(
                "[tables.saved]\nuri = '{}'\nformat = 'parquet'",
                uri.display()
            )),
            TrustedHost,
        )
        .unwrap();
        for (selection, target) in [
            ("table = 'region'", path.as_path()),
            ("table = 'region'", &root.join("../region/sentinel.parquet")),
            ("tables = ('nation', 'region')", dir.path()),
        ] {
            let error = ctx.execute_etl_sql(&format!(
                "CALL load_sample('tpch', 0.01, {selection}, format = 'parquet', location = '{}', overwrite = true)", target.display()
            )).unwrap_err();
            assert!(
                error.message.contains("Workspace relation is read-only"),
                "{error}"
            );
            assert_eq!(fs::read(&path).unwrap(), sentinel);
            assert!(!dir.path().join("nation").exists());
        }
    }
}

#[test]
fn switching_default_namespace_drops_only_the_old_unqualified_reader() {
    let dir = tempfile::tempdir().unwrap();
    let mut workspace = directory_workspace(dir.path());
    workspace.defaults.catalog = Some("files.old".into());
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    ctx.execute_etl_sql("CREATE TABLE events USING PARQUET AS SELECT 1 AS id")
        .unwrap();
    ctx.execute_etl_sql("CREATE TABLE files.new.events USING PARQUET AS SELECT 2 AS id")
        .unwrap();
    workspace.defaults.catalog = Some("files.new".into());
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT id FROM events"),
        ScalarValue::Int64(2)
    );
    assert_eq!(
        first(&mut ctx, "SELECT id FROM files.old.events"),
        ScalarValue::Int64(1)
    );
}

#[test]
fn directory_aliases_refresh_the_same_storage_after_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&spec(&format!(
        "[catalogs.a]\ntype = 'directory'\nuri = '{0}'\nread_only = false\n[catalogs.b]\ntype = 'directory'\nuri = '{0}/.'\nread_only = false",
        dir.path().display()
    )), TrustedHost).unwrap();
    ctx.execute_etl_sql("CREATE TABLE b.events USING PARQUET AS SELECT 1 AS id")
        .unwrap();
    ctx.register_parquet_dir("independent", dir.path().join("events"))
        .unwrap();
    let independent = ctx.catalog()["independent"].clone();
    ctx.execute_etl_sql("INSERT INTO a.events VALUES (2)")
        .unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT sum(id) FROM b.events"),
        ScalarValue::Int64(3)
    );
    assert!(Arc::ptr_eq(&independent, &ctx.catalog()["independent"]));
}

#[test]
fn workspace_binding_sees_other_sessions_new_tables_without_an_intervening_query() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::from_context(SessionContext::new());
    let conflict = db.session(Default::default()).unwrap();
    let reader = db.session(Default::default()).unwrap();
    let writer = db.session(Default::default()).unwrap();
    writer
        .query(
            &format!(
                "CREATE TABLE events USING PARQUET LOCATION '{}/events' AS SELECT 1 AS id",
                dir.path().display()
            ),
            &[],
        )
        .unwrap();
    let err = conflict
        .apply_workspace(&spec("[views.events]\nsql = 'SELECT 3 AS id'"), TrustedHost)
        .unwrap_err();
    assert!(
        err.message
            .contains("conflicting workspace relation 'events'"),
        "{err}"
    );
    reader
        .apply_workspace(
            &spec("[views.report]\nsql = 'SELECT id FROM events'"),
            TrustedHost,
        )
        .unwrap();
    assert_eq!(
        session_value(&reader, "SELECT id FROM report"),
        ScalarValue::Int64(1)
    );
}

fn csv_scan_context(path: &Path, host: ScanByteBudget) -> SessionContext {
    fs::write(path, format!("id\n{}", "42\n".repeat(1000))).unwrap();
    let mut ctx = SessionContext::with_config(ExecutionConfig {
        scan_byte_budget: host,
        ..Default::default()
    });
    ctx.register_table(
        "events",
        goose_lakehouse::open_any_location_for_host(
            ctx.global_context(),
            "events",
            path.to_str().unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    ctx.apply_workspace(
        &spec("[limits]\nmax_scan = 4000\n[views.v]\nsql = 'SELECT * FROM events'"),
        TrustedHost,
    )
    .unwrap();
    ctx
}

#[test]
fn discovery_fork_keeps_the_configured_host_scan_ceiling() {
    let dir = tempfile::tempdir().unwrap();
    let host = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(100));
    let ctx = csv_scan_context(&dir.path().join("events.csv"), host.clone());
    let ambient = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(5000));
    let _scope = ambient.enter();
    let err = ctx
        .fork_for_discovery(None)
        .execute_etl_sql("SELECT id FROM v")
        .unwrap_err();
    assert!(err.message.contains("max_scan_bytes 100"), "{err}");
    assert_eq!(host.remaining(), Some(100));
    assert_eq!(ambient.remaining(), Some(5000));
}

#[test]
fn dynamic_pivot_shares_the_statement_scan_ceiling_with_execution() {
    let dir = tempfile::tempdir().unwrap();
    let host = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(20_000));
    let ctx = csv_scan_context(&dir.path().join("events.csv"), host.clone());
    let bind = || {
        ctx.query_logical_plan("PIVOT v ON id USING COUNT(*)")
            .unwrap()
    };
    let logical = bind();
    let physical = ctx.physical_query_plan(&bind()).unwrap();
    let optimized = ctx.optimize_logical(&bind()).unwrap();
    for err in [
        ctx.execute_logical_plan(logical).unwrap_err(),
        ctx.execute_physical(&physical).unwrap_err(),
        ctx.execute_logical_plan(optimized).unwrap_err(),
        ctx.execute_logical_plan(bind().map_plan(std::convert::identity))
            .unwrap_err(),
        ctx.execute_logical_plan(
            bind()
                .try_map_plan(|plan| ctx.optimizer().optimize_with_stats(plan, Some(&ctx)))
                .unwrap(),
        )
        .unwrap_err(),
    ] {
        assert!(err.message.contains("max_scan_bytes 4000"), "{err}");
    }
    assert_eq!(host.charged_bytes(), Some(15_015));
}

#[test]
fn dynamic_pivots_share_one_scan_ceiling_during_binding() {
    let dir = tempfile::tempdir().unwrap();
    let host = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(20_000));
    let ctx = csv_scan_context(&dir.path().join("events.csv"), host.clone());
    let err = ctx.query_logical_plan(
        "SELECT * FROM v PIVOT(COUNT(*) FOR id IN (ANY)) UNION ALL SELECT * FROM v PIVOT(COUNT(*) FOR id IN (ANY))"
    ).unwrap_err();
    assert!(err.message.contains("max_scan_bytes 4000"), "{err}");
    assert_eq!(host.charged_bytes(), Some(3003));
}

#[test]
fn private_default_writers_share_commits_without_publishing_their_defaults() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let mut workspace = spec(&format!(
        "[defaults]\ncatalog = 'a'\n[catalogs.a]\ntype = 'directory'\nuri = '{}'\nread_only = false\n[catalogs.b]\ntype = 'directory'\nuri = '{}'\nread_only = false",
        a.path().display(),
        b.path().display()
    ));
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    ctx.execute_etl_sql("CREATE TABLE events USING PARQUET AS SELECT 1 AS id")
        .unwrap();
    ctx.execute_etl_sql("CREATE TABLE b.events USING PARQUET AS SELECT 2 AS id")
        .unwrap();
    let db = Database::from_context(ctx);
    let s1 = db.session(Default::default()).unwrap();
    let s2 = db.session(Default::default()).unwrap();
    workspace.defaults.catalog = Some("b".into());
    for session in [&s1, &s2] {
        session.apply_workspace(&workspace, TrustedHost).unwrap();
    }
    s1.query("INSERT INTO events VALUES (3)", &[]).unwrap();
    s2.query("INSERT INTO events VALUES (4)", &[]).unwrap();
    for session in [&s1, &s2] {
        for (name, sum) in [("events", 9), ("b.events", 9), ("a.events", 1)] {
            assert_eq!(
                session_value(session, &format!("SELECT sum(id) FROM {name}")),
                ScalarValue::Int64(sum)
            );
        }
    }
    let baseline = db.session(Default::default()).unwrap();
    assert_eq!(
        session_value(&baseline, "SELECT sum(id) FROM events"),
        ScalarValue::Int64(1)
    );
}

#[test]
fn anonymous_copy_refreshes_mounted_aliases_and_preserves_independent_readers() {
    let dir = tempfile::tempdir().unwrap();
    let mut workspace = directory_workspace(dir.path());
    workspace.defaults.catalog = Some("files".into());
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    ctx.execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 1 AS id")
        .unwrap();
    let path = dir.path().join("events");
    ctx.register_parquet_dir("independent", &path).unwrap();
    let reader = ctx.catalog()["independent"].clone();
    let copy = |id| {
        format!(
            "COPY (SELECT {id} AS id) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
            path.display()
        )
    };
    ctx.execute_etl_sql(&copy(2)).unwrap();
    for name in ["events", "files.events"] {
        assert_eq!(
            first(&mut ctx, &format!("SELECT sum(id) FROM {name}")),
            ScalarValue::Int64(2)
        );
    }
    assert!(Arc::ptr_eq(&reader, &ctx.catalog()["independent"]));

    ctx.execute_etl_sql("INSERT INTO files.events VALUES (3)")
        .unwrap();
    let db = Database::from_context(ctx);
    let s1 = db.session(Default::default()).unwrap();
    let s2 = db.session(Default::default()).unwrap();
    s1.query(&copy(4), &[]).unwrap();
    for session in [&s1, &s2] {
        for name in ["events", "files.events"] {
            assert_eq!(
                session_value(session, &format!("SELECT sum(id) FROM {name}")),
                ScalarValue::Int64(4)
            );
        }
    }
}

#[test]
fn outgoing_external_reader_cannot_hide_a_shared_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::from_context(SessionContext::new());
    let reader = db.session(Default::default()).unwrap();
    let writer = db.session(Default::default()).unwrap();
    reader
        .apply_workspace(&events_workspace(dir.path()), TrustedHost)
        .unwrap();
    writer
        .query(
            &format!(
                "CREATE TABLE events USING PARQUET LOCATION '{}/events' AS SELECT 1 AS id",
                dir.path().display()
            ),
            &[],
        )
        .unwrap();
    let error = reader
        .apply_workspace(&spec("[views.events]\nsql = 'SELECT 3 AS id'"), TrustedHost)
        .unwrap_err();
    assert!(
        error
            .message
            .contains("conflicting workspace relation 'events'"),
        "{error}"
    );
    for name in ["events", "report"] {
        assert_eq!(
            session_value(&reader, &format!("SELECT id FROM {name}")),
            ScalarValue::Int64(42)
        );
    }
    reader
        .apply_workspace(&WorkspaceSpec::default(), TrustedHost)
        .unwrap();
    assert_eq!(
        session_value(&reader, "SELECT id FROM events"),
        ScalarValue::Int64(1)
    );
}

#[test]
fn remounted_native_replacement_keeps_one_physical_table() {
    for (created, replaced) in [("files.events", "events"), ("events", "files.events")] {
        for (definition, aggregate, expected) in [
            ("USING GOOSE AS SELECT 7 AS id", "sum(id)", 7),
            ("(id BIGINT) USING GOOSE", "count(*)", 0),
            (
                "USING GOOSE LOCATION 'PATH' AS SELECT 7 AS id",
                "sum(id)",
                7,
            ),
            ("(id BIGINT) USING GOOSE LOCATION 'PATH'", "count(*)", 0),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut workspace = directory_workspace(dir.path());
            workspace.defaults.catalog = Some("files".into());
            let mut ctx = SessionContext::new();
            ctx.apply_workspace(&workspace, TrustedHost).unwrap();
            ctx.execute_etl_sql(&format!(
                "CREATE TABLE {created} (id BIGINT) USING GOOSE; INSERT INTO {created} VALUES (1)"
            ))
            .unwrap();
            ctx.apply_workspace(&WorkspaceSpec::default(), TrustedHost)
                .unwrap();
            ctx.apply_workspace(&workspace, TrustedHost).unwrap();
            let definition =
                definition.replace("PATH", dir.path().join("events").to_str().unwrap());
            ctx.execute_etl_sql(&format!("CREATE OR REPLACE TABLE {replaced} {definition}"))
                .unwrap();
            drop(ctx);
            assert!(dir.path().join("events").is_dir());
            let mut reopened = SessionContext::new();
            reopened.apply_workspace(&workspace, TrustedHost).unwrap();
            for name in ["events", "files.events"] {
                assert_eq!(
                    first(&mut reopened, &format!("SELECT {aggregate} FROM {name}")),
                    ScalarValue::Int64(expected)
                );
            }
        }
    }
}

#[test]
fn prepared_workspace_plans_reject_reordered_columns() {
    let dir = tempfile::tempdir().unwrap();
    for same_uri in [false, true] {
        let mut ctx = SessionContext::new();
        let install = |ctx: &mut SessionContext, file: &str, csv: &str| {
            let path = dir.path().join(file);
            fs::write(&path, csv).unwrap();
            ctx.apply_workspace(
                &spec(&format!(
                    "[tables.t]\nuri = '{}'\n[views.v]\nsql = 'SELECT a FROM t'",
                    path.display()
                )),
                TrustedHost,
            )
            .unwrap();
        };
        install(&mut ctx, "first.csv", "a,b\n1,2\n");
        let sql = "SELECT a FROM v";
        assert_eq!(first(&mut ctx, sql), ScalarValue::Int64(1));
        let logical = ctx.query_logical_plan(sql).unwrap();
        let physical = ctx.physical_query_plan(&logical).unwrap();
        install(
            &mut ctx,
            if same_uri { "first.csv" } else { "second.csv" },
            "b,a\n20,10\n",
        );
        assert_eq!(first(&mut ctx, sql), ScalarValue::Int64(10));
        for err in [
            ctx.optimize_logical(&logical).unwrap_err(),
            ctx.physical_query_plan(&logical).unwrap_err(),
            ctx.execute_logical_plan(logical.clone()).unwrap_err(),
            ctx.execute_logical_plan(logical.map_plan(std::convert::identity))
                .unwrap_err(),
            ctx.execute_physical(&physical).unwrap_err(),
        ] {
            assert!(err.message.contains("Stale prepared plan"), "{err}");
        }
    }
}

#[test]
fn discovery_scan_intersects_and_shares_host_and_ambient_read_admission() {
    let dir = tempfile::tempdir().unwrap();
    for (host_limit, ambient_limit, expected) in [
        (1, None, 1),
        (2, Some(1), 1),
        (1, Some(2), 1),
        (1, Some(1), 1),
    ] {
        let budget = |limit| {
            let budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
            budget
                .set_read_limits(goose_vector::ReadLimits {
                    max_inflight: std::num::NonZeroU32::new(limit),
                    ..Default::default()
                })
                .unwrap();
            budget
        };
        let host = budget(host_limit);
        let ambient = budget(ambient_limit.unwrap_or_default());
        let shared = if host_limit == expected {
            &host
        } else {
            &ambient
        }
        .read_limiters("")[1]
            .clone()
            .unwrap();
        let bytes = Arc::new(AtomicUsize::default());
        let seen = bytes.clone();
        let host = host.with_remote_charge(Some(Arc::new(move |n| {
            let active = ScanByteBudget::current();
            assert_eq!(
                active.read_limits().unwrap().max_inflight.unwrap().get(),
                expected
            );
            let gate = active.read_limiters("")[1].clone().unwrap();
            let _permit = gate
                .try_acquire(&goose_ir::TenantTag::default(), 1)
                .unwrap();
            assert_eq!(shared.available(), 0);
            seen.fetch_add(n, Ordering::Relaxed);
            Ok(())
        })));
        let ctx = csv_scan_context(&dir.path().join("events.csv"), host);
        let _scope = ambient.enter();
        assert_eq!(
            first(&mut ctx.fork_for_discovery(None), "SELECT id FROM v"),
            ScalarValue::Int64(42)
        );
        assert_eq!(bytes.load(Ordering::Relaxed), 3003);
    }
}

#[test]
fn external_scan_bytes_are_enforced_locally_and_on_tcp_workers() {
    use goose_exec::ExecutionMode;

    use crate::worker_fixture::local_worker;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join("events.csv"),
        format!("id\n{}", "42\n".repeat(100_000)),
    )
    .unwrap();
    SessionContext::new()
        .execute_etl_sql(&format!(
            "COPY (SELECT range AS id FROM range(100000)) TO '{}/events.parquet' WITH (FORMAT PARQUET)",
            root.display()
        ))
        .unwrap();

    let [mut a, mut b] = std::array::from_fn(|_| local_worker(ExecutionConfig::default()));
    let sql = "SELECT sum(id + id % 3) FROM v";
    let mut parquet_debit = None;
    for execution_mode in [
        ExecutionMode::Local,
        ExecutionMode::DistributedTcp {
            worker_addrs: vec![a.addr(), b.addr()],
        },
    ] {
        for (format, expected) in [("csv", 4_200_000), ("parquet", 5_000_049_999)] {
            for (limit, remote_limit) in [(4, None), (10_000_000, None), (10_000_000, Some(4))] {
                let remote = ScanByteBudget::new(remote_limit);
                let mut host = ScanByteBudget::tracked_for_host(
                    goose_ir::GlobalContext::current(),
                    Some(20_000_000),
                );
                let attempted = Arc::new(AtomicUsize::default());
                if remote_limit.is_some() {
                    let seen = attempted.clone();
                    host = host.with_remote_charge(Some(Arc::new(move |n| {
                        seen.fetch_add(n, Ordering::Relaxed);
                        remote.charge(n)
                    })));
                }
                let mut ctx = SessionContext::with_config(ExecutionConfig {
                    execution_mode: execution_mode.clone(),
                    scan_byte_budget: host.clone(),
                    ..Default::default()
                });
                ctx.apply_workspace(&spec(&format!(
                    "[limits]\nmax_scan = {limit}\n[tables.events]\nuri = '{}/events.{format}'\nformat = '{format}'\n[views.v]\nsql = 'SELECT * FROM events'",
                    root.display()
                )), TrustedHost).unwrap();
                if limit == 4 || remote_limit.is_some() {
                    let err = ctx.execute_etl_sql(sql).unwrap_err();
                    assert!(
                        err.message.contains("max_scan_bytes 4"),
                        "{format} {execution_mode:?} {err}"
                    );
                    if remote_limit.is_some() {
                        assert!(attempted.load(Ordering::Relaxed) > 4);
                        assert_eq!(host.charged_bytes(), Some(0));
                    }
                } else {
                    assert_eq!(first(&mut ctx, sql), ScalarValue::Int64(expected));
                    let charged = host.charged_bytes().unwrap();
                    assert!(charged > 0);
                    if format == "csv" {
                        assert_eq!(charged, 300_003);
                    } else {
                        assert_eq!(charged, *parquet_debit.get_or_insert(charged));
                    }
                }
            }
        }
    }
    a.stop();
    b.stop();
}

fn write_parquet_id(path: &Path, id: i64) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let SqlOutput::Rows {
        schema, batches, ..
    } = SessionContext::new()
        .execute_etl_sql(&format!("SELECT {id} AS id"))
        .unwrap()
    else {
        panic!("expected rows")
    };
    goose_io::write_parquet_file(path, &schema, &batches, 1).unwrap();
}

fn writable_directory(path: &Path) -> (SessionContext, WorkspaceSpec) {
    let mut workspace = directory_workspace(path);
    workspace.defaults.catalog = Some("files".into());
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    (ctx, workspace)
}

#[test]
fn prepared_insert_overwrite_rejects_reordered_or_relocated_targets() {
    for relocate in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (mut ctx, _) = writable_directory(dir.path());
        ctx.execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 1 AS a, 2 AS b")
            .unwrap();
        let logical = ctx
            .query_logical_plan("INSERT OVERWRITE files.events VALUES (10, 20)")
            .unwrap();
        let physical = ctx.physical_query_plan(&logical).unwrap();
        let replacement = if relocate {
            format!(
                "LOCATION '{}/other' AS SELECT 3 AS a, 4 AS b",
                dir.path().display()
            )
        } else {
            "AS SELECT 3 AS b, 4 AS a".into()
        };
        ctx.execute_etl_sql(&format!(
            "CREATE OR REPLACE TABLE files.events USING PARQUET {replacement}"
        ))
        .unwrap();
        for err in [
            ctx.execute_logical_plan(logical).unwrap_err(),
            ctx.execute_physical(&physical).unwrap_err(),
        ] {
            assert!(err.message.contains("Stale prepared plan"), "{err}");
        }
        let (mut reopened, _) = writable_directory(dir.path());
        assert_eq!(
            first(&mut reopened, "SELECT a FROM files.events"),
            ScalarValue::Int64(if relocate { 1 } else { 4 })
        );
        assert_eq!(
            first(&mut ctx, "SELECT a FROM files.events"),
            ScalarValue::Int64(if relocate { 3 } else { 4 })
        );
    }
}

#[test]
fn copy_overwrite_refreshes_both_mount_names_on_every_execution_path() {
    for mode in ["direct", "logical", "physical"] {
        let dir = tempfile::tempdir().unwrap();
        let (mut ctx, _) = writable_directory(dir.path());
        ctx.execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 1 AS id")
            .unwrap();
        let read = ctx
            .query_logical_plan("SELECT sum(id) FROM files.events")
            .unwrap();
        let sql = format!(
            "COPY (SELECT 2 AS id) TO '{}/events' WITH (FORMAT PARQUET, OVERWRITE true)",
            dir.path().display()
        );
        match mode {
            "direct" => {
                ctx.execute_etl_sql(&sql).unwrap();
            }
            "logical" => {
                ctx.execute_logical_plan(ctx.query_logical_plan(&sql).unwrap())
                    .unwrap();
            }
            _ => {
                let physical = ctx
                    .physical_query_plan(&ctx.query_logical_plan(&sql).unwrap())
                    .unwrap();
                ctx.execute_physical(&physical).unwrap();
            }
        }
        let (batches, _) = ctx.execute_logical_plan(read).unwrap();
        assert_eq!(batches[0].get_row(0)[0], ScalarValue::Int64(2), "{mode}");
        for name in ["events", "files.events"] {
            assert_eq!(
                first(&mut ctx, &format!("SELECT sum(id) FROM {name}")),
                ScalarValue::Int64(2),
                "{mode} {name}"
            );
        }
    }
}

#[test]
fn copy_to_child_refreshes_dataset_membership_across_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _) = writable_directory(dir.path());
    ctx.execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 1 AS id")
        .unwrap();
    let db = Database::from_context(ctx);
    let writer = db.session(Default::default()).unwrap();
    let reader = db.session(Default::default()).unwrap();
    let check = |expected| {
        for session in [&writer, &reader] {
            for name in ["events", "files.events"] {
                assert_eq!(
                    session_value(session, &format!("SELECT sum(id) FROM {name}")),
                    ScalarValue::Int64(expected)
                );
            }
        }
    };
    check(1);
    writer
        .query(
            &format!(
                "COPY (SELECT 2 AS id) TO '{}/events/extra.parquet' WITH (FORMAT PARQUET)",
                dir.path().display()
            ),
            &[],
        )
        .unwrap();
    check(3);
}

#[test]
fn sample_overwrite_keeps_native_directory_identity() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _) = writable_directory(dir.path());
    ctx.execute_etl_sql("CREATE TABLE files.region USING GOOSE AS SELECT 1 AS id")
        .unwrap();
    ctx.execute_etl_sql(
        "CALL load_sample('tpch', 0.01, table='region', format='goose', overwrite=true)",
    )
    .unwrap();
    let path = dir.path().join("region");
    assert!(path.is_dir());
    let (mut reopened, _) = writable_directory(dir.path());
    assert_eq!(
        first(&mut reopened, "SELECT count(*) FROM files.region"),
        ScalarValue::Int64(5)
    );
}

#[test]
fn qualified_native_table_appears_once_in_catalog_and_information_schema() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _) = writable_directory(dir.path());
    ctx.execute_etl_sql("CREATE TABLE files.events USING GOOSE AS SELECT 1 AS id")
        .unwrap();
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql("SHOW TABLES").unwrap() else {
        panic!("expected rows");
    };
    assert_eq!(batches.iter().map(|batch| batch.num_rows).sum::<usize>(), 1);
    assert_eq!(batches[0].get_row(0)[0], ScalarValue::Utf8("events".into()));
    let db = Database::from_context(ctx);
    let session = db.session(Default::default()).unwrap();
    let tables = session.catalog_metadata().tables;
    assert!(tables.contains_key(&vec!["files".into(), "events".into()]));
    assert!(!tables.contains_key(&vec!["files.events".into()]));
    assert_eq!(
        session_value(
            &session,
            "SELECT count(*) FROM information_schema.tables WHERE table_catalog IN ('files', 'memory') AND table_name IN ('events', 'files.events')"
        ),
        ScalarValue::Int64(1)
    );
}

#[test]
fn anonymous_copy_preserves_the_native_directory_leaf_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _) = writable_directory(dir.path());
    let path = dir.path().join("events");
    ctx.execute_etl_sql("CREATE TABLE files.events USING GOOSE AS SELECT 42 AS id")
        .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 7 AS id) TO '{}' WITH (FORMAT GOOSE, OVERWRITE true)",
        path.display()
    ))
    .unwrap();
    drop(ctx);
    assert!(path.is_dir());
    let (mut reopened, _) = writable_directory(dir.path());
    for name in ["events", "files.events"] {
        assert_eq!(
            first(&mut reopened, &format!("SELECT id FROM {name}")),
            ScalarValue::Int64(7)
        );
    }
}

fn execute_prepared_write(ctx: &SessionContext, sql: &str, physical: bool) {
    let logical = ctx.query_logical_plan(sql).unwrap();
    if physical {
        ctx.execute_physical(&ctx.physical_query_plan(&logical).unwrap())
            .unwrap();
    } else {
        ctx.execute_logical_plan(logical).unwrap();
    }
}

#[test]
fn prepared_replacement_refreshes_explicit_location_before_insert_validation() {
    for use_physical in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (mut ctx, _) = writable_directory(dir.path());
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE files.events USING PARQUET LOCATION '{}/other' AS SELECT 1 AS a, 2 AS b",
            dir.path().display()
        ))
        .unwrap();
        let insert = "INSERT OVERWRITE files.events VALUES (10, 20)";
        let logical = ctx.query_logical_plan(insert).unwrap();
        let physical = ctx.physical_query_plan(&logical).unwrap();
        execute_prepared_write(
            &ctx,
            "CREATE OR REPLACE TABLE files.events USING PARQUET AS SELECT 3 AS b, 4 AS a",
            use_physical,
        );
        for error in [
            ctx.execute_logical_plan(logical).unwrap_err(),
            ctx.execute_physical(&physical).unwrap_err(),
        ] {
            assert!(error.message.contains("Stale prepared plan"), "{error}");
        }
        let read = ctx
            .query_logical_plan("SELECT a FROM files.events")
            .unwrap();
        assert_eq!(
            ctx.execute_logical_plan(read).unwrap().0[0].get_row(0)[0],
            ScalarValue::Int64(4)
        );
        execute_prepared_write(&ctx, insert, use_physical);
        assert_eq!(
            first(&mut ctx, "SELECT a FROM files.events"),
            ScalarValue::Int64(20)
        );
        let (mut reopened, _) = writable_directory(dir.path());
        assert_eq!(
            first(&mut reopened, "SELECT a FROM files.other"),
            ScalarValue::Int64(20)
        );
    }
}

#[test]
fn shared_refresh_does_not_resurrect_prepared_copy_readers() {
    for physical in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (mut ctx, _) = writable_directory(dir.path());
        ctx.execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 1 AS id")
            .unwrap();
        execute_prepared_write(
            &ctx,
            &format!(
                "COPY (SELECT 2 AS id) TO '{}/events' WITH (FORMAT PARQUET, OVERWRITE true)",
                dir.path().display()
            ),
            physical,
        );
        let db = Database::from_context(ctx);
        let session = db.session(Default::default()).unwrap();
        session
            .query("CREATE TEMP TABLE tmp AS SELECT 1 AS x", &[])
            .unwrap();
        for name in ["events", "files.events"] {
            assert_eq!(
                session_value(&session, &format!("SELECT id FROM {name}")),
                ScalarValue::Int64(2)
            );
        }
    }
}

fn with_two_workers(run: impl FnOnce(goose_exec::ExecutionMode)) {
    let [mut a, mut b] =
        std::array::from_fn(|_| crate::worker_fixture::local_worker(ExecutionConfig::default()));
    run(goose_exec::ExecutionMode::DistributedTcp {
        worker_addrs: vec![a.addr(), b.addr()],
    });
    a.stop();
    b.stop();
}

#[test]
fn compressed_csv_enforces_callback_only_credit_locally_and_on_workers() {
    use goose_io::TextCompression;

    let dir = tempfile::tempdir().unwrap();
    let csv = format!("id\n{}", "42\n".repeat(100_000));
    for (codec, ext) in [
        (TextCompression::Gzip, "gz"),
        (TextCompression::Zstd, "zst"),
    ] {
        fs::write(
            dir.path().join(format!("events.csv.{ext}")),
            codec.encode_fixture(csv.as_bytes()).unwrap(),
        )
        .unwrap();
    }
    with_two_workers(|tcp| {
        for execution_mode in [goose_exec::ExecutionMode::Local, tcp] {
            for ext in ["gz", "zst"] {
                let path = dir.path().join(format!("events.csv.{ext}"));
                let remote = ScanByteBudget::new(Some(4));
                let attempted = Arc::new(AtomicUsize::default());
                let seen = attempted.clone();
                let host = ScanByteBudget::default().with_remote_charge(Some(Arc::new(move |n| {
                    seen.fetch_add(n, Ordering::Relaxed);
                    remote.charge(n)
                })));
                assert_eq!(host.remaining(), None);
                let mut ctx = SessionContext::with_config(ExecutionConfig {
                    execution_mode: execution_mode.clone(),
                    scan_byte_budget: host,
                    ..Default::default()
                });
                ctx.register_table(
                    "events",
                    goose_lakehouse::open_any_location_for_host(
                        ctx.global_context(),
                        "events",
                        path.to_str().unwrap(),
                        Default::default(),
                    )
                    .unwrap(),
                );
                ctx.apply_workspace(
                    &spec("[views.v]\nsql = 'SELECT * FROM events'"),
                    TrustedHost,
                )
                .unwrap();
                let err = ctx.execute_etl_sql("SELECT sum(id) FROM v").unwrap_err();
                assert!(
                    err.message.contains("max_scan_bytes 4"),
                    "{execution_mode:?} {ext} {err}"
                );
                assert!(attempted.load(Ordering::Relaxed) > 4);
            }
        }
    });
}

#[test]
fn header_only_csv_files_are_charged_once_locally_and_on_workers() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("small.csv"), "id\n42\n").unwrap();
    fs::write(dir.path().join("header.csv"), "id\n").unwrap();
    with_two_workers(|tcp| {
        for execution_mode in [goose_exec::ExecutionMode::Local, tcp] {
            for limit in [100, 6] {
                let budget = ScanByteBudget::tracked_for_host(
                    goose_ir::GlobalContext::current(),
                    Some(1000),
                );
                let mut ctx = SessionContext::with_config(ExecutionConfig {
                    execution_mode: execution_mode.clone(),
                    scan_byte_budget: budget.clone(),
                    ..Default::default()
                });
                ctx.apply_workspace(&spec(&format!(
                    "[limits]\nmax_scan = {limit}\n[tables.events]\nuri = ['{0}/small.csv', '{0}/header.csv']\nformat = 'csv'",
                    dir.path().display()
                )), TrustedHost).unwrap();
                let sql = "SELECT sum(id) FROM events";
                if limit == 6 {
                    let error = ctx.execute_etl_sql(sql).unwrap_err();
                    assert!(
                        error.message.contains("max_scan_bytes 6"),
                        "{execution_mode:?} {error}"
                    );
                } else {
                    assert_eq!(first(&mut ctx, sql), ScalarValue::Int64(42));
                    assert_eq!(budget.charged_bytes(), Some(9), "{execution_mode:?}");
                }
            }
        }
    });
}

#[test]
fn two_workers_scan_csv_at_the_exact_byte_ceiling() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.csv");
    fs::write(&path, format!("id\n{}", "42\n".repeat(1_000_000))).unwrap();
    with_two_workers(|execution_mode| {
        let budget = ScanByteBudget::tracked_for_host(
            goose_ir::GlobalContext::current(),
            Some(5 * 3_000_003),
        );
        let mut ctx = SessionContext::with_config(ExecutionConfig {
            execution_mode,
            scan_byte_budget: budget.clone(),
            ..Default::default()
        });
        ctx.apply_workspace(
            &spec(&format!(
                "[limits]\nmax_scan = 3000003\n[tables.events]\nuri = '{}'\nformat = 'csv'",
                path.display()
            )),
            TrustedHost,
        )
        .unwrap();
        for round in 1..=5 {
            assert_eq!(
                first(&mut ctx, "SELECT sum(id) FROM events"),
                ScalarValue::Int64(42_000_000)
            );
            assert_eq!(budget.charged_bytes(), Some(round * 3_000_003));
        }
    });
}

#[test]
fn prepared_anonymous_copy_uses_the_table_created_after_binding() {
    for (mode, expected) in [("OVERWRITE true", &[7][..]), ("OVERWRITE false", &[42])] {
        for physical in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (mut ctx, _) = writable_directory(dir.path());
            let path = dir.path().join("events");
            let logical = ctx
                .query_logical_plan(&format!(
                    "COPY (SELECT 7 AS id) TO '{}' WITH (FORMAT GOOSE, {mode})",
                    path.display()
                ))
                .unwrap();
            let plan = physical.then(|| ctx.physical_query_plan(&logical).unwrap());
            ctx.execute_etl_sql("CREATE TABLE files.events USING GOOSE AS SELECT 42 AS id")
                .unwrap();
            let result = if let Some(plan) = plan {
                ctx.execute_physical(&plan)
            } else {
                ctx.execute_logical_plan(logical)
            };
            if mode == "OVERWRITE false" {
                let error = result.unwrap_err();
                assert!(error.message.contains("already exists"), "{error}");
            } else {
                result.unwrap();
            }
            drop(ctx);
            assert!(path.is_dir());
            let (mut reopened, _) = writable_directory(dir.path());
            for name in ["events", "files.events"] {
                let SqlOutput::Rows { batches, .. } = reopened
                    .execute_etl_sql(&format!("SELECT id FROM {name} ORDER BY id"))
                    .unwrap()
                else {
                    panic!("expected rows")
                };
                let rows = batches
                    .iter()
                    .flat_map(|batch| (0..batch.num_rows).map(|i| batch.get_row(i)[0].clone()))
                    .collect::<Vec<_>>();
                assert_eq!(
                    rows,
                    expected
                        .iter()
                        .copied()
                        .map(ScalarValue::Int64)
                        .collect::<Vec<_>>(),
                    "{mode} physical={physical}"
                );
            }
        }
    }
}

#[test]
fn namespaced_native_aliases_share_a_single_physical_destination() {
    for namespace in ["ns", "ns.archive"] {
        let dir = tempfile::tempdir().unwrap();
        let mut workspace = directory_workspace(dir.path());
        workspace.defaults.catalog = Some(format!("files.{namespace}"));
        let open = || {
            let mut ctx = SessionContext::new();
            ctx.apply_workspace(&workspace, TrustedHost).unwrap();
            ctx
        };
        let path = dir.path().join(namespace.replace('.', "/")).join("events");
        let qualified = format!("files.{namespace}.events");
        let relative = format!("{namespace}.events");
        let check = |ctx: &mut SessionContext, expected| {
            assert!(path.is_dir());
            for name in ["events", &relative, &qualified] {
                assert_eq!(
                    first(ctx, &format!("SELECT id FROM {name}")),
                    ScalarValue::Int64(expected),
                    "{name}"
                );
            }
        };
        let mut ctx = open();
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE {qualified} USING GOOSE AS SELECT 42 AS id"
        ))
        .unwrap();
        check(&mut ctx, 42);
        ctx.execute_etl_sql("INSERT OVERWRITE events VALUES (11)")
            .unwrap();
        check(&mut ctx, 11);
        ctx.execute_etl_sql(&format!(
            "COPY (SELECT 9 AS id) TO '{}' WITH (FORMAT GOOSE, OVERWRITE true)",
            path.display()
        ))
        .unwrap();
        check(&mut ctx, 9);
        ctx.execute_etl_sql("CREATE OR REPLACE TABLE events AS SELECT 7 AS id")
            .unwrap();
        drop(ctx);
        check(&mut open(), 7);
    }
}

#[test]
fn writes_to_explicit_location_refresh_prepared_and_shared_readers() {
    use goose_session::context::StatementPlan;

    for mode in ["logical", "physical", "standalone"] {
        let dir = tempfile::tempdir().unwrap();
        let (mut ctx, _) = writable_directory(dir.path());
        let path = dir.path().join("other");
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE files.events USING PARQUET LOCATION '{}' AS SELECT 1 AS a, 2 AS b",
            path.display()
        ))
        .unwrap();
        let logical = ctx
            .query_logical_plan("INSERT OVERWRITE files.events VALUES (10, 20)")
            .unwrap();
        let physical = ctx.physical_query_plan(&logical).unwrap();
        if mode == "standalone" {
            let goose_sql::SqlStatement::Sink { input, spec } = goose_sql::sql_to_plan(
                "CREATE OR REPLACE TABLE files.events USING PARQUET AS SELECT 3 AS b, 4 AS a",
                &ctx,
            )
            .unwrap() else {
                panic!("expected sink")
            };
            ctx.execute_logical_plan(StatementPlan::standalone_sink(input, *spec))
                .unwrap();
        } else {
            execute_prepared_write(
                &ctx,
                &format!(
                    "COPY (SELECT 3 AS b, 4 AS a) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
                    path.display()
                ),
                mode == "physical",
            );
        }
        let read = ctx
            .query_logical_plan("SELECT a FROM files.events")
            .unwrap();
        assert_eq!(
            ctx.execute_logical_plan(read).unwrap().0[0].get_row(0)[0],
            ScalarValue::Int64(4),
            "{mode}"
        );
        for error in [
            ctx.execute_logical_plan(logical).unwrap_err(),
            ctx.execute_physical(&physical).unwrap_err(),
        ] {
            assert!(
                error.message.contains("Stale prepared plan"),
                "{mode} {error}"
            );
        }
        let db = Database::from_context(ctx);
        let writer = db.session(Default::default()).unwrap();
        let reader = db.session(Default::default()).unwrap();
        reader
            .query("CREATE TEMP TABLE tmp AS SELECT 1 AS x", &[])
            .unwrap();
        let check = |expected| {
            for session in [&writer, &reader] {
                for name in ["files.events", "files.other"] {
                    assert_eq!(
                        session_value(session, &format!("SELECT a FROM {name}")),
                        ScalarValue::Int64(expected),
                        "{mode} {name}"
                    );
                }
            }
        };
        check(4);
        writer
            .query(
                "CREATE OR REPLACE TABLE files.other USING PARQUET AS SELECT 5 AS b, 6 AS a",
                &[],
            )
            .unwrap();
        check(6);
        writer
            .query(
                &format!(
                    "COPY (SELECT 7 AS b, 8 AS a) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
                    path.display()
                ),
                &[],
            )
            .unwrap();
        check(8);
    }
}

#[test]
fn workspace_validation_sees_pending_prepared_tables() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    execute_prepared_write(
        &ctx,
        &format!(
            "CREATE TABLE events USING PARQUET LOCATION '{}/other' AS SELECT 1 AS id",
            dir.path().display()
        ),
        false,
    );
    let workspace = spec("[views.events]\nsql = 'SELECT 7 AS id'");
    let error = ctx
        .validate_workspace(&workspace, &TrustedHost)
        .unwrap_err();
    assert!(
        error.message.contains("conflicting workspace relation"),
        "{error}"
    );
    assert_eq!(
        error.message,
        ctx.apply_workspace(&workspace, TrustedHost)
            .unwrap_err()
            .message
    );
}

#[test]
fn stdin_replay_charges_the_executing_workspace_budget() {
    use std::io::Write;
    use std::process::Command;
    use std::process::Stdio;

    // Give each session its own stdin without redirecting the test runner.
    const CASE: &str = "GOOSE_TEST_STDIN_BUDGET";
    let Some(case) = GlobalContext::current().env_var(CASE) else {
        for case in ["callback-4", "callback-6", "ambient-4", "ambient-6"] {
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "workspace::stdin_replay_charges_the_executing_workspace_budget",
                ])
                .env(CASE, case)
                .stdin(Stdio::piped())
                .spawn()
                .unwrap();
            child.stdin.take().unwrap().write_all(b"id\n42\n").unwrap();
            assert!(child.wait().unwrap().success(), "{case}");
        }
        return;
    };
    let callback = case.starts_with("callback");
    let limit = if case.ends_with('4') { 4 } else { 6 };
    let budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(limit));
    let attempted = Arc::new(AtomicUsize::default());
    let mut config = ExecutionConfig::default();
    if callback {
        let remote = budget.clone();
        let seen = attempted.clone();
        config.scan_byte_budget =
            ScanByteBudget::default().with_remote_charge(Some(Arc::new(move |bytes| {
                seen.fetch_add(bytes, Ordering::Relaxed);
                remote.charge(bytes)
            })));
        assert_eq!(config.scan_byte_budget.remaining(), None);
    }
    let mut ctx = SessionContext::with_config(config);
    ctx.set_stdin_available(true);
    ctx.apply_workspace(
        &spec("[views.v]\nsql = \"SELECT * FROM read_csv('-')\""),
        TrustedHost,
    )
    .unwrap();
    let plan = ctx.query_logical_plan("SELECT id FROM v").unwrap();
    let _scope = (!callback).then(|| budget.enter());
    let result = ctx.execute_logical_plan(plan);
    if limit == 4 {
        let error = result.unwrap_err();
        assert!(error.message.contains("max_scan_bytes 4"), "{error}");
    } else {
        assert_eq!(result.unwrap().0[0].get_row(0)[0], ScalarValue::Int64(42));
        assert_eq!(budget.charged_bytes(), Some(6));
    }
    if callback {
        assert_eq!(attempted.load(Ordering::Relaxed), 6);
    }
}

#[test]
fn private_explicit_reader_follows_commits_without_publishing_its_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::from_context(SessionContext::new());
    let reader = db.session(Default::default()).unwrap();
    let writer = db.session(Default::default()).unwrap();
    reader
        .apply_workspace(&directory_workspace(dir.path()), TrustedHost)
        .unwrap();
    let path = dir.path().join("other");
    reader
        .query(
            &format!(
                "CREATE TABLE files.events USING PARQUET LOCATION '{}' AS SELECT 1 AS id",
                path.display()
            ),
            &[],
        )
        .unwrap();
    writer
        .query(
            &format!(
                "COPY (SELECT 9 AS id) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
                path.display()
            ),
            &[],
        )
        .unwrap();
    assert_eq!(
        session_value(&reader, "SELECT id FROM files.events"),
        ScalarValue::Int64(9)
    );
    assert!(writer.query("SELECT id FROM files.events", &[]).is_err());
}

fn parquet_with_sibling(root: &Path, location: &str) -> SessionContext {
    let (mut ctx, _) = writable_directory(root);
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE files.events USING PARQUET LOCATION '{}' AS SELECT 17 AS id",
        root.join(location).display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 42 AS id) TO '{}' WITH (FORMAT PARQUET)",
        root.join("events").display()
    ))
    .unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT id FROM files.events"),
        ScalarValue::Int64(17)
    );
    ctx
}

#[test]
fn purge_uses_registered_directory_only() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = parquet_with_sibling(dir.path(), "other");
    ctx.execute_etl_sql("DROP TABLE files.events PURGE")
        .unwrap();
    drop(ctx);
    assert!(!dir.path().join("other").exists());
    let (mut reopened, _) = writable_directory(dir.path());
    assert_eq!(
        first(&mut reopened, "SELECT id FROM files.events"),
        ScalarValue::Int64(42)
    );
}

#[test]
fn explicit_parquet_file_survives_sibling_directory_discovery() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = parquet_with_sibling(dir.path(), "events.parquet");
    let path = dir.path().join("events.parquet");
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 7 AS id) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
        path.display()
    ))
    .unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT id FROM files.events"),
        ScalarValue::Int64(7)
    );
    ctx.execute_etl_sql("INSERT OVERWRITE files.events VALUES (99)")
        .unwrap();
    drop(ctx);
    let (mut reopened, _) = writable_directory(dir.path());
    reopened
        .register_parquet("explicit_file", vec![path])
        .unwrap();
    assert_eq!(
        first(&mut reopened, "SELECT id FROM explicit_file"),
        ScalarValue::Int64(99)
    );
    assert_eq!(
        first(&mut reopened, "SELECT id FROM files.events"),
        ScalarValue::Int64(42)
    );
}

#[test]
fn information_schema_keeps_active_directory_namespace_after_copy() {
    for namespace in ["ns", "ns.archive"] {
        let dir = tempfile::tempdir().unwrap();
        let mut workspace = directory_workspace(dir.path());
        workspace.defaults.catalog = Some(format!("files.{namespace}"));
        let mut ctx = SessionContext::new();
        ctx.apply_workspace(&workspace, TrustedHost).unwrap();
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE files.{namespace}.events USING GOOSE AS SELECT 42 AS id"
        ))
        .unwrap();
        let check = |ctx: &mut SessionContext| {
            assert_eq!(
                first(
                    ctx,
                    &format!(
                        "SELECT count(*) FROM information_schema.tables WHERE table_catalog = 'files' AND table_schema = '{namespace}' AND table_name = 'events'"
                    )
                ),
                ScalarValue::Int64(1)
            );
            assert_eq!(
                first(
                    ctx,
                    "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '%.events'"
                ),
                ScalarValue::Int64(0)
            );
        };
        check(&mut ctx);
        let path = dir.path().join(namespace.replace('.', "/")).join("events");
        ctx.execute_etl_sql(&format!(
            "COPY (SELECT 7 AS id) TO '{}' WITH (FORMAT GOOSE, OVERWRITE true)",
            path.display()
        ))
        .unwrap();
        check(&mut ctx);
    }
}

fn assert_no_implicit_sink(ctx: &mut SessionContext, sql: &str) {
    let err = ctx.execute_etl_sql(sql).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{sql}: {err}");
    assert!(err.message.contains("writable sink target"), "{sql}: {err}");
}

#[test]
fn parquet_file_list_cannot_replace_its_parent_directory() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut ctx = SessionContext::new();
    for (file, id) in [("a", 1), ("b", 2), ("unrelated", 42)] {
        ctx.execute_etl_sql(&format!(
            "COPY (SELECT {id} AS id) TO '{}/{file}.parquet' WITH (FORMAT PARQUET)",
            root.display()
        ))
        .unwrap();
    }
    let paths = vec![root.join("a.parquet"), root.join("b.parquet")];
    ctx.register_parquet("customer", paths.clone()).unwrap();
    let sibling = root.join("unrelated.parquet");
    let original = fs::read(&sibling).unwrap();
    for sql in [
        "CALL load_sample('tpch', 0.01, table='customer', format='parquet', overwrite=true)",
        "CREATE OR REPLACE TABLE customer USING PARQUET AS SELECT 7 AS id",
        "INSERT OVERWRITE customer VALUES (7)",
    ] {
        assert_no_implicit_sink(&mut ctx, sql);
        assert_eq!(fs::read(&sibling).unwrap(), original);
        let mut reader = SessionContext::new();
        reader.register_parquet("customer", paths.clone()).unwrap();
        reader
            .register_parquet("unrelated", vec![sibling.clone()])
            .unwrap();
        assert_eq!(
            first(
                &mut reader,
                "SELECT count(DISTINCT id) FROM customer WHERE id IN (1, 2)"
            ),
            ScalarValue::Int64(2)
        );
        assert_eq!(
            first(&mut reader, "SELECT id FROM unrelated"),
            ScalarValue::Int64(42)
        );
    }
}

#[test]
fn sample_overwrite_publishes_the_registered_iceberg_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("physical");
    let (mut ctx, open) = registered_iceberg_customer(dir.path(), &path);
    ctx.execute_etl_sql(
        "CALL load_sample('tpch', 0.01, table='customer', format='iceberg', overwrite=true)",
    )
    .unwrap();
    assert_published_customer(&mut ctx, &mut open(), &path);
}

#[test]
fn sample_explicit_location_publishes_the_registered_iceberg_revision() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let path = root.join("customer");
    let (mut ctx, open) = registered_iceberg_customer(root, &path);
    let load = |root: &Path| {
        format!(
            "CALL load_sample('tpch', 0.01, table='customer', format='iceberg', location='{}', overwrite=true)",
            root.display()
        )
    };
    let other = root.join("elsewhere");
    assert!(ctx.execute_etl_sql(&load(&other)).is_err());
    assert!(!other.exists());
    assert_eq!(
        first(&mut open(), "SELECT id FROM customer"),
        ScalarValue::Int64(42)
    );
    ctx.execute_etl_sql(&load(root)).unwrap();
    assert_published_customer(&mut ctx, &mut open(), &path);
}

#[test]
fn sample_publishes_existing_and_new_iceberg_catalog_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("customer");
    let (mut ctx, open) = registered_iceberg_customer(dir.path(), &path);
    ctx.execute_etl_sql(
        "CALL load_sample('tpch', 0.01, tables=('customer','nation'), format='iceberg', overwrite=true)",
    )
    .unwrap();
    let mut fresh = open();
    assert_published_customer(&mut ctx, &mut fresh, &path);
    assert_eq!(
        first(&mut fresh, "SELECT count(*) FROM lake.sales.nation"),
        ScalarValue::Int64(25)
    );
}

fn sales_catalog(root: &Path) -> SessionContext {
    let mut ctx = SessionContext::new();
    ctx.apply_workspace_text(
        &format!(
            r#"[defaults]
catalog="lake.sales"
[catalogs.lake]
type="iceberg"
uri="{}"
read_only=false"#,
            root.to_string_lossy().replace('\\', "\\\\")
        ),
        goose_lakehouse::workspace::TrustPosture::TrustedHost,
    )
    .unwrap();
    ctx
}

fn registered_iceberg_customer<'a>(
    root: &'a Path,
    path: &Path,
) -> (SessionContext, impl Fn() -> SessionContext + 'a) {
    SessionContext::new()
        .execute_etl_sql(&format!(
            "CREATE TABLE staging USING ICEBERG LOCATION '{}' AS SELECT 42 AS id",
            path.display()
        ))
        .unwrap();
    let open = || sales_catalog(root);
    let mut ctx = open();
    ctx.execute_etl_sql(&format!(
        "REGISTER TABLE lake.sales.customer USING ICEBERG LOCATION '{}'",
        path.display()
    ))
    .unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT id FROM lake.sales.customer"),
        ScalarValue::Int64(42)
    );
    (ctx, open)
}

fn assert_published_customer(ctx: &mut SessionContext, fresh: &mut SessionContext, path: &Path) {
    let count = "SELECT count(*) FROM customer";
    assert_eq!(first(ctx, count), ScalarValue::Int64(1500));
    assert_eq!(
        first(ctx, "SELECT count(*) FROM lake.sales.customer"),
        ScalarValue::Int64(1500)
    );
    assert_eq!(first(fresh, count), ScalarValue::Int64(1500));
    let mut physical = SessionContext::new();
    // A mounted reader follows the CAS pointer, independent of the standalone version hint.
    let cat = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        path.parent().unwrap().to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    let ptr = cat
        .load_table(&["sales".into()], "customer")
        .unwrap()
        .unwrap()
        .pointer;
    let meta = goose_io::local_path_from_location(&ptr.metadata_location).unwrap();
    let meta = meta.canonicalize().unwrap_or(meta);
    let expected = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    assert!(
        meta.starts_with(expected.join("metadata")),
        "{} is not under {}",
        meta.display(),
        expected.join("metadata").display()
    );
    physical.register_iceberg("customer", meta, None).unwrap();
    assert_eq!(first(&mut physical, count), ScalarValue::Int64(1500));
}

#[test]
fn information_schema_lists_root_and_active_directory_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, mut workspace) = writable_directory(dir.path());
    ctx.execute_etl_sql("CREATE TABLE files.events USING GOOSE AS SELECT 42 AS id")
        .unwrap();
    drop(ctx);
    workspace.defaults.catalog = Some("files.ns".into());
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    ctx.execute_etl_sql("CREATE TABLE files.ns.ev USING GOOSE AS SELECT 17 AS id")
        .unwrap();
    for (schema, table, name, id) in [
        ("default", "events", "files.events", 42),
        ("ns", "ev", "files.ns.ev", 17),
    ] {
        assert_eq!(
            first(&mut ctx, &format!("SELECT id FROM {name}")),
            ScalarValue::Int64(id)
        );
        for sql in [
            format!(
                "SELECT count(*) FROM information_schema.tables WHERE table_catalog='files' AND table_schema='{schema}' AND table_name='{table}'"
            ),
            format!(
                "SELECT count(*) FROM information_schema.schemata WHERE catalog_name='files' AND schema_name='{schema}'"
            ),
        ] {
            assert_eq!(first(&mut ctx, &sql), ScalarValue::Int64(1), "{sql}");
        }
    }
    assert_eq!(
        first(
            &mut ctx,
            "SELECT count(*) FROM information_schema.tables WHERE table_catalog='files'"
        ),
        ScalarValue::Int64(2)
    );
}

#[test]
fn directory_native_purge_removes_only_the_dedicated_dataset_before_and_after_reopen() {
    for reopen in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events");
        let (mut ctx, _) = writable_directory(dir.path());
        ctx.execute_etl_sql("CREATE TABLE files.events USING GOOSE AS SELECT 17 AS id")
            .unwrap();
        if reopen {
            ctx = writable_directory(dir.path()).0;
        }
        assert!(path.is_dir());
        let error = ctx.execute_etl_sql("DROP TABLE files.events").unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql);
        assert!(error.message.contains("PURGE"), "{error}");
        assert!(path.is_dir());
        assert_eq!(
            first(&mut ctx, "SELECT id FROM files.events"),
            ScalarValue::Int64(17)
        );
        ctx.execute_etl_sql("DROP TABLE files.events PURGE")
            .unwrap();
        assert!(!path.exists());
        assert_eq!(
            ctx.execute_etl_sql("SELECT * FROM files.events")
                .unwrap_err()
                .code,
            ErrorCode::TableNotFound
        );
    }
}

fn directory_namespace(path: &Path, namespace: &str) -> SessionContext {
    let mut workspace = directory_workspace(path);
    workspace.defaults.catalog = Some(format!("files.{namespace}"));
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(&workspace, TrustedHost).unwrap();
    ctx
}

#[test]
fn purge_rechecks_dataset_ownership_before_removing_any_files() {
    for format in ["PARQUET", "ICEBERG"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut ctx = writable_directory(root).0;
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE files.events USING {format} AS SELECT 42 AS id"
        ))
        .unwrap();
        let dataset = root.join("events");
        for foreign in [
            "notes.txt",
            "db.goose",
            "db.goose.wal",
            "db.goose.tmp.parquet",
            "other.csv",
        ] {
            let path = dataset.join(foreign);
            fs::write(&path, b"preserve").unwrap();
            for mut reader in [ctx.fork(), writable_directory(root).0] {
                assert!(
                    reader
                        .execute_etl_sql("DROP TABLE files.events PURGE")
                        .is_err(),
                    "{format} {foreign}"
                );
                assert_eq!(fs::read(&path).unwrap(), b"preserve");
                assert_eq!(
                    first(&mut ctx, "SELECT id FROM files.events"),
                    ScalarValue::Int64(42)
                );
            }
            fs::remove_file(path).unwrap();
        }
        let child = dataset.join("orders");
        write_parquet_id(&child.join("part.parquet"), 17);
        for mut reader in [ctx.fork(), writable_directory(root).0] {
            assert!(
                reader
                    .execute_etl_sql("DROP TABLE files.events PURGE")
                    .is_err()
            );
            assert!(child.join("part.parquet").exists());
        }
        fs::remove_dir_all(child).unwrap();
        if format == "ICEBERG" {
            let foreign = dataset.join("data/foreign.parquet");
            fs::write(&foreign, b"unreferenced").unwrap();
            assert!(
                ctx.execute_etl_sql("DROP TABLE files.events PURGE")
                    .is_err()
            );
            assert!(foreign.exists());
            fs::remove_file(foreign).unwrap();
        }
        ctx.execute_etl_sql("DROP TABLE files.events PURGE")
            .unwrap();
        assert!(!dataset.exists());
    }
}

#[test]
fn purge_accepts_only_populated_hive_partition_directories() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let dataset = root.join("events");
    let partition = dataset.join("year=2026/month=12");
    write_parquet_id(&partition.join("part.parquet"), 42);
    let mut ctx = writable_directory(root).0;
    let empty = dataset.join("year=2027");
    fs::create_dir(&empty).unwrap();
    assert!(
        ctx.execute_etl_sql("DROP TABLE files.events PURGE")
            .is_err()
    );
    assert!(partition.join("part.parquet").exists());
    fs::remove_dir(empty).unwrap();
    ctx.execute_etl_sql("DROP TABLE files.events PURGE")
        .unwrap();
    assert!(!dataset.exists());
}

#[test]
fn information_schema_distinguishes_directory_root_from_literal_default() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = directory_namespace(dir.path(), "default");
    ctx.execute_etl_sql("CREATE TABLE files.events USING GOOSE AS SELECT 42 AS id")
        .unwrap();
    ctx.execute_etl_sql("CREATE TABLE files.default.events USING GOOSE AS SELECT 17 AS id")
        .unwrap();
    for mut reader in [ctx, directory_namespace(dir.path(), "default")] {
        for (schema, table, id) in [
            ("", "files.events", 42),
            ("default", "files.default.events", 17),
        ] {
            assert_eq!(
                first(&mut reader, &format!("SELECT id FROM {table}")),
                ScalarValue::Int64(id)
            );
            for sql in [
                format!(
                    "SELECT count(*) FROM information_schema.tables WHERE table_catalog='files' AND table_schema='{schema}' AND table_name='events'"
                ),
                format!(
                    "SELECT count(*) FROM information_schema.columns WHERE table_catalog='files' AND table_schema='{schema}' AND table_name='events' AND column_name='id'"
                ),
                format!(
                    "SELECT count(*) FROM information_schema.schemata WHERE catalog_name='files' AND schema_name='{schema}'"
                ),
            ] {
                assert_eq!(first(&mut reader, &sql), ScalarValue::Int64(1), "{sql}");
            }
        }
    }
}

#[test]
fn sample_if_not_exists_skips_relations_without_writable_sinks() {
    for memory in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut ctx = writable_directory(dir.path()).0;
        if memory {
            register_row(&mut ctx, "customer", "SELECT 42 AS id");
        } else {
            let paths = ["a.parquet", "b.parquet"].map(|file| dir.path().join(file));
            for path in &paths {
                ctx.execute_etl_sql(&format!(
                    "COPY (SELECT 21 AS id) TO '{}' WITH (FORMAT PARQUET)",
                    path.display()
                ))
                .unwrap();
            }
            ctx.register_parquet("customer", paths.to_vec()).unwrap();
        }
        let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(
            "CALL load_sample('tpch', 0.01, tables=('customer','nation'), format='parquet', if_not_exists=true)"
        ).unwrap() else { panic!("missing sample summary") };
        assert_eq!(batches[0].get_row(0)[4].to_string(), "skipped");
        assert_eq!(batches[0].get_row(1)[4].to_string(), "loaded");
        assert_eq!(
            first(&mut ctx, "SELECT sum(id) FROM customer").to_string(),
            "42"
        );
        assert_eq!(
            first(
                &mut writable_directory(dir.path()).0,
                "SELECT count(*) FROM nation"
            ),
            ScalarValue::Int64(25)
        );
    }
}

#[test]
fn flat_parquet_namespace_survives_purge_and_implicit_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut ctx = directory_namespace(root, "ns");
    let replace = "CREATE OR REPLACE TABLE files.ns USING PARQUET AS SELECT 99 AS id";
    for (table, id) in [("orders", 1), ("customers", 2)] {
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE files.ns.{table} USING PARQUET LOCATION '{}/ns/{table}.parquet' AS SELECT {id} AS id",
            root.display()
        )).unwrap();
        for reader in [&mut ctx, &mut writable_directory(root).0] {
            for sql in [replace, "DROP TABLE files.ns PURGE"] {
                let error = reader.execute_etl_sql(sql).unwrap_err();
                assert!(
                    matches!(error.code, ErrorCode::InvalidSql | ErrorCode::TableNotFound),
                    "{error}"
                );
            }
            assert!(root.join(format!("ns/{table}.parquet")).is_file());
            assert_eq!(
                first(reader, "SELECT id FROM files.ns.orders"),
                ScalarValue::Int64(1)
            );
            assert_eq!(
                first(reader, &format!("SELECT id FROM files.ns.{table}")),
                ScalarValue::Int64(id)
            );
        }
    }
}

#[test]
fn iceberg_snapshot_and_hive_partition_are_not_independent_tables() {
    for iceberg in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut ctx = writable_directory(root).0;
        let child = if iceberg {
            ctx.execute_etl_sql("CREATE TABLE files.events USING ICEBERG AS SELECT 42 AS id")
                .unwrap();
            let snapshot = fs::read_dir(root.join("events/data"))
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .find(|name| name.starts_with("snap-"))
                .unwrap();
            format!(r#"files.events.data."{snapshot}""#)
        } else {
            write_parquet_id(&root.join("events/year=2026/part-00000.parquet"), 42);
            r#"files.events."year=2026""#.to_owned()
        };
        for mut reader in [ctx, writable_directory(root).0] {
            for sql in [
                format!("DROP TABLE {child} PURGE"),
                format!("CREATE OR REPLACE TABLE {child} USING PARQUET AS SELECT 99 AS id"),
                format!("CREATE TABLE {child}.nested USING PARQUET AS SELECT 99 AS id"),
            ] {
                let error = reader.execute_etl_sql(&sql).unwrap_err();
                assert!(
                    matches!(error.code, ErrorCode::InvalidSql | ErrorCode::TableNotFound),
                    "{sql}: {error}"
                );
            }
            assert_eq!(
                first(
                    &mut writable_directory(root).0,
                    "SELECT id FROM files.events"
                ),
                ScalarValue::Int64(42)
            );
        }
    }
}

#[test]
fn explicit_sample_catalog_retains_active_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = sales_catalog(dir.path());
    ctx.execute_etl_sql(
        "CREATE TABLE lake.sales.nation USING ICEBERG AS SELECT 42 AS id;
        CREATE TABLE lake.default.nation USING ICEBERG AS SELECT 88 AS id;
        CALL load_sample('tpch', 0.01, table='nation', catalog='lake', format='iceberg', overwrite=true)",
    )
    .unwrap();
    let mut fresh = sales_catalog(dir.path());
    assert_eq!(
        first(&mut fresh, "SELECT count(*) FROM lake.sales.nation"),
        ScalarValue::Int64(25)
    );
    assert_eq!(
        first(&mut fresh, "SELECT count(*) FROM lake.default.nation"),
        ScalarValue::Int64(1)
    );
    assert_eq!(
        first(&mut fresh, "SELECT id FROM lake.default.nation"),
        ScalarValue::Int64(88)
    );
}

#[test]
fn sample_publication_is_independent_of_newer_physical_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("physical");
    SessionContext::new()
        .execute_etl_sql(&format!(
            "CREATE TABLE staging USING ICEBERG LOCATION '{}' AS SELECT 1 AS id;
         INSERT INTO staging SELECT 2 AS id; INSERT INTO staging SELECT 3 AS id",
            path.display()
        ))
        .unwrap();
    let metadata = path.join("metadata");
    assert!(metadata.join("v3.metadata.json").is_file());
    let mut ctx = sales_catalog(dir.path());
    ctx.execute_etl_sql(&format!(
        "REGISTER TABLE lake.sales.customer USING ICEBERG LOCATION '{}'",
        metadata.join("v1.metadata.json").display()
    ))
    .unwrap();
    assert_eq!(
        first(&mut ctx, "SELECT count(*) FROM customer"),
        ScalarValue::Int64(1)
    );
    ctx.execute_etl_sql(
        "CALL load_sample('tpch', 0.01, table='customer', format='iceberg', overwrite=true)",
    )
    .unwrap();
    let hint = fs::read_to_string(metadata.join("version-hint.text")).unwrap();
    assert_eq!(hint.trim(), "3");
    assert_published_customer(&mut ctx, &mut sales_catalog(dir.path()), &path);
}

#[test]
fn sample_directory_conflict_precedes_all_publication() {
    for (format, single_part) in [("parquet", true), ("parquet", false), ("iceberg", false)] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut ctx = writable_directory(root).0;
        if single_part {
            ctx.execute_etl_sql(&format!(
                "COPY (SELECT 42 AS id) TO '{}/region/part.parquet' WITH (FORMAT PARQUET)",
                root.display()
            ))
            .unwrap();
        } else {
            ctx.execute_etl_sql(&format!(
                "CREATE TABLE region USING {format} AS SELECT 42 AS id"
            ))
            .unwrap();
        }
        let notes = root.join("region/notes.txt");
        fs::write(&notes, "preserve").unwrap();
        for location in [String::new(), format!(", location='{}'", root.display())] {
            let sql = format!(
                "CALL load_sample('tpch', 0.01, tables=('nation','region'), format='{format}', overwrite=true{location})"
            );
            let error = ctx.execute_etl_sql(&sql).unwrap_err();
            if !single_part {
                assert_eq!(error.code, ErrorCode::CasConflict, "{sql}: {error}");
            }
            assert!(!root.join("nation").exists(), "{sql}");
            let mut fresh = writable_directory(root).0;
            assert_eq!(
                fresh
                    .execute_etl_sql("SELECT count(*) FROM nation")
                    .unwrap_err()
                    .code,
                ErrorCode::TableNotFound
            );
            assert_eq!(
                first(&mut fresh, "SELECT id FROM region"),
                ScalarValue::Int64(42)
            );
            assert_eq!(fs::read_to_string(&notes).unwrap(), "preserve");
        }
    }
}

#[test]
fn skipped_sample_reports_rediscovered_storage_format() {
    for format in ["goose", "parquet", "iceberg"] {
        let dir = tempfile::tempdir().unwrap();
        writable_directory(dir.path())
            .0
            .execute_etl_sql(&format!(
                "CREATE TABLE nation USING {format} AS SELECT 25 AS id"
            ))
            .unwrap();
        let mut ctx = writable_directory(dir.path()).0;
        let SqlOutput::Rows { batches, .. } = ctx
            .execute_etl_sql("CALL load_sample('tpch', 0.01, table='nation', if_not_exists=true)")
            .unwrap()
        else {
            panic!("missing sample summary")
        };
        let row = batches[0].get_row(0);
        assert_eq!(row[4].to_string(), "skipped");
        assert_eq!(row[2].to_string(), format);
    }
}

#[test]
fn explicit_parquet_registration_can_append_without_owning_seed_files() {
    let dir = tempfile::tempdir().unwrap();
    let seed = dir.path().join("seed.parquet");
    write_parquet_id(&seed, 42);
    let original = fs::read(&seed).unwrap();
    let mut ctx = SessionContext::new();
    ctx.register_parquet_dir("tgt_tbl", dir.path()).unwrap();
    ctx.execute_etl_sql("INSERT INTO tgt_tbl SELECT 43 AS id")
        .unwrap();
    assert_eq!(
        first(
            &mut ctx,
            "SELECT count(DISTINCT id) FROM tgt_tbl WHERE id IN (42, 43)"
        ),
        ScalarValue::Int64(2)
    );
    for sql in [
        "INSERT OVERWRITE tgt_tbl SELECT 99 AS id",
        "DROP TABLE tgt_tbl PURGE",
    ] {
        assert!(ctx.execute_etl_sql(sql).is_err(), "{sql}");
        assert_eq!(fs::read(&seed).unwrap(), original);
    }
}

#[test]
fn writer_prefixes_do_not_grant_ownership_of_a_parquet_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut ctx = directory_namespace(root, "ns");
    let tables = [("data-orders", 1), ("part-customers", 2)];
    let originals = tables.map(|(table, id)| {
        let path = root.join(format!("ns/{table}.parquet"));
        ctx.execute_etl_sql(&format!(
            r#"CREATE TABLE files.ns."{table}" USING PARQUET LOCATION '{}' AS SELECT {id} AS id"#,
            path.display()
        ))
        .unwrap();
        fs::read(path).unwrap()
    });
    drop(ctx);
    let copy = format!(
        "COPY (SELECT 99 AS id) TO '{}/ns' WITH (FORMAT PARQUET, OVERWRITE true)",
        root.display()
    );
    for (sql, expected) in [
        ("DROP TABLE files.ns PURGE", ErrorCode::InvalidSql),
        (
            "CREATE OR REPLACE TABLE files.ns USING PARQUET AS SELECT 99 AS id",
            ErrorCode::InvalidSql,
        ),
        (copy.as_str(), ErrorCode::CasConflict),
    ] {
        let error = writable_directory(root).0.execute_etl_sql(sql).unwrap_err();
        assert_eq!(error.code, expected, "{sql}: {error}");
        let mut reader = writable_directory(root).0;
        for ((table, id), original) in tables.iter().zip(&originals) {
            assert_eq!(
                &fs::read(root.join(format!("ns/{table}.parquet"))).unwrap(),
                original
            );
            assert_eq!(
                first(
                    &mut reader,
                    &format!(r#"SELECT id FROM files.ns."{table}""#)
                ),
                ScalarValue::Int64(*id)
            );
        }
    }
}

#[test]
fn iceberg_snapshot_cannot_be_mutated_through_an_independent_destination() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    writable_directory(root)
        .0
        .execute_etl_sql("CREATE TABLE files.events USING ICEBERG AS SELECT 42 AS id")
        .unwrap();
    let events = root.join("events");
    let data = events.join("data");
    let snapshot = fs::read_dir(&data)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("snap-")
        })
        .unwrap();
    let child = snapshot.file_name().unwrap().to_str().unwrap();
    let mut registered = SessionContext::new();
    registered
        .register_iceberg("parent", &events, None)
        .unwrap();
    registered
        .register_parquet_dir("nested", &snapshot)
        .unwrap();
    for (mut ctx, sql) in [
        (
            writable_directory(&data).0,
            format!(r#"DROP TABLE files."{child}" PURGE"#),
        ),
        (registered.fork(), "DROP TABLE nested PURGE".to_owned()),
        (
            registered,
            "INSERT OVERWRITE nested SELECT 99 AS id".to_owned(),
        ),
        (
            SessionContext::new(),
            format!(
                "CREATE OR REPLACE TABLE nested USING PARQUET LOCATION '{}' AS SELECT 99 AS id",
                snapshot.display()
            ),
        ),
        (
            writable_directory(root).0,
            format!(
                "COPY (SELECT 99 AS id) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
                snapshot.display()
            ),
        ),
    ] {
        let error = ctx.execute_etl_sql(&sql).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}: {error}");
        assert_eq!(
            first(
                &mut writable_directory(root).0,
                "SELECT id FROM files.events"
            ),
            ScalarValue::Int64(42)
        );
    }
}

#[test]
fn individual_writer_parts_cannot_be_purged_or_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    writable_directory(root)
        .0
        .execute_etl_sql(
            "CREATE TABLE files.events USING PARQUET AS SELECT 42 AS id;
         INSERT INTO files.events SELECT 43 AS id",
        )
        .unwrap();
    let part = fs::read_dir(root.join("events"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "parquet"))
        .unwrap();
    let name = part.file_stem().unwrap().to_str().unwrap();
    let original = fs::read(&part).unwrap();
    for sql in [
        format!(r#"DROP TABLE files.events."{name}" PURGE"#),
        format!(
            "COPY (SELECT 99 AS id) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
            part.display()
        ),
    ] {
        let error = writable_directory(root)
            .0
            .execute_etl_sql(&sql)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}: {error}");
        assert_eq!(fs::read(&part).unwrap(), original);
        assert_eq!(
            first(
                &mut writable_directory(root).0,
                "SELECT count(*) FROM files.events"
            ),
            ScalarValue::Int64(2)
        );
    }
}

#[test]
fn empty_hive_partition_cannot_be_purged_or_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let events = root.join("events");
    SessionContext::new()
        .execute_etl_sql(&format!(
            "COPY (SELECT 42 AS id, '' AS bucket) TO '{}' WITH (FORMAT PARQUET, PARTITION_BY (bucket))",
            events.display()
        ))
        .unwrap();
    for sql in [
        r#"DROP TABLE files.events."bucket=" PURGE"#.to_owned(),
        format!(
            "COPY (SELECT 99 AS id) TO '{}/bucket=' WITH (FORMAT PARQUET, OVERWRITE true)",
            events.display()
        ),
        format!(
            "COPY (SELECT 'wrong' AS id, '' AS bucket) TO '{}/bucket=/extra.parquet' WITH (FORMAT PARQUET, OVERWRITE false)",
            events.display()
        ),
        format!(
            "COPY (SELECT 99 AS id, '' AS bucket) TO '{}/bucket=' WITH (FORMAT PARQUET, OVERWRITE false)",
            events.display()
        ),
    ] {
        let error = writable_directory(root)
            .0
            .execute_etl_sql(&sql)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}: {error}");
        assert!(!events.join("bucket=/extra.parquet").exists());
        let mut fresh = writable_directory(root).0;
        assert_eq!(
            first(&mut fresh, "SELECT * FROM files.events"),
            ScalarValue::Int64(42)
        );
        assert_eq!(
            first(&mut fresh, "SELECT count(*) FROM files.events"),
            ScalarValue::Int64(1)
        );
    }
}

#[test]
fn mounted_hive_values_survive_discovery_and_whole_dataset_overwrite() {
    for (literal, encoded) in [
        ("''", ""),
        ("'foo.goose'", "foo.goose"),
        ("CAST(NULL AS VARCHAR)", "__HIVE_DEFAULT_PARTITION__"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let events = dir.path().join("events");
        let copy = |id, options: &str| {
            format!(
                "COPY (SELECT {id} AS id, {literal} AS bucket UNION ALL SELECT 2 AS id, 'a' AS bucket) TO '{}' WITH (FORMAT PARQUET, PARTITION_BY (bucket){options})",
                events.display()
            )
        };
        for (id, options) in [(1, ""), (3, ", OVERWRITE true")] {
            writable_directory(dir.path())
                .0
                .execute_etl_sql(&copy(id, options))
                .unwrap();
            assert!(events.join(format!("bucket={encoded}")).is_dir());
            let mut reader = writable_directory(dir.path()).0;
            assert_eq!(
                first(&mut reader, "SELECT count(*) FROM files.events"),
                ScalarValue::Int64(2)
            );
            assert_eq!(
                first(
                    &mut reader,
                    "SELECT count(*) FROM files.events WHERE id = 3"
                ),
                ScalarValue::Int64(i64::from(id == 3))
            );
        }
        writable_directory(dir.path())
            .0
            .execute_etl_sql("DROP TABLE files.events PURGE")
            .unwrap();
        assert!(!events.exists());
    }
}

#[test]
fn invalid_sample_storage_fails_before_the_first_table_is_published() {
    for (format, expected) in [
        ("iceberg", ErrorCode::DataCorruption),
        ("goose", ErrorCode::CasConflict),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let region = if format == "iceberg" {
            let part = root.join("region/data/part-00001.parquet");
            SessionContext::new()
                .execute_etl_sql(&format!(
                    "COPY (SELECT 42 AS id) TO '{}' WITH (FORMAT PARQUET)",
                    part.display()
                ))
                .unwrap();
            part
        } else {
            let part = root.join("region/unrelated.goose");
            fs::create_dir_all(part.parent().unwrap()).unwrap();
            fs::write(&part, b"unrelated bytes").unwrap();
            part
        };
        assert_sample_rejected(root, &region, format, "overwrite=true", expected);
    }
}

fn assert_sample_rejected(
    root: &Path,
    region: &Path,
    format: &str,
    mode: &str,
    expected: ErrorCode,
) {
    let before = fs::read(region).unwrap();
    let sql = format!(
        "CALL load_sample('tpch', 0.01, tables=('nation','region'), format='{format}', {mode}, location='{}')",
        root.display()
    );
    let error = SessionContext::new().execute_etl_sql(&sql).unwrap_err();
    assert_eq!(error.code, expected, "{sql}: {error}");
    assert_eq!(fs::read(region).unwrap(), before);
    assert!(
        !root.join("nation").exists() && !root.join("nation.goose").exists(),
        "{sql}"
    );
    assert_eq!(
        writable_directory(root)
            .0
            .execute_etl_sql("SELECT count(*) FROM files.nation")
            .unwrap_err()
            .code,
        ErrorCode::TableNotFound
    );
}

#[test]
fn sample_overwrite_checks_iceberg_commit_state_before_publishing() {
    for (field, original, invalid, expected) in [
        ("current-schema-id", 0, 999, ErrorCode::DataCorruption),
        ("last-sequence-number", 1, i64::MAX, ErrorCode::Overflow),
        ("next-row-id", 1, i64::MAX, ErrorCode::Overflow),
        ("next-row-id", 1, i64::MAX - 4, ErrorCode::Overflow),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        writable_directory(root)
            .0
            .execute_etl_sql("CREATE TABLE files.region USING ICEBERG AS SELECT 42 AS id")
            .unwrap();
        let path = root.join("region/metadata/v1.metadata.json");
        let metadata = fs::read_to_string(&path).unwrap();
        let key = format!(r#""{field}": "#);
        let changed = metadata.replace(&format!("{key}{original}"), &format!("{key}{invalid}"));
        assert_ne!(metadata, changed);
        fs::write(&path, changed).unwrap();
        assert_sample_rejected(root, &path, "iceberg", "overwrite=true", expected);
    }
}

#[test]
fn sample_overwrite_can_use_the_last_available_iceberg_row_ids() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    writable_directory(root)
        .0
        .execute_etl_sql("CREATE TABLE files.region USING ICEBERG AS SELECT 42 AS id")
        .unwrap();
    let path = root.join("region/metadata/v1.metadata.json");
    let metadata = fs::read_to_string(&path).unwrap();
    let changed = metadata.replace(
        r#""next-row-id": 1"#,
        &format!(r#""next-row-id": {}"#, i64::MAX - 5),
    );
    fs::write(path, changed).unwrap();
    SessionContext::new()
        .execute_etl_sql(&format!(
            "CALL load_sample('tpch', 0.01, table='region', format='iceberg', overwrite=true, location='{}')",
            root.display()
        ))
        .unwrap();
    let updated = fs::read_to_string(root.join("region/metadata/v2.metadata.json")).unwrap();
    assert!(updated.contains(&format!(r#""next-row-id": {}"#, i64::MAX)));
}

#[test]
fn hidden_entries_survive_dataset_replacement() {
    for relative in [
        ".archive=1/orders.parquet",
        "bucket=/.private.parquet",
        "__HIVE_DEFAULT_PARTITION__=1/orders.parquet",
        "bucket=/_private.parquet",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        writable_directory(root)
            .0
            .execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 42 AS id")
            .unwrap();
        let path = root.join("events").join(relative);
        write_parquet_id(&path, 17);
        let before = fs::read(&path).unwrap();
        for sql in [
            "CREATE OR REPLACE TABLE files.events USING PARQUET AS SELECT 99 AS id".to_owned(),
            format!(
                "COPY (SELECT 99 AS id) TO '{}/events' WITH (FORMAT PARQUET, OVERWRITE true)",
                root.display()
            ),
        ] {
            let mut ctx = writable_directory(root).0;
            assert_eq!(
                first(&mut ctx, "SELECT count(*) FROM files.events"),
                ScalarValue::Int64(1)
            );
            let error = ctx.execute_etl_sql(&sql).unwrap_err();
            assert_eq!(error.code, ErrorCode::CasConflict, "{relative}: {error}");
            assert_eq!(fs::read(&path).unwrap(), before);
            assert_eq!(
                first(
                    &mut writable_directory(root).0,
                    "SELECT id FROM files.events"
                ),
                ScalarValue::Int64(42)
            );
        }
    }
}

#[test]
fn copy_rejects_hidden_partition_columns_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let events = dir.path().join("events");
    for name in [".bucket", "__HIVE_DEFAULT_PARTITION__"] {
        let sql = format!(
            r#"COPY (SELECT 1 AS id, 'x' AS "{name}") TO '{}' WITH (FORMAT PARQUET, PARTITION_BY ("{name}"))"#,
            events.display()
        );
        let error = SessionContext::new().execute_etl_sql(&sql).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{error}");
        assert!(error.to_string().contains("hidden"), "{error}");
        assert!(!events.exists());
    }
}

#[test]
fn hive_sibling_does_not_block_other_tables() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut ctx = writable_directory(root).0;
    ctx.execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 42 AS id")
        .unwrap();
    fs::create_dir(root.join("a=b")).unwrap();
    ctx.execute_etl_sql("INSERT INTO files.events SELECT 43 AS id")
        .unwrap();
    ctx.execute_etl_sql("CREATE TABLE files.other USING PARQUET AS SELECT 42 AS id")
        .unwrap();
    let mut fresh = writable_directory(root).0;
    assert_eq!(
        first(&mut fresh, "SELECT count(*) FROM files.events"),
        ScalarValue::Int64(2)
    );
    assert_eq!(
        first(&mut fresh, "SELECT id FROM files.other"),
        ScalarValue::Int64(42)
    );
}

#[test]
fn equals_in_a_standalone_parquet_filename_is_not_a_partition() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("year=2026.parquet");
    for id in [42, 99] {
        SessionContext::new()
            .execute_etl_sql(&format!(
                "COPY (SELECT {id} AS id) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
                path.display()
            ))
            .unwrap();
        assert_eq!(
            first(
                &mut writable_directory(dir.path()).0,
                r#"SELECT id FROM files."year=2026""#
            ),
            ScalarValue::Int64(id)
        );
    }
}

#[test]
fn purge_cannot_remove_an_independently_named_part_of_a_flat_dataset() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    writable_directory(root)
        .0
        .execute_etl_sql("CREATE TABLE files.events USING PARQUET AS SELECT 42 AS id")
        .unwrap();
    write_parquet_id(&root.join("events/extra.parquet"), 43);
    assert_child_purge_rejected(root);
}

#[test]
fn purge_cannot_remove_an_independently_named_part_of_a_hive_dataset() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut ctx = writable_directory(root).0;
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 42 AS id, 'x' AS bucket) TO '{}/events' WITH (FORMAT PARQUET, PARTITION_BY (bucket))",
        root.display()
    )).unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 43 AS id, 'y' AS bucket) TO '{}/events/extra.parquet' WITH (FORMAT PARQUET)",
        root.display()
    ))
    .unwrap();
    assert_child_purge_rejected(root);
}

fn assert_child_purge_rejected(root: &Path) {
    let mut ctx = writable_directory(root).0;
    let count = "SELECT count(*) FROM files.events";
    assert_eq!(first(&mut ctx, count), ScalarValue::Int64(2));
    let error = ctx
        .execute_etl_sql("DROP TABLE files.events.extra PURGE")
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidSql, "{error}");
    assert_eq!(
        first(&mut writable_directory(root).0, count),
        ScalarValue::Int64(2)
    );
}

#[test]
fn legacy_warehouse_tables_are_discovered_only_for_reads() {
    let root = tempfile::tempdir().unwrap();
    for ns in ["sales", "_postberg_state", ".internal"] {
        let path = root.path().join(ns).join("orders");
        SessionContext::new()
            .execute_etl_sql(&format!(
                "CREATE TABLE staging USING ICEBERG LOCATION '{}' AS SELECT 42 AS id",
                path.display()
            ))
            .unwrap();
    }
    let cat = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        root.path().to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        cat.list_all_tables().unwrap(),
        vec![(vec!["sales".to_owned()], "orders".to_owned())]
    );
    let mut ctx = sales_catalog(root.path());
    assert_eq!(
        first(&mut ctx, "SELECT id FROM lake.sales.orders"),
        ScalarValue::Int64(42)
    );
    assert!(
        ctx.execute_etl_sql("INSERT INTO lake.sales.orders VALUES (2)")
            .is_err()
    );
    assert!(
        !root
            .path()
            .join("_catalog/tables/sales/orders.json")
            .exists()
    );
    ctx.execute_etl_sql(&format!(
        "REGISTER TABLE lake.sales.orders USING ICEBERG LOCATION '{}'",
        root.path().join("sales/orders").display()
    ))
    .unwrap();
    assert!(
        root.path()
            .join("_catalog/tables/sales/orders.json")
            .is_file()
    );
    cat.drop_table(&["sales".into()], "orders", false).unwrap();
    assert!(cat.list_all_tables().unwrap().is_empty());
}

#[test]
fn unused_top_level_auth_does_not_fail_local_profile_binding() {
    let dir = tempfile::tempdir().unwrap();
    let wh = dir.path().join("warehouse");
    fs::create_dir_all(&wh).unwrap();
    let toml = format!(
        r#"
version = 1

[auth.s3_prod]
type = "s3"
region = "us-east-1"
access_key_id.env = "GOOSE_UX_MISSING_ACCESS_KEY"
secret_access_key.env = "GOOSE_UX_MISSING_SECRET_KEY"

[catalogs.mart]
type = "iceberg"
uri = "{}"
read_only = false

[profiles.prod.catalogs.mart]
type = "iceberg"
uri = "s3://corp/mart"
auth = "s3_prod"
"#,
        wh.to_string_lossy().replace('\\', "\\\\")
    );
    let parsed = goose_lakehouse::workspace::WorkspaceSpec::parse(&toml).unwrap();
    let host = goose_ir::GlobalContext::isolated().build();
    let _guard = host.enter();

    let local = parsed.clone().resolve_profile(None).unwrap();
    let mut ctx = SessionContext::new_for_host(Arc::clone(&host));
    ctx.apply_workspace(&local, TrustedHost).unwrap();

    let prod = parsed.resolve_profile(Some("prod")).unwrap();
    let mut prod_ctx = SessionContext::new_for_host(Arc::clone(&host));
    let err = prod_ctx.apply_workspace(&prod, TrustedHost).unwrap_err();
    assert_eq!(err.code, ErrorCode::AuthRequired);
    assert!(
        err.message.contains("GOOSE_UX_MISSING_ACCESS_KEY")
            && err.message.contains("[auth.s3_prod]"),
        "expected missing env var and auth block name, got: {err}"
    );
}
