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

//! Behavioral and negative-boundary contract tests for the built-in read-only `system` schema.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use goose_dataframe::DataFrameError;
use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_dataframe::context::SqlOutput;
use goose_io::FormatDriver;
use goose_io::FormatOpenContext;
use goose_io::IoError;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
use goose_sql::RemoteRewriteContext;
use goose_sql::prepare_remote_sql;

#[derive(Debug)]
struct MockPluginDriver;

impl FormatDriver for MockPluginDriver {
    fn name(&self) -> &str {
        "customfmt"
    }

    fn extensions(&self) -> &[&str] {
        &["customfmt"]
    }

    fn open_table(
        &self,
        ctx: &FormatOpenContext<'_>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let schema = Schema::new(vec![
            Field::new("plug_id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, true),
        ]);
        Ok(Arc::new(MemoryTableSource::new(
            ctx.name,
            schema,
            Vec::new(),
        )))
    }
}

fn query_output(ctx: &mut SessionContext, sql: &str) -> (Schema, Vec<Vec<ScalarValue>>) {
    let SqlOutput::Rows {
        batches, schema, ..
    } = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|err| panic!("SQL failed: {sql}\nerror: {err}"))
    else {
        panic!("Expected rows for SQL: {sql}");
    };
    let mut out = Vec::new();
    for batch in &batches {
        for row_idx in 0..batch.num_rows {
            out.push(batch.get_row(row_idx));
        }
    }
    (schema, out)
}

fn query_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    query_output(ctx, sql).1
}

fn utf8(s: &str) -> ScalarValue {
    ScalarValue::Utf8(s.to_owned())
}

fn escaped_path(path: &std::path::Path) -> String {
    path.to_string_lossy().replace('\\', "\\\\")
}

fn apply_toml(ctx: &mut SessionContext, toml: &str) {
    let spec = WorkspaceSpec::parse(toml).unwrap();
    ctx.apply_workspace(&spec, TrustPosture::TrustedHost)
        .unwrap();
}

#[test]
fn system_views_cover_memory_directory_iceberg_and_plugin_sources() {
    let root = tempfile::tempdir().unwrap();
    let dir_mount = root.path().join("files");
    let lake_mount = root.path().join("lake");
    let mem_dir = root.path().join("mem_files");
    let plugin_file = root.path().join("plugin_data.customfmt");
    std::fs::create_dir_all(&dir_mount).unwrap();
    std::fs::create_dir_all(&lake_mount).unwrap();
    std::fs::create_dir_all(&mem_dir).unwrap();
    std::fs::write(&plugin_file, b"stub").unwrap();

    // Seed directory mount files (.parquet, .goose, .csv).
    let mut seed = SessionContext::new();
    let pq_path = escaped_path(&dir_mount.join("dir_pq.parquet"));
    let goose_path = escaped_path(&dir_mount.join("dir_native.goose"));
    let csv_path = escaped_path(&dir_mount.join("dir_csv.csv"));
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 1 AS id, 'alpha' AS label) TO '{pq_path}' WITH (FORMAT PARQUET)"
    ))
    .unwrap();
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 2 AS id) TO '{goose_path}' WITH (FORMAT GOOSE)"
    ))
    .unwrap();
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 3 AS id, 'csv' AS note) TO '{csv_path}' WITH (FORMAT CSV, HEADER true)"
    ))
    .unwrap();

    let mut ctx = SessionContext::new();
    ctx.register_format_driver(Arc::new(MockPluginDriver))
        .unwrap();
    ctx.set_write_origin(WriteOriginWire::Managed("etl_pipeline".into()));

    let workspace = format!(
        r#"[catalogs.files]
type = "directory"
uri = "{}"
read_only = true

[catalogs.lake]
type = "iceberg"
uri = "{}"
read_only = false

[tables.plugin_events]
uri = "{}"
format = {{ type = "plugin", driver = "customfmt", options = {{ endpoint = "https://plugin.example/v1", batch_size = 512 }} }}

[views.ws_summary]
sql = "SELECT id, 'SECRET_WS_VIEW_SQL_MARKER' AS tag FROM files.dir_pq"
"#,
        escaped_path(&dir_mount),
        escaped_path(&lake_mount),
        escaped_path(&plugin_file),
    );
    apply_toml(&mut ctx, &workspace);

    // Populate memory tables/views and Iceberg schema/table/view with persisted properties.
    let mem_table_loc = escaped_path(&mem_dir.join("mem_base"));
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE mem_base USING PARQUET LOCATION '{mem_table_loc}' AS SELECT 1 AS k, 'a' AS v"
    ))
    .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE temp_scratch AS SELECT 10 AS n")
        .unwrap();
    ctx.execute_etl_sql(
        "CREATE TEMP VIEW temp_secret_v AS SELECT n, 'SECRET_TEMP_VIEW_SQL_MARKER' AS hidden FROM temp_scratch",
    )
    .unwrap();

    ctx.execute_etl_sql("CREATE SCHEMA lake.analytics").unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE lake.analytics.orders (order_id BIGINT NOT NULL, customer VARCHAR) USING ICEBERG WITH ('goose.managed_by' = 'etl_pipeline', 'compression' = 'zstd', 'team' = 'finance')",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "CREATE VIEW lake.analytics.curated_orders WITH ('tier' = 'gold', 'owner.team' = 'analytics') AS SELECT order_id, 'SECRET_CATALOG_VIEW_SQL_MARKER' AS marker FROM lake.analytics.orders",
    )
    .unwrap();

    // 1. Verify exact non-null schemas and DESCRIBE support on all 8 system views.
    let expected_schemas: &[(&str, &[(&str, DataType)])] = &[
        (
            "system.catalogs",
            &[
                ("catalog_name", DataType::Utf8),
                ("catalog_type", DataType::Utf8),
                ("read_only", DataType::Boolean),
            ],
        ),
        (
            "system.schemas",
            &[
                ("catalog_name", DataType::Utf8),
                ("schema_name", DataType::Utf8),
            ],
        ),
        (
            "system.tables",
            &[
                ("catalog_name", DataType::Utf8),
                ("schema_name", DataType::Utf8),
                ("table_name", DataType::Utf8),
                ("table_type", DataType::Utf8),
                ("format", DataType::Utf8),
                ("read_only", DataType::Boolean),
            ],
        ),
        (
            "system.views",
            &[
                ("catalog_name", DataType::Utf8),
                ("schema_name", DataType::Utf8),
                ("view_name", DataType::Utf8),
            ],
        ),
        (
            "system.columns",
            &[
                ("catalog_name", DataType::Utf8),
                ("schema_name", DataType::Utf8),
                ("table_name", DataType::Utf8),
                ("column_name", DataType::Utf8),
                ("ordinal_position", DataType::Int64),
                ("data_type", DataType::Utf8),
                ("is_nullable", DataType::Utf8),
            ],
        ),
        (
            "system.table_properties",
            &[
                ("catalog_name", DataType::Utf8),
                ("schema_name", DataType::Utf8),
                ("table_name", DataType::Utf8),
                ("key", DataType::Utf8),
                ("value", DataType::Utf8),
            ],
        ),
        (
            "system.settings",
            &[
                ("name", DataType::Utf8),
                ("value", DataType::Utf8),
                ("default_value", DataType::Utf8),
                ("locked", DataType::Boolean),
                ("description", DataType::Utf8),
            ],
        ),
        (
            "system.functions",
            &[
                ("function_name", DataType::Utf8),
                ("function_kind", DataType::Utf8),
                ("signatures", DataType::Utf8),
            ],
        ),
    ];
    for (view_name, expected_cols) in expected_schemas {
        let (schema, _) = query_output(&mut ctx, &format!("SELECT * FROM {view_name}"));
        let actual: Vec<(&str, DataType, bool)> = schema
            .fields()
            .iter()
            .map(|f| (f.name.as_str(), f.data_type.clone(), f.nullable))
            .collect();
        let expected: Vec<(&str, DataType, bool)> = expected_cols
            .iter()
            .map(|(n, dt)| (*n, dt.clone(), false))
            .collect();
        assert_eq!(actual, expected, "schema mismatch on {view_name}");

        let described = query_rows(
            &mut ctx,
            &format!("DESCRIBE {}", view_name.to_ascii_uppercase()),
        );
        assert_eq!(described.len(), expected_cols.len(), "DESCRIBE {view_name}");
    }

    // 2. system.catalogs
    let catalogs = query_rows(
        &mut ctx,
        "SELECT catalog_name, catalog_type, read_only FROM system.catalogs ORDER BY catalog_name",
    );
    assert_eq!(
        catalogs,
        vec![
            vec![utf8("files"), utf8("directory"), ScalarValue::Boolean(true)],
            vec![utf8("lake"), utf8("iceberg"), ScalarValue::Boolean(false)],
            vec![utf8("memory"), utf8("memory"), ScalarValue::Boolean(false)],
            vec![utf8("sample"), utf8("sample"), ScalarValue::Boolean(true)],
        ]
    );

    // 3. system.schemas matches information_schema.schemata exactly.
    let sys_schemas = query_rows(
        &mut ctx,
        "SELECT catalog_name, schema_name FROM system.schemas ORDER BY 1, 2",
    );
    let info_schemas = query_rows(
        &mut ctx,
        "SELECT catalog_name, schema_name FROM information_schema.schemata ORDER BY 1, 2",
    );
    assert_eq!(sys_schemas, info_schemas);
    for expected in [
        vec![utf8("files"), utf8("default")],
        vec![utf8("lake"), utf8("analytics")],
        vec![utf8("memory"), utf8("default")],
    ] {
        assert!(
            sys_schemas.contains(&expected),
            "missing schema {expected:?}"
        );
    }

    // 4. system.tables has identical (catalog, schema, table, table_type) rows to
    //    information_schema.tables,
    // plus accurate lowercase format and read_only flags.
    let sys_tables_core = query_rows(
        &mut ctx,
        "SELECT catalog_name, schema_name, table_name, table_type FROM system.tables ORDER BY 1, 2, 3, 4",
    );
    let info_tables_core = query_rows(
        &mut ctx,
        "SELECT table_catalog, table_schema, table_name, table_type FROM information_schema.tables ORDER BY 1, 2, 3, 4",
    );
    assert_eq!(sys_tables_core, info_tables_core);

    let sys_tables = query_rows(
        &mut ctx,
        "SELECT catalog_name, schema_name, table_name, table_type, format, read_only FROM system.tables ORDER BY 1, 2, 3",
    );
    for expected in [
        vec![
            utf8("files"),
            utf8("default"),
            utf8("dir_csv"),
            utf8("BASE TABLE"),
            utf8("csv"),
            ScalarValue::Boolean(true),
        ],
        vec![
            utf8("files"),
            utf8("default"),
            utf8("dir_native"),
            utf8("BASE TABLE"),
            utf8("goose"),
            ScalarValue::Boolean(true),
        ],
        vec![
            utf8("files"),
            utf8("default"),
            utf8("dir_pq"),
            utf8("BASE TABLE"),
            utf8("parquet"),
            ScalarValue::Boolean(true),
        ],
        vec![
            utf8("lake"),
            utf8("analytics"),
            utf8("curated_orders"),
            utf8("VIEW"),
            utf8("view"),
            ScalarValue::Boolean(false),
        ],
        vec![
            utf8("lake"),
            utf8("analytics"),
            utf8("orders"),
            utf8("BASE TABLE"),
            utf8("iceberg"),
            ScalarValue::Boolean(false),
        ],
        vec![
            utf8("memory"),
            utf8("default"),
            utf8("mem_base"),
            utf8("BASE TABLE"),
            utf8("parquet"),
            ScalarValue::Boolean(false),
        ],
        vec![
            utf8("memory"),
            utf8("default"),
            utf8("plugin_events"),
            utf8("BASE TABLE"),
            utf8("customfmt"),
            ScalarValue::Boolean(true),
        ],
        vec![
            utf8("memory"),
            utf8("default"),
            utf8("temp_scratch"),
            utf8("LOCAL TEMPORARY"),
            utf8("memory"),
            ScalarValue::Boolean(false),
        ],
        vec![
            utf8("memory"),
            utf8("default"),
            utf8("temp_secret_v"),
            utf8("VIEW"),
            utf8("view"),
            ScalarValue::Boolean(false),
        ],
        vec![
            utf8("memory"),
            utf8("default"),
            utf8("ws_summary"),
            utf8("VIEW"),
            utf8("view"),
            ScalarValue::Boolean(false),
        ],
    ] {
        assert!(
            sys_tables.contains(&expected),
            "missing system.tables row {expected:?}\nactual: {sys_tables:?}"
        );
    }

    // 5. system.views lists all visible views and exposes ZERO view SQL anywhere.
    let (views_schema, sys_views) =
        query_output(&mut ctx, "SELECT * FROM system.views ORDER BY 1, 2, 3");
    assert_eq!(views_schema.len(), 3);
    assert_eq!(
        sys_views,
        vec![
            vec![utf8("lake"), utf8("analytics"), utf8("curated_orders")],
            vec![utf8("memory"), utf8("default"), utf8("temp_secret_v")],
            vec![utf8("memory"), utf8("default"), utf8("ws_summary")],
        ]
    );
    for row in &sys_views {
        for cell in row {
            if let ScalarValue::Utf8(s) = cell {
                assert!(
                    !s.contains("SECRET_") && !s.to_ascii_uppercase().contains("SELECT"),
                    "system.views leaked SQL text: {s}"
                );
            }
        }
    }

    // 6. system.columns matches information_schema.columns rows while keeping information_schema
    //    column names intact.
    let sys_cols = query_rows(
        &mut ctx,
        "SELECT catalog_name, schema_name, table_name, column_name, ordinal_position, data_type, is_nullable FROM system.columns ORDER BY 1, 2, 3, 5",
    );
    let info_cols = query_rows(
        &mut ctx,
        "SELECT table_catalog, table_schema, table_name, column_name, ordinal_position, data_type, is_nullable FROM information_schema.columns ORDER BY 1, 2, 3, 5",
    );
    assert_eq!(sys_cols, info_cols);
    let orders_cols = query_rows(
        &mut ctx,
        "SELECT column_name, ordinal_position, data_type, is_nullable FROM system.columns WHERE catalog_name = 'lake' AND schema_name = 'analytics' AND table_name = 'orders' ORDER BY ordinal_position",
    );
    assert_eq!(
        orders_cols,
        vec![
            vec![
                utf8("order_id"),
                ScalarValue::Int64(1),
                utf8("BIGINT"),
                utf8("NO"),
            ],
            vec![
                utf8("customer"),
                ScalarValue::Int64(2),
                utf8("VARCHAR"),
                utf8("YES"),
            ],
        ]
    );

    // 7. system.table_properties covers Iceberg metadata props (incl goose.managed_by &
    //    goose.write.*),
    // catalog view properties, and plugin table properties.
    let props = query_rows(
        &mut ctx,
        "SELECT catalog_name, schema_name, table_name, key, value FROM system.table_properties ORDER BY 1, 2, 3, 4",
    );
    let prop_map: BTreeMap<(String, String, String, String), String> = props
        .into_iter()
        .map(|row| {
            let [
                ScalarValue::Utf8(cat),
                ScalarValue::Utf8(sch),
                ScalarValue::Utf8(tbl),
                ScalarValue::Utf8(k),
                ScalarValue::Utf8(v),
            ] = row.as_slice()
            else {
                panic!("unexpected property row: {row:?}");
            };
            (
                (cat.clone(), sch.clone(), tbl.clone(), k.clone()),
                v.clone(),
            )
        })
        .collect();

    assert_eq!(
        prop_map.get(&(
            "lake".into(),
            "analytics".into(),
            "orders".into(),
            "goose.managed_by".into()
        )),
        Some(&"etl_pipeline".to_owned())
    );
    assert_eq!(
        prop_map.get(&(
            "lake".into(),
            "analytics".into(),
            "orders".into(),
            "goose.write.compression".into()
        )),
        Some(&"zstd".to_owned())
    );
    assert_eq!(
        prop_map.get(&(
            "lake".into(),
            "analytics".into(),
            "orders".into(),
            "team".into()
        )),
        Some(&"finance".to_owned())
    );
    assert_eq!(
        prop_map.get(&(
            "lake".into(),
            "analytics".into(),
            "curated_orders".into(),
            "tier".into()
        )),
        Some(&"gold".to_owned())
    );
    assert_eq!(
        prop_map.get(&(
            "lake".into(),
            "analytics".into(),
            "curated_orders".into(),
            "goose.managed_by".into()
        )),
        Some(&"etl_pipeline".to_owned())
    );
    assert_eq!(
        prop_map.get(&(
            "memory".into(),
            "default".into(),
            "plugin_events".into(),
            "endpoint".into()
        )),
        Some(&"https://plugin.example/v1".to_owned())
    );
    assert_eq!(
        prop_map.get(&(
            "memory".into(),
            "default".into(),
            "plugin_events".into(),
            "batch_size".into()
        )),
        Some(&"512".to_owned())
    );
}

#[test]
fn system_settings_and_functions_reflect_live_session_and_registries() {
    let mut ctx = SessionContext::new();

    // Baseline settings match SessionContext::session_settings() 1:1.
    let expected_initial: Vec<Vec<ScalarValue>> = ctx
        .session_settings()
        .into_iter()
        .map(|r| {
            vec![
                utf8(r.name),
                utf8(&r.value),
                utf8(&r.default_value),
                ScalarValue::Boolean(r.locked),
                utf8(r.description),
            ]
        })
        .collect();
    assert_eq!(
        query_rows(&mut ctx, "SELECT * FROM system.settings"),
        expected_initial
    );

    // Mutating via SET updates system.settings live.
    ctx.execute_etl_sql("SET sandbox_max_scan_bytes = '1MiB'")
        .unwrap();
    let scan_row = query_rows(
        &mut ctx,
        "SELECT value, default_value, locked FROM system.settings WHERE name = 'sandbox_max_scan_bytes'",
    );
    assert_eq!(
        scan_row,
        vec![vec![
            utf8("1048576"),
            utf8("unbounded"),
            ScalarValue::Boolean(false),
        ]]
    );

    ctx.execute_etl_sql("SET sandbox_read_only = true").unwrap();
    ctx.execute_etl_sql("SET sandbox_lock = true").unwrap();
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT read_only FROM system.catalogs WHERE catalog_name = 'memory'"
        ),
        vec![vec![ScalarValue::Boolean(true)]]
    );
    assert_eq!(
        query_rows(&mut ctx, "SELECT DISTINCT locked FROM system.settings"),
        vec![vec![ScalarValue::Boolean(true)]]
    );

    // system.functions validates domains, uniqueness, and required entries across all 4 kinds.
    let fn_rows = query_rows(
        &mut ctx,
        "SELECT function_name, function_kind, signatures FROM system.functions",
    );
    assert!(!fn_rows.is_empty());
    let allowed_kinds: BTreeSet<&str> = ["scalar", "aggregate", "window", "table"].into();
    let mut seen_pairs = BTreeSet::new();
    let mut by_name: BTreeMap<String, (String, String)> = BTreeMap::new();
    for row in fn_rows {
        let [
            ScalarValue::Utf8(name),
            ScalarValue::Utf8(kind),
            ScalarValue::Utf8(sig),
        ] = row.as_slice()
        else {
            panic!("unexpected function row: {row:?}");
        };
        assert_eq!(
            name,
            &name.to_ascii_lowercase(),
            "non-lowercase function name"
        );
        assert!(allowed_kinds.contains(kind.as_str()), "invalid kind {kind}");
        assert!(!sig.is_empty(), "empty signature for {name}");
        assert!(
            seen_pairs.insert((name.clone(), kind.clone())),
            "duplicate (function_name, function_kind): ({name}, {kind})"
        );
        by_name.insert(name.clone(), (kind.clone(), sig.clone()));
    }

    for (required_name, expected_kind) in [
        ("read_parquet", "table"),
        ("iceberg_snapshots", "table"),
        ("sum", "aggregate"),
        ("row_number", "window"),
        ("upper", "scalar"),
    ] {
        let Some((kind, sig)) = by_name.get(required_name) else {
            panic!("system.functions missing '{required_name}'");
        };
        assert_eq!(kind, expected_kind, "wrong kind for {required_name}");
        assert!(
            sig.contains(required_name),
            "signature '{sig}' should mention '{required_name}'"
        );
    }
}

#[test]
fn system_rejects_writes_iceberg_views_and_preserves_information_schema_errors() {
    let mut ctx = SessionContext::new();

    // ZERO Iceberg-specific views exist in system; typo suggestions still work.
    for nonexistent in [
        "system.snapshots",
        "system.manifests",
        "system.files",
        "system.history",
        "system.partitions",
        "system.missing_view",
    ] {
        let err = ctx
            .execute_etl_sql(&format!("SELECT * FROM {nonexistent}"))
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::TableNotFound, "{nonexistent}: {err}");
    }
    let typo_err = ctx
        .execute_etl_sql("SELECT * FROM system.tablez")
        .unwrap_err();
    assert_eq!(typo_err.code, ErrorCode::TableNotFound);
    assert!(
        typo_err.message.contains("Did you mean 'system.tables'?"),
        "{typo_err}"
    );
    let desc_err = ctx
        .execute_etl_sql("DESCRIBE system.snapshots")
        .unwrap_err();
    assert_eq!(desc_err.code, ErrorCode::TableNotFound);

    // Every write form targeting system.* fails with exact "The system catalog is read-only".
    for write_sql in [
        "INSERT INTO system.tables VALUES ('a', 'b', 'c', 'BASE TABLE', 'memory', false)",
        "DELETE FROM system.tables WHERE catalog_name = 'memory'",
        "UPDATE system.settings SET value = '0' WHERE name = 'max_recursion_depth'",
        "CREATE TABLE system.tables (id INT)",
        "CREATE TABLE system.custom_tbl AS SELECT 1 AS id",
        "CREATE TEMP TABLE system.temp_tbl AS SELECT 1 AS id",
        "DROP TABLE system.tables",
        "DROP TABLE IF EXISTS SYSTEM.CATALOGS",
        "ALTER TABLE system.tables ADD COLUMN extra VARCHAR",
        "CREATE VIEW system.views AS SELECT 1 AS id",
        "CREATE TEMP VIEW system.views AS SELECT 1 AS id",
        "DROP VIEW system.views",
        "DROP VIEW IF EXISTS SYSTEM.VIEWS",
        r#"CREATE TABLE "SYSTEM".quoted_bypass (id INT)"#,
        r#"INSERT INTO "SYSTEM"."tables" VALUES ('a', 'b', 'c', 'BASE TABLE', 'memory', false)"#,
    ] {
        let err: exn::Exn<DataFrameError> = ctx.execute_etl_sql(write_sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{write_sql}: {err}");
        assert!(
            err.message.contains("The system catalog is read-only"),
            "unexpected message for `{write_sql}`: {err}"
        );
    }

    // information_schema read-only rejection message remains unchanged.
    for info_write in [
        "INSERT INTO information_schema.tables VALUES ('a', 'b', 'c', 'BASE TABLE')",
        "CREATE TEMP TABLE information_schema.extra AS SELECT 1 AS id",
        "CREATE VIEW information_schema.views AS SELECT 1 AS id",
    ] {
        let err = ctx.execute_etl_sql(info_write).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{info_write}: {err}");
        assert!(
            err.message.contains("The information_schema is read-only"),
            "unexpected message for `{info_write}`: {err}"
        );
    }
}

#[test]
fn system_enforces_mount_visibility_caller_denial_unavailable_mounts_and_sandbox() {
    let root = tempfile::tempdir().unwrap();
    let dir_a = root.path().join("public_dir");
    let dir_b = root.path().join("secret_dir");
    let lake_dir = root.path().join("lake");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();
    std::fs::create_dir_all(&lake_dir).unwrap();

    let mut seed = SessionContext::new();
    let pub_pq = escaped_path(&dir_a.join("pub_items.parquet"));
    let sec_pq = escaped_path(&dir_b.join("sec_items.parquet"));
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 1 AS x) TO '{pub_pq}' WITH (FORMAT PARQUET)"
    ))
    .unwrap();
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 2 AS x) TO '{sec_pq}' WITH (FORMAT PARQUET)"
    ))
    .unwrap();

    // Include a delegated REST catalog with no caller identity: it must fail check_caller()
    // during schema/table/view/property enumeration without hiding healthy mounts.
    let mut ctx = SessionContext::new();
    let ws = format!(
        r#"[auth.delegated]
type = "passthrough"

[catalogs.pub_files]
type = "directory"
uri = "{}"
read_only = true

[catalogs.sec_files]
type = "directory"
uri = "{}"
read_only = true

[catalogs.lake]
type = "iceberg"
uri = "{}"
read_only = false

[catalogs.delegated_rest]
type = "iceberg_rest"
uri = "http://127.0.0.1:9/iceberg"
auth = "delegated"
read_only = true
"#,
        escaped_path(&dir_a),
        escaped_path(&dir_b),
        escaped_path(&lake_dir),
    );
    apply_toml(&mut ctx, &ws);

    ctx.execute_etl_sql("CREATE SCHEMA lake.core").unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE lake.core.visible_t (id BIGINT) USING ICEBERG WITH ('vis' = 'yes')",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE lake.core.hidden_t (id BIGINT) USING ICEBERG WITH ('secret_key' = 'classified')",
    )
    .unwrap();

    // Hide `sec_files` mount and `lake.core.hidden_t` table via catalog_filter; leave caller=None
    // so `delegated_rest` fails `check_caller` and exercises unavailable-mount resilience.
    let mut filtered = ctx.fork();
    filtered.set_catalog_filter(|name, mount, _, _| {
        mount != Some("sec_files") && name != "sec_files" && !name.ends_with("hidden_t")
    });

    let visible_catalogs: Vec<ScalarValue> = query_rows(
        &mut filtered,
        "SELECT catalog_name FROM system.catalogs ORDER BY 1",
    )
    .into_iter()
    .map(|mut r| r.remove(0))
    .collect();
    assert!(!visible_catalogs.contains(&utf8("sec_files")));
    assert!(visible_catalogs.contains(&utf8("pub_files")));
    assert!(visible_catalogs.contains(&utf8("lake")));

    // Schemas, tables, columns, and table_properties omit `sec_files`, `hidden_t`, and
    // `delegated_rest` while still returning `pub_files` and `lake.core.visible_t`.
    let schemas = query_rows(
        &mut filtered,
        "SELECT catalog_name, schema_name FROM system.schemas",
    );
    assert!(schemas.contains(&vec![utf8("pub_files"), utf8("default")]));
    assert!(schemas.contains(&vec![utf8("lake"), utf8("core")]));
    assert!(
        !schemas
            .iter()
            .any(|r| r[0] == utf8("sec_files") || r[0] == utf8("delegated_rest"))
    );

    let tables = query_rows(
        &mut filtered,
        "SELECT catalog_name, table_name FROM system.tables",
    );
    assert!(tables.contains(&vec![utf8("pub_files"), utf8("pub_items")]));
    assert!(tables.contains(&vec![utf8("lake"), utf8("visible_t")]));
    assert!(
        !tables
            .iter()
            .any(|r| r[0] == utf8("sec_files") || r[1] == utf8("hidden_t"))
    );

    let cols = query_rows(&mut filtered, "SELECT table_name FROM system.columns");
    assert!(cols.contains(&vec![utf8("visible_t")]));
    assert!(!cols.contains(&vec![utf8("hidden_t")]) && !cols.contains(&vec![utf8("sec_items")]));

    let props = query_rows(
        &mut filtered,
        "SELECT table_name, key FROM system.table_properties",
    );
    assert!(props.contains(&vec![utf8("visible_t"), utf8("vis")]));
    assert!(
        !props
            .iter()
            .any(|r| r[0] == utf8("hidden_t") || r[1] == utf8("secret_key"))
    );

    // Under sandbox_deny_local = true, local files are hidden from system.* and temp views over
    // system.* remain allowed by check_view_sources_policy.
    filtered
        .execute_etl_sql(
            "CREATE TEMP VIEW sys_cat_view AS SELECT catalog_name FROM system.catalogs",
        )
        .unwrap();
    filtered
        .execute_etl_sql("SET sandbox_deny_local = true")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut filtered,
            "SELECT COUNT(*) FROM system.tables WHERE catalog_name IN ('pub_files', 'lake')"
        ),
        vec![vec![ScalarValue::Int64(0)]]
    );
    assert!(
        !query_rows(&mut filtered, "SELECT * FROM sys_cat_view").is_empty(),
        "views over system.* must remain readable under sandbox_deny_local"
    );

    // Schema-only EXPLAIN planning on system.* succeeds without opening unavailable mounts,
    // and embedded Database/Session queries resolve quoted lowercase `"system"."catalogs"`.
    assert!(
        filtered
            .execute_etl_sql("EXPLAIN SELECT * FROM system.table_properties")
            .is_ok()
    );
    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let batches = session
        .query(
            r#"SELECT catalog_name FROM "system"."catalogs" ORDER BY 1"#,
            &[],
        )
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .0;
    assert!(batches.iter().map(|b| b.num_rows).sum::<usize>() >= 2);
}

#[test]
fn user_mount_aliased_system_never_shadows_builtin_two_part_views() {
    let root = tempfile::tempdir().unwrap();
    let user_system_dir = root.path().join("user_system_warehouse");
    std::fs::create_dir_all(user_system_dir.join("tenant_ns")).unwrap();

    // Seed a root `tables.parquet` (attempting to shadow `system.tables`), a root `extra.parquet`,
    // and a 3-part `tenant_ns/orders.parquet` inside a directory mount aliased `system`.
    let mut seed = SessionContext::new();
    let shadow_pq = escaped_path(&user_system_dir.join("tables.parquet"));
    let extra_pq = escaped_path(&user_system_dir.join("extra.parquet"));
    let ns_orders_pq = escaped_path(&user_system_dir.join("tenant_ns").join("orders.parquet"));
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 999 AS fake_shadow_col) TO '{shadow_pq}' WITH (FORMAT PARQUET)"
    ))
    .unwrap();
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 111 AS extra_col) TO '{extra_pq}' WITH (FORMAT PARQUET)"
    ))
    .unwrap();
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 42 AS order_id) TO '{ns_orders_pq}' WITH (FORMAT PARQUET)"
    ))
    .unwrap();

    let mut ctx = SessionContext::new();
    let ws = format!(
        r#"[catalogs.system]
type = "directory"
uri = "{}"
read_only = false
"#,
        escaped_path(&user_system_dir),
    );
    apply_toml(&mut ctx, &ws);

    // 1. 2-part `system.tables` MUST resolve to the built-in metadata view (6 columns),
    // never to `tables.parquet` (1 column `fake_shadow_col`), even when `USE system` is active.
    let (schema, table_rows) = query_output(&mut ctx, "SELECT * FROM system.tables");
    assert_eq!(schema.len(), 6);
    assert_eq!(schema.fields()[0].name, "catalog_name");
    assert!(
        table_rows
            .iter()
            .any(|r| r[0] == utf8("system") && r[2] == utf8("tables")),
        "user mount 'system' root table still listed as data in built-in system.tables: {table_rows:?}"
    );

    ctx.execute_etl_sql("USE system").unwrap();
    let (schema_after_use, _) = query_output(&mut ctx, "SELECT * FROM system.tables");
    assert_eq!(schema_after_use.len(), 6);

    // 2. 2-part unknown `system.extra` is reserved by the built-in `system` namespace (not resolved
    // to root `extra.parquet`), and 2-part writes into `system.*` remain rejected as read-only.
    let extra_err = ctx
        .execute_etl_sql("SELECT * FROM system.extra")
        .unwrap_err();
    assert_eq!(extra_err.code, ErrorCode::TableNotFound);
    let write_err = ctx
        .execute_etl_sql("INSERT INTO system.tables VALUES (1)")
        .unwrap_err();
    assert!(
        write_err
            .message
            .contains("The system catalog is read-only")
    );

    // 3. 3-part `system.tenant_ns.orders` still reaches the user's `system` mount cleanly.
    assert_eq!(
        query_rows(&mut ctx, "SELECT order_id FROM system.tenant_ns.orders"),
        vec![vec![ScalarValue::Int64(42)]]
    );

    // 4. Remote SQL rewriter never prefixes 2-part `system.<view>` with the default catalog.
    let known = BTreeSet::from(["remote_lake".to_owned()]);
    let rewritten = prepare_remote_sql(
        "SELECT catalog_name FROM system.catalogs",
        &RemoteRewriteContext {
            default_db: Some("remote_lake.sales"),
            known_catalogs: &known,
            session_tables: &BTreeSet::new(),
            remote_views: &BTreeMap::new(),
        },
    )
    .unwrap();
    assert_eq!(rewritten.sql, "SELECT catalog_name FROM system.catalogs");
}

#[test]
fn show_sugar_and_unified_set_reset_delegate_to_system_views() {
    let root = tempfile::tempdir().unwrap();
    let lake_dir = root.path().join("lake");
    let files_dir = root.path().join("files");
    std::fs::create_dir_all(&lake_dir).unwrap();
    std::fs::create_dir_all(files_dir.join("sub")).unwrap();

    let mut seed = SessionContext::new();
    let sub_pq = escaped_path(&files_dir.join("sub").join("nested.parquet"));
    seed.execute_etl_sql(&format!(
        "COPY (SELECT 5 AS id) TO '{sub_pq}' WITH (FORMAT PARQUET)"
    ))
    .unwrap();

    let mut ctx = SessionContext::new();
    let ws = format!(
        r#"[catalogs.lake]
type = "iceberg"
uri = "{}"
read_only = false

[catalogs.files]
type = "directory"
uri = "{}"
read_only = true
"#,
        escaped_path(&lake_dir),
        escaped_path(&files_dir),
    );
    apply_toml(&mut ctx, &ws);

    ctx.execute_etl_sql("CREATE SCHEMA lake.core").unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE lake.core.orders (id BIGINT) USING iceberg WITH ('team' = 'core', 'tier' = '1')",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "ALTER TABLE lake.core.orders SET PROPERTIES ('tier' = '2', 'extra' = 'ok')",
    )
    .unwrap();
    ctx.execute_etl_sql("ALTER TABLE lake.core.orders UNSET PROPERTIES ('extra')")
        .unwrap();
    ctx.execute_etl_sql(
        "CREATE VIEW lake.core.orders_v WITH ('view_owner' = 'bi') AS SELECT id FROM lake.core.orders",
    )
    .unwrap();

    // SHOW CATALOGS === SELECT catalog_name, catalog_type, read_only FROM system.catalogs ORDER BY
    // catalog_name
    assert_eq!(
        query_rows(&mut ctx, "SHOW CATALOGS"),
        query_rows(
            &mut ctx,
            "SELECT catalog_name, catalog_type, read_only FROM system.catalogs ORDER BY catalog_name"
        )
    );

    // SHOW SCHEMAS [IN|FROM <cat>] === system.schemas
    assert_eq!(
        query_rows(&mut ctx, "SHOW SCHEMAS"),
        query_rows(
            &mut ctx,
            "SELECT catalog_name, schema_name FROM system.schemas ORDER BY catalog_name, schema_name"
        )
    );
    assert_eq!(
        query_rows(&mut ctx, "SHOW SCHEMAS IN lake"),
        vec![vec![utf8("lake"), utf8("core")]]
    );

    // SHOW TABLES [IN|FROM <cat>[.<ns>]] (including directory subdirectory without USE)
    assert_eq!(
        query_rows(&mut ctx, "SHOW TABLES IN lake.core"),
        vec![
            vec![utf8("orders"), utf8("core")],
            vec![utf8("orders_v"), utf8("core")],
        ]
    );
    assert_eq!(
        query_rows(&mut ctx, "SHOW TABLES FROM files.sub"),
        vec![vec![utf8("nested"), utf8("sub")]]
    );

    // SHOW VIEWS [IN|FROM <cat>[.<ns>]]
    assert_eq!(
        query_rows(&mut ctx, "SHOW VIEWS IN lake.core"),
        vec![vec![utf8("orders_v"), utf8("core")]]
    );

    // SHOW PROPERTIES FROM <relation> (table + view, qualified + after USE)
    let order_props = query_rows(&mut ctx, "SHOW PROPERTIES FROM lake.core.orders");
    assert!(order_props.contains(&vec![utf8("team"), utf8("core")]));
    assert!(order_props.contains(&vec![utf8("tier"), utf8("2")]));
    assert!(!order_props.iter().any(|r| r[0] == utf8("extra")));

    ctx.execute_etl_sql("USE lake.core").unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SHOW PROPERTIES FROM orders"),
        order_props
    );
    assert_eq!(
        query_rows(&mut ctx, "SHOW PROPERTIES IN orders_v"),
        vec![vec![utf8("view_owner"), utf8("bi")]]
    );

    // SHOW SETTINGS + unified SET / RESET
    assert_eq!(
        query_rows(&mut ctx, "SHOW SETTINGS"),
        query_rows(
            &mut ctx,
            "SELECT name, value, default_value, locked, description FROM system.settings ORDER BY name"
        )
    );
    let set_out = query_rows(&mut ctx, "SET SESSION max_recursion_depth TO 42");
    assert_eq!(set_out[0][0], utf8("max_recursion_depth"));
    assert_eq!(set_out[0][1], utf8("42"));
    let reset_out = query_rows(&mut ctx, "RESET max_recursion_depth");
    assert_eq!(reset_out[0][1], utf8("10000"));

    // Negative boundaries: unknown catalog/schema/relation & removed SHOW aliases
    for (bad_sql, expected_code, hint) in [
        (
            "SHOW SCHEMAS IN no_such_cat",
            ErrorCode::InvalidSql,
            "Unknown catalog",
        ),
        (
            "SHOW TABLES FROM memory.no_such_ns",
            ErrorCode::InvalidSql,
            "Unknown schema",
        ),
        (
            "SHOW PROPERTIES FROM lake.core.missing",
            ErrorCode::TableNotFound,
            "not found",
        ),
        ("SHOW DATABASES", ErrorCode::InvalidSql, "SHOW CATALOGS"),
        (
            "SHOW COLUMNS FROM orders",
            ErrorCode::InvalidSql,
            "DESCRIBE",
        ),
        ("SHOW SANDBOX", ErrorCode::InvalidSql, "SHOW SETTINGS"),
        (
            "SHOW TABLES FROM sample.missing",
            ErrorCode::InvalidSql,
            "sample",
        ),
        (
            "SHOW MAX_RECURSION_DEPTH",
            ErrorCode::InvalidSql,
            "SHOW SETTINGS",
        ),
    ] {
        let err = ctx.execute_etl_sql(bad_sql).unwrap_err();
        assert_eq!(err.code, expected_code, "`{bad_sql}`: {err}");
        assert!(
            err.message
                .to_ascii_lowercase()
                .contains(&hint.to_ascii_lowercase()),
            "`{bad_sql}`: {err}"
        );
    }

    // Relational soundness under pushed `MetadataScanScope` equality predicates: querying
    // `system.*` or `information_schema.*` with a non-existent `schema_name` / `table_schema`
    // (such as `'public'`) or unknown `catalog_name` / `table_catalog` returns 0 rows cleanly.
    for cat in ["sample", "files", "lake", "memory", "no_such_cat"] {
        for empty_sql in [
            format!(
                "SELECT * FROM system.schemas WHERE catalog_name = '{cat}' AND schema_name = 'public'"
            ),
            format!(
                "SELECT * FROM system.tables WHERE catalog_name = '{cat}' AND schema_name = 'public'"
            ),
            format!(
                "SELECT * FROM system.views WHERE catalog_name = '{cat}' AND schema_name = 'public'"
            ),
            format!(
                "SELECT * FROM system.columns WHERE catalog_name = '{cat}' AND schema_name = 'public'"
            ),
            format!(
                "SELECT * FROM system.table_properties WHERE catalog_name = '{cat}' AND schema_name = 'public'"
            ),
            format!(
                "SELECT * FROM information_schema.schemata WHERE catalog_name = '{cat}' AND schema_name = 'public'"
            ),
            format!(
                "SELECT * FROM information_schema.tables WHERE table_catalog = '{cat}' AND table_schema = 'public'"
            ),
            format!(
                "SELECT * FROM information_schema.views WHERE table_catalog = '{cat}' AND table_schema = 'public'"
            ),
            format!(
                "SELECT * FROM information_schema.columns WHERE table_catalog = '{cat}' AND table_schema = 'public'"
            ),
        ] {
            assert!(
                query_rows(&mut ctx, &empty_sql).is_empty(),
                "expected 0 rows for `{empty_sql}`"
            );
        }
    }
    assert!(
        query_rows(
            &mut ctx,
            "SELECT * FROM system.schemas WHERE catalog_name = 'no_such_cat'"
        )
        .is_empty()
    );
    assert!(
        query_rows(
            &mut ctx,
            "SELECT * FROM information_schema.schemata WHERE catalog_name = 'no_such_cat'"
        )
        .is_empty()
    );
}
