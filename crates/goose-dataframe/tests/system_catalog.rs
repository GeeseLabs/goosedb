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
use goose_io::IoError;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
use goose_lakehouse::FormatDriver;
use goose_lakehouse::FormatOpenContext;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_session::SessionContext;
use goose_session::context::SqlOutput;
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
    for row in &sys_cols {
        for cell in row {
            if let ScalarValue::Utf8(s) = cell {
                assert!(
                    !s.contains("SECRET_") && !s.to_ascii_uppercase().contains("SELECT"),
                    "system.columns leaked view SQL text: {s}"
                );
            }
        }
    }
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
    let curated_view_cols = query_rows(
        &mut ctx,
        "SELECT column_name, ordinal_position, data_type, is_nullable FROM system.columns WHERE catalog_name = 'lake' AND schema_name = 'analytics' AND table_name = 'curated_orders' ORDER BY ordinal_position",
    );
    assert_eq!(
        curated_view_cols,
        vec![
            vec![
                utf8("order_id"),
                ScalarValue::Int64(1),
                utf8("BIGINT"),
                utf8("NO"),
            ],
            vec![
                utf8("marker"),
                ScalarValue::Int64(2),
                utf8("VARCHAR"),
                utf8("NO"),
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

struct MockRestCatalogServer {
    addr: std::net::SocketAddr,
    stop: Arc<std::sync::atomic::AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl MockRestCatalogServer {
    fn start(routes: BTreeMap<String, (u16, String)>) -> Self {
        use std::io::Read;
        use std::io::Write;
        use std::sync::atomic::Ordering;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                let Ok((mut sock, _)) = listener.accept() else {
                    break;
                };
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let mut req = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let n = sock.read(&mut chunk).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    req.extend_from_slice(&chunk[..n]);
                    if req.windows(4).any(|w| w == b"\r\n\r\n") || req.len() >= 65536 {
                        break;
                    }
                }
                let head = String::from_utf8_lossy(&req);
                let path = head
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("");
                let (status, body) = routes
                    .get(path)
                    .cloned()
                    .unwrap_or_else(|| (404, r#"{"error":{"message":"not found","type":"NoSuchObjectException","code":404}}"#.to_owned()));
                let resp = format!(
                    "HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
                let _ = sock.shutdown(std::net::Shutdown::Both);
            }
        });
        Self {
            addr,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for MockRestCatalogServer {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        let _ = std::net::TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[test]
fn persisted_catalog_views_populate_columns_and_catalog_metadata_across_cas_iceberg_and_rest() {
    let root = tempfile::tempdir().unwrap();
    let cas_dir = root.path().join("cas_warehouse");
    let ice_dir = root.path().join("ice_warehouse");
    let rest_backing_dir = root.path().join("rest_backing");
    std::fs::create_dir_all(&cas_dir).unwrap();
    std::fs::create_dir_all(&ice_dir).unwrap();
    std::fs::create_dir_all(&rest_backing_dir).unwrap();

    // Seed real Iceberg table + view metadata in `rest_backing` so our mock `iceberg_rest` server
    // serves spec-exact TableMetadata and ViewMetadata payloads without hand-rolled JSON drift.
    let mut rest_seed = SessionContext::new();
    apply_toml(
        &mut rest_seed,
        &format!(
            r#"[catalogs.rest_cat]
type = "cas"
uri = "{}"
read_only = false
"#,
            escaped_path(&rest_backing_dir)
        ),
    );
    rest_seed
        .execute_etl_sql("CREATE SCHEMA rest_cat.analytics")
        .unwrap();
    rest_seed
        .execute_etl_sql(
            "CREATE TABLE rest_cat.analytics.rest_orders (order_id BIGINT NOT NULL, amount DECIMAL(18, 2)) USING ICEBERG",
        )
        .unwrap();
    rest_seed
        .execute_etl_sql(
            "CREATE VIEW rest_cat.analytics.v_rest (oid, gross_amount) AS SELECT order_id, amount FROM rest_orders",
        )
        .unwrap();
    rest_seed
        .execute_etl_sql(
            "CREATE VIEW rest_cat.analytics.v_rest_broken AS SELECT order_id FROM rest_orders",
        )
        .unwrap();

    let rest_adapter = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        rest_backing_dir.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    let rest_tbl = rest_adapter
        .load_table(&["analytics".into()], "rest_orders")
        .unwrap()
        .unwrap();
    let rest_tbl_meta_loc = escaped_path(std::path::Path::new(&rest_tbl.pointer.metadata_location));
    let v_rest_json =
        std::fs::read_to_string(rest_backing_dir.join("_catalog/views/analytics/v_rest.json"))
            .unwrap();
    let v_rest_broken_json = std::fs::read_to_string(
        rest_backing_dir.join("_catalog/views/analytics/v_rest_broken.json"),
    )
    .unwrap()
    .replace("rest_orders", "missing_rest_table");

    let rest_server = MockRestCatalogServer::start(BTreeMap::from([
        (
            "/v1/config".into(),
            (200, r#"{"defaults":{},"overrides":{}}"#.into()),
        ),
        (
            "/v1/namespaces".into(),
            (200, r#"{"namespaces":[["analytics"]]}"#.into()),
        ),
        (
            "/v1/namespaces/analytics/tables".into(),
            (
                200,
                r#"{"identifiers":[{"namespace":["analytics"],"name":"rest_orders"}]}"#.into(),
            ),
        ),
        (
            "/v1/namespaces/analytics/tables/rest_orders".into(),
            (
                200,
                format!(r#"{{"metadata-location":"{rest_tbl_meta_loc}"}}"#),
            ),
        ),
        (
            "/v1/namespaces/analytics/views".into(),
            (
                200,
                r#"{"identifiers":[{"namespace":["analytics"],"name":"v_rest"},{"namespace":["analytics"],"name":"v_rest_broken"}]}"#.into(),
            ),
        ),
        (
            "/v1/namespaces/analytics/views/v_rest".into(),
            (
                200,
                format!(
                    r#"{{"metadata-location":"{}/_catalog/views/analytics/v_rest.json","metadata":{v_rest_json}}}"#,
                    escaped_path(&rest_backing_dir)
                ),
            ),
        ),
        (
            "/v1/namespaces/analytics/views/v_rest_broken".into(),
            (
                200,
                format!(
                    r#"{{"metadata-location":"{}/_catalog/views/analytics/v_rest_broken.json","metadata":{v_rest_broken_json}}}"#,
                    escaped_path(&rest_backing_dir)
                ),
            ),
        ),
    ]));

    // A second REST catalog returning HTTP 501 on `/views` must still expose its tables cleanly.
    let no_views_rest_server = MockRestCatalogServer::start(BTreeMap::from([
        (
            "/v1/config".into(),
            (200, r#"{"defaults":{},"overrides":{}}"#.into()),
        ),
        (
            "/v1/namespaces".into(),
            (200, r#"{"namespaces":[["analytics"]]}"#.into()),
        ),
        (
            "/v1/namespaces/analytics/tables".into(),
            (
                200,
                r#"{"identifiers":[{"namespace":["analytics"],"name":"rest_orders"}]}"#.into(),
            ),
        ),
        (
            "/v1/namespaces/analytics/tables/rest_orders".into(),
            (
                200,
                format!(r#"{{"metadata-location":"{rest_tbl_meta_loc}"}}"#),
            ),
        ),
        (
            "/v1/namespaces/analytics/views".into(),
            (
                501,
                r#"{"error":{"message":"views unsupported","type":"UnsupportedOperationException","code":501}}"#.into(),
            ),
        ),
    ]));

    let ws_toml = format!(
        r#"[catalogs.cas_cat]
type = "cas"
uri = "{}"
read_only = false

[catalogs.ice_cat]
type = "iceberg"
uri = "{}"
read_only = false

[catalogs.rest_cat]
type = "iceberg_rest"
uri = "{}"
read_only = true

[catalogs.rest_noviews]
type = "iceberg_rest"
uri = "{}"
read_only = true
"#,
        escaped_path(&cas_dir),
        escaped_path(&ice_dir),
        rest_server.base_url(),
        no_views_rest_server.base_url(),
    );

    let db = Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    session
        .apply_workspace(
            &WorkspaceSpec::parse(&ws_toml).unwrap(),
            TrustPosture::TrustedHost,
        )
        .unwrap();

    for setup_sql in [
        "CREATE SCHEMA cas_cat.analytics",
        "CREATE TABLE cas_cat.analytics.events (id BIGINT NOT NULL, note VARCHAR) USING ICEBERG",
        // Extreme scalars (> 2^53, i64::MIN, ±0.0/NaN/Inf float casts, empty string,
        // DECIMAL(38,10), LIST, STRUCT)
        "CREATE VIEW cas_cat.analytics.v_typed AS SELECT \
            id, \
            note, \
            CAST(9007199254740993 AS BIGINT) AS big_exact, \
            CAST(-9223372036854775808 AS BIGINT) AS min_i64, \
            CAST('NaN' AS DOUBLE) AS nan_f64, \
            CAST('-0.0' AS DOUBLE) AS neg_zero, \
            CAST('Infinity' AS DOUBLE) AS pos_inf, \
            CAST(12.3456789012 AS DECIMAL(38, 10)) AS hi_dec, \
            DATE '2026-01-01' AS d_col, \
            TIMESTAMP '2026-01-01 00:00:00' AS ts_col, \
            '' AS empty_str, \
            CAST(NULL AS VARCHAR) AS always_null, \
            [id, 1] AS id_list, \
            json_object('k', id) AS id_obj \
         FROM cas_cat.analytics.events",
        "CREATE VIEW cas_cat.analytics.v_evolving AS SELECT * FROM analytics.events",
        "ALTER TABLE cas_cat.analytics.events ADD COLUMN extra DOUBLE",
        "CREATE SCHEMA ice_cat.core",
        "CREATE VIEW ice_cat.core.v_cross (event_id, cross_extra) AS SELECT id, extra FROM cas_cat.analytics.v_evolving",
    ] {
        session
            .query(setup_sql, &[])
            .unwrap()
            .collect_with_profile()
            .unwrap();
    }

    let run = |s: &goose_dataframe::Session, sql: &str| -> Vec<Vec<ScalarValue>> {
        let batches = s.query(sql, &[]).unwrap().collect_with_profile().unwrap().0;
        let mut out = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows {
                out.push(b.get_row(r));
            }
        }
        out
    };

    // 1. system.columns and information_schema.columns match 1:1 across all catalogs and views.
    let sys_cols = run(
        &session,
        "SELECT catalog_name, schema_name, table_name, column_name, ordinal_position, data_type, is_nullable \
         FROM system.columns ORDER BY 1, 2, 3, 5",
    );
    let info_cols = run(
        &session,
        "SELECT table_catalog, table_schema, table_name, column_name, ordinal_position, data_type, is_nullable \
         FROM information_schema.columns ORDER BY 1, 2, 3, 5",
    );
    assert_eq!(sys_cols, info_cols);

    // 2. Evolved `SELECT *` view reflects `ALTER TABLE ... ADD COLUMN extra DOUBLE` live in both
    //    system.columns and cross-catalog aliased view `ice_cat.core.v_cross`.
    assert_eq!(
        run(
            &session,
            "SELECT column_name, ordinal_position, data_type, is_nullable FROM system.columns \
             WHERE catalog_name = 'cas_cat' AND schema_name = 'analytics' AND table_name = 'v_evolving' \
             ORDER BY ordinal_position"
        ),
        vec![
            vec![
                utf8("id"),
                ScalarValue::Int64(1),
                utf8("BIGINT"),
                utf8("NO")
            ],
            vec![
                utf8("note"),
                ScalarValue::Int64(2),
                utf8("VARCHAR"),
                utf8("YES")
            ],
            vec![
                utf8("extra"),
                ScalarValue::Int64(3),
                utf8("DOUBLE"),
                utf8("YES")
            ],
        ]
    );
    assert_eq!(
        run(
            &session,
            "SELECT column_name, ordinal_position, data_type, is_nullable FROM system.columns \
             WHERE catalog_name = 'ice_cat' AND schema_name = 'core' AND table_name = 'v_cross' \
             ORDER BY ordinal_position"
        ),
        vec![
            vec![
                utf8("event_id"),
                ScalarValue::Int64(1),
                utf8("BIGINT"),
                utf8("NO")
            ],
            vec![
                utf8("cross_extra"),
                ScalarValue::Int64(2),
                utf8("DOUBLE"),
                utf8("YES")
            ],
        ]
    );

    // 3. `type = "iceberg_rest"` persisted view `v_rest` resolves columns while `v_rest_broken`
    //    degrades to 0 column rows without failing, and `rest_noviews` (HTTP 501 on `/views`) still
    //    exposes `rest_orders` columns cleanly.
    assert_eq!(
        run(
            &session,
            "SELECT column_name, ordinal_position, data_type, is_nullable FROM system.columns \
             WHERE catalog_name = 'rest_cat' AND schema_name = 'analytics' AND table_name = 'v_rest' \
             ORDER BY ordinal_position"
        ),
        vec![
            vec![
                utf8("oid"),
                ScalarValue::Int64(1),
                utf8("BIGINT"),
                utf8("NO")
            ],
            vec![
                utf8("gross_amount"),
                ScalarValue::Int64(2),
                utf8("DECIMAL(18,2)"),
                utf8("YES"),
            ],
        ]
    );
    assert!(
        run(
            &session,
            "SELECT * FROM system.columns WHERE catalog_name = 'rest_cat' AND table_name = 'v_rest_broken'"
        )
        .is_empty()
    );
    assert_eq!(
        run(
            &session,
            "SELECT COUNT(*) FROM system.columns WHERE catalog_name = 'rest_noviews' AND table_name = 'rest_orders'"
        ),
        vec![vec![ScalarValue::Int64(2)]]
    );

    // 4. `Session::catalog_metadata()` (backing `CatalogSnapshot::local`) includes persisted views
    //    and matches `DESCRIBE <catalog>.<schema>.<view>` 1:1.
    let meta = session.catalog_metadata();
    for (parts, fq) in [
        (
            vec![
                "cas_cat".to_owned(),
                "analytics".to_owned(),
                "v_typed".to_owned(),
            ],
            "cas_cat.analytics.v_typed",
        ),
        (
            vec![
                "cas_cat".to_owned(),
                "analytics".to_owned(),
                "v_evolving".to_owned(),
            ],
            "cas_cat.analytics.v_evolving",
        ),
        (
            vec![
                "ice_cat".to_owned(),
                "core".to_owned(),
                "v_cross".to_owned(),
            ],
            "ice_cat.core.v_cross",
        ),
        (
            vec![
                "rest_cat".to_owned(),
                "analytics".to_owned(),
                "v_rest".to_owned(),
            ],
            "rest_cat.analytics.v_rest",
        ),
    ] {
        let schema = meta
            .tables
            .get(&parts)
            .unwrap_or_else(|| panic!("CatalogMetadata missing persisted view {fq}"));
        let described = run(&session, &format!("DESCRIBE {fq}"));
        let from_meta: Vec<Vec<ScalarValue>> = schema
            .fields()
            .iter()
            .map(|f| {
                vec![
                    utf8(&f.name),
                    utf8(&f.data_type.sql_name()),
                    ScalarValue::Boolean(f.nullable),
                    ScalarValue::Boolean(false),
                ]
            })
            .collect();
        assert_eq!(
            from_meta, described,
            "CatalogMetadata vs DESCRIBE mismatch for {fq}"
        );
    }

    // Nested multi-level namespace view (`["org", "finance"]` -> `schema_name = "org.finance"`)
    // resolves columns under both unscoped and `schema_name = 'org.finance'` scoped scans.
    let cas_adapter = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        cas_dir.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    cas_adapter
        .ensure_namespace_path(&["org".into(), "finance".into()])
        .unwrap();
    let nested_spec_schema =
        goose_lakehouse::iceberg::writer::ir_schema_to_iceberg_spec_schema(&Schema::new(vec![
            Field::new("nested_id", DataType::Int64, false),
        ]))
        .unwrap();
    cas_adapter
        .create_view(
            &["org".into(), "finance".into()],
            "v_nested",
            goose_lakehouse::iceberg::CreateViewRequest::new(
                nested_spec_schema,
                vec![goose_lakehouse::iceberg::ViewRepresentation::goose_sql(
                    "SELECT id FROM analytics.events",
                )],
                vec!["org".into(), "finance".into()],
                1_700_000_000_000,
            )
            .with_default_catalog("cas_cat"),
        )
        .unwrap();
    assert_eq!(
        run(
            &session,
            "SELECT schema_name, column_name, data_type, is_nullable FROM system.columns \
             WHERE catalog_name = 'cas_cat' AND schema_name = 'org.finance' AND table_name = 'v_nested'"
        ),
        vec![vec![
            utf8("org.finance"),
            utf8("nested_id"),
            utf8("BIGINT"),
            utf8("NO"),
        ]]
    );
    assert!(session.catalog_metadata().tables.contains_key(&vec![
        "cas_cat".into(),
        "org".into(),
        "finance".into(),
        "v_nested".into(),
    ]));

    // 5. Re-mounting `cas_warehouse` under a different catalog alias (`remounted_lake`) still
    //    resolves views whose stored `default-catalog` was `"cas_cat"`.
    let remount_session = db.session(Default::default()).unwrap();
    let remount_toml = format!(
        r#"[catalogs.remounted_lake]
type = "cas"
uri = "{}"
read_only = true
"#,
        escaped_path(&cas_dir)
    );
    remount_session
        .apply_workspace(
            &WorkspaceSpec::parse(&remount_toml).unwrap(),
            TrustPosture::TrustedHost,
        )
        .unwrap();
    assert_eq!(
        run(
            &remount_session,
            "SELECT COUNT(*) FROM system.columns WHERE catalog_name = 'remounted_lake' AND table_name = 'v_evolving'"
        ),
        vec![vec![ScalarValue::Int64(3)]]
    );
    // `v_typed` hardcoded `cas_cat.analytics.events` in its SQL, so without `cas_cat` attached it
    // degrades cleanly to 0 column rows instead of failing the metadata scan.
    assert_eq!(
        run(
            &remount_session,
            "SELECT COUNT(*) FROM system.columns WHERE catalog_name = 'remounted_lake' AND table_name = 'v_typed'"
        ),
        vec![vec![ScalarValue::Int64(0)]]
    );
    assert_eq!(
        remount_session
            .catalog_metadata()
            .tables
            .get(&vec![
                "remounted_lake".into(),
                "analytics".into(),
                "v_evolving".into()
            ])
            .map(Schema::len),
        Some(3)
    );
}

#[test]
fn persisted_catalog_views_survive_cycles_corruption_security_invoker_and_shadowing() {
    let root = tempfile::tempdir().unwrap();
    let cas_a_dir = root.path().join("cas_a");
    let cas_b_dir = root.path().join("cas_b");
    std::fs::create_dir_all(&cas_a_dir).unwrap();
    std::fs::create_dir_all(&cas_b_dir).unwrap();

    let mut ctx = SessionContext::new();
    let ws = format!(
        r#"[catalogs.cas_a]
type = "cas"
uri = "{}"
read_only = false

[catalogs.cas_b]
type = "cas"
uri = "{}"
read_only = false
"#,
        escaped_path(&cas_a_dir),
        escaped_path(&cas_b_dir),
    );
    apply_toml(&mut ctx, &ws);

    for sql in [
        "CREATE SCHEMA cas_a.analytics",
        "CREATE SCHEMA cas_b.analytics",
        "CREATE TABLE cas_a.analytics.healthy_base (id BIGINT NOT NULL, label VARCHAR) USING ICEBERG",
        "CREATE TABLE cas_a.analytics.ephemeral_base (x BIGINT) USING ICEBERG",
        "CREATE TABLE cas_a.analytics.secret_salaries (emp_id BIGINT NOT NULL, salary DECIMAL(12, 2)) USING ICEBERG",
        "CREATE VIEW cas_a.analytics.v_healthy AS SELECT id, label, 'PUBLIC_OK' AS tag FROM cas_a.analytics.healthy_base",
        "CREATE VIEW cas_a.analytics.v_dropped AS SELECT x FROM cas_a.analytics.ephemeral_base",
        "DROP TABLE cas_a.analytics.ephemeral_base",
        "CREATE VIEW cas_a.analytics.v_upstream AS SELECT 1 AS a, 2 AS b",
        "CREATE VIEW cas_a.analytics.v_pinned_mismatch (c1, c2) AS SELECT * FROM cas_a.analytics.v_upstream",
        "CREATE OR REPLACE VIEW cas_a.analytics.v_upstream AS SELECT 1 AS a, 2 AS b, 3 AS c",
        "CREATE VIEW cas_a.analytics.v_over_secret AS SELECT emp_id, 'CLASSIFIED_VIEW_SQL_MARKER_777' AS probe FROM cas_a.analytics.secret_salaries",
        "CREATE VIEW cas_a.analytics.v_direct_denied AS SELECT id, 'DENIED_VIEW_SQL_MARKER_888' AS probe FROM cas_a.analytics.healthy_base",
        "CREATE VIEW cas_a.analytics.shared_v AS SELECT CAST(42 AS BIGINT) AS cat_a_col",
        "CREATE VIEW cas_b.analytics.shared_v AS SELECT 'from_b' AS cat_b_col, true AS b_flag",
        "CREATE TEMP VIEW shared_v AS SELECT CAST(3.5 AS DOUBLE) AS temp_col",
    ] {
        ctx.execute_etl_sql(sql).unwrap();
    }

    // Inject adversarial / corrupted persisted views directly into `cas_a` (`_catalog`):
    // self-cycle, 2-cycle, 3-cycle, 70-deep chain (> 64 limit), invalid SQL, empty SQL, DML SQL,
    // type error SQL, ambiguous non-goose dialects, and truncated raw JSON bytes on disk.
    let adapter = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        cas_a_dir.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    let spec_schema =
        goose_lakehouse::iceberg::writer::ir_schema_to_iceberg_spec_schema(&Schema::new(vec![
            Field::new("n", DataType::Int64, true),
        ]))
        .unwrap();
    let inject_view = |name: &str, reps: Vec<goose_lakehouse::iceberg::ViewRepresentation>| {
        let req = goose_lakehouse::iceberg::CreateViewRequest::new(
            spec_schema.clone(),
            reps,
            vec!["analytics".into()],
            1_700_000_000_000,
        )
        .with_default_catalog("cas_a");
        adapter
            .create_view(&["analytics".into()], name, req)
            .unwrap();
    };

    use goose_lakehouse::iceberg::ViewRepresentation;
    inject_view(
        "v_self",
        vec![ViewRepresentation::goose_sql(
            "SELECT * FROM cas_a.analytics.v_self",
        )],
    );
    inject_view(
        "v_cyc_a",
        vec![ViewRepresentation::goose_sql(
            "SELECT * FROM cas_a.analytics.v_cyc_b",
        )],
    );
    inject_view(
        "v_cyc_b",
        vec![ViewRepresentation::goose_sql(
            "SELECT * FROM cas_a.analytics.v_cyc_a",
        )],
    );
    inject_view(
        "v_c1",
        vec![ViewRepresentation::goose_sql("SELECT * FROM v_c2")],
    );
    inject_view(
        "v_c2",
        vec![ViewRepresentation::goose_sql("SELECT * FROM v_c3")],
    );
    inject_view(
        "v_c3",
        vec![ViewRepresentation::goose_sql("SELECT * FROM v_c1")],
    );

    inject_view(
        "v_bad_syntax",
        vec![ViewRepresentation::goose_sql(
            "SELECT FROM WHERE SECRET_CORRUPT_SQL_999",
        )],
    );
    inject_view("v_empty_sql", vec![ViewRepresentation::goose_sql("   ")]);
    inject_view(
        "v_dml_sql",
        vec![ViewRepresentation::goose_sql(
            "DELETE FROM cas_a.analytics.healthy_base",
        )],
    );
    inject_view(
        "v_type_err",
        vec![ViewRepresentation::goose_sql(
            "SELECT 1 + 'not_a_number' AS n",
        )],
    );
    inject_view(
        "v_ambiguous_dialect",
        vec![
            ViewRepresentation::Sql {
                dialect: "spark".into(),
                sql: "SELECT 1 AS n".into(),
            },
            ViewRepresentation::Sql {
                dialect: "trino".into(),
                sql: "SELECT 1 AS n".into(),
            },
        ],
    );
    std::fs::write(
        cas_a_dir.join("_catalog/views/analytics/v_truncated_json.json"),
        b"{\"format-version\": 1, \"broken",
    )
    .unwrap();

    // 1. Unfiltered metadata scans succeed without panic or stack overflow; broken/cyclic/corrupt
    //    views emit 0 rows in `system.columns` & `information_schema.columns`, while healthy views
    //    across `memory`, `cas_a`, and `cas_b` retain all columns!
    let all_cols = query_rows(
        &mut ctx,
        "SELECT catalog_name, schema_name, table_name, column_name, ordinal_position, data_type, is_nullable \
         FROM system.columns ORDER BY 1, 2, 3, 5",
    );
    assert_eq!(
        all_cols,
        query_rows(
            &mut ctx,
            "SELECT table_catalog, table_schema, table_name, column_name, ordinal_position, data_type, is_nullable \
             FROM information_schema.columns ORDER BY 1, 2, 3, 5"
        )
    );
    for broken in [
        "v_dropped",
        "v_pinned_mismatch",
        "v_self",
        "v_cyc_a",
        "v_cyc_b",
        "v_c1",
        "v_c2",
        "v_c3",
        "v_bad_syntax",
        "v_empty_sql",
        "v_dml_sql",
        "v_type_err",
        "v_ambiguous_dialect",
        "v_truncated_json",
    ] {
        assert!(
            !all_cols.iter().any(|r| r[2] == utf8(broken)),
            "broken view '{broken}' must not emit unresolvable columns in system.columns"
        );
    }
    assert!(
        all_cols
            .iter()
            .any(|r| r[0] == utf8("cas_a") && r[2] == utf8("v_healthy") && r[3] == utf8("tag"))
    );

    // 2. Shadowing precedence & multi-catalog isolation (`shared_v` in memory, cas_a, and cas_b),
    //    even across `USE` context switches and empty/malformed `schema_name` pushdown filters.
    for use_target in ["USE cas_a.analytics", "USE cas_b.analytics", "USE memory"] {
        ctx.execute_etl_sql(use_target).unwrap();
        let shared = query_rows(
            &mut ctx,
            "SELECT catalog_name, schema_name, column_name, data_type FROM system.columns \
             WHERE table_name = 'shared_v' ORDER BY 1, 2, ordinal_position",
        );
        assert_eq!(
            shared,
            vec![
                vec![
                    utf8("cas_a"),
                    utf8("analytics"),
                    utf8("cat_a_col"),
                    utf8("BIGINT")
                ],
                vec![
                    utf8("cas_b"),
                    utf8("analytics"),
                    utf8("cat_b_col"),
                    utf8("VARCHAR")
                ],
                vec![
                    utf8("cas_b"),
                    utf8("analytics"),
                    utf8("b_flag"),
                    utf8("BOOLEAN")
                ],
                vec![
                    utf8("memory"),
                    utf8("default"),
                    utf8("temp_col"),
                    utf8("DOUBLE")
                ],
            ],
            "context `{use_target}` altered persisted view columns"
        );
    }
    for empty_filter in ["", ".bad", "analytics..sub"] {
        assert!(
            query_rows(
                &mut ctx,
                &format!(
                    "SELECT * FROM system.columns WHERE catalog_name = 'cas_a' AND schema_name = '{empty_filter}'"
                )
            )
            .is_empty()
        );
        assert!(
            query_rows(
                &mut ctx,
                &format!(
                    "SELECT * FROM system.views WHERE catalog_name = 'cas_a' AND schema_name = '{empty_filter}'"
                )
            )
            .is_empty()
        );
    }

    // 3. `SECURITY INVOKER` & `catalog_filter` privacy + read-only session enforcement: Deny base
    //    table `secret_salaries` and direct view `v_direct_denied`.
    let mut invoker = ctx.fork();
    invoker.set_catalog_filter(|name, _mount, _loc, _scan| {
        !name.ends_with("secret_salaries") && !name.ends_with("v_direct_denied")
    });
    invoker
        .execute_etl_sql("SET sandbox_read_only = true")
        .unwrap();

    // Verify healthy views remain visible with `read_only = true` in `system.tables` and full
    // columns in `system.columns` / `CatalogMetadata`, while `v_over_secret` (invoker denied on
    // underlying table) and `v_direct_denied` expose ZERO columns and ZERO SQL markers anywhere.
    let invoker_cols = query_rows(&mut invoker, "SELECT * FROM system.columns");
    let invoker_views = query_rows(&mut invoker, "SELECT * FROM system.views");
    let invoker_tables = query_rows(&mut invoker, "SELECT * FROM system.tables");
    assert!(
        invoker_cols
            .iter()
            .any(|r| r[0] == utf8("cas_a") && r[2] == utf8("v_healthy"))
    );
    assert!(!invoker_cols.iter().any(|r| r[2] == utf8("v_over_secret")
        || r[2] == utf8("secret_salaries")
        || r[2] == utf8("v_direct_denied")));
    assert!(
        !invoker_views
            .iter()
            .any(|r| r[2] == utf8("v_direct_denied"))
    );
    assert!(invoker_tables.contains(&vec![
        utf8("cas_a"),
        utf8("analytics"),
        utf8("v_healthy"),
        utf8("VIEW"),
        utf8("view"),
        ScalarValue::Boolean(true),
    ]));

    for rows in [&invoker_cols, &invoker_views, &invoker_tables] {
        for row in rows {
            for cell in row {
                if let ScalarValue::Utf8(s) = cell {
                    for forbidden in [
                        "CLASSIFIED_VIEW_SQL_MARKER_777",
                        "DENIED_VIEW_SQL_MARKER_888",
                        "SECRET_CORRUPT_SQL_999",
                    ] {
                        assert!(!s.contains(forbidden), "metadata leaked view SQL: {s}");
                    }
                }
            }
        }
    }

    // Even after `USE cas_a.analytics`, both qualified and unqualified `SELECT` / `DESCRIBE` on
    // `v_over_secret` and `v_direct_denied` fail with `AccessDenied` and leak zero view SQL.
    invoker.execute_etl_sql("USE cas_a.analytics").unwrap();
    for denied_sql in [
        "SELECT * FROM cas_a.analytics.v_over_secret",
        "DESCRIBE cas_a.analytics.v_over_secret",
        "SELECT * FROM v_over_secret",
        "DESCRIBE v_over_secret",
        "SELECT * FROM cas_a.analytics.v_direct_denied",
        "DESCRIBE cas_a.analytics.v_direct_denied",
        "SELECT * FROM v_direct_denied",
        "DESCRIBE v_direct_denied",
    ] {
        let err = invoker.execute_etl_sql(denied_sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "`{denied_sql}`: {err}");
        let msg = format!("{err:?}");
        for forbidden in [
            "CLASSIFIED_VIEW_SQL_MARKER_777",
            "DENIED_VIEW_SQL_MARKER_888",
            "secret_salaries",
        ] {
            assert!(
                !msg.contains(forbidden),
                "`{denied_sql}` error leaked '{forbidden}': {msg}"
            );
        }
    }

    let invoker_db = Database::from_context(invoker);
    let invoker_session = invoker_db.session(Default::default()).unwrap();
    let invoker_meta = invoker_session.catalog_metadata();
    assert!(invoker_meta.tables.contains_key(&vec![
        "cas_a".into(),
        "analytics".into(),
        "v_healthy".into()
    ]));
    assert!(!invoker_meta.tables.contains_key(&vec![
        "cas_a".into(),
        "analytics".into(),
        "v_over_secret".into()
    ]));
    assert!(!invoker_meta.tables.contains_key(&vec![
        "cas_a".into(),
        "analytics".into(),
        "v_direct_denied".into()
    ]));

    // 4. Excessive nesting (> 64 view depth) in a dedicated catalog degrades cleanly without
    //    overflowing the 2 MiB test thread stack while still resolving shallow views in the chain.
    let deep_dir = root.path().join("cas_deep");
    std::fs::create_dir_all(&deep_dir).unwrap();
    let mut deep_ctx = SessionContext::new();
    apply_toml(
        &mut deep_ctx,
        &format!(
            "[catalogs.deep]\ntype = \"cas\"\nuri = \"{}\"\nread_only = false\n",
            escaped_path(&deep_dir)
        ),
    );
    deep_ctx.execute_etl_sql("CREATE SCHEMA deep.s").unwrap();
    deep_ctx
        .execute_etl_sql("CREATE TABLE deep.s.base (n BIGINT NOT NULL) USING ICEBERG")
        .unwrap();
    let deep_adapter = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        deep_dir.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    let deep_view = |name: &str, sql: String| {
        let req = goose_lakehouse::iceberg::CreateViewRequest::new(
            spec_schema.clone(),
            vec![ViewRepresentation::goose_sql(sql)],
            vec!["s".into()],
            1_700_000_000_000,
        )
        .with_default_catalog("deep");
        deep_adapter.create_view(&["s".into()], name, req).unwrap();
    };
    deep_view("v_66", "SELECT n FROM deep.s.base".into());
    for idx in (0..66).rev() {
        deep_view(
            &format!("v_{idx}"),
            format!("SELECT n FROM deep.s.v_{}", idx + 1),
        );
    }
    let deep_cols = query_rows(
        &mut deep_ctx,
        "SELECT table_name, column_name FROM system.columns WHERE catalog_name = 'deep'",
    );
    for idx in 0..=66 {
        let name = format!("v_{idx}");
        assert_eq!(
            deep_cols.contains(&vec![utf8(&name), utf8("n")]),
            idx >= 3,
            "{name}"
        );
    }
    // Direct and transitive references share a single definition in dependency order.
    let goose_sql::SqlStatement::Query(goose_ir::LogicalPlan::WithCtes { ref ctes, .. }) =
        goose_sql::sql_to_plan(
            "SELECT a.n FROM deep.s.v_3 a JOIN deep.s.v_4 b ON a.n=b.n",
            &deep_ctx,
        )
        .unwrap()
    else {
        panic!("expected expanded views")
    };
    assert_eq!(ctes.len(), 64);
    assert!(goose_sql::sql_to_plan("SELECT * FROM deep.s.v_2", &deep_ctx).is_err());
}

#[test]
fn dotted_quoted_relations_nested_cas_namespaces_and_builtin_metadata_preflight() {
    let root = tempfile::tempdir().unwrap();
    let wh_dir = root.path().join("wh");
    std::fs::create_dir_all(&wh_dir).unwrap();

    let mut ctx = SessionContext::new();
    apply_toml(
        &mut ctx,
        &format!(
            "[defaults]\ncatalog = \"wh.default\"\n\
             [catalogs.wh]\ntype = \"cas\"\nuri = \"{}\"\nread_only = false\n",
            escaped_path(&wh_dir)
        ),
    );

    // 1. Built-in metadata tables never resolve against the active default catalog mount.
    for builtin in [
        "system.catalogs",
        "information_schema.tables",
        "pg_catalog.pg_namespace",
        r#""system"."catalogs""#,
    ] {
        assert!(
            ctx.runtime_mount_for_table(builtin).is_none(),
            "built-in metadata view {builtin} must not resolve to a catalog mount"
        );
    }

    // 2. Dotted quoted table name inside default schema.
    ctx.execute_etl_sql(r#"CREATE TABLE wh.default."odd.tbl" USING parquet AS SELECT 1 AS x"#)
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, r#"SELECT x FROM wh.default."odd.tbl""#),
        vec![vec![ScalarValue::Int64(1)]]
    );
    let desc_odd = query_rows(&mut ctx, r#"DESCRIBE wh.default."odd.tbl""#);
    assert_eq!(desc_odd.len(), 1);
    assert_eq!(desc_odd[0][0], utf8("x"));
    assert_eq!(
        query_rows(&mut ctx, r#"SHOW PROPERTIES FROM wh.default."odd.tbl""#),
        Vec::<Vec<ScalarValue>>::new()
    );
    ctx.execute_etl_sql(r#"DROP TABLE wh.default."odd.tbl""#)
        .unwrap();

    // 3. Literal dotted quoted 1-level schema (`wh."a.b"`).
    ctx.execute_etl_sql(r#"CREATE SCHEMA wh."a.b""#).unwrap();
    ctx.execute_etl_sql(r#"CREATE TABLE wh."a.b".t1 USING parquet AS SELECT 42 AS x"#)
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, r#"SELECT x FROM wh."a.b".t1"#),
        vec![vec![ScalarValue::Int64(42)]]
    );
    let desc_lit = query_rows(&mut ctx, r#"DESCRIBE wh."a.b".t1"#);
    assert_eq!(desc_lit.len(), 1);
    assert_eq!(desc_lit[0][0], utf8("x"));
    assert_eq!(
        query_rows(&mut ctx, r#"SHOW TABLES FROM wh."a.b""#),
        vec![vec![utf8("t1"), utf8("a.b")]]
    );
    ctx.execute_etl_sql(r#"DROP TABLE wh."a.b".t1"#).unwrap();
    ctx.execute_etl_sql(r#"DROP SCHEMA wh."a.b""#).unwrap();

    // 4. Multi-level nested CAS namespace (`["nested1", "nested2"]`) via both 4-part SQL and 3-part
    //    quoted SQLAlchemy-style `"wh"."nested1.nested2"."nested_tbl"`.
    let cas = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        wh_dir.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    cas.ensure_namespace_path(&["nested1".into(), "nested2".into()])
        .unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE wh.nested1.nested2.nested_tbl USING parquet AS SELECT 7 AS v",
    )
    .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SELECT v FROM wh.nested1.nested2.nested_tbl"),
        vec![vec![ScalarValue::Int64(7)]]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            r#"SELECT v FROM "wh"."nested1.nested2"."nested_tbl""#
        ),
        vec![vec![ScalarValue::Int64(7)]]
    );
    for describe_sql in [
        "DESCRIBE wh.nested1.nested2.nested_tbl",
        r#"DESCRIBE "wh"."nested1.nested2"."nested_tbl""#,
    ] {
        let rows = query_rows(&mut ctx, describe_sql);
        assert_eq!(rows.len(), 1, "{describe_sql}");
        assert_eq!(rows[0][0], utf8("v"), "{describe_sql}");
    }
    for show_sql in [
        "SHOW TABLES FROM wh.nested1.nested2",
        r#"SHOW TABLES FROM "wh"."nested1.nested2""#,
    ] {
        assert_eq!(
            query_rows(&mut ctx, show_sql),
            vec![vec![utf8("nested_tbl"), utf8("nested1.nested2")]],
            "{show_sql}"
        );
    }
    assert_eq!(
        query_rows(
            &mut ctx,
            "SHOW PROPERTIES FROM wh.nested1.nested2.nested_tbl"
        ),
        Vec::<Vec<ScalarValue>>::new()
    );
    ctx.execute_etl_sql("DROP TABLE wh.nested1.nested2.nested_tbl")
        .unwrap();

    // 5. Quoted single-segment temp and API-registered memory tables containing dots.
    ctx.execute_etl_sql(r#"CREATE TEMP TABLE "temp.dotted" AS SELECT 9 AS n"#)
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, r#"SELECT n FROM "temp.dotted""#),
        vec![vec![ScalarValue::Int64(9)]]
    );
    assert_eq!(
        query_rows(&mut ctx, r#"SELECT n FROM memory.default."temp.dotted""#),
        vec![vec![ScalarValue::Int64(9)]]
    );
    let mem_schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let mem_batch = goose_vector::RowVector::new(
        Arc::new(mem_schema.clone()),
        vec![
            goose_vector::Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(11)])
                .unwrap(),
        ],
    )
    .unwrap();
    ctx.register_memory("api.dotted", mem_schema, vec![mem_batch]);
    assert_eq!(
        query_rows(&mut ctx, r#"SELECT k FROM "api.dotted""#),
        vec![vec![ScalarValue::Int64(11)]]
    );
    assert_eq!(
        query_rows(&mut ctx, r#"SELECT k FROM memory.default."api.dotted""#),
        vec![vec![ScalarValue::Int64(11)]]
    );
}
