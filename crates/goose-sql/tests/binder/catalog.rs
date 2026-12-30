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
use goose_sql::ContextStatement;
use goose_sql::SandboxSetting;
use goose_sql::SandboxUpdate;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::context_statement_result_schema;
use goose_sql::parse_context_sql;
use goose_sql::sql_to_plan;
use goose_sql::validate_read_only_sql;
use goose_sql::validate_sql_syntax;

struct SystemStubProvider;

impl SchemaProvider for SystemStubProvider {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        match name {
            "lake.sales.orders" | "orders" => {
                Some(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
            }
            _ => None,
        }
    }
}

#[test]
fn show_statements_lower_to_system_queries_and_reject_removed_aliases() {
    let provider = SystemStubProvider;
    for (sql, expected_cols, expected_table) in [
        (
            "SHOW CATALOGS",
            &["catalog_name", "catalog_type", "read_only"][..],
            "system.catalogs",
        ),
        (
            "SHOW SCHEMAS",
            &["catalog_name", "schema_name"][..],
            "system.schemas",
        ),
        (
            "SHOW SCHEMAS IN Sample",
            &["catalog_name", "schema_name"][..],
            "system.schemas",
        ),
        (
            "SHOW SCHEMAS FROM demo",
            &["catalog_name", "schema_name"][..],
            "system.schemas",
        ),
        (
            "SHOW TABLES",
            &["table_name", "schema_name"][..],
            "system.tables",
        ),
        (
            "SHOW TABLES FROM warehouse.analytics",
            &["table_name", "schema_name"][..],
            "system.tables",
        ),
        (
            "SHOW TABLES FROM warehouse.nested1.nested2",
            &["table_name", "schema_name"][..],
            "system.tables",
        ),
        (
            "SHOW VIEWS",
            &["view_name", "schema_name"][..],
            "system.views",
        ),
        (
            "SHOW VIEWS IN warehouse.analytics",
            &["view_name", "schema_name"][..],
            "system.views",
        ),
        (
            "SHOW VIEWS IN warehouse.nested1.nested2",
            &["view_name", "schema_name"][..],
            "system.views",
        ),
        (
            "SHOW PROPERTIES FROM lake.sales.orders",
            &["key", "value"][..],
            "system.table_properties",
        ),
        (
            "SHOW SETTINGS",
            &["name", "value", "default_value", "locked", "description"][..],
            "system.settings",
        ),
    ] {
        assert!(parse_context_sql(sql).unwrap().is_none(), "{sql}");
        validate_read_only_sql(sql).unwrap();
        let SqlStatement::Query(plan) = sql_to_plan(sql, &provider).unwrap() else {
            panic!("expected query plan for {sql}");
        };
        let schema = plan.schema();
        let cols: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(cols, expected_cols, "{sql}");
        assert_eq!(plan.referenced_tables(), vec![expected_table], "{sql}");
    }

    for (rejected, hint) in [
        ("SHOW DATABASES", "SHOW CATALOGS"),
        ("SHOW COLUMNS FROM orders", "DESCRIBE"),
        ("SHOW FIELDS IN orders", "DESCRIBE"),
        ("SHOW SANDBOX", "SHOW SETTINGS"),
        ("SHOW MAX_RECURSION_DEPTH", "SHOW SETTINGS"),
        ("SHOW NAMESPACES", "SHOW SCHEMAS"),
        ("SHOW NAMESPACES FROM demo", "SHOW SCHEMAS"),
        ("SHOW SCHEMAS FROM", ""),
        ("SHOW SCHEMAS IN a.b", ""),
        ("OPTIMIZE DATABASE", "OPTIMIZE DATABASE is not supported"),
        (
            "OPTIMIZE DATABASE main",
            "OPTIMIZE DATABASE is not supported",
        ),
    ] {
        let err = validate_read_only_sql(rejected).unwrap_err();
        assert!(err.message.contains(hint), "{rejected}: {err}");
    }
}

#[test]
fn register_table_accepts_optional_using_and_rejects_unsupported_formats() {
    for (sql, expected_fmt) in [
        (
            r#"REGISTER TABLE Lake.sales."Events" USING ICEBERG LOCATION 's3://warehouse/data'"#,
            Some("iceberg"),
        ),
        (
            r#"REGISTER TABLE Lake.sales."Events" USING PARQUET LOCATION 's3://warehouse/data'"#,
            Some("parquet"),
        ),
        (
            r#"REGISTER TABLE Lake.sales."Events" USING GOOSE LOCATION 's3://warehouse/data'"#,
            Some("goose"),
        ),
        (
            r#"REGISTER TABLE Lake.sales."Events" USING CSV LOCATION 's3://warehouse/data'"#,
            Some("csv"),
        ),
        (
            r#"REGISTER TABLE Lake.sales."Events" USING JSONL LOCATION 's3://warehouse/data'"#,
            Some("jsonl"),
        ),
        (
            r#"REGISTER TABLE Lake.sales."Events" LOCATION 's3://warehouse/data'"#,
            None,
        ),
    ] {
        let Some(ContextStatement::RegisterTable {
            name,
            format,
            location,
        }) = parse_context_sql(sql).unwrap()
        else {
            panic!("expected REGISTER TABLE for {sql}")
        };
        assert_eq!(name, ["lake", "sales", "Events"]);
        assert_eq!(format.as_deref(), expected_fmt);
        assert_eq!(location, "s3://warehouse/data");
        assert!(validate_read_only_sql(sql).is_err());
    }
    let bad_fmt = parse_context_sql("REGISTER TABLE t USING memory LOCATION 's3://b/t'")
        .unwrap_err()
        .to_string();
    assert!(
        bad_fmt.contains("REGISTER TABLE does not support format 'memory'"),
        "{bad_fmt}"
    );
    assert!(parse_context_sql("REGISTER TABLE t USING ICEBERG LOCATION").is_err());
}

#[test]
fn unified_set_and_reset_validate_against_session_settings_registry() {
    assert!(matches!(
        parse_context_sql("SET LOCAL max_recursion_depth TO 5000").unwrap(),
        Some(ContextStatement::SetRecursionDepth(Some(5000)))
    ));
    assert!(matches!(
        parse_context_sql("SET max_recursion_depth = DEFAULT").unwrap(),
        Some(ContextStatement::SetRecursionDepth(None))
    ));
    assert!(matches!(
        parse_context_sql("RESET max_recursion_depth").unwrap(),
        Some(ContextStatement::SetRecursionDepth(None))
    ));
    assert!(matches!(
        parse_context_sql("SET SESSION sandbox_max_scan_bytes = '64MiB'").unwrap(),
        Some(ContextStatement::SetSandbox(SandboxUpdate::MaxScanBytes(n))) if n == 64 * 1024 * 1024
    ));
    assert!(matches!(
        parse_context_sql("RESET sandbox_read_only").unwrap(),
        Some(ContextStatement::SetSandbox(SandboxUpdate::Reset(
            SandboxSetting::ReadOnly
        )))
    ));
    let typo = parse_context_sql("SET max_recursion_depht = 10")
        .unwrap_err()
        .to_string();
    assert!(
        typo.contains("Did you mean 'max_recursion_depth'?"),
        "{typo}"
    );
}

#[test]
fn use_catalog_and_namespace_bind_as_read_only_context() {
    let Some(ContextStatement::Use {
        database,
        namespace,
    }) = parse_context_sql("USE Lake").unwrap()
    else {
        panic!("expected USE")
    };
    assert_eq!(database, "lake");
    assert_eq!(namespace, None);
    validate_read_only_sql("USE Lake").unwrap();

    let Some(ContextStatement::Use {
        database,
        namespace,
    }) = parse_context_sql(r#"USE Lake."Analytics""#).unwrap()
    else {
        panic!("expected USE with namespace")
    };
    assert_eq!(database, "lake");
    assert_eq!(namespace.as_deref(), Some("Analytics"));
    validate_read_only_sql(r#"USE Lake."Analytics""#).unwrap();

    assert!(parse_context_sql("USE").is_err());
    assert!(parse_context_sql("USE a.b.c").is_err());
}

#[test]
fn workspace_changes_are_rejected_as_sql() {
    for sql in [
        "CREATE SECRET token (TYPE bearer)",
        "CREATE OR REPLACE TEMP SECRET t",
        "DROP SECRET x",
        "SHOW SECRETS",
        "ATTACH 'db.goose' AS work",
        "DETACH x",
        "SET timezone='UTC'",
    ] {
        assert!(parse_context_sql(sql).is_err(), "{sql}");
        assert!(validate_sql_syntax(sql).is_err(), "{sql}");
    }
    assert!(
        parse_context_sql(
            "OPTIMIZE TABLE archive.analytics.events WITH (sort_by (id, day), DRY_RUN true)"
        )
        .unwrap()
        .is_some()
    );
    assert!(
        parse_context_sql("CREATE TABLE t (id INT)")
            .unwrap()
            .is_none()
    );
    assert!(parse_context_sql("DROP SECRET s; SELECT 1").is_err());
    assert!(validate_read_only_sql("SHOW SECRETS").is_err());
    assert!(validate_read_only_sql("ATTACH '/tmp/example'").is_err());

    let set_depth = parse_context_sql("SET max_recursion_depth = 100")
        .unwrap()
        .unwrap();
    assert!(set_depth.allowed_read_only());
    assert_eq!(context_statement_result_schema(&set_depth).len(), 5);
    let register = parse_context_sql("REGISTER TABLE t USING ICEBERG LOCATION 's3://bucket/t'")
        .unwrap()
        .unwrap();
    assert!(!register.allowed_read_only());
    assert_eq!(context_statement_result_schema(&register).len(), 2);
}
