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

use goose_sql::ContextStatement;
use goose_sql::context_statement_result_schema;
use goose_sql::parse_context_sql;
use goose_sql::validate_read_only_sql;
use goose_sql::validate_sql_syntax;

#[test]
fn show_catalogs_and_schemas() {
    assert!(matches!(
        parse_context_sql("SHOW CATALOGS").unwrap(),
        Some(ContextStatement::ShowDatabases)
    ));
    for (sql, expected) in [
        ("SHOW SCHEMAS", None),
        ("SHOW SCHEMAS IN Sample", Some("sample")),
        ("SHOW SCHEMAS FROM demo", Some("demo")),
    ] {
        let Some(ContextStatement::ShowSchemas { database }) = parse_context_sql(sql).unwrap()
        else {
            panic!("{sql}")
        };
        assert_eq!(database.as_deref(), expected);
        validate_read_only_sql(sql).unwrap();
    }
    for rejected in [
        "SHOW DATABASES",
        "SHOW NAMESPACES",
        "SHOW NAMESPACES FROM demo",
        "SHOW SCHEMAS FROM",
        "SHOW SCHEMAS IN a.b",
        "OPTIMIZE DATABASE",
        "OPTIMIZE DATABASE main",
    ] {
        assert!(validate_read_only_sql(rejected).is_err(), "{rejected}");
    }
}

#[test]
fn register_table_preserves_identifier_components_and_requires_write_access() {
    let sql = r#"REGISTER TABLE Lake.sales."Events" USING ICEBERG LOCATION 's3://warehouse/data'"#;
    let Some(ContextStatement::RegisterTable { name, location }) = parse_context_sql(sql).unwrap()
    else {
        panic!("expected REGISTER TABLE")
    };
    assert_eq!(name, ["lake", "sales", "Events"]);
    assert_eq!(location, "s3://warehouse/data");
    assert!(validate_read_only_sql(sql).is_err());
    assert!(parse_context_sql("REGISTER TABLE t USING ICEBERG LOCATION").is_err());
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
        parse_context_sql("SHOW TABLES FROM warehouse.analytics")
            .unwrap()
            .is_some()
    );
    assert!(
        parse_context_sql(
            "OPTIMIZE TABLE archive.analytics.events (sort_by (id, day), DRY_RUN true)"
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

    let show_dbs = parse_context_sql("SHOW CATALOGS").unwrap().unwrap();
    assert!(show_dbs.allowed_read_only());
    assert_eq!(context_statement_result_schema(&show_dbs).len(), 5);
    let register = parse_context_sql("REGISTER TABLE t USING ICEBERG LOCATION 's3://bucket/t'")
        .unwrap()
        .unwrap();
    assert!(!register.allowed_read_only());
    assert_eq!(context_statement_result_schema(&register).len(), 2);
}
