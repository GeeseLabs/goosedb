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

use std::collections::BTreeMap;
use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkWriteMode;
use goose_ir::plan::IcebergTemporalType;
use goose_sql::*;

#[test]
fn catalog_dependencies_include_nested_queries() {
    let catalog = test_catalog();
    for sql in [
        "SELECT (SELECT MAX(o_orderkey) FROM orders) FROM lineitem",
        "SELECT 1 FROM orders WHERE EXISTS (SELECT 1 FROM lineitem)",
        "WITH keys AS (SELECT l_orderkey FROM lineitem) SELECT 1 FROM orders WHERE o_orderkey IN (SELECT l_orderkey FROM keys)",
    ] {
        let SqlStatement::Query(plan) = sql_to_plan(sql, &catalog).unwrap() else {
            panic!("expected a query")
        };
        assert_eq!(plan.referenced_tables(), ["lineitem", "orders"], "{sql}");
    }
}

#[test]
fn binding_diagnostics_use_original_expression_ranges() {
    let catalog = test_catalog();
    for (sql, primary, prior, id) in [
        (
            "SELECT '都市',\r\n    abs(lower(1, 2))",
            "lower(1, 2)",
            None,
            Some("T0201"),
        ),
        (
            "SELECT CASE WHEN TRUE THEN 1 ELSE '错' END",
            "'错'",
            Some("1"),
            Some("T0101"),
        ),
        (
            "SELECT DATE '2024-13-01'",
            "'2024-13-01'",
            None,
            Some("T0103"),
        ),
        (
            "SELECT '雪',\r\n   JSON_EXTRACT(NULL, TRUE)",
            "TRUE",
            None,
            Some("T0201"),
        ),
        ("SELECT '雪' || 42", "42", Some("'雪'"), Some("T0102")),
        (
            "SELECT parse_json('42') || 'x'",
            "parse_json('42')",
            Some("'x'"),
            Some("T0104"),
        ),
        (
            "SELECT CAST(1 AS DECIMAL(9,2)) % 1e0",
            "CAST(1 AS DECIMAL(9,2))",
            Some("1e0"),
            Some("T0105"),
        ),
        (
            "SELECT 1e0 % CAST(9007199254740993 AS BIGINT)",
            "CAST(9007199254740993 AS BIGINT)",
            Some("1e0"),
            Some("T0105"),
        ),
        ("SELECT TIME '12:00'", "TIME", None, Some("T0103")),
        (
            "SELECT TIME(3) WITHOUT TIME ZONE '12:00:01.123'",
            "TIME(3) WITHOUT TIME ZONE",
            None,
            Some("T0103"),
        ),
        (
            "SELECT TIMESTAMPTZ '2001-02-03 04:05:06.1234567890+00'",
            "'2001-02-03 04:05:06.1234567890+00'",
            None,
            Some("T0103"),
        ),
        ("SELECT abs(\n  \"不存在\")", "\"不存在\"", None, None),
        (
            "CREATE TEMP TABLE x AS\n SELECT abs(缺列)",
            "缺列",
            None,
            None,
        ),
        (
            "COPY (SELECT abs(缺列)) TO '/tmp/x.parquet'",
            "缺列",
            None,
            None,
        ),
        (
            "PIVOT (SELECT 1 AS k) ON k USING sum(缺列)",
            "缺列",
            None,
            None,
        ),
    ] {
        let err = sql_to_plan(sql, &catalog).unwrap_err();
        let span = err.span.unwrap_or_else(|| panic!("{sql}: {err}"));
        assert_eq!(&sql[span.start..span.end], primary, "{sql}: {err}");
        assert_eq!(
            err.related_span.map(|s| &sql[s.start..s.end]),
            prior,
            "{sql}"
        );
        assert_eq!(err.diagnostic.map(|d| d.id()), id, "{sql}: {err}");
    }
}

#[test]
fn filtering_clauses_require_boolean_grouped_unnested_conditions() {
    let catalog = test_catalog();
    for (sql, expected) in [
        (
            "SELECT 1 FROM orders JOIN customer ON COUNT(*) > 0",
            "aggregate functions are not allowed in join on",
        ),
        (
            "SELECT SUM(COUNT(o_orderkey)) FROM orders",
            "cannot be nested",
        ),
        (
            "SELECT COUNT(*) FILTER (WHERE SUM(o_custkey) > 0) FROM orders",
            "filter expects a boolean predicate",
        ),
        (
            "SELECT o_custkey FROM orders GROUP BY o_custkey HAVING o_orderkey > 0",
            "\"o_orderkey\" in having",
        ),
        (
            "SELECT o_custkey FROM orders GROUP BY o_custkey QUALIFY o_orderkey > 0",
            "\"o_orderkey\" in qualify",
        ),
        ("SELECT 1 WHERE 42", "where condition must be boolean"),
        (
            "SELECT o_custkey FROM orders GROUP BY o_custkey HAVING COUNT(*)",
            "having condition must be boolean",
        ),
        (
            "SELECT 1 FROM orders JOIN customer ON o_custkey",
            "join on condition must be boolean",
        ),
    ] {
        let error = sql_to_plan(sql, &catalog).unwrap_err();
        assert!(
            error.message.to_lowercase().contains(expected),
            "{sql}: {error}"
        );
    }
    for sql in [
        "SELECT o_custkey FROM orders GROUP BY o_custkey HAVING COUNT(*) > 1",
        "SELECT o_custkey FROM orders GROUP BY o_custkey QUALIFY o_custkey > 1",
        "SELECT 1 WHERE NULL",
        "SELECT SUM(COUNT(*)) OVER () FROM orders GROUP BY o_custkey",
        "SELECT COUNT(*) FILTER (WHERE o_custkey > 0) FROM orders",
    ] {
        sql_to_plan(sql, &catalog).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[test]
fn sql_numeric_type_declarations() {
    let sql = "SELECT 1::FLOAT, 1::REAL, 1::FLOAT(1), 1::FLOAT(24), 1::FLOAT(25),
                          1::FLOAT(53), 1::DOUBLE, 1::DECIMAL(10), 1::NUMERIC(10,2)";
    let SqlStatement::Query(plan) = sql_to_plan(sql, &test_catalog()).unwrap() else {
        panic!("expected a query")
    };
    let types: Vec<_> = plan
        .schema()
        .fields
        .into_iter()
        .map(|f| f.data_type)
        .collect();
    assert_eq!(
        types,
        [
            DataType::Float64,
            DataType::Float32,
            DataType::Float32,
            DataType::Float32,
            DataType::Float64,
            DataType::Float64,
            DataType::Float64,
            DataType::Decimal(10, 0),
            DataType::Decimal(10, 2)
        ]
    );
    for ty in ["FLOAT(0)", "FLOAT(54)"] {
        let sql = format!("SELECT CAST(1 AS {ty})");
        let error = sql_to_plan(&sql, &test_catalog()).unwrap_err();
        let span = error.span.unwrap();
        assert_eq!(&sql[span.start..span.end], ty);
        assert!(error.message.contains("between 1 and 53 bits"), "{error}");
    }
}

#[test]
fn timestamp_precision_matches_storage_in_every_declaration() {
    let catalog = test_catalog();
    for ty in [
        "TIMESTAMP",
        "TIMESTAMPTZ",
        "TIMESTAMP(6)",
        "TIMESTAMPTZ(6)",
        "TIMESTAMP(6) WITH TIME ZONE",
    ] {
        for sql in [
            format!("SELECT {ty} '2024-01-01'"),
            format!("SELECT CAST('2024-01-01' AS {ty})"),
            format!("CREATE TEMP TABLE t (v {ty})"),
        ] {
            sql_to_plan(&sql, &catalog).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }
    for ty in [
        "TIMESTAMPTZ(3)",
        "TIMESTAMP(0)",
        "TIMESTAMP(7) WITH TIME ZONE",
    ] {
        for sql in [
            format!("SELECT {ty} '2024-01-01'"),
            format!("SELECT TRY_CAST('2024-01-01' AS {ty})"),
            format!("CREATE TEMP TABLE t (v {ty})"),
        ] {
            let error = sql_to_plan(&sql, &catalog).unwrap_err();
            let span = error.span.unwrap();
            assert_eq!(&sql[span.start..span.end], ty);
            assert_eq!(error.diagnostic, None);
            assert!(
                error.message.contains("microsecond precision (6)"),
                "{error}"
            );
        }
    }
}

#[test]
fn pivot_rejects_incomparable_keys() {
    let sql = "SELECT * FROM (SELECT 1 AS k) t PIVOT (COUNT(*) FOR k IN (TRUE))";
    let err = sql_to_plan(sql, &test_catalog()).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");
}

#[test]
fn variadic_numeric_types_are_independent_of_input_order() {
    let catalog = test_catalog();
    for (types, expected) in [
        (["INTEGER", "UINTEGER", "SMALLINT"], DataType::Int64),
        (
            ["SMALLINT", "UBIGINT", "UINTEGER"],
            DataType::Decimal(20, 0),
        ),
        (
            ["INTEGER", "UINTEGER", "DECIMAL(11,1)"],
            DataType::Decimal(11, 1),
        ),
        (
            ["DECIMAL(9,4)", "DECIMAL(12,1)", "SMALLINT"],
            DataType::Decimal(15, 4),
        ),
        (["REAL", "DOUBLE", "REAL"], DataType::Float64),
    ] {
        for [i, j, k] in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let [a, b, c] = [i, j, k].map(|index| format!("CAST(1 AS {})", types[index]));
            for sql in [
                format!("SELECT CASE WHEN TRUE THEN {a} WHEN FALSE THEN {b} ELSE {c} END"),
                format!("SELECT COALESCE({a}, {b}, {c})"),
                format!("VALUES ({a}), ({b}), ({c})"),
                format!("SELECT {a} UNION ALL SELECT {b} UNION ALL SELECT {c}"),
                format!(
                    "SELECT v FROM (SELECT {a} AS a, {b} AS b, {c} AS c) t \
                     UNPIVOT (v FOR k IN (a, b, c))"
                ),
                format!("SELECT {a} EXCEPT SELECT {b} INTERSECT SELECT {c}"),
            ] {
                let SqlStatement::Query(plan) = sql_to_plan(&sql, &catalog).unwrap() else {
                    panic!("expected query: {sql}")
                };
                assert_eq!(plan.schema().fields[0].data_type, expected, "{sql}");
            }
            let sql = format!("SELECT {a} IN ({b}, {c})");
            let SqlStatement::Query(plan) = sql_to_plan(&sql, &catalog).unwrap() else {
                panic!("expected query: {sql}")
            };
            assert!(
                plan.any_expr(&mut |expr| match expr {
                    goose_ir::Expr::InList { expr, list, .. } => {
                        assert_eq!(expr.get_type(), expected, "{sql}");
                        assert!(list.iter().all(|e| e.get_type() == expected), "{sql}");
                        true
                    }
                    _ => false,
                }),
                "{sql}"
            );
        }
    }
}

#[test]
fn variadic_type_errors_identify_the_input_that_breaks_the_rule() {
    let whole = "CAST(1 AS DECIMAL(38,0))";
    let fractional = "CAST(0 AS DECIMAL(38,38))";
    let catalog = test_catalog();
    for (a, b) in [(whole, fractional), (fractional, whole)] {
        for sql in [
            format!("SELECT '雪', CASE WHEN TRUE THEN {a} ELSE {b} END"),
            format!("SELECT COALESCE({a}, NULL, {b})"),
            format!("SELECT CASE {a} WHEN NULL THEN 0 WHEN {b} THEN 1 END"),
            format!("SELECT {a} IN (NULL, {b})"),
            format!("VALUES ({a}), ({b})"),
            format!("SELECT * FROM (SELECT 1 AS id) t UNPIVOT (v FOR k IN ({a}, {b}))"),
            format!("SELECT {a} UNION ALL (SELECT NULL INTERSECT SELECT {b})"),
        ] {
            let error = sql_to_plan(&sql, &catalog).unwrap_err();
            assert_eq!(
                error.diagnostic.map(|d| d.id()),
                Some("T0203"),
                "{sql}: {error}"
            );
            let span = error.span.unwrap();
            assert_eq!(&sql[span.start..span.end], b, "{sql}");
            let related = error.related_span.expect("contributing input");
            assert_eq!(&sql[related.start..related.end], a, "{sql}");
        }
    }
    let sql = format!("SELECT COALESCE(0.1, NULL, {whole})");
    let error = sql_to_plan(&sql, &catalog).unwrap_err();
    let span = error.span.unwrap();
    assert_eq!(&sql[span.start..span.end], whole);
    let related = error.related_span.unwrap();
    assert_eq!(&sql[related.start..related.end], "0.1");
    let sql = format!(
        "SELECT 0, {whole}, 0 UNION (SELECT l.*, r.*, 0 FROM (SELECT 0 a) l, (SELECT {fractional} b) r LIMIT 1)"
    );
    let err = sql_to_plan(&sql, &catalog).unwrap_err();
    assert_eq!(err.diagnostic.map(|d| d.id()), Some("T0203"), "{err}");
    let span = err.span.unwrap();
    assert_eq!(&sql[span.start..span.end], "r.*");
    let span = err.related_span.unwrap();
    assert_eq!(&sql[span.start..span.end], whole);
    for sql in [
        "SELECT COALESCE(DATE '2020-01-01', 'bad-date')",
        "VALUES (TIMESTAMP '2000-01-01'), ('bad-date')",
        "SELECT DATE '2020-01-01' UNION SELECT 'bad-date'",
    ] {
        let err = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(err.diagnostic.map(|d| d.id()), Some("T0103"), "{sql}");
        let span = err.span.unwrap();
        assert_eq!(&sql[span.start..span.end], "'bad-date'", "{sql}");
    }
    for (sql, position) in [
        (
            "SELECT COALESCE(x, y) FROM (SELECT 1::INT x, 2::REAL y) t",
            "y",
        ),
        (
            "SELECT x IN (y) FROM (SELECT 1::DECIMAL(10,2) x, 2::DOUBLE y) t",
            "y",
        ),
        (
            "SELECT * FROM (SELECT 9007199254740993 x, 2::DOUBLE y) t UNPIVOT (v FOR k IN (x, y))",
            "y",
        ),
    ] {
        let error = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(
            error.diagnostic.map(|d| d.id()),
            Some("T0101"),
            "{sql}: {error}"
        );
        let span = error.span.unwrap();
        assert_eq!(&sql[span.start..span.end], position, "{sql}");
    }
}

#[test]
fn dialect_modifiers_keep_their_grammar_and_source_offsets() {
    let catalog = test_catalog();
    for sql in [
        "SELECT EXTRACT(ISOWEEK FROM TIMESTAMP(6) '2020-01-01')",
        "SELECT EXTRACT(DAYOFYEAR FROM TIMESTAMP WITHOUT TIME ZONE '2020-05-01')",
        "SELECT CURRENT_TIMESTAMP + INTERVAL '1' MILLISECOND",
        "SELECT CAST('1' AS VARIANT)['a'], PARSE_JSON('{}')['key']",
        "SELECT * FROM (VALUES (1)) t(x) TABLESAMPLE ROW (10) SEED (1)",
        "SELECT * FROM (VALUES (1)) t(x) TABLESAMPLE BLOCK (10) REPEATABLE (1)",
        "SELECT COALESCE(NULL, 1,), [1,2,] FROM (VALUES (1,)) t(x)",
    ] {
        validate_sql_syntax(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in [
        "SELECT CAST(1 AS BOOLEAN(10,5))",
        "CREATE TEMP TABLE x (a BOOLEAN(10,5))",
    ] {
        assert!(validate_sql_syntax(sql).is_err(), "{sql}");
    }
    let sql = "CREATE TEMP TABLE t (\n a INT,\n b)";
    let e = sql_to_plan(sql, &catalog).unwrap_err();
    assert_eq!(e.span.unwrap().line_column(sql), Some((3, 3)));
}

#[test]
fn function_names_can_be_column_names() {
    for name in [
        "position",
        "floor",
        "ceil",
        "trim",
        "extract",
        "substring",
        "substr",
    ] {
        sql_to_plan(
            &format!("SELECT {name} FROM (SELECT 1 AS {name}) t"),
            &test_catalog(),
        )
        .unwrap();
    }
}

#[test]
fn long_additive_chains_bind_ordinary_and_interval_operands() {
    let terms = vec!["1"; 2000].join(" + ");
    sql_to_plan(&format!("SELECT {terms}"), &test_catalog()).unwrap();
    let terms = vec!["INTERVAL '1 second'"; 128].join(" + ");
    sql_to_plan(
        &format!("SELECT TIMESTAMP '2024-01-01' + ({terms})"),
        &test_catalog(),
    )
    .unwrap();
}

#[test]
fn unsupported_statements_report_the_operation_without_echoing_values() {
    let catalog = test_catalog();
    for (sql, hint) in [
        ("TRUNCATE TABLE private", "TRUNCATE"),
        ("BEGIN", "Multi-statement transactions"),
        ("COMMIT", "Multi-statement transactions"),
        ("ROLLBACK", "Multi-statement transactions"),
        ("SAVEPOINT private", "Multi-statement transactions"),
    ] {
        let err = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql);
        assert!(err.message.starts_with(hint), "{sql}: {err}");
        assert!(!err.message.contains("private"), "{err}");
    }
    for sql in [
        "DELETE FROM t WHERE secret = 'private'",
        "UPDATE t SET secret = 'private'",
        "MERGE INTO t USING s ON t.id=s.id WHEN MATCHED THEN UPDATE SET secret='private'",
    ] {
        let err = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(err.code, ErrorCode::TableNotFound, "{sql}: {err}");
        assert!(!err.message.contains("private"), "{sql}: {err}");
    }
}

struct TestCatalog {
    tables: HashMap<String, Schema>,
    sink_targets: HashMap<String, SinkTableTarget>,
    default_warehouse: Option<String>,
    default_format: Option<SinkFormat>,
    custom_formats: Vec<String>,
}

impl SchemaProvider for TestCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.tables.get(name).cloned()
    }

    fn has_custom_format(&self, name: &str) -> bool {
        self.custom_formats.iter().any(|driver| driver == name)
    }

    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, SqlError> {
        Ok(self.table_schema(name))
    }

    fn resolve_table_function(
        &self,
        spec: &TableFunctionSpec,
    ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
        if let TableFunctionSpec::File { location, .. } = spec {
            return Ok(self
                .tables
                .get(location)
                .cloned()
                .map(|schema| ResolvedTableSource::new(location.clone(), schema)));
        }
        let TableFunctionSpec::CustomFormat {
            driver,
            location,
            options,
        } = spec
        else {
            return Ok(None);
        };
        if driver == "bcol" && location == "s3://restricted/private.bcol" {
            exn::bail!(SqlError::new(
                ErrorCode::AuthRequired,
                "Credentials required"
            ));
        }
        let mut key = format!("{driver}:{location}");
        for (k, v) in options {
            key.push_str(&format!(";{k}={v}"));
        }
        Ok(self
            .tables
            .get(&key)
            .cloned()
            .map(|schema| ResolvedTableSource::new(key, schema)))
    }

    fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
        self.sink_targets.get(name).cloned()
    }

    fn default_table_format(&self) -> Option<SinkFormat> {
        self.default_format.clone()
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        self.default_warehouse
            .as_ref()
            .map(|base| format!("{base}/{name}"))
    }
}

fn test_catalog() -> TestCatalog {
    let mut tables = HashMap::new();
    tables.insert(
        "lineitem".into(),
        Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("l_partkey", DataType::Int64, false),
            Field::new("l_quantity", DataType::Float64, false),
            Field::new("l_extendedprice", DataType::Float64, false),
            Field::new("l_discount", DataType::Float64, false),
            Field::new("l_returnflag", DataType::Utf8, false),
            Field::new("l_shipdate", DataType::Date32, false),
        ]),
    );
    tables.insert(
        "orders".into(),
        Schema::new(vec![
            Field::new("o_orderkey", DataType::Int64, false),
            Field::new("o_custkey", DataType::Int64, false),
            Field::new("o_orderdate", DataType::Date32, false),
            Field::new("o_shippriority", DataType::Int32, false),
        ]),
    );
    tables.insert(
        "customer".into(),
        Schema::new(vec![
            Field::new("c_custkey", DataType::Int64, false),
            Field::new("c_mktsegment", DataType::Utf8, false),
        ]),
    );
    let mut sink_targets = HashMap::new();
    sink_targets.insert(
        "customer".into(),
        SinkTableTarget {
            path: "/tmp/warehouse/customer".into(),
            format: goose_ir::SinkFormat::Iceberg,
            partition_by: vec![],
            options: Default::default(),
        },
    );
    TestCatalog {
        tables,
        sink_targets,
        default_warehouse: Some("/tmp/warehouse".into()),
        default_format: None,
        custom_formats: Vec::new(),
    }
}

#[test]
fn iceberg_properties_survive_ctas_and_reject_duplicates() {
    let catalog = test_catalog();
    let stmt = sql_to_plan(
        "CREATE TABLE out USING ICEBERG WITH ('goose.managed_by' = 'team') AS SELECT 1 AS id",
        &catalog,
    )
    .unwrap();
    let (_, spec) = sink(&stmt);
    assert_eq!(
        spec.options.table_properties["goose.managed_by"].as_deref(),
        Some("team")
    );
    for sql in [
        "CREATE TABLE out USING ICEBERG WITH ('x'='1','x'='2') AS SELECT 1 AS id",
        "CREATE TABLE out USING PARQUET WITH ('x'='1') AS SELECT 1 AS id",
        "CREATE TEMP TABLE out WITH ('x'='1') AS SELECT 1 AS id",
        "CREATE TABLE out USING ICEBERG TBLPROPERTIES ('x'='1') AS SELECT 1 AS id",
        "CREATE TABLE out USING ICEBERG OPTIONS ('x'='1') AS SELECT 1 AS id",
        "CREATE TABLE out STORED AS ICEBERG AS SELECT 1 AS id",
    ] {
        assert!(sql_to_plan(sql, &catalog).is_err(), "{sql}");
    }
}

#[test]
fn scoped_write_options_use_output_names_and_identifier_quoting() {
    let catalog = test_catalog();
    for key in [
        r#"'encoding."MixedCol"'"#,
        r#"encoding."MixedCol""#,
        r#""encoding.MixedCol""#,
        "'ENCODING.mixedcol'",
    ] {
        for sql in [
            format!(r#"COPY (SELECT 1 AS "MixedCol") TO 'out.parquet' WITH ({key} = ' DELTA ')"#),
            format!(r#"CREATE TABLE out ("MixedCol" BIGINT) WITH ({key} = ' DELTA ') AS SELECT 1"#),
        ] {
            let stmt = sql_to_plan(&sql, &catalog).unwrap();
            let (_, spec) = sink(&stmt);
            assert_eq!(
                spec.options.column_options["MixedCol"].encoding.as_deref(),
                Some("delta"),
                "{sql}"
            );
        }
    }
    for sql in [
        r#"COPY (SELECT 1 AS "a", 2 AS "A") TO 'out.parquet' WITH (encoding.a = 'plain')"#,
        r#"COPY (SELECT 1 AS "MixedCol") TO 'out.parquet' WITH (encoding."mixedcol" = 'plain')"#,
        "COPY (SELECT 1 AS x) TO 'out.parquet' WITH ('encoding.'='plain')",
        "CREATE TABLE out (x INT ENCODING 'plain' ENCODING 'delta') AS SELECT 1",
        "CREATE TABLE out (x INT, y INT) AS SELECT 1",
    ] {
        assert!(sql_to_plan(sql, &catalog).is_err(), "{sql}");
    }
    assert!(mutates_temp_tables(
        "CREATE TEMP TABLE t (id BIGINT) AS SELECT 1"
    ));
}

#[test]
fn overwrite_option_has_the_same_effect_for_copy_and_create() {
    use goose_ir::SinkWriteMode;
    for (option, expected) in [
        ("OVERWRITE", SinkWriteMode::Overwrite),
        ("OVERWRITE TRUE", SinkWriteMode::Overwrite),
        ("OVERWRITE = TRUE", SinkWriteMode::Overwrite),
        ("OVERWRITE FALSE", SinkWriteMode::ErrorIfExists),
        ("OVERWRITE = FALSE", SinkWriteMode::ErrorIfExists),
    ] {
        for sql in [
            format!("COPY (SELECT 1 AS n) TO 'output.parquet' WITH (FORMAT PARQUET, {option})"),
            format!("CREATE TABLE t LOCATION 'output.parquet' WITH ({option}) AS SELECT 1 AS n"),
            format!("CREATE TABLE t WITH ({option}) AS SELECT 1 AS n"),
        ] {
            let statement = sql_to_plan(&sql, &test_catalog())
                .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
            let (_, spec) = sink(&statement);
            assert_eq!(spec.write_mode, expected, "{sql}");
        }
    }
}

#[test]
fn syntax_is_independent_of_catalogs_and_option_support() {
    let sql = "SELECT l_orderkey FROM lineitem";
    let mut missing = test_catalog();
    missing.tables.remove("lineitem");
    validate_sql_syntax(sql).unwrap();
    validate_read_only_sql(sql).unwrap();
    assert!(matches!(
        sql_to_plan(sql, &test_catalog()).unwrap(),
        SqlStatement::Query(_)
    ));
    assert_eq!(
        sql_to_plan(sql, &missing).unwrap_err().code,
        ErrorCode::TableNotFound
    );

    for (sql, offending) in [
        ("COPY (SELECT '雪') TO\n  ''", "''"),
        ("COPY lineitem FROM\n  '  ' WITH (format bcol)", "'  '"),
        ("DESCRIBE\n  ' '", "' '"),
        ("CALL load_sample('dataset?seed=3')", "'dataset?seed=3'"),
        ("  EXPLAIN CALL load_sample('tpch')", "EXPLAIN"),
        ("\nEXPLAIN CREATE TABLE t (x INT)", "EXPLAIN"),
        ("CALL sample_query('tpch', 0)", "0"),
        ("CALL sample_query()", "()"),
        ("CALL sample_query('tpch', 1, 3)", "3"),
        (r#"CREATE TABLE "" (a INT)"#, r#""""#),
        ("CALL sample_query('tpch', 1.25)", "1.25"),
        ("CREATE TEMP TABLE t (id INT) WITH ()", "WITH ()"),
        (
            "CALL load_sample('tpch', prefix = 'ok', sf = 1001)",
            "sf = 1001",
        ),
        (
            "COPY (SELECT '雪') TO 't.parquet' WITH (marker 'x')",
            "marker 'x'",
        ),
        (
            "CREATE TABLE t (a INT) USING parquet WITH (row_group_rows = 0)",
            "row_group_rows = 0",
        ),
        (
            "CREATE TABLE t (a INT ENCODING '  ') USING goose",
            "ENCODING '  '",
        ),
        (
            "CREATE TABLE t (a INT COMPRESSION 'lz4' COMPRESSION 'zstd') USING goose",
            "COMPRESSION 'zstd'",
        ),
        (
            "COPY (SELECT 1 AS n) TO 't.parquet' WITH (partition_by (42))",
            "partition_by (42)",
        ),
        (
            "OPTIMIZE TABLE t WITH (dry_run true, dry_run false)",
            "dry_run false",
        ),
    ] {
        validate_sql_syntax(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let error = sql_to_plan(sql, &test_catalog()).unwrap_err();
        let span = error.span.unwrap_or_else(|| panic!("{sql}: {error}"));
        assert_eq!(&sql[span.start..span.end], offending, "{sql}: {error}");
    }
    let sql = "OPTIMIZE TABLE t WITH (dry_run true,\n  dry_run false)";
    let err = parse_context_sql(sql).unwrap_err();
    assert!(err.to_string().contains("line 2, column 3"), "{err}");
    for sql in [
        "CREATE TEMP VIEW v AS SELECT 1",
        "CREATE OR REPLACE VIEW v AS SELECT 1",
    ] {
        validate_sql_syntax(sql).unwrap();
        sql_to_plan(sql, &test_catalog()).unwrap();
    }
    let sql = "EXPLAIN CREATE TABLE t (a INT)";
    validate_sql_syntax(sql).unwrap();
    let error = sql_to_plan(sql, &test_catalog()).unwrap_err();
    assert!(error.message.contains("CREATE"), "{error}");
    let sql = r#"COPY (SELECT 1 AS n) TO 't.bcol' WITH ("a"."b" = 'v', format bcol)"#;
    let stmt = sql_to_plan(sql, &custom_catalog()).unwrap();
    assert_eq!(sink(&stmt).1.options.format_options["a.b"], "v");
    let sql = "COPY (SELECT 1 AS n) TO 't.bcol' WITH (marker 'x', format bcol)";
    validate_sql_syntax(sql).unwrap();
    assert!(sql_to_plan(sql, &test_catalog()).is_err());
    let stmt = sql_to_plan(sql, &custom_catalog()).unwrap();
    assert_eq!(sink(&stmt).1.options.format_options["marker"], "x");
}

#[test]
fn syntax_validation_shares_custom_forms_without_catalog_resolution() {
    for sql in [
        "",
        "-- empty",
        "SELECT $1::INT + 10 FROM unknown_table",
        "DESCRIBE 'example.csv'",
        "SUMMARIZE SELECT * FROM unknown_table",
        "EXPLAIN COPY unknown_table TO 'data.parquet' WITH (OVERWRITE TRUE)",
        "CREATE TABLE t USING iceberg LOCATION '/tmp/example' WITH (FORMAT_VERSION 3) AS SELECT * FROM unknown_table",
        "DROP TEMP TABLE t",
    ] {
        validate_sql_syntax(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    for sql in ["SELECT FROM", "COPY unknown_table TO", "SELECT 1; SELECT 2"] {
        assert_eq!(
            validate_sql_syntax(sql).unwrap_err().code,
            goose_ir::ErrorCode::InvalidSql
        );
    }
    assert!(mutates_temp_tables(
        "/* fixture */ CREATE OR REPLACE TEMPORARY TABLE t AS SELECT 1"
    ));
    assert!(mutates_temp_tables("DROP TEMP TABLE IF EXISTS t"));
    assert!(mutates_temp_tables("CREATE TEMP VIEW v AS SELECT 1"));
    assert!(mutates_temp_tables("DROP TEMP VIEW IF EXISTS v"));
    assert!(!mutates_temp_tables("CREATE VIEW v AS SELECT 1"));
    assert!(!mutates_temp_tables("DROP VIEW IF EXISTS v"));
    assert!(!mutates_temp_tables(
        "EXPLAIN CREATE TEMP TABLE IF NOT EXISTS t (x INT) AS SELECT 1"
    ));
    assert!(!mutates_temp_tables(
        "DROP TEMP TABLE t; DROP TABLE persistent"
    ));
    assert!(!mutates_temp_tables("CREATE TABLE persistent AS SELECT 1"));
}

#[test]
fn test_bind_cte_explain_analyze() {
    let cat = test_catalog();
    let sql = "EXPLAIN ANALYZE
                   WITH seg_cust AS (
                       SELECT c_custkey FROM customer WHERE c_mktsegment = 'BUILDING'
                   )
                   SELECT o.o_orderkey, COUNT(*) AS cnt
                   FROM orders o
                   JOIN seg_cust s ON o.o_custkey = s.c_custkey
                   GROUP BY o.o_orderkey
                   ORDER BY cnt DESC
                   LIMIT 10";
    let stmt = sql_to_plan(sql, &cat).unwrap();
    let SqlStatement::Explain { statement, options } = stmt else {
        panic!("Expected Explain")
    };
    let SqlStatement::Query(plan) = *statement else {
        panic!("Expected Explain(Query)")
    };
    assert!(options.analyze);
    assert!(!options.verbose);
    let tree = plan.display_tree();
    assert!(tree.contains("Limit: skip=0, fetch=Some(10)"));
    assert!(tree.contains("Join (Inner)"));
}

#[test]
fn ctas_implicit_paths_and_existing_table_names_are_checked() {
    let cat = test_catalog();
    let error = sql_to_plan(
        "CREATE TABLE \"..\" AS SELECT c_custkey FROM customer",
        &cat,
    )
    .unwrap_err();
    assert!(error.message.contains("implicit warehouse path"), "{error}");
    let error = sql_to_plan(
        "CREATE TABLE customer LOCATION '/tmp/new-customer' AS SELECT c_custkey FROM customer",
        &cat,
    )
    .unwrap_err();
    assert!(error.message.contains("already exists"), "{error}");
}

#[test]
fn insert_does_not_rebind_a_read_only_exact_table() {
    let mut catalog = test_catalog();
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    catalog.tables.insert("Item".to_owned(), schema.clone());
    catalog.tables.insert("item".to_owned(), schema);
    catalog.sink_targets.insert(
        "item".to_owned(),
        SinkTableTarget {
            path: "/tmp/warehouse/item".into(),
            format: SinkFormat::Parquet,
            partition_by: Vec::new(),
            options: Default::default(),
        },
    );

    let error = sql_to_plan("INSERT INTO Item VALUES (1)", &catalog).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidSql);
    assert!(
        error
            .message
            .contains("'Item' does not have a writable sink target")
    );
    let stmt = sql_to_plan("INSERT INTO ITEM VALUES (1)", &catalog).unwrap();
    let (_, spec) = sink(&stmt);
    assert_eq!(spec.table_name.as_deref(), Some("item"));
}

#[test]
fn partition_columns_resolve_quoted_names_and_reject_ambiguity() {
    let catalog = test_catalog();
    for sql in [
        r#"COPY (SELECT 1 AS "Part", 2 AS "part") TO '/tmp/p' WITH (FORMAT PARQUET, PARTITION_BY ("Part"))"#,
        r#"CREATE TABLE parts WITH (PARTITION_BY = "Part") AS SELECT 1 AS "Part", 2 AS "part""#,
    ] {
        let stmt = sql_to_plan(sql, &catalog).unwrap();
        let (_, spec) = sink(&stmt);
        assert_eq!(spec.partition_by, ["Part"], "{sql}");
    }
    let SqlStatement::CreateTable { partition_by, .. } = sql_to_plan(
        r#"CREATE TABLE parts ("Part" BIGINT, "part" BIGINT) PARTITION BY ("Part" BIGINT)"#,
        &catalog,
    )
    .unwrap() else {
        panic!("expected schema-only CREATE");
    };
    assert_eq!(partition_by, ["Part"]);
    for sql in [
        r#"COPY (SELECT 1 AS "Part", 2 AS "part") TO '/tmp/p' WITH (FORMAT PARQUET, PARTITION_BY (PART))"#,
        r#"CREATE TABLE parts WITH (PARTITION_BY = PART) AS SELECT 1 AS "Part", 2 AS "part""#,
        r#"CREATE TABLE parts ("Part" BIGINT, "part" BIGINT) PARTITION BY (PART BIGINT)"#,
        r#"CREATE TABLE parts PARTITION BY (PART BIGINT) AS SELECT 1 AS "Part", 2 AS "part""#,
    ] {
        let error = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(error.code, ErrorCode::AmbiguousColumn, "{sql}: {error}");
        let start = sql.rfind("PART").unwrap();
        assert_eq!(
            error.span,
            Some(SourceSpan {
                start,
                end: start + "PART".len()
            }),
            "{sql}: {error}"
        );
    }
    let missing = sql_to_plan(
        r#"COPY (SELECT 1 AS "Part") TO '/tmp/p' WITH (FORMAT PARQUET, PARTITION_BY ("PART"))"#,
        &catalog,
    )
    .unwrap_err();
    assert!(missing.message.contains("not found"));
}

#[test]
fn inferred_ctas_binds_typed_partitions_to_query_output_names() {
    let catalog = test_catalog();
    let statement = sql_to_plan(
        r#"CREATE TABLE t USING ICEBERG PARTITION BY (clock TIME, instant TIMESTAMPTZ)
           AS SELECT TIMESTAMP '1970-01-01 00:00:00' AS instant, CAST(-1 AS BIGINT) AS "Clock""#,
        &catalog,
    )
    .unwrap();
    let (input, spec) = sink(&statement);
    assert_eq!(input.schema().len(), 2);
    assert_eq!(spec.partition_by, ["Clock", "instant"]);
    assert_eq!(
        spec.options.iceberg_temporal_columns,
        BTreeMap::from([
            ("Clock".into(), IcebergTemporalType::Time),
            ("instant".into(), IcebergTemporalType::Timestamptz),
        ])
    );
}

#[test]
fn partition_diagnostics_point_to_the_submitted_expression() {
    let catalog = test_catalog();
    let check = |sql: &str, offending: &str, message: &str| {
        let err = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{sql}: {err:?}");
        assert!(err.message.contains(message), "{sql}: {err:?}");
        let start = sql.rfind(offending).unwrap();
        assert_eq!(
            err.span,
            Some(SourceSpan {
                start,
                end: start + offending.len()
            }),
            "{sql}: {err:?}"
        );
    };
    let create = |expr: &str| {
        format!(
            "CREATE TABLE t (id INT, name VARCHAR, d DATE, f FLOAT, b BOOLEAN) USING ICEBERG /* 雪 */\nPARTITION BY ({expr})"
        )
    };
    check(
        "CREATE TABLE t (d DATE, d_month INT) USING ICEBERG PARTITION BY (month(d))",
        "month(d)",
        "field 'd_month' conflicts with a schema column",
    );
    check(
        "CREATE TABLE t USING ICEBERG PARTITION BY (clock TIME) AS SELECT 'noon' AS clock",
        "TIME",
        "Conflicting type for partition column 'clock'",
    );
    check(
        r#"CREATE TABLE t USING ICEBERG PARTITION BY ("Clock" TIME, clock BIGINT) AS SELECT CAST(1 AS BIGINT) AS "Clock""#,
        "clock",
        "Duplicate partition column 'Clock'",
    );
    check(
        r#"CREATE TABLE t ("Clock" TIME) USING ICEBERG PARTITION BY ("Clock" TIME, clock TIME NOT NULL)"#,
        "clock",
        "Duplicate partition column 'Clock'",
    );
    check(
        r#"CREATE TABLE t ("Clock" TIME) USING ICEBERG PARTITION BY ("Clock" TIME, clock TIME NOT NULL) AS SELECT CAST(1 AS BIGINT) AS "Clock""#,
        "clock",
        "Duplicate partition column 'Clock'",
    );
    for sql in [
        "CREATE TABLE t (id INT) USING ICEBERG PARTITION BY (id INT, ID INT)",
        "CREATE TABLE t (id INT) USING ICEBERG PARTITION BY (id INT, ID INT) AS SELECT 1 AS id",
        "CREATE TABLE t USING ICEBERG PARTITION BY (id BIGINT, ID BIGINT) AS SELECT 1 AS id",
    ] {
        check(sql, "ID", "Duplicate partition column 'id'");
    }
    for sql in [
        "CREATE TABLE t (id INT) USING ICEBERG PARTITION BY ()",
        "CREATE TABLE t (id INT) USING ICEBERG PARTITION BY () WITH (partition_by = id)",
    ] {
        check(
            sql,
            "()",
            "PARTITION BY requires at least one partition field",
        );
    }
    check(
        "CREATE TABLE t (id INT) USING ICEBERG PARTITION BY (id) WITH (partition_by = id)",
        "partition_by = id",
        "Duplicate CREATE TABLE option 'partition_by'",
    );
    check(
        "CREATE TABLE t (id INT) USING ICEBERG WITH (partition_by = id) PARTITION BY (id)",
        "(id)",
        "Duplicate CREATE TABLE option 'partition_by'",
    );
    for (declared, partition) in [("BIGINT", "TIME"), ("TIMESTAMP", "TIMESTAMPTZ")] {
        check(
            &format!("CREATE TABLE t (x {declared}) USING ICEBERG PARTITION BY (x {partition})"),
            partition,
            "Conflicting type for partition column 'x'",
        );
    }
    for expr in [
        "month()",
        "month(id, d)",
        "day()",
        "day(d, d)",
        "bucket(id)",
        "bucket(16, id, d)",
        "truncate(name)",
        "truncate(2, name, name)",
        "bucket()",
        "truncate()",
    ] {
        check(&create(expr), expr, "argument");
    }
    for expr in [
        "month(name)",
        "day(id)",
        "bucket(4, f)",
        "bucket(4, b)",
        "truncate(4, f)",
        "truncate(4, d)",
        "truncate(4, b)",
    ] {
        check(&create(expr), expr, "does not support");
    }
    for func in ["bucket", "truncate"] {
        for param in [
            "0",
            "-4",
            "'abc'",
            "1.5",
            "999999999999",
            "2147483648",
            "1 + 1",
            "name",
        ] {
            check(
                &create(&format!("{func}({param}, id)")),
                param,
                "positive 32-bit integer",
            );
        }
    }
    for expr in [
        "missing_col",
        "bucket(4, missing_col)",
        "month(missing_col)",
    ] {
        check(&create(expr), "missing_col", "not found in table schema");
        check(
            &format!(
                "CREATE TABLE t USING ICEBERG PARTITION BY ({expr}) AS SELECT o_orderkey FROM orders"
            ),
            "missing_col",
            "not found in query output schema",
        );
    }
    check(
        r#"CREATE TABLE t (a INT) PARTITION BY ("Missing")"#,
        r#""Missing""#,
        "table schema [a]",
    );
    check(
        "CREATE TABLE t USING PARQUET PARTITION BY (bucket(4, id)) AS SELECT 1 AS id",
        "bucket(4, id)",
        "require USING ICEBERG",
    );
    check(
        "CREATE TABLE t USING PARQUET PARTITION BY (region, bucket(4, id)) AS SELECT 'a' AS region, 1 AS id",
        "bucket(4, id)",
        "require USING ICEBERG",
    );
    for parts in ["v", "v, bucket(4, id)", "bucket(4, id), v"] {
        check(
            &format!("CREATE TABLE t (id INT, v VARIANT) USING ICEBERG PARTITION BY ({parts})"),
            "v",
            "does not support",
        );
    }
    for clause in [
        "PARTITION BY 'missing'",
        "WITH (partition_by='id, missing')",
        "WITH (partition_by=('id', 'missing'))",
        "WITH (partition_by='雪,  missing  , id')",
        "WITH (partition_by=N'a''b, missing')",
        r"WITH (partition_by=E'\u96EA,\tmissing')",
    ] {
        check(
            &format!(r#"CREATE TABLE t (id INT, "雪" INT, "a'b" INT) USING ICEBERG {clause}"#),
            "missing",
            "not found in table schema",
        );
    }
}

#[test]
fn copy_resolves_quoted_table_parts_exactly() {
    let mut catalog = test_catalog();
    let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
    for name in ["t", "ns.T"] {
        catalog.tables.insert(name.to_owned(), schema.clone());
    }
    let missing = sql_to_plan(r#"COPY "T" TO 'out.parquet'"#, &catalog).unwrap_err();
    assert_eq!(missing.code, goose_ir::ErrorCode::TableNotFound);
    for (name, expected) in [("T", "t"), (r#"NS."T""#, "ns.T")] {
        let sql = format!("COPY {name} TO 'out.parquet'");
        let stmt = sql_to_plan(&sql, &catalog).unwrap();
        let (input, _) = sink(&stmt);
        let LogicalPlan::TableScan(spec) = input else {
            panic!("expected COPY table scan");
        };
        assert_eq!(spec.table_name, expected);
    }
}

fn sink(statement: &SqlStatement) -> (&LogicalPlan, &goose_ir::SinkSpec) {
    let SqlStatement::Sink { input, spec } = statement else {
        panic!("expected a sink, got {statement:?}");
    };
    (input, spec)
}

fn custom_catalog() -> TestCatalog {
    let mut catalog = test_catalog();
    catalog.custom_formats.push("bcol".to_owned());
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    for name in [
        "bcol:fixture.bcol;marker=A&B=%",
        "bcol:fixture.bcol",
        "loaded",
        "read_only",
    ] {
        catalog.tables.insert(name.to_owned(), schema.clone());
    }
    catalog.sink_targets.insert(
        "loaded".into(),
        SinkTableTarget {
            path: "/tmp/warehouse/loaded".into(),
            format: SinkFormat::Parquet,
            partition_by: Vec::new(),
            options: Default::default(),
        },
    );
    catalog
}

fn first_table_scan(plan: &LogicalPlan) -> Option<&str> {
    match plan {
        LogicalPlan::TableScan(scan) => Some(&scan.table_name),
        _ => plan.children().into_iter().find_map(first_table_scan),
    }
}

#[test]
fn custom_read_functions_require_registered_drivers_and_encode_options() {
    let catalog = custom_catalog();
    let SqlStatement::Query(plan) = sql_to_plan(
        "SELECT n FROM READ_BCOL('fixture.bcol', marker = 'A&B=%')",
        &catalog,
    )
    .unwrap() else {
        panic!("expected custom scan");
    };
    assert_eq!(
        first_table_scan(&plan),
        Some("bcol:fixture.bcol;marker=A&B=%")
    );

    for sql in [
        "SELECT * FROM read_unknown('fixture.bcol')",
        "SELECT * FROM read_range('fixture.bcol')",
        "SELECT * FROM read_bcol('fixture.bcol', marker = true)",
        "SELECT * FROM read_bcol('fixture.bcol', marker = 'a', MARKER = 'b')",
        "SELECT * FROM read_parquet('fixture.parquet', marker = 'b')",
    ] {
        assert_eq!(
            sql_to_plan(sql, &catalog).unwrap_err().code,
            ErrorCode::InvalidSql,
            "{sql}"
        );
    }
}

#[test]
fn copy_and_create_promote_options_only_for_custom_formats() {
    let catalog = custom_catalog();
    for sql in [
        "COPY (SELECT 1 AS n) TO 'fixture.bcol' WITH (marker 'A&B', FORMAT BCOL)",
        "CREATE TABLE fixture USING BCOL WITH (marker 'A&B') AS SELECT 1 AS n",
        "CREATE OR REPLACE TABLE fixture USING bcol WITH (marker = 'A&B') AS SELECT 1 AS n",
    ] {
        let stmt = sql_to_plan(sql, &catalog).unwrap();
        let (_, spec) = sink(&stmt);
        assert_eq!(spec.format.custom_driver(), Some("bcol"));
        assert_eq!(
            spec.options.format_options,
            BTreeMap::from([("marker".to_owned(), "A&B".to_owned())]),
            "{sql}"
        );
    }

    let SqlStatement::CreateTable {
        name,
        temporary,
        schema,
        format,
        options,
        ..
    } = sql_to_plan(
        "CREATE TABLE fixture (n BIGINT) USING bcol WITH (marker 'A&B')",
        &catalog,
    )
    .unwrap()
    else {
        panic!("expected custom CreateTable DDL");
    };
    assert_eq!(name, "fixture");
    assert!(!temporary);
    assert_eq!(schema.fields[0].name, "n");
    assert_eq!(format.custom_driver(), Some("bcol"));
    assert_eq!(
        options.format_options,
        BTreeMap::from([("marker".to_owned(), "A&B".to_owned())])
    );

    for (sql, expected) in [
        (
            "COPY (SELECT 1) TO 'fixture.parquet' WITH (marker 'x', FORMAT PARQUET)",
            "Unsupported COPY option 'marker'",
        ),
        (
            "CREATE TABLE fixture USING PARQUET WITH (marker 'x') AS SELECT 1",
            "Unsupported CREATE TABLE option 'marker'",
        ),
        (
            "COPY (SELECT 1) TO 'fixture.other' WITH (FORMAT OTHER)",
            "Unregistered format driver 'other'",
        ),
        (
            "CREATE TABLE fixture USING OTHER AS SELECT 1",
            "Unregistered format driver 'other'",
        ),
    ] {
        let error = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert!(error.message.contains(expected), "{sql}: {error}");
    }
}

#[test]
fn empty_create_table_reconciles_conflict_with_overwrite_option() {
    let mut catalog = custom_catalog();
    let SqlStatement::CreateTable { conflict, .. } = sql_to_plan(
        "CREATE TABLE fresh (n BIGINT) USING ICEBERG LOCATION '/tmp/fresh' WITH (overwrite = true)",
        &catalog,
    )
    .unwrap() else {
        panic!("expected CreateTable");
    };
    assert_eq!(conflict, CreateConflict::Replace);

    let SqlStatement::CreateTable { conflict, .. } = sql_to_plan(
        "CREATE OR REPLACE TABLE fresh (n BIGINT) USING ICEBERG LOCATION '/tmp/fresh' WITH (overwrite = false)",
        &catalog,
    )
    .unwrap() else {
        panic!("expected CreateTable");
    };
    assert_eq!(conflict, CreateConflict::Error);

    let err = sql_to_plan(
        "CREATE TABLE IF NOT EXISTS fresh (n BIGINT) USING ICEBERG LOCATION '/tmp/fresh' WITH (overwrite = true)",
        &catalog,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert!(err.message.contains("IF NOT EXISTS"));

    catalog.tables.insert(
        "existing".into(),
        Schema::new(vec![Field::new("n", DataType::Int64, true)]),
    );
    let SqlStatement::CreateTable { conflict, .. } = sql_to_plan(
        "CREATE TABLE existing (n BIGINT) USING ICEBERG LOCATION '/tmp/existing' WITH (overwrite = true)",
        &catalog,
    )
    .unwrap() else {
        panic!("expected CreateTable");
    };
    assert_eq!(conflict, CreateConflict::Replace);
    assert!(
        sql_to_plan(
            "CREATE OR REPLACE TABLE existing (n BIGINT) USING ICEBERG LOCATION '/tmp/existing' WITH (overwrite = false)",
            &catalog,
        )
        .is_err()
    );
}

#[test]
fn fallback_create_uses_explicit_format_options_over_the_warehouse_default() {
    let mut catalog = custom_catalog();
    catalog.default_format = Some(SinkFormat::Goose);
    let stmt = sql_to_plan(
        r#"CREATE TABLE fixture WITH ("format" bcol, marker 'kept') AS SELECT 1 AS n"#,
        &catalog,
    )
    .unwrap();
    let (_, spec) = sink(&stmt);
    assert_eq!(spec.format.custom_driver(), Some("bcol"));
    assert_eq!(spec.options.format_options.get("marker").unwrap(), "kept");

    let stmt = sql_to_plan(
        "CREATE TABLE fixture WITH (compression format) AS SELECT 1 AS n",
        &catalog,
    )
    .unwrap();
    let (_, spec) = sink(&stmt);
    assert_eq!(spec.format, SinkFormat::Goose);
    assert_eq!(spec.options.compression.as_deref(), Some("format"));
}

#[test]
fn create_checks_custom_driver_before_if_not_exists_skips() {
    let catalog = custom_catalog();
    for sql in [
        "CREATE TABLE IF NOT EXISTS loaded WITH (FORMAT = 'unknown') AS SELECT 1",
        "CREATE TABLE IF NOT EXISTS loaded WITH (FORMAT unknown) AS SELECT 1",
        "CREATE TABLE IF NOT EXISTS loaded (n BIGINT) USING unknown",
        "CREATE TABLE IF NOT EXISTS loaded (n BIGINT) WITH (FORMAT = 'unknown')",
    ] {
        let error = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert!(
            error.message.contains("Unregistered format driver"),
            "{sql}: {error}"
        );
    }
    assert!(matches!(
        sql_to_plan(
            "CREATE TABLE IF NOT EXISTS loaded USING bcol AS SELECT 1",
            &catalog
        )
        .unwrap(),
        SqlStatement::NoOp { .. }
    ));
}

#[test]
fn create_and_copy_reject_empty_names_and_temp_storage_clauses() {
    let catalog = custom_catalog();
    for (sql, message) in [
        (
            r#"COPY (SELECT 1) TO 'fixture.bcol' WITH (FORMAT bcol, "" 'value')"#,
            "Empty COPY option name",
        ),
        (
            r#"COPY (SELECT 1) TO 'fixture.parquet' WITH (FORMAT PARQUET, "" 'value')"#,
            "Empty COPY option name",
        ),
        (
            r#"CREATE TABLE fixture WITH ("" = 'value', FORMAT = 'bcol') AS SELECT 1"#,
            "Empty CREATE TABLE option name",
        ),
        (
            r#"CREATE TABLE fixture USING bcol WITH ("" 'value') AS SELECT 1"#,
            "Empty CREATE TABLE option name",
        ),
        (
            r#"CREATE TABLE "" USING bcol AS SELECT 1"#,
            "non-empty table name",
        ),
        (
            "CREATE TEMP TABLE fixture USING PARQUET AS SELECT 1",
            "TEMP tables do not support",
        ),
        (
            "CREATE TEMP TABLE fixture (n BIGINT) USING ORC",
            "TEMP tables do not support",
        ),
        (
            "CREATE TEMP TABLE fixture (n BIGINT) USING AVRO",
            "TEMP tables do not support",
        ),
    ] {
        let error = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert!(error.message.contains(message), "{sql}: {error}");
    }
}

#[test]
fn copy_from_matches_source_names_unless_positional() {
    let mut catalog = custom_catalog();
    let schema = |names: &[&str]| {
        Schema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Int64, false))
                .collect(),
        )
    };
    catalog
        .tables
        .insert("loaded".into(), schema(&["id", "Value"]));
    for ext in ["csv", "tsv", "parquet", "goose", "json", "ndjson", "avro"] {
        let path = format!("source.{ext}");
        catalog
            .tables
            .insert(path.clone(), schema(&["value", "ID"]));
        let sql = format!("COPY loaded FROM '{path}'");
        for (options, order) in [("", [1, 0]), (" WITH (BY POSITION)", [0, 1])] {
            let stmt = sql_to_plan(&format!("{sql}{options}"), &catalog).unwrap();
            let (
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                },
                _,
            ) = sink(&stmt)
            else {
                panic!("expected alignment for {sql}");
            };
            assert!(schema.same_layout(&catalog.tables["loaded"]));
            assert_eq!(
                *exprs,
                order.map(|i| goose_ir::col_ref(input.schema().field(i))),
                "{sql}{options}"
            );
        }
    }
    for (names, message) in [
        (vec!["id"], "missing"),
        (vec!["id", "ID"], "Duplicate"),
        (vec!["id", "value", "extra"], "Unmatched"),
        (vec!["column0", "column1"], "missing"),
    ] {
        catalog.tables.insert("source.csv".into(), schema(&names));
        let err =
            sql_to_plan("COPY loaded FROM 'source.csv' WITH (HEADER TRUE)", &catalog).unwrap_err();
        assert!(err.message.contains(message), "{err}");
    }
    sql_to_plan(
        "COPY loaded FROM 'source.csv' WITH (HEADER FALSE)",
        &catalog,
    )
    .unwrap();
    for bad in ["BY other", "BY POSITION, BY POSITION"] {
        assert!(
            sql_to_plan(
                &format!("COPY loaded FROM 'source.csv' WITH ({bad})"),
                &catalog
            )
            .is_err()
        );
    }
    catalog
        .tables
        .insert("loaded".into(), schema(&["column0", "COLUMN0"]));
    let err = sql_to_plan("COPY loaded FROM 'source.csv'", &catalog).unwrap_err();
    assert!(err.message.contains("Duplicate COPY FROM target"), "{err}");
}

#[test]
fn copy_text_rejects_compression_and_row_groups() {
    let catalog = test_catalog();
    for format in ["csv", "json", "ndjson", "jsonl"] {
        let sql = format!("COPY (SELECT 1) TO 'out' WITH (FORMAT {format}");
        sql_to_plan(&format!("{sql})"), &catalog).unwrap();
        for option in [
            "compression 'gzip'",
            "row_group_rows 1",
            "row_group_size '1MiB'",
        ] {
            let err = sql_to_plan(&format!("{sql}, {option})"), &catalog).unwrap_err();
            assert!(
                err.message.contains(option.split_once(' ').unwrap().0),
                "{err}"
            );
        }
    }
}

#[test]
fn copy_from_plans_a_custom_scan_and_appends_to_a_writable_table() {
    let mut catalog = custom_catalog();
    let sql = "COPY LOADED FROM 'fixture.bcol' WITH (marker 'A&B=%', FORMAT BCOL)";
    let stmt = sql_to_plan(sql, &catalog).unwrap();
    let (input, spec) = sink(&stmt);
    assert_eq!(spec.table_name.as_deref(), Some("loaded"));
    assert_eq!(spec.format, SinkFormat::Parquet);
    assert_eq!(spec.write_mode, SinkWriteMode::Append);
    assert_eq!(
        first_table_scan(input),
        Some("bcol:fixture.bcol;marker=A&B=%")
    );
    validate_sql_syntax(sql).unwrap();
    validate_read_only_sql(sql).unwrap_err();
    validate_read_only_sql(&format!("EXPLAIN {sql}")).unwrap_err();

    let auth = sql_to_plan(
        "COPY loaded FROM 's3://restricted/private.bcol' WITH (FORMAT bcol)",
        &catalog,
    )
    .unwrap_err();
    assert_eq!(auth.code, ErrorCode::AuthRequired);
    let read_only = sql_to_plan(
        "COPY read_only FROM 's3://restricted/private.bcol' WITH (FORMAT bcol)",
        &catalog,
    )
    .unwrap_err();
    assert_eq!(read_only.code, ErrorCode::InvalidSql);
    assert!(read_only.message.contains("writable sink target"));
    let missing = sql_to_plan(
        r#"COPY "LOADED" FROM 'fixture.bcol' WITH (FORMAT bcol)"#,
        &catalog,
    )
    .unwrap_err();
    assert_eq!(missing.code, ErrorCode::TableNotFound);

    for sql in [
        "COPY (SELECT 1) FROM 'fixture.bcol' WITH (FORMAT bcol)",
        "COPY loaded FROM 'fixture.bcol'",
        "COPY loaded FROM 'fixture.bcol' WITH (FORMAT unknown)",
        "COPY loaded FROM 'fixture.bcol' WITH (FORMAT bcol, URI 'other.bcol')",
        "COPY loaded FROM 'fixture.bcol' WITH (FORMAT bcol, FORMAT bcol)",
    ] {
        assert_eq!(
            sql_to_plan(sql, &catalog).unwrap_err().code,
            ErrorCode::InvalidSql,
            "{sql}"
        );
    }

    catalog.sink_targets.get_mut("loaded").unwrap().format =
        SinkFormat::from_str_or_custom("unregistered").unwrap();
    let absent_driver = sql_to_plan(
        "COPY loaded FROM 's3://restricted/private.bcol' WITH (FORMAT bcol)",
        &catalog,
    )
    .unwrap_err();
    assert_eq!(absent_driver.code, ErrorCode::InvalidSql);
    assert!(absent_driver.message.contains("Unregistered format driver"));
}

#[test]
fn test_bind_copy_ctas_and_insert_etl_statements() {
    use goose_ir::ParquetEncoderProfile;
    use goose_ir::SinkFormat;
    use goose_ir::SinkWriteMode;

    let cat = test_catalog();

    // 1. COPY (<query>) TO '<path>' WITH (all options)
    let copy_sql = "COPY (
            SELECT o.o_orderkey, c.c_mktsegment
            FROM orders o JOIN customer c ON o.o_custkey = c.c_custkey
        ) TO '/tmp/etl_out' WITH (
            FORMAT PARQUET,
            PROFILE 'compact',
            OVERWRITE TRUE,
            PARTITION_BY (c_mktsegment),
            ROW_GROUP_SIZE '64MiB',
            TARGET_COLUMN_CHUNK_BYTES 8388608,
            MAX_FILE_SIZE '128MiB',
            ROW_GROUP_ROWS 131072,
            COMPRESSION 'zstd'
        );";
    let stmt = sql_to_plan(copy_sql, &cat).unwrap();
    let (input, spec) = sink(&stmt);
    assert_eq!(spec.target_path, "/tmp/etl_out");
    assert_eq!(spec.table_name, None);
    assert_eq!(spec.format, SinkFormat::Parquet);
    assert_eq!(spec.write_mode, SinkWriteMode::Overwrite);
    assert_eq!(spec.partition_by, vec!["c_mktsegment"]);
    assert_eq!(spec.options.profile, ParquetEncoderProfile::CompactArchive);
    assert_eq!(spec.options.target_row_group_bytes, Some(67_108_864));
    assert_eq!(spec.options.target_column_chunk_bytes, Some(8_388_608));
    assert_eq!(spec.options.max_file_size_bytes, Some(134_217_728));
    assert_eq!(spec.options.row_group_rows, Some(131_072));
    assert_eq!(spec.options.compression.as_deref(), Some("zstd"));
    assert_eq!(input.schema().len(), 2);

    // EXPLAIN COPY works too
    let SqlStatement::Explain { statement, options } = sql_to_plan(
        "EXPLAIN ANALYZE COPY (SELECT c_custkey FROM customer) TO '/tmp/c.parquet'",
        &cat,
    )
    .unwrap() else {
        panic!("Expected Explain(Sink)");
    };
    assert!(matches!(*statement, SqlStatement::Sink { .. }));
    assert!(options.analyze);

    // 2. CTAS with LOCATION + WITH
    let ctas_sql = "CREATE OR REPLACE TABLE cust_copy
            LOCATION '/tmp/cust_iceberg'
            WITH (FORMAT = 'iceberg', PROFILE = 'fast_query', PARTITION_BY = 'c_mktsegment')
            AS SELECT c_custkey, c_mktsegment FROM customer";
    let ctas_stmt = sql_to_plan(ctas_sql, &cat).unwrap();
    let (_, ctas_spec) = sink(&ctas_stmt);
    assert_eq!(ctas_spec.table_name.as_deref(), Some("cust_copy"));
    assert_eq!(ctas_spec.target_path, "/tmp/cust_iceberg");
    assert_eq!(ctas_spec.format, SinkFormat::Iceberg);
    assert_eq!(ctas_spec.write_mode, SinkWriteMode::Overwrite);
    assert_eq!(ctas_spec.options.profile, ParquetEncoderProfile::FastQuery);
    assert_eq!(ctas_spec.options.effective_iceberg_format_version(), 3);
    assert_eq!(ctas_spec.partition_by, vec!["c_mktsegment"]);

    // Iceberg explicit v2 override & COPY table shorthand
    let copy_v2 = "COPY customer TO '/tmp/cust_v2' WITH (FORMAT ICEBERG, FORMAT_VERSION 2)";
    let v2_stmt = sql_to_plan(copy_v2, &cat).unwrap();
    let (_, v2_spec) = sink(&v2_stmt);
    assert_eq!(v2_spec.format, SinkFormat::Iceberg);
    assert_eq!(v2_spec.options.format_version, Some(2));
    assert_eq!(v2_spec.options.effective_iceberg_format_version(), 2);

    // Invalid format_version rejected
    assert!(sql_to_plan(
            "COPY (SELECT c_custkey FROM customer) TO '/tmp/bad_v' WITH (FORMAT ICEBERG, FORMAT_VERSION 9)",
            &cat
        )
        .is_err());

    // CTAS without OR REPLACE or LOCATION -> ErrorIfExists + default_table_location
    let ctas_default = "CREATE TABLE new_orders AS SELECT o_orderkey FROM orders";
    let def_stmt = sql_to_plan(ctas_default, &cat).unwrap();
    let (_, def_spec) = sink(&def_stmt);
    assert_eq!(def_spec.table_name.as_deref(), Some("new_orders"));
    assert_eq!(def_spec.target_path, "/tmp/warehouse/new_orders");
    assert_eq!(def_spec.write_mode, SinkWriteMode::ErrorIfExists);

    // 3. INSERT INTO (Append) & INSERT OVERWRITE (Overwrite)
    let ins_append = "INSERT INTO customer SELECT 99, 'AUTOMOBILE'";
    let ins_stmt = sql_to_plan(ins_append, &cat).unwrap();
    let (ins_input, ins_spec) = sink(&ins_stmt);
    assert_eq!(ins_spec.table_name.as_deref(), Some("customer"));
    assert_eq!(ins_spec.target_path, "/tmp/warehouse/customer");
    assert_eq!(ins_spec.format, SinkFormat::Iceberg);
    assert_eq!(ins_spec.write_mode, SinkWriteMode::Append);
    // Column names aligned to target table schema!
    assert_eq!(ins_input.schema().fields[0].name, "c_custkey");
    assert_eq!(ins_input.schema().fields[1].name, "c_mktsegment");

    let ins_overwrite = "INSERT OVERWRITE customer SELECT c_custkey, c_mktsegment FROM customer";
    let ov_stmt = sql_to_plan(ins_overwrite, &cat).unwrap();
    let (_, ov_spec) = sink(&ov_stmt);
    assert_eq!(ov_spec.write_mode, SinkWriteMode::Overwrite);

    // Invalid partition_by column rejected
    assert!(
        sql_to_plan(
            "COPY (SELECT c_custkey FROM customer) TO '/tmp/bad' WITH (PARTITION_BY (nonexistent))",
            &cat
        )
        .is_err()
    );
}

#[test]
fn test_read_only_guardrail_rejects_etl_writes() {
    // Must allow read-only queries
    assert!(validate_read_only_sql("SELECT 1").is_ok());
    assert!(validate_read_only_sql("EXPLAIN SELECT * FROM orders").is_ok());
    assert!(validate_read_only_sql("EXPLAIN ANALYZE WITH t AS (SELECT 1) SELECT * FROM t").is_ok());

    // Must strictly reject COPY, CTAS, INSERT, and EXPLAIN-wrapped variants!
    for bad in [
        "COPY (SELECT 1) TO '/tmp/out.parquet'",
        "COPY (SELECT 1) TO '/tmp/out.parquet' WITH (FORMAT PARQUET, PROFILE 'compact', OVERWRITE TRUE)",
        "/* comment */ COPY orders TO '/tmp/orders.parquet'",
        "EXPLAIN COPY (SELECT 1) TO '/tmp/out.parquet'",
        "EXPLAIN ANALYZE COPY (SELECT 1) TO '/tmp/out.parquet' WITH (FORMAT ICEBERG)",
        "CREATE TABLE t LOCATION '/tmp/t' AS SELECT 1",
        "CREATE OR REPLACE TABLE t AS SELECT 1",
        "EXPLAIN CREATE TABLE t AS SELECT 1",
        "INSERT INTO customer SELECT 1, 'X'",
        "INSERT OVERWRITE customer SELECT 1, 'X'",
        "EXPLAIN INSERT INTO customer SELECT 1, 'X'",
        "SELECT 1; COPY (SELECT 1) TO '/tmp/out.parquet'",
    ] {
        let res = validate_read_only_sql(bad);
        assert!(
            res.is_err(),
            "Expected validate_read_only_sql to REJECT: {bad}"
        );
    }
}

#[test]
fn duplicate_transform_and_empty_partition_options_are_rejected() {
    let cat = test_catalog();
    let dup = "CREATE TABLE t (id BIGINT) LOCATION '/tmp/t' USING ICEBERG \
               PARTITION BY (bucket(8, id), bucket(8, id))";
    let err = sql_to_plan(dup, &cat).unwrap_err();
    assert!(
        err.to_string()
            .contains("Duplicate Iceberg partition field"),
        "unexpected error: {err}"
    );
    for empty in [
        "CREATE TABLE t (id BIGINT) LOCATION '/tmp/t' USING ICEBERG WITH (partition_by = ())",
        "CREATE TABLE t (id BIGINT) LOCATION '/tmp/t' USING ICEBERG WITH (partition_by = '')",
        "CREATE TABLE t (id BIGINT) LOCATION '/tmp/t' USING ICEBERG WITH (partition_by = ' , ')",
    ] {
        assert!(
            sql_to_plan(empty, &cat).is_err(),
            "expected empty partition declaration to fail: {empty}"
        );
    }
}

#[test]
fn sql_error_formats_source_snippets_and_suggestions() {
    use std::fmt::Write;

    let catalog = test_catalog();
    let mut out = String::new();

    for sql in [
        "SELECT '都市',\n    abs(lower(1, 2))",
        "SELECT CASE WHEN TRUE THEN 1 ELSE '错' END",
        "SELEC 1 FROM orders",
    ] {
        let err = sql_to_plan(sql, &catalog).unwrap_err();
        writeln!(out, "=== {sql} ===\n{}\n", err.format_with_source(sql)).unwrap();
    }

    let sql = "SELECT o_custky\nFROM orders";
    let missing_col = SqlError::invalid_sql("Unknown column 'o_custky'")
        .at(sql, SourceSpan { start: 7, end: 15 })
        .with_did_you_mean("o_custky", ["o_orderkey", "o_custkey", "o_totalprice"]);
    assert_eq!(missing_col.line_column(sql), Some((1, 8)));
    assert!(missing_col.message.contains("did you mean 'o_custkey'?"));
    writeln!(
        out,
        "=== did_you_mean ===\n{}\n",
        missing_col.format_with_source(sql)
    )
    .unwrap();

    insta::assert_snapshot!("sql_error_diagnostics", out);
}

#[test]
fn view_statements_and_dependencies() {
    use goose_sql::StatementSource;
    let catalog = test_catalog();
    for sql in [
        r#"CREATE OR REPLACE VIEW Db."Foo" AS SELECT 1"#,
        r#"DROP VIEW IF EXISTS Db."Foo""#,
    ] {
        match sql_to_plan(sql, &catalog).unwrap() {
            SqlStatement::CreateView { name, .. } | SqlStatement::DropView { name, .. } => {
                assert_eq!(name, "db.Foo");
            }
            _ => panic!("expected view statement: {sql}"),
        }
    }
    let value = goose_ir::ScalarValue::Int64(7);
    let params = std::collections::HashMap::from([("1", &value)]);
    for prefix in ["CREATE VIEW", "CREATE TEMP VIEW"] {
        let mut binder = SqlBinder::new(&catalog).with_params(&params);
        let err = binder
            .sql_to_statement(&format!("{prefix} v AS SELECT $1 FROM orders"))
            .unwrap_err();
        assert!(err.message.contains("parameters"));
        let script = format!("SELECT 1; {prefix} v AS SELECT $1");
        assert!(bind_positional_literals(&script, |_| Ok("7".into())).is_err());
        binder
            .sql_to_statement(&format!("{prefix} v AS SELECT '$1'"))
            .unwrap();
    }
    for sql in ["SHOW VIEWS", "SHOW VIEWS IN db.ns"] {
        goose_sql::validate_read_only_sql(sql).unwrap();
        assert!(goose_sql::statement_sources(sql).unwrap().read_only);
        sql_to_plan(sql, &catalog).unwrap();
    }
    for sql in [
        "CREATE TEMP VIEW v WITH ('comment'='lost') AS SELECT 1",
        "CREATE VIEW v WITH (flag) AS SELECT 1",
        "CREATE VIEW v WITH ('a'=1,'a'=2) AS SELECT 1",
        "CREATE VIEW v WITH (a=(1,2)) AS SELECT 1",
    ] {
        assert!(sql_to_plan(sql, &catalog).is_err(), "{sql}");
    }
    let create = "CREATE VIEW IF NOT EXISTS v (a) WITH ('comment'='note') AS SELECT 1";
    assert!(matches!(
        sql_to_plan(create, &catalog).unwrap(),
        SqlStatement::CreateView { .. }
    ));
    assert!(goose_sql::validate_read_only_sql(create).is_err());
    let deps = goose_sql::statement_sources(
        "CREATE VIEW db.v AS SELECT * FROM db.a WHERE id IN (SELECT id FROM db.b)",
    )
    .unwrap();
    assert!(!deps.read_only);
    assert_eq!(deps.sources.len(), 3);
    assert!(matches!(&deps.sources[0],StatementSource::Table(n) if n==&["db","v"]));
    for sql in ["CREATE TEMP VIEW v AS SELECT 1", "DROP TEMP VIEW v"] {
        let deps = goose_sql::statement_sources(sql).unwrap();
        assert!(!deps.read_only);
        assert!(matches!(deps.sources.as_slice(), [StatementSource::Local]));
    }
    for sql in [
        "CREATE VIEW v AS CALL foo()",
        "CREATE VIEW v AS SELECT * FROM 'private.parquet'",
        "CREATE VIEW v (a,b) AS SELECT 1",
        "CREATE VIEW v AS SELECT 1; DROP TABLE t",
    ] {
        assert!(sql_to_plan(sql, &catalog).is_err(), "{sql}");
    }
}

#[test]
fn storage_order_binds_output_keys() {
    let catalog = test_catalog();
    let stmt=sql_to_plan("CREATE TABLE t USING ICEBERG ORDER BY 2 DESC NULLS FIRST, a ASC NULLS LAST AS SELECT 1 AS a, 2 AS b",&catalog).unwrap();
    let (plan, spec) = sink(&stmt);
    assert!(matches!(plan,LogicalPlan::Sort {exprs,..} if exprs.len()==2));
    let keys = &spec.options.sort_order;
    assert_eq!(keys.len(), 2);
    assert_eq!(
        (&*keys[0].name, keys[0].asc, keys[0].nulls_first),
        ("b", false, true)
    );
    assert_eq!(
        (&*keys[1].name, keys[1].asc, keys[1].nulls_first),
        ("a", true, false)
    );
    for sql in [
        "CREATE TEMP TABLE t ORDER BY a AS SELECT 1 AS a",
        "CREATE TABLE t USING ICEBERG ORDER BY missing AS SELECT 1 AS a",
        "CREATE TABLE t USING ICEBERG ORDER BY a+1 AS SELECT 1 AS a",
    ] {
        assert!(sql_to_plan(sql, &catalog).is_err(), "{sql}");
    }
}

#[test]
fn insert_with_options_and_cte() {
    let catalog = test_catalog();
    let stmt=sql_to_plan("INSERT INTO customer WITH ('expected_snapshot_id'='0','summary.run'='ok') SELECT 1::BIGINT,'x'",&catalog).unwrap();
    let (_, spec) = sink(&stmt);
    assert_eq!(
        spec.options.expected_version,
        goose_ir::CommitPrecondition::RequireEmpty
    );
    assert_eq!(spec.options.commit_properties["run"], "ok");
    let neutral_stmt = sql_to_plan(
        "INSERT INTO customer WITH ('expected_version'='5','commit.run'='ok2') SELECT 1::BIGINT,'x'",
        &catalog,
    )
    .unwrap();
    let (_, neutral_spec) = sink(&neutral_stmt);
    assert_eq!(
        neutral_spec.options.expected_version,
        goose_ir::CommitPrecondition::RequireVersion(5)
    );
    assert_eq!(neutral_spec.options.commit_properties["run"], "ok2");
    sql_to_plan(
        "INSERT INTO customer WITH src AS (SELECT * FROM customer) SELECT * FROM src",
        &catalog,
    )
    .unwrap();
    for option in [
        "'summary.run'=NULL",
        "'format'='parquet'",
        "'expected_snapshot_id'='bad'",
        "'location'='other'",
    ] {
        assert!(
            sql_to_plan(
                &format!("INSERT INTO customer WITH ({option}) SELECT * FROM customer"),
                &catalog
            )
            .is_err()
        );
    }
}

#[test]
fn binder_rejects_non_numeric_binary_arithmetic_with_type_mismatch_and_span() {
    let catalog = test_catalog();
    for sql in [
        "SELECT 'a' + 'b'",
        "SELECT 'a' - 'b'",
        "SELECT 'a' * 'b'",
        "SELECT 'a' / 'b'",
        "SELECT 'a' % 'b'",
        "SELECT TIMESTAMP '2026-01-01 00:00:00' - TIMESTAMP '2026-01-01 00:00:00'",
        "SELECT TIMESTAMP '2026-01-01 00:00:00' + TIMESTAMP '2026-01-01 00:00:00'",
        "SELECT PARSE_JSON('1') + 2",
        "SELECT 2 + PARSE_JSON('1')",
        "SELECT TRUE + FALSE",
        "SELECT X'01' + X'02'",
        "SELECT DATE '2026-01-01' + DATE '2026-01-02'",
    ] {
        let err = sql_to_plan(sql, &catalog).unwrap_err();
        assert_eq!(
            err.code,
            goose_ir::ErrorCode::TypeMismatch,
            "expected TypeMismatch for `{sql}`, got {err:?}"
        );
        assert!(
            err.span.is_some(),
            "expected source span for `{sql}`, got {err:?}"
        );
    }
}

#[test]
fn alter_and_schema_statements_bind_names_and_reject_invalid_changes() {
    use goose_ir::PartitionTransform;
    use goose_ir::TableChange;
    let catalog = test_catalog();
    let change = |action: &str| {
        let sql = format!("ALTER TABLE t {action}");
        assert!(goose_sql::validate_read_only_sql(&sql).is_err(), "{sql}");
        match sql_to_plan(&sql, &catalog).unwrap() {
            SqlStatement::AlterTable { name, change } => {
                assert_eq!(name, "t");
                *change
            }
            other => panic!("{other:?}"),
        }
    };
    let TableChange::AddColumn { name, comment, .. } = change("ADD COLUMN Region INT COMMENT ''")
    else {
        panic!();
    };
    assert_eq!((name.name.as_str(), name.quoted), ("region", false));
    assert_eq!(comment, None);
    let TableChange::RenameColumn { name, new_name } = change("RENAME COLUMN \"Aa\" TO Bb") else {
        panic!();
    };
    assert!(name.matches("Aa") && !name.matches("aa"));
    assert_eq!(new_name.name, "bb");
    assert!(matches!(
        change("ADD PARTITION FIELD bucket(16, Id) AS shard"),
        TableChange::AddPartitionField { column, transform: PartitionTransform::Bucket(16), name: Some(name) }
            if column.name == "id" && name.name == "shard"
    ));
    let TableChange::SetProperties(entries) = change("SET PROPERTIES ('A.b'=1, c='x')") else {
        panic!();
    };
    assert_eq!(entries["A.b"], "1");
    assert_eq!(entries["c"], "x");
    for (action, expected) in [
        ("ADD COLUMN x INT NOT NULL", "cannot be NOT NULL"),
        ("ADD COLUMN \"\" INT", "cannot be empty"),
        ("ADD COLUMN x NOSUCHTYPE", ""),
        (
            "ALTER COLUMN a SET NOT NULL",
            "SET NOT NULL is not supported",
        ),
        (
            "SET PROPERTIES ('a'='1', 'a'='2')",
            "Duplicate table property 'a'",
        ),
        ("SET PROPERTIES ('a'=NULL)", "UNSET PROPERTIES"),
        ("SET PROPERTIES ('a'=(1, 2))", "scalar value"),
        (
            "UNSET PROPERTIES ('a', 'a')",
            "Duplicate table property 'a'",
        ),
        ("UNSET PROPERTIES ()", "at least one property"),
        (
            "SET TBLPROPERTIES ('a'='1')",
            "Use SET PROPERTIES (...) or UNSET PROPERTIES (...)",
        ),
        (
            "UNSET TBLPROPERTIES ('a')",
            "Use SET PROPERTIES (...) or UNSET PROPERTIES (...)",
        ),
        ("RENAME TO \"\"", "cannot be empty"),
    ] {
        let sql = format!("ALTER TABLE t {action}");
        let error = sql_to_plan(&sql, &catalog).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert!(error.message.contains(expected), "{sql}: {error}");
    }
    assert!(matches!(
        sql_to_plan("DROP SCHEMA IF EXISTS Lake.\"Raw\" CASCADE", &catalog).unwrap(),
        SqlStatement::DropSchema { name, if_exists: true, cascade: true } if name == ["lake", "Raw"]
    ));
}

#[test]
fn remote_ddl_targets_the_default_catalog() {
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    let known = BTreeSet::from(["other".to_owned()]);
    let context = goose_sql::RemoteRewriteContext {
        default_db: Some("lake.sales"),
        known_catalogs: &known,
        session_tables: &BTreeSet::new(),
        remote_views: &BTreeMap::new(),
    };
    for (sql, expected) in [
        ("CREATE SCHEMA raw", "CREATE SCHEMA \"lake\".raw"),
        (
            "DROP SCHEMA IF EXISTS raw CASCADE",
            "DROP SCHEMA IF EXISTS \"lake\".raw CASCADE",
        ),
        ("CREATE SCHEMA other.raw", "CREATE SCHEMA other.raw"),
        (
            "ALTER TABLE t ADD COLUMN x INT",
            "ALTER TABLE \"lake\".\"sales\".t ADD COLUMN x INT",
        ),
        (
            "ALTER TABLE raw.t RENAME TO u",
            "ALTER TABLE \"lake\".raw.t RENAME TO u",
        ),
        (
            "ALTER TABLE other.raw.t DROP COLUMN x",
            "ALTER TABLE other.raw.t DROP COLUMN x",
        ),
    ] {
        let prepared = goose_sql::prepare_remote_sql(sql, &context).unwrap();
        assert_eq!(prepared.sql, expected);
        assert!(prepared.default_db_applied);
        assert!(!goose_sql::statement_sources(sql).unwrap().read_only);
    }
}

#[test]
fn unnamed_projections_preserve_user_ast_names_and_temp_view_local_policy() {
    let catalog = test_catalog();
    let plan = match sql_to_plan(
        "SELECT DATE '2024-01-01' + 1, current_date - 7, 1::text, CAST(1 AS VARCHAR), 7 DIV 2, EXTRACT(EPOCH FROM DATE '2024-01-01')",
        &catalog,
    )
    .unwrap()
    {
        SqlStatement::Query(plan) => plan,
        other => panic!("expected query plan, got {other:?}"),
    };
    let schema = plan.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "DATE '2024-01-01' + 1",
            "CURRENT_DATE - 7",
            "1::TEXT",
            "CAST(1 AS VARCHAR)",
            "7 DIV 2",
            "EXTRACT(EPOCH FROM DATE '2024-01-01')",
        ]
    );
    assert!(
        !names
            .iter()
            .any(|n| n.contains("Utf8") || n.contains("DATE_ADD"))
    );

    let agg_plan = match sql_to_plan(
        "SELECT o.o_custkey, count(*), bit_and_agg(o.o_orderkey), percentile_cont(0.5) WITHIN GROUP (ORDER BY o.o_shippriority) FROM orders o GROUP BY o.o_custkey",
        &catalog,
    )
    .unwrap()
    {
        SqlStatement::Query(plan) => plan,
        other => panic!("expected query plan, got {other:?}"),
    };
    let agg_schema = agg_plan.schema();
    let agg_names: Vec<&str> = agg_schema
        .fields()
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    assert_eq!(
        agg_names,
        [
            "o_custkey",
            "COUNT(*)",
            "BIT_AND_AGG(o.o_orderkey)",
            "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY o.o_shippriority)",
        ]
    );

    let win_plan = match sql_to_plan(
        "SELECT \"row_number() OVER ()\" FROM (SELECT row_number() /* trivia */ over ()) t",
        &catalog,
    )
    .unwrap()
    {
        SqlStatement::Query(plan) => plan,
        other => panic!("expected query plan, got {other:?}"),
    };
    assert_eq!(win_plan.schema().field(0).name, "row_number() OVER ()");

    struct LocalViewCatalog {
        allow_local: bool,
    }
    impl SchemaProvider for LocalViewCatalog {
        fn allow_temp_view_local_sources(&self) -> bool {
            self.allow_local
        }
        fn table_schema(&self, name: &str) -> Option<Schema> {
            (name == "./local.parquet")
                .then(|| Schema::new(vec![Field::new("id", DataType::Int64, false)]))
        }
    }
    let allowed = LocalViewCatalog { allow_local: true };
    assert!(matches!(
        sql_to_plan(
            "CREATE TEMP VIEW tv AS SELECT * FROM './local.parquet'",
            &allowed
        )
        .unwrap(),
        SqlStatement::CreateView {
            temporary: true,
            ..
        }
    ));
    let non_temp_err =
        sql_to_plan("CREATE VIEW v AS SELECT * FROM './local.parquet'", &allowed).unwrap_err();
    assert_eq!(non_temp_err.code, ErrorCode::InvalidSql);
    assert!(
        non_temp_err
            .message
            .contains("CREATE VIEW cannot access local paths")
    );

    let restricted = LocalViewCatalog { allow_local: false };
    let restricted_err = sql_to_plan(
        "CREATE TEMP VIEW tv AS SELECT * FROM './local.parquet'",
        &restricted,
    )
    .unwrap_err();
    assert_eq!(restricted_err.code, ErrorCode::AccessDenied);
    assert!(
        restricted_err
            .message
            .contains("CREATE TEMP VIEW cannot access local paths")
    );

    // Default SchemaProvider implementation is fail-closed for TEMP VIEW local paths.
    struct DefaultCatalog;
    impl SchemaProvider for DefaultCatalog {
        fn table_schema(&self, name: &str) -> Option<Schema> {
            (name == "./local.parquet")
                .then(|| Schema::new(vec![Field::new("id", DataType::Int64, false)]))
        }
    }
    let default_err = sql_to_plan(
        "CREATE TEMP VIEW tv AS SELECT * FROM './local.parquet'",
        &DefaultCatalog,
    )
    .unwrap_err();
    assert_eq!(default_err.code, ErrorCode::AccessDenied);
}

#[test]
fn copy_from_pushes_column_types_and_read_csv_supports_columns_option() {
    use std::cell::RefCell;

    struct CaptureCatalog {
        target_schema: Schema,
        captured: RefCell<Vec<TableFunctionSpec>>,
    }
    impl SchemaProvider for CaptureCatalog {
        fn table_schema(&self, name: &str) -> Option<Schema> {
            matches!(name, "orders" | "./a.csv").then(|| self.target_schema.clone())
        }
        fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
            (name == "orders").then(|| SinkTableTarget {
                path: "memory://orders".into(),
                format: SinkFormat::Memory,
                partition_by: Vec::new(),
                options: Default::default(),
            })
        }
        fn resolve_table_function(
            &self,
            spec: &TableFunctionSpec,
        ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
            self.captured.borrow_mut().push(spec.clone());
            Ok(Some(ResolvedTableSource::new(
                "captured_csv",
                self.target_schema.clone(),
            )))
        }
    }

    let catalog = CaptureCatalog {
        target_schema: Schema::new(vec![
            Field::new("zip", DataType::Utf8, true),
            Field::new("amount", DataType::Decimal(18, 4), true),
        ]),
        captured: RefCell::new(Vec::new()),
    };

    sql_to_plan("COPY orders FROM './a.csv'", &catalog).unwrap();
    sql_to_plan("COPY orders FROM './a.csv' WITH (BY POSITION)", &catalog).unwrap();
    sql_to_plan(
        "SELECT * FROM read_csv('./a.csv', columns => {'zip': 'VARCHAR', 'amount': 'DECIMAL(18, 4)'})",
        &catalog,
    )
    .unwrap();
    sql_to_plan(
        "SELECT * FROM read_csv('./a.csv', types => {zip: 'VARCHAR'})",
        &catalog,
    )
    .unwrap();
    sql_to_plan(
        "INSERT INTO orders BY NAME SELECT * FROM './a.csv'",
        &catalog,
    )
    .unwrap();
    sql_to_plan(
        "INSERT INTO orders BY NAME SELECT * FROM read_csv('./a.csv')",
        &catalog,
    )
    .unwrap();
    sql_to_plan(
        "INSERT INTO orders (amount, zip) SELECT * FROM './a.csv'",
        &catalog,
    )
    .unwrap();
    sql_to_plan(
        "INSERT INTO orders SELECT * FROM read_csv('./a.csv')",
        &catalog,
    )
    .unwrap();

    let specs = catalog.captured.borrow();
    assert_eq!(specs.len(), 8);
    let TableFunctionSpec::File { options: opt0, .. } = &specs[0] else {
        panic!("expected File spec");
    };
    assert!(
        opt0.column_type_hints
            .contains(&("zip".into(), DataType::Utf8))
    );
    assert!(
        opt0.column_type_hints
            .contains(&("amount".into(), DataType::Decimal(18, 4)))
    );

    let TableFunctionSpec::File { options: opt1, .. } = &specs[1] else {
        panic!("expected File spec");
    };
    assert!(opt1.column_type_positions.contains(&DataType::Utf8));
    assert!(
        opt1.column_type_positions
            .contains(&DataType::Decimal(18, 4))
    );

    let TableFunctionSpec::File { options: opt2, .. } = &specs[2] else {
        panic!("expected File spec");
    };
    assert!(opt2.column_types.contains(&("zip".into(), DataType::Utf8)));
    assert!(
        opt2.column_types
            .contains(&("amount".into(), DataType::Decimal(18, 4)))
    );

    let TableFunctionSpec::File { options: opt3, .. } = &specs[3] else {
        panic!("expected File spec");
    };
    assert!(opt3.column_types.contains(&("zip".into(), DataType::Utf8)));

    for idx in [4, 5] {
        let TableFunctionSpec::File { options, .. } = &specs[idx] else {
            panic!("expected File spec at {idx}");
        };
        assert!(
            options
                .column_type_hints
                .contains(&("zip".into(), DataType::Utf8))
        );
        assert!(
            options
                .column_type_hints
                .contains(&("amount".into(), DataType::Decimal(18, 4)))
        );
    }
    let TableFunctionSpec::File { options: opt6, .. } = &specs[6] else {
        panic!("expected File spec");
    };
    assert_eq!(
        opt6.column_type_positions,
        vec![DataType::Decimal(18, 4), DataType::Utf8]
    );
    let TableFunctionSpec::File { options: opt7, .. } = &specs[7] else {
        panic!("expected File spec");
    };
    assert_eq!(
        opt7.column_type_positions,
        vec![DataType::Utf8, DataType::Decimal(18, 4)]
    );
    drop(specs);

    // Negative: derived subqueries, column-renaming aliases, and WHERE subqueries must NOT leak
    // outer INSERT column type hints onto inner CSV scans.
    sql_to_plan(
        "INSERT INTO orders (amount, zip) SELECT * FROM (SELECT zip, amount FROM './a.csv') sub",
        &catalog,
    )
    .unwrap();
    sql_to_plan(
        "INSERT INTO orders (amount, zip) SELECT * FROM (SELECT zip, amount FROM read_csv('./a.csv')) sub",
        &catalog,
    )
    .unwrap();
    sql_to_plan(
        "INSERT INTO orders BY NAME SELECT * FROM read_csv('./a.csv') AS t(amount, zip)",
        &catalog,
    )
    .unwrap();
    sql_to_plan(
        "INSERT INTO orders BY NAME SELECT * FROM orders WHERE zip IN (SELECT zip FROM read_csv('./a.csv'))",
        &catalog,
    )
    .unwrap();
    let specs = catalog.captured.borrow();
    assert_eq!(specs.len(), 11);
    for idx in 8..11 {
        let TableFunctionSpec::File { options, .. } = &specs[idx] else {
            panic!("expected File spec at {idx}");
        };
        assert!(
            options.is_empty(),
            "unexpected leaked CSV hint at {idx}: {options:?}"
        );
    }
    drop(specs);

    // Escaped and dollar-quoted string literals work uniformly in file table-function options.
    sql_to_plan(
        "SELECT * FROM read_csv(E'./a.csv', delimiter => $$|$$)",
        &catalog,
    )
    .unwrap();
    let specs = catalog.captured.borrow();
    assert!(matches!(
        specs.last(),
        Some(TableFunctionSpec::File {
            format: ScanFileFormat::Csv,
            location,
            options,
            ..
        }) if location == "./a.csv" && options.delimiter == Some(b'|')
    ));
    drop(specs);

    // Validation: duplicate columns/types, duplicate keys, non-map, and invalid SQL type fail.
    for bad in [
        "SELECT * FROM read_csv('./a.csv', columns => {'a': 'VARCHAR'}, types => {'b': 'INT'})",
        "SELECT * FROM read_csv('./a.csv', columns => {'a': 'VARCHAR', 'A': 'INT'})",
        "SELECT * FROM read_csv('./a.csv', columns => 'VARCHAR')",
        "SELECT * FROM read_csv('./a.csv', columns => {'a': 'NOT_A_TYPE'})",
    ] {
        assert_eq!(
            sql_to_plan(bad, &catalog).unwrap_err().code,
            ErrorCode::InvalidSql,
            "{bad}"
        );
    }
}

#[test]
fn insert_by_name_aligns_columns_and_ctas_defaults_nullable() {
    let mut catalog = custom_catalog();
    catalog.tables.insert(
        "people".into(),
        Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("first", DataType::Utf8, true),
            Field::new("last", DataType::Utf8, true),
        ]),
    );
    catalog.sink_targets.insert(
        "people".into(),
        SinkTableTarget {
            path: "memory://people".into(),
            format: SinkFormat::Memory,
            partition_by: Vec::new(),
            options: Default::default(),
        },
    );
    catalog.tables.insert(
        "upload".into(),
        Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("last", DataType::Utf8, true),
            Field::new("first", DataType::Utf8, true),
        ]),
    );

    let stmt = sql_to_plan("INSERT INTO people BY NAME SELECT * FROM upload", &catalog).unwrap();
    let (LogicalPlan::Project { input, exprs, .. }, _) = sink(&stmt) else {
        panic!("expected reordered projection");
    };
    assert_eq!(
        *exprs,
        vec![
            goose_ir::col_ref(input.schema().field(0)),
            goose_ir::col_ref(input.schema().field(2)),
            goose_ir::col_ref(input.schema().field(1)),
        ]
    );

    // INSERT OVERWRITE ... BY NAME also binds cleanly.
    let overwrite = sql_to_plan(
        "INSERT OVERWRITE people BY NAME SELECT id, last, first FROM upload",
        &catalog,
    )
    .unwrap();
    let (_, spec) = sink(&overwrite);
    assert_eq!(spec.write_mode, SinkWriteMode::Overwrite);

    // Mixing explicit column list with BY NAME is rejected.
    assert!(
        sql_to_plan(
            "INSERT INTO people (id, first, last) BY NAME SELECT 1, 'a', 'b'",
            &catalog
        )
        .is_err()
    );

    // Missing or extra source columns under INSERT BY NAME are rejected clearly.
    let missing_err = sql_to_plan(
        "INSERT INTO people BY NAME SELECT id, first FROM upload",
        &catalog,
    )
    .unwrap_err();
    assert!(
        missing_err.message.contains("INSERT BY NAME missing"),
        "{missing_err}"
    );

    // Schema-less CTAS from a CSV/text scan inherits nullable = true from inferred text columns.
    catalog.tables.insert(
        "./day1.csv".into(),
        Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("label", DataType::Utf8, true),
        ]),
    );
    let ctas_csv = sql_to_plan(
        "CREATE TEMP TABLE ctas_from_csv AS SELECT * FROM './day1.csv'",
        &catalog,
    )
    .unwrap();
    let (input, _) = sink(&ctas_csv);
    assert!(input.schema().fields.iter().all(|f| f.nullable));

    // Strongly-typed literal CTAS preserves non-null output types from the query.
    let ctas_literal = sql_to_plan(
        "CREATE TEMP TABLE ctas_literal AS SELECT 1 AS id, 'abc' AS label",
        &catalog,
    )
    .unwrap();
    let (input, _) = sink(&ctas_literal);
    assert!(!input.schema().field(0).nullable);
    assert!(!input.schema().field(1).nullable);

    // Explicit NOT NULL / nullable declaration in CTAS is preserved.
    let ctas_not_null = sql_to_plan(
        "CREATE TEMP TABLE ctas_strict (id BIGINT NOT NULL, label VARCHAR) AS SELECT 1, 'abc'",
        &catalog,
    )
    .unwrap();
    let (input, _) = sink(&ctas_not_null);
    assert!(!input.schema().field(0).nullable);
    assert!(input.schema().field(1).nullable);

    // COPY (SELECT ...) TO preserves the query's original non-null schema contract.
    let copy_to = sql_to_plan(
        "COPY (SELECT 1 AS id, 'abc' AS label) TO '/tmp/out.parquet'",
        &catalog,
    )
    .unwrap();
    let (copy_input, _) = sink(&copy_to);
    assert!(!copy_input.schema().field(0).nullable);
    assert!(!copy_input.schema().field(1).nullable);
}

#[test]
fn partial_column_insert_pads_nullable_columns_and_rejects_missing_not_null() {
    let mut catalog = custom_catalog();
    catalog.tables.insert(
        "items".into(),
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
            Field::new("qty", DataType::Int32, true),
        ]),
    );
    catalog.sink_targets.insert(
        "items".into(),
        SinkTableTarget {
            path: "memory://items".into(),
            format: SinkFormat::Memory,
            partition_by: Vec::new(),
            options: Default::default(),
        },
    );

    // Partial INSERT VALUES auto-pads omitted nullable columns with typed NULLs.
    let values_stmt = sql_to_plan("INSERT INTO items (id) VALUES (1)", &catalog).unwrap();
    let (input, _) = sink(&values_stmt);
    assert_eq!(input.schema().len(), 3);
    assert_eq!(input.schema().field(0).name, "id");
    assert_eq!(input.schema().field(1).name, "label");
    assert_eq!(input.schema().field(2).name, "qty");
    let LogicalPlan::Project { exprs, .. } = input else {
        panic!("expected Project, got {input:?}");
    };
    assert_eq!(
        exprs[1],
        goose_ir::lit(goose_ir::ScalarValue::Null(DataType::Utf8))
    );
    assert_eq!(
        exprs[2],
        goose_ir::lit(goose_ir::ScalarValue::Null(DataType::Int32))
    );

    // Partial INSERT SELECT with reordered subset works identically.
    let select_stmt = sql_to_plan("INSERT INTO items (qty, id) SELECT 7, 2", &catalog).unwrap();
    let (input, _) = sink(&select_stmt);
    let LogicalPlan::Project { exprs, .. } = input else {
        panic!("expected Project, got {input:?}");
    };
    assert_eq!(
        exprs[1],
        goose_ir::lit(goose_ir::ScalarValue::Null(DataType::Utf8))
    );

    // Omitting a NOT NULL target column fails with a non-nullable error (maps to SQLSTATE 23502).
    let missing_not_null =
        sql_to_plan("INSERT INTO items (label) VALUES ('x')", &catalog).unwrap_err();
    assert_eq!(missing_not_null.code, goose_ir::ErrorCode::InvalidSql);
    assert!(
        missing_not_null.message.contains("non-nullable")
            && missing_not_null.message.contains("id"),
        "{missing_not_null}"
    );
}

#[test]
fn null_predicates_having_without_group_by_and_volatile_tuple_in_bind_soundly() {
    let catalog = test_catalog();
    for sql in [
        "SELECT 1 WHERE NULL",
        "SELECT 1 WHERE CASE WHEN 1 > 0 THEN NULL END",
        "SELECT 1 FROM (SELECT 1 AS x WHERE FALSE) t HAVING TRUE",
        "SELECT 1 FROM (SELECT 1 AS x WHERE FALSE) t HAVING NULL",
        "SELECT o_custkey FROM orders QUALIFY NULL",
        "SELECT (CASE WHEN RANDOM() < 0.5 THEN 1 ELSE 2 END, 0) NOT IN ((1, 0), (2, 0))",
    ] {
        let SqlStatement::Query(plan) =
            sql_to_plan(sql, &catalog).unwrap_or_else(|e| panic!("{sql}: {e}"))
        else {
            panic!("expected query for {sql}");
        };
        plan.verify(goose_ir::verify::Phase::Bound)
            .unwrap_or_else(|e| panic!("{sql} failed bound verify: {e}"));
    }

    // Ungrouped columns are still rejected under implicit global aggregation from HAVING.
    let err = sql_to_plan("SELECT x FROM (SELECT 1 AS x) t HAVING TRUE", &catalog).unwrap_err();
    assert!(
        err.message
            .contains("must appear in GROUP BY or be used in an aggregate function"),
        "{err}"
    );

    // Volatile LHS tuple element in `NOT IN` must not clone `RANDOM()` across list items.
    let SqlStatement::Query(plan) = sql_to_plan(
        "SELECT (CASE WHEN RANDOM() < 0.5 THEN 1 ELSE 2 END, 0) NOT IN ((1, 0), (2, 0), (3, 0))",
        &catalog,
    )
    .unwrap() else {
        panic!("expected query");
    };
    let mut random_calls = 0usize;
    plan.any_expr(&mut |e| {
        if matches!(
            e,
            goose_ir::Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::Random,
                ..
            }
        ) {
            random_calls += 1;
        }
        false
    });
    assert_eq!(
        random_calls, 1,
        "expected single RANDOM() node in bound tuple NOT IN, got {random_calls}"
    );
}

#[test]
fn explicit_statement_clock_hook_and_binder_override_bypass_ambient_context() {
    use std::time::Duration;
    use std::time::SystemTime;
    use std::time::UNIX_EPOCH;

    use goose_ir::Expr;
    use goose_ir::ScalarValue;

    struct ClockCatalog {
        clock: SystemTime,
    }

    impl SchemaProvider for ClockCatalog {
        fn table_schema(&self, _name: &str) -> Option<Schema> {
            None
        }

        fn statement_time(&self) -> SystemTime {
            self.clock
        }
    }

    let provider_ts_secs = 1_700_000_000u64;
    let catalog = ClockCatalog {
        clock: UNIX_EPOCH + Duration::from_secs(provider_ts_secs),
    };

    // 1. Provider-supplied statement_time() binds CURRENT_TIMESTAMP without ambient context and
    //    leaves evaluated_statement_clock() false when no clock function is used.
    let mut binder = SqlBinder::new(&catalog);
    binder.sql_to_statement("SELECT 1").unwrap();
    assert!(!binder.evaluated_statement_clock());

    let SqlStatement::Query(plan) = binder
        .sql_to_statement("SELECT CURRENT_TIMESTAMP, NOW()")
        .unwrap()
    else {
        panic!("expected query");
    };
    assert!(binder.evaluated_statement_clock());
    let mut found_micros = Vec::new();
    plan.any_expr(&mut |e| {
        if let Expr::Literal(ScalarValue::TimestampMicros(us)) = e {
            found_micros.push(*us);
        }
        false
    });
    assert_eq!(
        found_micros,
        vec![
            (provider_ts_secs as i64) * 1_000_000,
            (provider_ts_secs as i64) * 1_000_000,
        ]
    );

    // 2. SqlBinder::with_statement_time() overrides the provider clock while preserving
    //    evaluated_statement_clock() tracking.
    let override_secs = 1_800_000_000u64;
    let mut override_binder = SqlBinder::new(&catalog)
        .with_statement_time(UNIX_EPOCH + Duration::from_secs(override_secs));
    override_binder.sql_to_statement("SELECT 42").unwrap();
    assert!(!override_binder.evaluated_statement_clock());

    let SqlStatement::Query(override_plan) = override_binder
        .sql_to_statement("SELECT CURRENT_TIMESTAMP")
        .unwrap()
    else {
        panic!("expected query");
    };
    assert!(override_binder.evaluated_statement_clock());
    let mut override_micros = Vec::new();
    override_plan.any_expr(&mut |e| {
        if let Expr::Literal(ScalarValue::TimestampMicros(us)) = e {
            override_micros.push(*us);
        }
        false
    });
    assert_eq!(override_micros, vec![(override_secs as i64) * 1_000_000]);
}
