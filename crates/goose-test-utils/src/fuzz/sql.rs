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

//! SQL text splitting, lexing, parsing, and binding against a script-local catalog.

use std::collections::HashMap;
use std::sync::OnceLock;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::SinkWriteMode;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlError;
use goose_sql::SqlStatement;
use goose_sql::bind_positional_literals;
use goose_sql::max_positional_parameter;
use goose_sql::parse_context_sql;
use goose_sql::split_sql_prefix;
use goose_sql::split_sql_statement_ranges;
use goose_sql::sql_to_plan;
use goose_sql::strip_leading_sql_comments;
use goose_sql::validate_read_only_sql;
use goose_sql::validate_sql_syntax;

/// Statements bound per input; a script of many tiny statements should not dominate a run.
const MAX_STATEMENTS: usize = 8;

#[derive(Clone)]
struct FuzzCatalog(HashMap<String, (Schema, Option<SinkTableTarget>)>);

impl SchemaProvider for FuzzCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.0
            .get(&name.to_ascii_lowercase())
            .map(|(schema, _)| schema.clone())
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        Some(format!("warehouse/{name}"))
    }

    fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
        self.0.get(&name.to_ascii_lowercase())?.1.clone()
    }
}

impl FuzzCatalog {
    fn apply(&mut self, statement: SqlStatement) {
        let (name, schema, target) = match statement {
            SqlStatement::CreateTable {
                name,
                schema,
                location,
                format,
                partition_by,
                options,
                ..
            } => (
                name,
                schema,
                Some(SinkTableTarget {
                    path: location,
                    format,
                    partition_by,
                    options: *options,
                }),
            ),
            // CTAS binds as a named sink. An append keeps the declared schema.
            SqlStatement::Sink { input, spec } if spec.write_mode != SinkWriteMode::Append => {
                let Some(name) = spec.table_name else { return };
                (
                    name,
                    input.schema(),
                    Some(SinkTableTarget {
                        path: spec.target_path,
                        format: spec.format,
                        partition_by: spec.partition_by,
                        options: spec.options,
                    }),
                )
            }
            SqlStatement::CreateView {
                name,
                columns,
                input,
                ..
            } => {
                let mut schema = input.schema();
                if let Some(columns) = columns {
                    for (field, alias) in schema.fields.iter_mut().zip(columns) {
                        field.name = alias;
                    }
                }
                (name, schema, None)
            }
            SqlStatement::DropTable { name, .. } | SqlStatement::DropView { name, .. } => {
                self.0.remove(&name.to_ascii_lowercase());
                return;
            }
            _ => return,
        };
        self.0.insert(name.to_ascii_lowercase(), (schema, target));
    }
}

fn catalog() -> &'static FuzzCatalog {
    static CATALOG: OnceLock<FuzzCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let field = |name: &str, data_type| Field::new(name, data_type, true);
        let schemas = [
            (
                "t",
                Schema::new(vec![
                    field("a", DataType::Int64),
                    field("b", DataType::Utf8),
                    field("c", DataType::Float64),
                    field("d", DataType::Date32),
                    field("e", DataType::Decimal(12, 3)),
                    field("v", DataType::Variant),
                ]),
            ),
            (
                "u",
                Schema::new(vec![
                    field("a", DataType::Int32),
                    field("x", DataType::UInt8),
                    field("ts", DataType::TimestampMicros),
                    field("bin", DataType::Binary),
                ]),
            ),
        ];
        FuzzCatalog(
            schemas
                .map(|(name, schema)| (name.to_owned(), (schema, None)))
                .into(),
        )
    })
}

/// Treats `data` as (lossily decoded) SQL text and runs every front-end entry point over it.
pub fn fuzz_once(data: &[u8]) {
    let sql = String::from_utf8_lossy(data);
    let sql = sql.as_ref();

    let stripped = strip_leading_sql_comments(sql);
    assert!(
        sql.ends_with(stripped),
        "comment stripping must return a suffix"
    );
    let (_, consumed) = split_sql_prefix(sql, false);
    assert!(
        sql.is_char_boundary(consumed),
        "split prefix ends inside a character"
    );
    let _ = checked(sql, validate_read_only_sql(sql));
    let _ = checked(sql, parse_context_sql(sql));
    let _ = checked(sql, validate_sql_syntax(sql));
    if let Ok(SqlStatement::Query(plan)) = checked(sql, sql_to_plan(sql, catalog())) {
        let _ = plan.schema();
        let _ = plan.to_string();
    }
    let _ = bind_script(sql);
}

fn checked<T>(sql: &str, result: exn::Result<T, SqlError>) -> exn::Result<T, SqlError> {
    result.inspect_err(|err| {
        assert_ne!(err.code, ErrorCode::Internal, "SQL {sql:?}: {err}");
    })
}

/// Bind each statement, retaining the first rejection while still probing later statements.
pub fn bind_script(sql: &str) -> exn::Result<(), SqlError> {
    let ranges = split_sql_statement_ranges(sql);
    for range in &ranges {
        assert!(range.start <= range.end && range.end <= sql.len());
        assert!(sql.is_char_boundary(range.start) && sql.is_char_boundary(range.end));
    }
    let seed = catalog();
    let mut script = (ranges.len() > 1).then(|| seed.clone());
    let has_parameters = checked(sql, max_positional_parameter(sql)).is_ok_and(|n| n > 0);
    let mut result = Ok(());
    for range in ranges.into_iter().take(MAX_STATEMENTS) {
        let text = &sql[range];
        let provider = script.as_ref().unwrap_or(seed);
        let bound = if has_parameters {
            bind_positional_literals(text, |i| Ok(i.to_string()))
                .and_then(|expanded| sql_to_plan(&expanded, provider))
        } else {
            sql_to_plan(text, provider)
        };
        result = result.and(checked(sql, bound).map(|statement| {
            if let Some(catalog) = &mut script {
                catalog.apply(statement);
            }
        }));
    }
    result
}

/// Statements covering the query, DDL, DML, and utility grammar.
pub fn corpus() -> Vec<Vec<u8>> {
    [
        "SELECT a, b FROM t WHERE c > 1.5 AND b LIKE 'x%' ORDER BY a DESC NULLS LAST LIMIT 3",
        "SELECT b, COUNT(*), SUM(e) FILTER (WHERE a > 0) FROM t GROUP BY ROLLUP (b) HAVING COUNT(*) > 1",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r",
        "SELECT t.a, u.ts FROM t LEFT JOIN u ON t.a = u.a AND u.x IS NOT NULL",
        "SELECT a, ROW_NUMBER() OVER (PARTITION BY b ORDER BY d) FROM t QUALIFY a > 1",
        "SELECT CASE WHEN a IN (1, 2, NULL) THEN 'x' ELSE NULL END, TRY_CAST(b AS INT) FROM t",
        "SELECT v['a']['b'][0], CAST(v AS VARCHAR), parse_json('{\"k\": [1, 2]}') FROM t",
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a) -- trailing",
        "SELECT DATE '2024-02-29' + INTERVAL '1' DAY, date_trunc('month', ts) FROM u",
        "SELECT $1, $2 + 1; /* block */ SELECT 'semi;colon', a AS \"quoted id\" FROM t",
        "CREATE TABLE n AS SELECT * FROM t; INSERT INTO n SELECT * FROM t",
        "CREATE TABLE n (a BIGINT); INSERT INTO n SELECT a FROM t; SELECT a FROM n",
        "CREATE VIEW w AS SELECT a FROM t; DESCRIBE w; SELECT * FROM w; EXPLAIN SELECT * FROM w",
        "SELECT substring('日本語🦆', 2, 2), x'00ff', E'\\n', 1e308, -9223372036854775808",
    ]
    .iter()
    .map(|sql| sql.as_bytes().to_vec())
    .collect()
}
