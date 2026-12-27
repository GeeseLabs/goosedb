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

//! Row-level DML and INSERT binding against a writable Iceberg catalog.

use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkWriteMode;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlError;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

use super::support::find_plan;

struct Lake(HashMap<&'static str, Schema>);

impl SchemaProvider for Lake {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.0.get(name).cloned()
    }

    fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
        self.0.contains_key(name).then(|| SinkTableTarget {
            path: format!("/lake/{name}"),
            format: if name == "files" {
                SinkFormat::Parquet
            } else {
                SinkFormat::Iceberg
            },
            partition_by: Vec::new(),
            options: Default::default(),
        })
    }
}

/// `t(a BIGINT NOT NULL, b VARCHAR, c INT)`, `s(k BIGINT, v VARCHAR)`, the
/// Parquet table `files(a BIGINT)` and `taken`, whose columns occupy the first
/// two locator names.
fn lake() -> Lake {
    let table = |fields: &[(&str, DataType, bool)]| {
        Schema::new(
            fields
                .iter()
                .map(|(name, data_type, nullable)| Field::new(*name, data_type.clone(), *nullable))
                .collect(),
        )
    };
    Lake(HashMap::from([
        (
            "t",
            table(&[
                ("a", DataType::Int64, false),
                ("b", DataType::Utf8, true),
                ("c", DataType::Int32, true),
            ]),
        ),
        (
            "s",
            table(&[("k", DataType::Int64, true), ("v", DataType::Utf8, true)]),
        ),
        ("files", table(&[("a", DataType::Int64, true)])),
        (
            "taken",
            table(&[
                ("__GOOSE_DML_FILE", DataType::Utf8, true),
                ("__goose_dml_pos_1", DataType::Int64, true),
            ]),
        ),
    ]))
}

fn statement(sql: &str) -> SqlStatement {
    sql_to_plan(sql, &lake()).unwrap_or_else(|error| panic!("{sql}: {error:?}"))
}

fn error(sql: &str) -> SqlError {
    match sql_to_plan(sql, &lake()) {
        Ok(statement) => panic!("{sql}: expected an error, got {statement:?}"),
        Err(error) => (*error).clone(),
    }
}

fn names(plan: &LogicalPlan) -> Vec<String> {
    plan.schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect()
}

#[test]
fn delete_projects_only_the_row_locator() {
    for sql in [
        "DELETE FROM t",
        "DELETE FROM t WHERE a > 1",
        "DELETE FROM t AS x WHERE x.a IN (SELECT k FROM s)",
    ] {
        let SqlStatement::Delete {
            table,
            file_col,
            pos_col,
            plan,
            ..
        } = statement(sql)
        else {
            panic!("{sql}: expected DELETE");
        };
        assert_eq!(table, "t", "{sql}");
        assert_eq!(names(&plan), [file_col, pos_col], "{sql}");
    }
}

#[test]
fn locator_names_skip_user_columns_case_insensitively() {
    let SqlStatement::Delete {
        file_col, pos_col, ..
    } = statement("DELETE FROM taken")
    else {
        panic!("expected DELETE");
    };
    assert_eq!(file_col, "__goose_dml_file_2");
    assert_eq!(pos_col, "__goose_dml_pos_2");
}

#[test]
fn update_keeps_unassigned_columns_and_coerces_assigned_ones() {
    let sql = "UPDATE t SET c = 7, b = NULL FROM s WHERE t.a = s.k";
    let SqlStatement::Update {
        file_col,
        pos_col,
        row_id_col,
        plan,
        ..
    } = statement(sql)
    else {
        panic!("expected UPDATE");
    };
    let LogicalPlan::Project { exprs, schema, .. } = &plan else {
        panic!("expected projection: {plan:?}");
    };
    assert_eq!(
        names(&plan),
        [&file_col, &pos_col, &row_id_col, "a", "b", "c"]
    );
    assert!(matches!(&exprs[3], Expr::Column { name, .. } if name == "a"));
    assert_eq!(exprs[4], Expr::Literal(ScalarValue::Null(DataType::Utf8)));
    assert_eq!(exprs[5].get_type(), DataType::Int32);
    assert!(!schema.fields[3].nullable);
}

#[test]
fn update_diagnostics() {
    for (sql, message) in [
        (
            "UPDATE t SET a = 1, A = 2",
            "Duplicate UPDATE assignment to column 'a'",
        ),
        (
            "UPDATE t SET a = NULL",
            "Cannot assign NULL to NOT NULL column 'a'",
        ),
        (
            "UPDATE t SET a = COUNT(*)",
            "Aggregate functions are not allowed in SET",
        ),
        (
            "UPDATE t SET a = row_number() OVER ()",
            "Window functions are not allowed in SET",
        ),
        (
            "UPDATE t SET a = 1 WHERE COUNT(*) > 0",
            "Aggregate functions are not allowed in WHERE",
        ),
        (
            "UPDATE t SET a = 1 FROM UNNEST([1]) RIGHT JOIN s ON TRUE",
            "UPDATE FROM UNNEST/FLATTEN does not support RIGHT or FULL OUTER JOIN",
        ),
    ] {
        assert_eq!(error(sql).message, message, "{sql}");
    }
}

#[test]
fn row_level_dml_requires_an_iceberg_table() {
    for (sql, operation) in [
        ("DELETE FROM files", "DELETE"),
        ("UPDATE files SET a = 1", "UPDATE"),
        (
            "MERGE INTO files USING s ON files.a = s.k WHEN MATCHED THEN DELETE",
            "MERGE",
        ),
    ] {
        let error = error(sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert_eq!(
            error.message,
            format!("Table 'files' (format 'parquet') does not support row-level {operation}"),
            "{sql}"
        );
    }
}

#[test]
fn merge_join_kind_and_action_codes_follow_the_clauses() {
    for (clauses, join_type, actions) in [
        ("WHEN MATCHED THEN DELETE", JoinType::Inner, vec![1]),
        (
            "WHEN MATCHED AND s.v IS NULL THEN UPDATE SET b = 'x'
             WHEN MATCHED THEN DELETE
             WHEN NOT MATCHED THEN INSERT (a) VALUES (s.k)",
            JoinType::Left,
            vec![2, 1, 3],
        ),
    ] {
        let sql = format!("MERGE INTO t USING s ON t.a = s.k {clauses}");
        let SqlStatement::Merge {
            action_col, plan, ..
        } = statement(&sql)
        else {
            panic!("{sql}: expected MERGE");
        };
        assert_eq!(names(&plan)[2], action_col, "{sql}");
        let LogicalPlan::Project { exprs, .. } = &plan else {
            panic!("{sql}: expected projection: {plan:?}");
        };
        let Expr::Case { when_then, .. } = &exprs[2] else {
            panic!("{sql}: expected an action CASE: {:?}", exprs[2]);
        };
        let codes: Vec<_> = when_then.iter().map(|(_, then)| then.clone()).collect();
        let expected: Vec<_> = actions
            .into_iter()
            .map(|code| Expr::Literal(ScalarValue::Int32(code)))
            .collect();
        assert_eq!(codes, expected, "{sql}");
        let join = find_plan(&plan, &|p| matches!(p, LogicalPlan::Join { .. }));
        assert!(
            matches!(join, Some(LogicalPlan::Join { kind: JoinKind::Regular(kind), .. }) if *kind == join_type),
            "{sql}: {plan:?}"
        );
    }
}

#[test]
fn merge_diagnostics() {
    for (clause, message) in [
        (
            "WHEN MATCHED THEN UPDATE SET a = 1, a = 2",
            "Duplicate MERGE UPDATE assignment to column 'a'",
        ),
        (
            "WHEN MATCHED THEN UPDATE SET a = NULL",
            "Cannot assign NULL to NOT NULL column 'a'",
        ),
        (
            "WHEN MATCHED AND COUNT(*) > 0 THEN DELETE",
            "Aggregate functions are not allowed in MERGE WHEN",
        ),
        (
            "WHEN MATCHED THEN UPDATE SET a = row_number() OVER ()",
            "Window functions are not allowed in MERGE SET",
        ),
        (
            "WHEN NOT MATCHED THEN INSERT VALUES (1)",
            "MERGE INSERT has 1 values, expected 3 target columns",
        ),
        (
            "WHEN NOT MATCHED THEN INSERT (a, b) VALUES (1)",
            "MERGE INSERT has 2 columns and 1 values",
        ),
        (
            "WHEN NOT MATCHED THEN INSERT (a, A) VALUES (1, 2)",
            "Duplicate MERGE INSERT column 'a'",
        ),
        (
            "WHEN NOT MATCHED THEN INSERT (b) VALUES ('x')",
            "MERGE INSERT missing value for NOT NULL column 'a'",
        ),
        (
            "WHEN NOT MATCHED THEN INSERT VALUES (NULL, 'x', 1)",
            "Cannot assign NULL to NOT NULL column 'a'",
        ),
        (
            "WHEN NOT MATCHED THEN INSERT (a) VALUES (NULL)",
            "Cannot assign NULL to NOT NULL column 'a'",
        ),
    ] {
        let sql = format!("MERGE INTO t USING s ON t.a = s.k {clause}");
        assert_eq!(error(&sql).message, message, "{sql}");
    }
}

#[test]
fn insert_aligns_columns_and_selects_the_write_mode() {
    for (sql, mode) in [
        ("INSERT INTO t (c, a) VALUES (1, 2)", SinkWriteMode::Append),
        (
            "INSERT OVERWRITE t BY NAME SELECT 1 AS c, 'x' AS b, 2 AS a",
            SinkWriteMode::Overwrite,
        ),
    ] {
        let SqlStatement::Sink { input, spec } = statement(sql) else {
            panic!("{sql}: expected a sink");
        };
        assert_eq!(names(&input), ["a", "b", "c"], "{sql}");
        assert_eq!(spec.write_mode, mode, "{sql}");
        assert_eq!(spec.table_name.as_deref(), Some("t"), "{sql}");
    }
}

#[test]
fn insert_diagnostics() {
    for (sql, message) in [
        (
            "INSERT INTO t (a, b) VALUES (1)",
            "INSERT column list has 2 columns but source query produces 1",
        ),
        (
            "INSERT INTO t (zz) VALUES (1)",
            "Unknown INSERT target column 'zz'",
        ),
        (
            "INSERT INTO t (a, A) VALUES (1, 2)",
            "Ambiguous INSERT target column 'A'",
        ),
        (
            "INSERT INTO t (t.a) VALUES (1)",
            "INSERT requires unqualified column names",
        ),
        (
            "INSERT INTO t (b) VALUES ('x')",
            "INSERT into 't' is missing non-nullable column 'a'",
        ),
        (
            "INSERT INTO t VALUES (1)",
            "INSERT into 't' column count mismatch: target has 3 columns, source produces 1",
        ),
        (
            "INSERT INTO t BY NAME SELECT 1 AS a, 'x' AS b",
            "INSERT BY NAME missing source column 'c'",
        ),
        (
            "INSERT INTO t BY NAME SELECT 1 AS a, 'x' AS b, 2 AS c, 3 AS zz",
            "Unmatched INSERT BY NAME source column 'zz'",
        ),
        (
            "INSERT INTO t BY NAME SELECT 1 AS a, 2 AS A, 'x' AS b, 3 AS c",
            "Duplicate INSERT BY NAME source column 'a'",
        ),
        (
            "INSERT INTO files WITH (expected_snapshot_id = 1) VALUES (1)",
            "Table 'files' (format 'parquet') does not support expected_version commit preconditions",
        ),
        (
            "INSERT INTO files WITH (expected_version = 1) VALUES (1)",
            "Table 'files' (format 'parquet') does not support expected_version commit preconditions",
        ),
        (
            "INSERT INTO s WITH (compression = 'zstd') VALUES (1, 'x')",
            "Invalid INSERT option 'compression'",
        ),
        (
            "INSERT INTO s WITH (expected_snapshot_id = '-1') VALUES (1, 'x')",
            "Option 'expected_snapshot_id' must be >= 0 or NULL",
        ),
        (
            "INSERT INTO s WITH (expected_version = '-1') VALUES (1, 'x')",
            "Option 'expected_version' must be >= 0 or NULL",
        ),
        (
            "INSERT INTO s WITH (expected_version = 1, expected_snapshot_id = 1) VALUES (1, 'x')",
            "Duplicate INSERT option 'expected_snapshot_id'",
        ),
        (
            "INSERT INTO s WITH ('commit.run' = 'a', 'summary.run' = 'b') VALUES (1, 'x')",
            "Duplicate INSERT commit property option 'summary.run'",
        ),
    ] {
        assert_eq!(error(sql).message, message, "{sql}");
    }
}

#[test]
fn insert_snapshot_precondition_treats_zero_and_null_as_empty() {
    use goose_ir::CommitPrecondition::RequireEmpty;
    use goose_ir::CommitPrecondition::RequireVersion;
    for key in ["expected_version", "expected_snapshot_id"] {
        for (value, expected) in [
            ("0", RequireEmpty),
            ("NULL", RequireEmpty),
            ("9223372036854775807", RequireVersion(i64::MAX)),
        ] {
            let sql =
                format!("INSERT INTO s WITH ({key} = {value}, 'commit.k' = 'v') VALUES (1, 'x')");
            let SqlStatement::Sink { spec, .. } = statement(&sql) else {
                panic!("{sql}: expected a sink");
            };
            assert_eq!(spec.options.expected_version, expected, "{sql}");
            assert_eq!(
                spec.options.commit_properties.get("k").map(String::as_str),
                Some("v")
            );
        }
    }
}
