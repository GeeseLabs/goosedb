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

//! End-to-end results for `GROUP BY ALL`, `ORDER BY ALL` and `COUNT_IF`.
//!
//! Every query runs on one driver and on four drivers over two-row batches, so grouped
//! counts merge partial state. Expected rows are written out by hand from the table below.

use std::sync::Arc;

use goose_dataframe::DataFrameError;
use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

/// One row of `t(k, g, x, v)`.
type Row = (i64, Option<&'static str>, Option<i64>, Option<i64>);

/// The rows of `t`; `e` has the same columns and no rows.
const ROWS: [Row; 6] = [
    (1, Some("a"), Some(5), Some(10)),
    (1, Some("a"), Some(-3), Some(20)),
    (2, Some("b"), None, Some(30)),
    (2, Some("b"), Some(0), None),
    (3, None, Some(7), Some(40)),
    (3, None, None, Some(50)),
];

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, true),
        Field::new("x", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ])
}

fn batches(chunk: usize) -> Vec<RowVector> {
    let int = |v: Option<i64>| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64);
    let rows: Vec<[ScalarValue; 4]> = ROWS
        .iter()
        .map(|&(k, g, x, v)| {
            [
                ScalarValue::Int64(k),
                g.map_or(ScalarValue::Null(DataType::Utf8), |g| {
                    ScalarValue::Utf8(g.to_owned())
                }),
                int(x),
                int(v),
            ]
        })
        .collect();
    let schema = Arc::new(schema());
    rows.chunks(chunk)
        .map(|chunk| {
            let columns = schema
                .fields
                .iter()
                .enumerate()
                .map(|(c, field)| {
                    let values: Vec<_> = chunk.iter().map(|row| row[c].clone()).collect();
                    Vector::from_scalars(&field.data_type, &values).unwrap()
                })
                .collect();
            RowVector::new(Arc::clone(&schema), columns).unwrap()
        })
        .collect()
}

fn databases() -> Vec<(&'static str, Arc<Database>)> {
    [
        (
            "1 driver",
            ExecutionConfig::default().with_num_drivers(1),
            1024,
        ),
        (
            "4 drivers, two-row batches",
            ExecutionConfig::default()
                .with_num_drivers(4)
                .with_batch_size(2)
                .with_morsel_size(2),
            2,
        ),
    ]
    .into_iter()
    .map(|(label, config, chunk)| {
        let mut ctx = SessionContext::with_config(config);
        ctx.register_memory("t", schema(), batches(chunk));
        ctx.register_memory("e", schema(), Vec::new());
        (label, Database::from_context(ctx))
    })
    .collect()
}

fn run(db: &Arc<Database>, sql: &str) -> exn::Result<Vec<String>, DataFrameError> {
    let stream = db.query(sql, &[])?;
    let schema = Arc::new(stream.schema().clone());
    let (batches, _) = stream.collect_with_profile()?;
    let rows = RowVector::concat(schema, &batches).unwrap();
    Ok((0..rows.num_rows)
        .map(|r| {
            rows.get_row(r)
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect())
}

/// Checks each query's rows, in order, on every execution configuration.
fn check(cases: &[(&str, &[&str])]) {
    for (label, db) in databases() {
        for (sql, expected) in cases {
            let rows = run(&db, sql).unwrap_or_else(|e| panic!("[{label}] {sql}: {e:?}"));
            assert_eq!(rows, *expected, "[{label}] {sql}");
        }
    }
}

#[test]
fn group_by_all_groups_by_the_plain_select_expressions() {
    check(&[
        (
            "SELECT * EXCLUDE (x, v), SUM(v) FROM t GROUP BY ALL ORDER BY ALL",
            &["1 a 30", "2 b 30", "3 NULL 90"],
        ),
        (
            "SELECT k + 1 AS kk, COUNT(*) FROM t GROUP BY ALL ORDER BY kk DESC",
            &["4 2", "3 2", "2 2"],
        ),
        // A repeated key and a window function over the groups.
        (
            "SELECT g, g AS h, SUM(v) AS s, RANK() OVER (ORDER BY SUM(v) DESC) AS r
             FROM t GROUP BY all ORDER BY r, g",
            &["NULL NULL 90 1", "a a 30 2", "b b 30 2"],
        ),
        // Without a plain expression the query is a global aggregate, even over no rows.
        ("SELECT COUNT(*), SUM(v) FROM t GROUP BY ALL", &["6 150"]),
        ("SELECT COUNT(*), SUM(v) FROM e GROUP BY ALL", &["0 NULL"]),
        ("SELECT k, COUNT(*) FROM e GROUP BY ALL", &[]),
        // A constant is a plain expression, so it is a key and no rows give no groups.
        ("SELECT 1 AS one, COUNT(*) FROM e GROUP BY ALL", &[]),
        // A correlated subquery is a key like any other plain expression.
        (
            "SELECT (SELECT COUNT(*) FROM t AS u WHERE u.k = t.k AND u.x > 0) AS c, COUNT(*)
             FROM t GROUP BY ALL ORDER BY ALL",
            &["0 2", "1 4"],
        ),
        // HAVING and QUALIFY reference the aggregate through its alias.
        (
            "SELECT g, SUM(v) AS s FROM t GROUP BY ALL
             HAVING COUNT(*) = 2 QUALIFY RANK() OVER (ORDER BY s) = 1 ORDER BY ALL",
            &["a 30", "b 30"],
        ),
        (
            "SELECT k % 2 AS parity, MAX(x) AS hi FROM t GROUP BY ALL HAVING parity = 1
             ORDER BY ALL",
            &["1 7"],
        ),
    ]);
}

#[test]
fn order_by_all_sorts_every_output_column_left_to_right() {
    check(&[
        (
            "SELECT g, x FROM t ORDER BY ALL",
            &["a -3", "a 5", "b 0", "b NULL", "NULL 7", "NULL NULL"],
        ),
        (
            "SELECT g, x FROM t ORDER BY ALL DESC NULLS FIRST",
            &["NULL NULL", "NULL 7", "b NULL", "b 0", "a 5", "a -3"],
        ),
        (
            "SELECT x FROM t WHERE k = 1 UNION ALL SELECT x FROM t WHERE k = 2
             ORDER BY ALL DESC NULLS FIRST",
            &["NULL", "5", "0", "-3"],
        ),
        (
            "SELECT g FROM t UNION SELECT 'c' ORDER BY ALL",
            &["a", "b", "c", "NULL"],
        ),
        (
            "SELECT k, g FROM t EXCEPT SELECT 2, 'b' ORDER BY ALL DESC",
            &["3 NULL", "1 a"],
        ),
        (
            "SELECT k, g FROM t INTERSECT SELECT k, g FROM t WHERE x > 0 ORDER BY ALL",
            &["1 a", "3 NULL"],
        ),
    ]);
}

#[test]
fn count_if_counts_only_rows_where_the_predicate_is_true() {
    check(&[
        (
            "SELECT COUNT_IF(x > 0), COUNT_IF(x < 0), count_if(x IS NULL), COUNT_IF(NULL) FROM t",
            &["2 1 2 0"],
        ),
        // Empty and all-NULL inputs count zero.
        ("SELECT COUNT_IF(x > 0) FROM e", &["0"]),
        ("SELECT COUNT_IF(x > 0) FROM t WHERE x IS NULL", &["0"]),
        ("SELECT k, COUNT_IF(x > 0) FROM e GROUP BY k", &[]),
        (
            "SELECT k, COUNT_IF(x > 0) FROM t GROUP BY ALL ORDER BY ALL",
            &["1 1", "2 0", "3 1"],
        ),
        // FILTER narrows the rows; a NULL in either predicate excludes the row.
        (
            "SELECT COUNT_IF(x >= 0) FILTER (WHERE v > 10) FROM t",
            &["1"],
        ),
        (
            "SELECT g, COUNT_IF(x IS NOT NULL) AS n FROM t GROUP BY ALL
             HAVING COUNT_IF(x > 0) > 0 ORDER BY ALL",
            &["a 2", "NULL 1"],
        ),
        (
            "SELECT k, COUNT_IF(EXISTS (SELECT 1 FROM t AS u WHERE u.k = t.k AND u.x > t.x))
             FROM t GROUP BY ALL ORDER BY ALL",
            &["1 1", "2 0", "3 0"],
        ),
        (
            "SELECT k, COUNT_IF(x > 0) OVER (ORDER BY k) FROM t ORDER BY ALL",
            &["1 1", "1 1", "2 1", "2 1", "3 2", "3 2"],
        ),
        (
            "SELECT k, x, COUNT_IF(x > 0) OVER (PARTITION BY k) FROM t ORDER BY k, x",
            &["1 -3 1", "1 5 1", "2 0 0", "2 NULL 0", "3 7 1", "3 NULL 1"],
        ),
        (
            "SELECT k, x, COUNT_IF(x > 0) FILTER (WHERE v > 10) OVER (PARTITION BY k)
             FROM t ORDER BY k, x",
            &["1 -3 0", "1 5 0", "2 0 0", "2 NULL 0", "3 7 1", "3 NULL 1"],
        ),
    ]);
}

#[test]
fn invalid_forms_fail_before_execution() {
    for (label, db) in databases() {
        for (sql, message) in [
            (
                "SELECT COUNT_IF(x) FROM t",
                "COUNT_IF expects a Boolean argument, got Int64",
            ),
            (
                "SELECT k FROM t GROUP BY ALL, k",
                "GROUP BY ALL cannot be combined with other grouping keys",
            ),
            (
                "SELECT k FROM t ORDER BY k, ALL",
                "ORDER BY ALL cannot be combined with other sort keys",
            ),
        ] {
            let error = run(&db, sql).expect_err(sql);
            assert!(
                error.message.contains(message),
                "[{label}] {sql}: {error:?}"
            );
        }
    }
}
