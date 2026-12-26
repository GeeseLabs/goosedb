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

//! Arithmetic additive equalities whose operands mix columns from both join
//! inputs (e.g. `t3.i5 = e.i5 - d.i5` vs `e.i5 = t3.i5 + d.i5`) normalize into
//! separated hash-join keys whenever bounds prove both original and rewritten
//! arithmetic overflow-free.

use std::sync::Arc;

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_ir::ScalarValue;

fn query_rows(db: &Arc<Database>, sql: &str) -> Vec<Vec<ScalarValue>> {
    let (batches, _) = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"))
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("collect failed ({sql}): {e}"));
    batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| {
                    dense
                        .columns
                        .iter()
                        .map(|col| col.get_scalar(row))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn explain_text(db: &Arc<Database>, sql: &str) -> String {
    let rows = query_rows(db, &format!("EXPLAIN {sql}"));
    rows.into_iter()
        .map(|row| match &row[0] {
            ScalarValue::Utf8(s) => s.clone(),
            other => format!("{other}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn arithmetic_equijoin_symmetry_uses_hash_join_both_ways() {
    let db = Database::from_context(SessionContext::default());
    let cte = "WITH t AS (SELECT i, i*i*i*i*i AS i5 FROM (SELECT generate_series i FROM generate_series(1, 30))), \
               t3 AS (SELECT a.i ai, b.i bi, c.i ci, a.i5 + b.i5 + c.i5 i5 FROM t a, t b, t c WHERE a.i < b.i AND b.i < c.i)";

    let variants = [
        // Original FROM (t3, d, e) with both additive orientations in WHERE.
        format!(
            "{cte} SELECT ai, bi, ci, d.i, e.i FROM t3, t d, t e \
             WHERE d.i < e.i AND e.i5 = t3.i5 + d.i5 AND t3.ci < d.i"
        ),
        format!(
            "{cte} SELECT ai, bi, ci, d.i, e.i FROM t3, t d, t e \
             WHERE d.i < e.i AND t3.i5 = e.i5 - d.i5 AND t3.ci < d.i"
        ),
        // Reversed FROM (d, e, t3) with both orientations in WHERE.
        format!(
            "{cte} SELECT ai, bi, ci, d.i, e.i FROM t d, t e, t3 \
             WHERE d.i < e.i AND t3.i5 = e.i5 - d.i5 AND t3.ci < d.i"
        ),
        format!(
            "{cte} SELECT ai, bi, ci, d.i, e.i FROM t d, t e, t3 \
             WHERE d.i < e.i AND e.i5 = t3.i5 + d.i5 AND t3.ci < d.i"
        ),
        // Explicit ON clause with mixed-side subtraction.
        format!(
            "{cte} SELECT ai, bi, ci, d.i, e.i FROM t3 \
             JOIN t d ON t3.ci < d.i \
             JOIN t e ON d.i < e.i AND t3.i5 = e.i5 - d.i5"
        ),
    ];

    for sql in &variants {
        let plan = explain_text(&db, sql);
        assert!(
            plan.contains("HashJoinExec (Inner): on=[") && !plan.contains("FilterExec:"),
            "expected separated HashJoinExec without FilterExec fallback for:\n{sql}\nPlan:\n{plan}"
        );
        // No 5th-power counterexample exists <= 30, so verify clean execution.
        assert!(query_rows(&db, sql).is_empty(), "unexpected row for {sql}");
    }
}

#[test]
fn arithmetic_equijoin_left_join_constants_and_nulls() {
    let db = Database::from_context(SessionContext::default());

    // Difference-to-zero and constant offset forms become hash joins.
    let diff_zero = "SELECT a.v, b.v FROM \
                     generate_series(1, 5) a(v), generate_series(1, 5) b(v) \
                     WHERE a.v - b.v = 0 ORDER BY a.v";
    let plan = explain_text(&db, diff_zero);
    assert!(
        plan.contains("HashJoinExec (Inner): on=["),
        "expected HashJoinExec for a.v - b.v = 0:\n{plan}"
    );
    assert_eq!(
        query_rows(&db, diff_zero),
        (1..=5)
            .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i)])
            .collect::<Vec<_>>()
    );

    let sum_const = "SELECT a.v, b.v FROM \
                     generate_series(1, 5) a(v), generate_series(1, 5) b(v) \
                     WHERE a.v + b.v = 6 ORDER BY a.v";
    let plan = explain_text(&db, sum_const);
    assert!(
        plan.contains("HashJoinExec (Inner): on=["),
        "expected HashJoinExec for a.v + b.v = 6:\n{plan}"
    );
    assert_eq!(
        query_rows(&db, sum_const),
        (1..=5)
            .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(6 - i)])
            .collect::<Vec<_>>()
    );

    // LEFT JOIN ON with mixed-side subtraction + NULLs preserves unmatched left rows.
    let left_join = "WITH l AS (
                         SELECT x, y FROM (VALUES (1, 2), (2, NULL), (4, 5)) t(x, y)
                     ), r AS (
                         SELECT z FROM (VALUES (3), (9), (NULL)) t(z)
                     )
                     SELECT l.x, l.y, r.z FROM l LEFT JOIN r ON l.x = r.z - l.y
                     ORDER BY l.x";
    let plan = explain_text(&db, left_join);
    assert!(
        plan.contains("HashJoinExec (Left): on=["),
        "expected HashJoinExec (Left) for ON l.x = r.z - l.y:\n{plan}"
    );
    assert_eq!(
        query_rows(&db, left_join),
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(3),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Null(goose_ir::DataType::Int64),
                ScalarValue::Null(goose_ir::DataType::Int64),
            ],
            vec![
                ScalarValue::Int64(4),
                ScalarValue::Int64(5),
                ScalarValue::Int64(9),
            ],
        ]
    );
}

#[test]
fn arithmetic_equijoin_respects_overflow_and_float_semantics() {
    let db = Database::from_context(SessionContext::default());

    // 1. Original `c.z - b.y` does NOT overflow (10 - 1 = 9), while moving `b.y` to `a.x + b.y`
    //    WOULD overflow `i64::MAX + 1`. Must NOT rewrite or error.
    let no_false_overflow = format!(
        "WITH a AS (SELECT CAST({} AS BIGINT) AS x), \
              b AS (SELECT CAST(1 AS BIGINT) AS y), \
              c AS (SELECT CAST(10 AS BIGINT) AS z) \
         SELECT a.x FROM a, b, c WHERE a.x = c.z - b.y",
        i64::MAX
    );
    assert!(
        query_rows(&db, &no_false_overflow).is_empty(),
        "must not introduce overflow error"
    );

    // 2. Original `c.z - b.y` DOES overflow (`i64::MIN - 1`), while `a.x + b.y` would not (`0 + 1 =
    //    1`). Must preserve the original overflow error.
    let preserve_overflow = format!(
        "WITH a AS (SELECT CAST(0 AS BIGINT) AS x), \
              b AS (SELECT CAST(1 AS BIGINT) AS y), \
              c AS (SELECT CAST({} AS BIGINT) AS z) \
         SELECT a.x FROM a, b, c WHERE a.x = c.z - b.y",
        i64::MIN
    );
    let err = db
        .query(&preserve_overflow, &[])
        .and_then(|q| q.collect_with_profile());
    assert!(
        err.is_err(),
        "must preserve original integer overflow error"
    );

    // 3. Floating-point addition is non-associative; must not rewrite.
    let float_sql = "WITH a AS (SELECT CAST(1.0 AS DOUBLE) AS x), \
                          b AS (SELECT CAST(1e16 AS DOUBLE) AS y), \
                          c AS (SELECT CAST(1e16 AS DOUBLE) AS z) \
                     SELECT a.x FROM a, b, c WHERE a.x = c.z - b.y";
    let float_plan = explain_text(&db, float_sql);
    assert!(
        !float_plan.contains("HashJoinExec (Inner): on=["),
        "must not rewrite float additive equality:\n{float_plan}"
    );
    assert!(query_rows(&db, float_sql).is_empty());
}
