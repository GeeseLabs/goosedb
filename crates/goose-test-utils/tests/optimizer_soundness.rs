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

//! Differential checks that optimizer rewrites preserve rows, NULLs and errors.
//!
//! Every query runs through the full engine (rewrite, physical planning and
//! execution) with one and four drivers and is compared against the row
//! interpreter on the unoptimized bound plan.

use goose_exec::ExecutionConfig;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_test_utils::FixtureOutcomeExt;
use goose_test_utils::QueryOutcome;
use goose_test_utils::REFINEMENT_ERROR_QUERIES;
use goose_test_utils::check_refines;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::normalize_rows;
use goose_test_utils::fixtures::plan_is_ordered;
use goose_test_utils::fixtures::row_batch;
use goose_test_utils::sql_fixture::SqlFixture;

/// Microseconds in one day.
const DAY_MICROS: i64 = 86_400_000_000;
/// 2024-01-01 as days since the Unix epoch.
const JAN_1_2024: i32 = 19_723;

struct Suite {
    contexts: Vec<SessionContext>,
    failures: Vec<String>,
    checked: usize,
}

fn int(value: Option<i64>) -> ScalarValue {
    value.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
}

fn float(value: Option<f64>) -> ScalarValue {
    value.map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64)
}

fn text(value: Option<&str>) -> ScalarValue {
    value.map_or(ScalarValue::Null(DataType::Utf8), |s| {
        ScalarValue::Utf8(s.to_owned())
    })
}

/// Registers `rows` as a table split into batches of two rows so parallel
/// drivers see several morsels.
fn register(
    ctx: &mut SessionContext,
    name: &str,
    fields: &[(&str, DataType)],
    rows: &[Vec<ScalarValue>],
) {
    let schema = Schema::new(
        fields
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect(),
    );
    let batch = |chunk: &[Vec<ScalarValue>]| {
        let columns: Vec<Vec<ScalarValue>> = (0..fields.len())
            .map(|c| chunk.iter().map(|row| row[c].clone()).collect())
            .collect();
        row_batch(&schema, &columns)
    };
    let batches = if rows.is_empty() {
        vec![batch(&[])]
    } else {
        rows.chunks(2).map(batch).collect()
    };
    ctx.register_memory(name, schema, batches);
}

fn register_tables(ctx: &mut SessionContext) {
    let wide = 9_007_199_254_740_992_i64; // 2^53, the last exactly representable step.
    register(
        ctx,
        "l",
        &[
            ("k", DataType::Int64),
            ("v", DataType::Int64),
            ("f", DataType::Float64),
            ("s", DataType::Utf8),
        ],
        &[
            vec![
                int(Some(1)),
                int(Some(10)),
                float(Some(1.5)),
                text(Some("1")),
            ],
            vec![
                int(Some(8)),
                int(None),
                float(Some(f64::NAN)),
                text(Some("x")),
            ],
            vec![int(Some(3)), int(Some(0)), float(Some(-0.0)), text(None)],
            vec![int(None), int(Some(5)), float(None), text(Some("7"))],
            vec![
                int(Some(4)),
                int(Some(0)),
                float(Some(0.0)),
                text(Some("0")),
            ],
            vec![
                int(Some(2)),
                int(Some(20)),
                float(Some(f64::INFINITY)),
                text(Some("2")),
            ],
            vec![
                int(Some(wide + 1)),
                int(Some(1)),
                float(Some(f64::NEG_INFINITY)),
                text(Some("3")),
            ],
            vec![
                int(Some(5)),
                int(Some(-1)),
                float(Some(2.5)),
                text(Some("5")),
            ],
        ],
    );
    register(
        ctx,
        "r",
        &[
            ("k", DataType::Int64),
            ("w", DataType::Int64),
            ("g", DataType::Float64),
        ],
        &[
            vec![int(Some(1)), int(Some(100)), float(Some(1.5))],
            vec![int(Some(1)), int(None), float(Some(f64::NAN))],
            vec![int(Some(2)), int(Some(0)), float(None)],
            vec![int(None), int(Some(7)), float(Some(0.0))],
            vec![int(Some(5)), int(Some(50)), float(Some(-0.0))],
            vec![int(Some(wide)), int(Some(3)), float(Some(wide as f64))],
            vec![int(Some(6)), int(Some(60)), float(Some(6.0))],
        ],
    );
    register(
        ctx,
        "e",
        &[("k", DataType::Int64), ("v", DataType::Int64)],
        &[],
    );
    let day = |offset: i32| ScalarValue::Date32(JAN_1_2024 + offset);
    let at =
        |micros: i64| ScalarValue::TimestampMicros(i64::from(JAN_1_2024) * DAY_MICROS + micros);
    let amount = |cents: i128| ScalarValue::Decimal128(cents, 10, 2);
    register(
        ctx,
        "d",
        &[
            ("id", DataType::Int64),
            ("amt", DataType::Decimal(10, 2)),
            ("dt", DataType::Date32),
            ("ts", DataType::TimestampMicros),
        ],
        &[
            vec![int(Some(1)), amount(150), day(0), at(0)],
            vec![int(Some(2)), amount(225), day(1), at(DAY_MICROS / 2)],
            vec![
                int(Some(3)),
                ScalarValue::Null(DataType::Decimal(10, 2)),
                ScalarValue::Null(DataType::Date32),
                ScalarValue::Null(DataType::TimestampMicros),
            ],
            vec![int(Some(4)), amount(-1), day(1), at(DAY_MICROS)],
        ],
    );
}

impl Suite {
    fn new() -> Self {
        let configs = [
            ExecutionConfig::default().with_num_drivers(1),
            ExecutionConfig {
                batch_size: 2,
                ..ExecutionConfig::default().with_num_drivers(4)
            },
        ];
        let contexts = configs
            .into_iter()
            .map(|config| {
                let mut ctx = SessionContext::with_config(config);
                register_tables(&mut ctx);
                ctx
            })
            .collect();
        Self {
            contexts,
            failures: Vec::new(),
            checked: 0,
        }
    }

    fn oracle(&self, sql: &str) -> QueryOutcome {
        let ctx = &self.contexts[0];
        let query = ctx
            .fixture_query(sql)
            .unwrap_or_else(|error| panic!("binding failed for {sql}: {error:?}"));
        eval_oracle(query.logical_plan(), ctx).map_err(|e| (e.code, format!("{e:?}")))
    }

    fn compare(&mut self, sql: &str, expected: &QueryOutcome, sorted: bool) {
        self.checked += 1;
        for ctx in &self.contexts {
            let query = ctx.fixture_query(sql).unwrap();
            let ordered = !sorted && plan_is_ordered(query.logical_plan());
            let actual = query.execute_outcome();
            if let Err(error) = check_refines(expected, &actual, ordered) {
                let plan = ctx
                    .fixture_query(sql)
                    .and_then(|q| q.optimized_plan())
                    .map_or_else(|e| format!("{e:?}"), |p| p.to_string());
                self.failures.push(format!(
                    "{} drivers: {sql}\n  {error}\n  optimized plan:\n{plan}",
                    ctx.config().num_drivers
                ));
                return;
            }
        }
    }

    /// Compares the engine with the interpreter on the same query.
    fn same(&mut self, sql: &str) {
        let expected = self.oracle(sql);
        self.compare(sql, &expected, false);
    }

    fn succeeds(&mut self, sql: &str) {
        let expected = self.oracle(sql);
        assert!(expected.is_ok(), "{sql}: {expected:?}");
        self.compare(sql, &expected, false);
    }

    /// Compares the engine on `sql` with the interpreter on an equivalent
    /// `reference` query whose evaluation does not depend on short-circuiting.
    fn equiv(&mut self, sql: &str, reference: &str) {
        let expected = self.oracle(reference);
        self.compare(sql, &expected, true);
    }

    /// Requires the engine to return one of the `allowed` single-column results,
    /// for queries whose answer depends on which equal value represents a group.
    fn one_of(&mut self, sql: &str, allowed: &[&[&str]]) {
        self.checked += 1;
        for ctx in &self.contexts {
            let actual = ctx
                .fixture_query(sql)
                .unwrap()
                .execute_outcome()
                .map(normalize_rows);
            let matches = |rows: &&[&str]| {
                actual == Ok(rows.iter().map(|value| vec![(*value).to_owned()]).collect())
            };
            if !allowed.iter().any(matches) {
                self.failures.push(format!(
                    "{} drivers: {sql}\n  allowed: {allowed:?}\n  actual:  {actual:?}",
                    ctx.config().num_drivers
                ));
                return;
            }
        }
    }

    /// Requires the engine to fail on `sql`, as the interpreter does.
    fn fails(&mut self, sql: &str) {
        let expected = self.oracle(sql);
        assert!(
            expected.is_err(),
            "the interpreter should reject {sql}, got {expected:?}"
        );
        self.compare(sql, &expected, false);
    }

    fn finish(self, minimum: usize) {
        assert!(
            self.checked >= minimum,
            "expected at least {minimum} queries, ran {}",
            self.checked
        );
        assert!(
            self.failures.is_empty(),
            "{} of {} queries disagree with the interpreter:\n\n{}",
            self.failures.len(),
            self.checked,
            self.failures.join("\n\n")
        );
    }
}

#[test]
fn outer_join_predicates_keep_null_padded_rows() {
    let mut s = Suite::new();
    let join = "SELECT l.k, l.v, r.k AS rk, r.w FROM l LEFT JOIN r ON l.k = r.k";
    for predicate in [
        "r.k IS NULL",
        "r.w IS NULL",
        "COALESCE(r.w, 0) = 0",
        "COALESCE(r.w, l.v) > 5",
        "CASE WHEN r.w IS NULL THEN 1 ELSE 0 END = 1",
        "CASE WHEN r.w > 50 THEN FALSE ELSE TRUE END",
        "r.w IS NOT DISTINCT FROM NULL",
        "r.w IS DISTINCT FROM 100",
        "NOT (r.w = 100)",
        "NOT (r.w IS NOT NULL)",
        "r.w > 10 OR l.v > 5",
        "r.w > 10 OR r.w IS NULL",
        "(r.w = 0) IS NULL",
        "r.w IN (0, 100) OR l.k IS NULL",
        "r.k IS NULL AND l.v = 0",
        "r.w + 1 IS NULL",
        "l.k = 1 OR r.k = 2",
        "CASE WHEN r.k IS NULL THEN l.v ELSE r.w END > 0",
        "NOT (r.w IS NULL OR r.w = 100)",
    ] {
        s.same(&format!("{join} WHERE {predicate}"));
    }
    s.same("SELECT l.k, r.k AS rk FROM l RIGHT JOIN r ON l.k = r.k WHERE l.v IS NULL");
    s.same("SELECT l.k, r.k AS rk FROM l RIGHT JOIN r ON l.k = r.k WHERE COALESCE(l.v, -5) < 0");
    s.same("SELECT l.k, r.k AS rk FROM l FULL JOIN r ON l.k = r.k WHERE COALESCE(l.k, r.k) > 1");
    s.same(
        "SELECT l.k, r.k AS rk FROM l FULL JOIN r ON l.k = r.k WHERE l.k IS NULL OR r.k IS NULL",
    );
    s.same("SELECT l.k, r.k AS rk FROM l FULL JOIN r ON l.k = r.k WHERE l.v > 0");
    s.same(
        "SELECT l.k, r.k AS rk FROM l FULL JOIN r ON l.k = r.k WHERE l.v + r.w > 0 OR l.k IS NULL",
    );
    s.same(
        "SELECT a.k, b.v FROM (SELECT * FROM l WHERE k > 2) a LEFT JOIN l b
         ON a.k = b.k AND b.v IS NULL",
    );
    s.same("SELECT l.k, r.w FROM l LEFT JOIN r ON l.k = r.k JOIN e ON e.k = r.w");
    s.same(
        "SELECT a.k, r.w FROM l a JOIN l b ON a.k = b.k AND a.k = 2
         LEFT JOIN r ON r.k = b.k AND r.k = 2",
    );
    s.fails("SELECT l.k FROM l LEFT JOIN r ON l.k = r.k AND 100 / r.w > 1 WHERE r.k IS NULL");
    s.same("SELECT l.k, r.k AS rk, r.w FROM l FULL JOIN r ON l.k = r.k AND r.w > 10 AND l.v > 0");
    s.same("SELECT l.k, r.k AS rk, r.w FROM l LEFT JOIN r ON l.k = r.k AND l.v > 5");
    s.same("SELECT l.k, r.k AS rk, r.w FROM l LEFT JOIN r ON l.k = r.k AND r.w IS NULL");
    s.same("SELECT l.k, r.k AS rk FROM l LEFT JOIN r ON l.k = r.k AND l.k = 1 WHERE l.k > 0");
    s.same(
        "SELECT l.k, r.k AS rk, e.k AS ek FROM l LEFT JOIN r ON l.k = r.k
         LEFT JOIN e ON e.k = r.k WHERE e.v IS NULL",
    );
    s.same(
        "SELECT l.k, r.k AS rk, r2.w FROM l LEFT JOIN r ON l.k = r.k
         JOIN r r2 ON r2.k = l.k WHERE r.w IS NULL",
    );
    s.same(
        "SELECT q.k, q.c FROM (SELECT l.k, COUNT(r.w) AS c FROM l LEFT JOIN r ON l.k = r.k
         GROUP BY l.k) q WHERE q.c = 0",
    );
    s.same(
        "SELECT l.k, r.k AS rk FROM l LEFT JOIN (SELECT k, COALESCE(w, -1) AS w FROM r) r
         ON l.k = r.k WHERE r.w IS NULL",
    );
    s.same(
        "SELECT l.k, x.one FROM l LEFT JOIN (SELECT k, 1 AS one FROM r) x ON l.k = x.k
         WHERE x.one IS NULL",
    );
    s.finish(30);
}

#[test]
fn fallible_predicates_see_only_rows_the_query_evaluates() {
    let mut s = Suite::new();
    // `l.s = 'x'` belongs to `l.k = 8`, which no join or subquery below keeps.
    s.same("SELECT l.k FROM l JOIN r ON l.k = r.k WHERE CAST(l.s AS BIGINT) > 0");
    s.same("SELECT l.k FROM l CROSS JOIN e WHERE CAST(l.s AS BIGINT) > 0");
    s.same("SELECT l.k FROM l, e WHERE e.k = l.k AND CAST(l.s AS BIGINT) > 0");
    // `l.k = 8` yields UNKNOWN under `l.k IN (SELECT k FROM r)` because `r.k` contains NULL;
    // under one-way refinement `LeftSemi` drops UNKNOWN rows before evaluating `CAST(l.s AS
    // BIGINT)`.
    s.equiv(
        "SELECT l.k FROM l WHERE l.k IN (SELECT k FROM r) AND CAST(l.s AS BIGINT) > 0",
        "SELECT l.k FROM l WHERE l.k IN (SELECT k FROM r WHERE k IS NOT NULL) AND CAST(l.s AS BIGINT) > 0",
    );
    s.same("SELECT l.k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k) AND 10 / l.v > 0");
    s.same("SELECT l.k FROM l WHERE l.k NOT IN (SELECT k FROM r WHERE k IS NOT NULL) AND 10 / l.v >= 0");
    s.same("SELECT q.k FROM (SELECT k, s FROM l ORDER BY k NULLS LAST LIMIT 1) q WHERE CAST(q.s AS BIGINT) > 0");
    s.same("SELECT q.k FROM (SELECT k, s FROM l WHERE k < 3) q WHERE CAST(q.s AS BIGINT) >= 0");
    s.same("SELECT k FROM (SELECT k FROM l WHERE k < 8 UNION ALL SELECT k FROM e) u WHERE CAST(k AS VARCHAR) = '1'");
    s.same(
        "SELECT q.v, q.c FROM (SELECT v, COUNT(*) AS c FROM l WHERE v <> 0 GROUP BY v) q
         WHERE 100 / q.v > 1",
    );
    s.fails("SELECT l.k FROM l WHERE 10 / l.v > 0");
    s.fails("SELECT l.k FROM l JOIN r ON l.k = r.k WHERE 100 / r.w > 0");
    s.fails("SELECT l.k, r.w FROM l LEFT JOIN r ON l.k = r.k AND 100 / r.w > 1");
    s.equiv(
        "SELECT COUNT(*) FROM (SELECT 10 / v AS q FROM l) t",
        "SELECT COUNT(*) FROM l",
    );
    s.equiv(
        "SELECT COUNT(*) FROM (SELECT k, 10 / v AS q FROM l) t WHERE k IS NOT NULL",
        "SELECT COUNT(*) FROM l WHERE k IS NOT NULL",
    );
    s.equiv(
        "SELECT k FROM (SELECT k, CAST(s AS BIGINT) AS n FROM l) t",
        "SELECT k FROM l",
    );
    s.equiv(
        "SELECT q.k FROM (SELECT k, SUM(k * 1024) AS t FROM l GROUP BY k) q",
        "SELECT k FROM l GROUP BY k",
    );
    s.equiv(
        "SELECT COUNT(*) FROM (SELECT SUM(10 / v) AS t FROM l) q",
        "SELECT COUNT(*) FROM (SELECT COUNT(*) AS t FROM l) q",
    );
    s.equiv(
        "SELECT k FROM (SELECT k, SUM(k * 1024) OVER (PARTITION BY v) AS t FROM l) q",
        "SELECT k FROM l",
    );
    s.equiv(
        "SELECT k FROM (SELECT k, ROW_NUMBER() OVER (ORDER BY 10 / v) AS n FROM l) q",
        "SELECT k FROM l",
    );
    s.same("SELECT k FROM (SELECT k, ROW_NUMBER() OVER (ORDER BY v) AS n, MAX(f) OVER () AS m FROM l) q");
    s.same("SELECT k FROM (SELECT k, 10 / v AS q FROM l WHERE v <> 0) t");
    s.same("SELECT COUNT(*) FROM (SELECT k, SUM(v) AS t, MAX(10 / v) AS m FROM l WHERE v <> 0 GROUP BY k) q");
    s.fails("SELECT COUNT(*) FROM l WHERE k + 9223372036854775000 > 0");
    s.fails("SELECT k FROM l WHERE k * 2048 > 0 AND k < 100");
    s.equiv(
        "SELECT l.k FROM l WHERE l.v <> 0 AND 10 / l.v > 1",
        "SELECT * FROM (VALUES (CAST(NULL AS BIGINT)), (9007199254740993)) t(k)",
    );
    s.equiv(
        "SELECT l.k FROM l JOIN r ON l.k = r.k WHERE r.w <> 0 AND 100 / r.w > 1",
        "SELECT * FROM (VALUES (5)) t(k)",
    );
    s.equiv(
        "SELECT l.k FROM l LEFT JOIN r ON l.k = r.k WHERE r.k IS NOT NULL AND CAST(l.s AS BIGINT) > 0",
        "SELECT * FROM (VALUES (1), (1), (2), (5)) t(k)",
    );
    s.equiv(
        "SELECT l.k FROM l WHERE l.k = 9 AND CAST(l.s AS BIGINT) > 0",
        "SELECT k FROM e",
    );
    s.finish(20);
}

#[test]
fn decorrelated_subqueries_match_per_row_evaluation() {
    let mut s = Suite::new();
    for scalar in [
        "COUNT(*)",
        "COUNT(r.w)",
        "COALESCE(SUM(r.w), 0)",
        "COUNT(*) + 1",
        "BOOL_OR(r.w > 10)",
        "COUNT(*) * 2 - COUNT(r.w)",
        "SUM(r.w)",
        "MAX(r.w)",
        "COUNT(DISTINCT r.w)",
        "CASE WHEN COUNT(*) = 0 THEN -1 ELSE COUNT(*) END",
    ] {
        s.same(&format!(
            "SELECT l.k, (SELECT {scalar} FROM r WHERE r.k = l.k) AS x FROM l"
        ));
    }
    s.same("SELECT l.k, (SELECT COUNT(*) FROM r WHERE r.k = l.k HAVING COUNT(*) > 0) AS x FROM l");
    s.same("SELECT l.k, (SELECT COUNT(*) FROM r WHERE r.k = l.k HAVING COUNT(*) = 0) AS x FROM l");
    s.same("SELECT l.k FROM l WHERE (SELECT COUNT(*) FROM r WHERE r.k = l.k) = 0");
    s.same("SELECT l.k FROM l WHERE (SELECT SUM(r.w) FROM r WHERE r.k = l.k) IS NULL");
    s.same("SELECT l.k, (SELECT COUNT(*) FROM r WHERE r.k IS NOT DISTINCT FROM l.k) AS x FROM l");
    s.same("SELECT l.k, (SELECT COUNT(*) FROM r WHERE r.k < l.k) AS x FROM l");
    s.same("SELECT l.k, (SELECT COUNT(*) FROM r WHERE r.k = l.k AND r.w > l.v) AS x FROM l");
    s.same(
        "SELECT l.k, (SELECT r.w FROM r WHERE r.k = l.k ORDER BY r.w DESC NULLS LAST LIMIT 1) AS x
         FROM l",
    );
    s.same("SELECT l.k, (SELECT r.w FROM r WHERE r.k = l.k AND r.w IS NOT NULL) AS x FROM l");
    s.same("SELECT l.k, (SELECT k FROM e) AS x FROM l");
    s.same("SELECT l.k FROM l WHERE l.v > (SELECT COUNT(*) FROM e)");
    s.same("SELECT l.k, (SELECT COUNT(*) FROM e WHERE e.k = l.k) AS x FROM l");
    s.fails("SELECT l.k, (SELECT r.w FROM r WHERE r.k = l.k) AS x FROM l");
    s.fails("SELECT (SELECT k FROM r) AS x");
    s.fails("SELECT l.k FROM l WHERE l.v = (SELECT r.w FROM r WHERE r.k = l.k)");
    s.same(
        "SELECT l.k, CASE WHEN l.k = 2 THEN (SELECT r.w FROM r WHERE r.k = l.k) ELSE -1 END AS x
         FROM l",
    );
    // A subquery is evaluated only when its guard selects it.
    s.same("SELECT l.k, COALESCE(l.k, (SELECT r.w FROM r WHERE r.k = l.k)) AS x FROM l");
    s.same("SELECT l.k, COALESCE(l.v, (SELECT r.w FROM r WHERE r.k = l.k AND r.w IS NOT NULL)) AS x FROM l");
    s.same("SELECT l.k, CASE WHEN l.v > 0 THEN -1 ELSE (SELECT r.w FROM r WHERE r.k = l.k) END AS x FROM l");
    s.same("SELECT SUM((SELECT r.w FROM r WHERE r.k = l.k)) FILTER (WHERE l.k <> 1) AS x FROM l");
    // Inner expressions run only for groups some outer row selects.
    s.same("SELECT l.k, (SELECT SUM(10 / (r.w - 60)) FROM r WHERE r.k = l.k) AS x FROM l");
    s.same("SELECT l.k, l.v IN (SELECT 10 / (r.w - 60) FROM r WHERE r.k = l.k) AS x FROM l");
    s.fails("SELECT l.k, (SELECT SUM(10 / r.w) FROM r WHERE r.k = l.k) AS x FROM l");
    s.same(
        "SELECT l.k, (SELECT SUM(10 / (r.w - 60)) FROM r JOIN r r2 ON r.k = r2.k AND r.k = l.k)
         AS x FROM l",
    );
    s.same(
        "SELECT l.k, (SELECT 10 / (r.w - 60) FROM r
         LEFT JOIN (SELECT k, COUNT(*) AS c FROM e GROUP BY k) g ON r.k = g.k
         WHERE r.k = l.k AND r.w IS NOT NULL) AS x FROM l",
    );
    s.same(
        "SELECT l.k, SUM((SELECT r.w FROM r WHERE r.k = l.k)) FILTER (WHERE l.k <> 1) OVER ()
         AS x FROM l",
    );
    s.same(
        "SELECT l.k, (SELECT COUNT(*) FROM r WHERE r.k = l.k AND r.w < CAST('50' AS BIGINT)) AS x
         FROM l",
    );
    // NOT IN / IN with NULLs and empty inputs.
    s.same("SELECT k FROM l WHERE k NOT IN (SELECT k FROM r)");
    s.same("SELECT k FROM l WHERE k NOT IN (SELECT k FROM r) AND v > 0");
    s.same("SELECT k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k IS NOT DISTINCT FROM l.k)");
    s.same("SELECT k FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k IS NOT DISTINCT FROM l.k)");
    s.same("SELECT l.k, l.v > ANY (SELECT r.w FROM r WHERE r.k = l.k) AS x FROM l");
    s.same("SELECT l.k, l.v <> ALL (SELECT r.w FROM r) AS x FROM l");
    s.same("SELECT l.k, l.v < ALL (SELECT r.w FROM r WHERE r.w IS NOT NULL) AS x FROM l");
    s.same("SELECT l.k, (SELECT DISTINCT r.k FROM r WHERE r.k = l.k) AS x FROM l");
    s.same(
        "SELECT l.k, (SELECT r.w FROM r WHERE r.k = l.k ORDER BY r.w DESC NULLS FIRST
         LIMIT 1 OFFSET 1) AS x FROM l",
    );
    s.same("SELECT v, SUM(k) AS t FROM l GROUP BY v HAVING SUM(k) * 4 > (SELECT SUM(k) FROM r WHERE k < 10)");
    s.same(
        "SELECT l.k, COUNT(*) AS c, COUNT(r.w) AS cw, SUM(r.w) AS sw FROM l
         LEFT JOIN r ON l.k = r.k GROUP BY l.k",
    );
    s.same("SELECT k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k LIMIT 0) OR l.v IS NULL");
    s.same(
        "SELECT k FROM l WHERE NOT EXISTS
         (SELECT COUNT(*) FROM r WHERE r.k = l.k HAVING COUNT(*) > 1)",
    );
    s.same("SELECT k FROM l WHERE k NOT IN (SELECT k FROM e)");
    s.same("SELECT k FROM l WHERE k NOT IN (SELECT k FROM r WHERE k IS NOT NULL)");
    s.same("SELECT k FROM l WHERE k IN (SELECT k FROM r)");
    s.same("SELECT k, k IN (SELECT k FROM r) AS m FROM l");
    s.same("SELECT k, k NOT IN (SELECT k FROM r WHERE k IS NOT NULL) AS m FROM l");
    s.same("SELECT k, k NOT IN (SELECT k FROM e) AS m FROM l");
    s.same("SELECT k FROM l WHERE l.v NOT IN (SELECT r.w FROM r WHERE r.k = l.k)");
    s.same("SELECT k, l.v IN (SELECT r.w FROM r WHERE r.k = l.k) AS m FROM l");
    s.same("SELECT k FROM l WHERE k IN (SELECT k FROM r) OR v IS NULL");
    s.same("SELECT k FROM l WHERE NOT (k IN (SELECT k FROM r WHERE w > 10))");
    // EXISTS with row-limiting and grouping clauses.
    s.same("SELECT k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k LIMIT 0)");
    s.same("SELECT k FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k LIMIT 0)");
    s.same("SELECT k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k OFFSET 1)");
    s.same("SELECT k FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k LIMIT 1 OFFSET 1)");
    s.same("SELECT k FROM l WHERE EXISTS (SELECT COUNT(*) FROM r WHERE r.k = l.k)");
    s.same("SELECT k FROM l WHERE NOT EXISTS (SELECT COUNT(*) FROM r WHERE r.k = l.k)");
    s.same(
        "SELECT k FROM l WHERE EXISTS (SELECT COUNT(*) FROM r WHERE r.k = l.k HAVING COUNT(*) > 1)",
    );
    s.same("SELECT k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k) OR l.v IS NULL");
    s.same("SELECT k FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k) OR l.v > 5");
    s.same("SELECT k, EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.w IS NULL) AS m FROM l");
    s.same("SELECT k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k OR r.k IS NULL)");
    s.same("SELECT k FROM l WHERE EXISTS (SELECT 1 FROM e WHERE e.k = l.k) = FALSE");
    s.same(
        "SELECT k FROM l WHERE EXISTS (SELECT DISTINCT r.w FROM r WHERE r.k = l.k
         UNION ALL SELECT v FROM e WHERE e.k = l.k)",
    );
    s.finish(50);
}

#[test]
fn membership_across_outer_joins_and_guarded_groups() {
    let mut s = Suite::new();
    for kind in ["LEFT SEMI", "LEFT ANTI"] {
        s.succeeds(&format!(
            "SELECT l.k, r.w FROM l LEFT JOIN r ON l.k = r.k
             {kind} JOIN d ON r.k = d.id AND r.w > 0"
        ));
    }
    for op in ["IN", "NOT IN", "< ANY", ">= ALL"] {
        s.succeeds(&format!(
            "SELECT l.k, d.id, l.v {op} (SELECT r.w FROM r WHERE r.k = d.id) AS m
             FROM l FULL JOIN d ON l.k = d.id"
        ));
    }
    // The zero denominator and malformed string belong to excluded groups.
    s.succeeds(
        "SELECT k, v NOT IN (SELECT 1 / MIN(w) FROM r WHERE r.k = l.k
             HAVING MIN(w) <> 0) AS m FROM l",
    );
    s.succeeds(
        "SELECT id, EXISTS (SELECT 1 FROM l WHERE l.k = d.id
             HAVING CAST(MAX(s) AS BIGINT) > 0) AS m FROM d",
    );
    s.fails("SELECT k, v IN (SELECT 1 / w FROM r WHERE r.k = l.k) AS m FROM l");
    s.fails(
        "SELECT k, EXISTS (SELECT 1 FROM l x WHERE x.k = l.k
              HAVING CAST(MAX(x.s) AS BIGINT) > 0) AS m FROM l",
    );
    s.finish(10);
}

#[test]
fn window_prefixes_and_ordered_union_pages() {
    let mut s = Suite::new();
    s.succeeds(
        "SELECT k, v, RANK() OVER (PARTITION BY k IS NULL ORDER BY v),
            ROW_NUMBER() OVER (PARTITION BY k IS NULL ORDER BY v, k),
            COUNT(*) OVER (PARTITION BY k IS NULL) FROM l",
    );
    for offset in [0, 6, 14, 15] {
        s.succeeds(&format!(
            "SELECT k, v FROM l UNION ALL SELECT k, w FROM r
             ORDER BY k NULLS FIRST, v NULLS LAST LIMIT 4 OFFSET {offset}"
        ));
    }
    s.finish(5);
}

#[test]
fn limit_distinct_and_pruning_keep_row_identity() {
    let mut s = Suite::new();
    s.same("SELECT DISTINCT v FROM l ORDER BY v NULLS FIRST LIMIT 3");
    s.same("SELECT DISTINCT v FROM l ORDER BY v DESC NULLS LAST LIMIT 2 OFFSET 1");
    s.same("SELECT v, COUNT(*) AS c FROM l GROUP BY v ORDER BY v NULLS LAST LIMIT 2 OFFSET 1");
    s.same("SELECT v, COUNT(*) AS c FROM l GROUP BY v HAVING COUNT(*) > 1 ORDER BY v LIMIT 1");
    s.same(
        "SELECT k FROM (SELECT k FROM l UNION SELECT k FROM r) u ORDER BY k NULLS FIRST LIMIT 3",
    );
    s.same(
        "SELECT k FROM (SELECT k FROM l UNION ALL SELECT k FROM r) u ORDER BY k LIMIT 3 OFFSET 2",
    );
    s.same("SELECT COUNT(*) FROM (SELECT k FROM l UNION SELECT k FROM r LIMIT 4) u");
    s.same(
        "SELECT l.k, r.w FROM l LEFT JOIN r ON l.k = r.k
         ORDER BY l.k NULLS LAST, r.w NULLS LAST LIMIT 4 OFFSET 2",
    );
    s.same("SELECT COUNT(*) FROM (SELECT l.k FROM l LEFT JOIN r ON l.k = r.k LIMIT 6) q");
    s.same("SELECT COUNT(*) FROM (SELECT l.k FROM l LEFT JOIN r ON l.k = r.k OFFSET 7) q");
    s.same("SELECT COUNT(*) FROM (SELECT r.k FROM l RIGHT JOIN r ON l.k = r.k LIMIT 3 OFFSET 5) q");
    s.same("SELECT COUNT(*) FROM (SELECT k, v FROM l LIMIT 0) q");
    s.same(
        "SELECT k, rn FROM (SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM l) t
         WHERE rn <= 1 AND k IS NULL",
    );
    s.same(
        "SELECT COUNT(*) FROM (SELECT l.k FROM l LEFT JOIN r ON l.k = r.k
         ORDER BY l.k LIMIT 3 OFFSET 2) q",
    );
    s.same("SELECT COUNT(*) FROM (SELECT k FROM l WHERE v = 0 LIMIT 1) q");
    s.same("SELECT COUNT(*) FROM (SELECT k FROM l WHERE v = 0 LIMIT 5) q");
    s.same("SELECT COUNT(*) FROM (SELECT k FROM l WHERE v = 0 LIMIT 5 OFFSET 1) q");
    s.same("SELECT COUNT(*) FROM (SELECT DISTINCT f FROM l) q");
    s.same("SELECT COUNT(DISTINCT f), COUNT(f), COUNT(*) FROM l");
    s.same("SELECT COUNT(*) FROM (SELECT DISTINCT v, v + 0 FROM l) q");
    s.same("SELECT COUNT(*) FROM (SELECT v FROM l GROUP BY v, k) q");
    s.same("SELECT k, f FROM l ORDER BY f NULLS FIRST, k");
    s.same("SELECT k, f FROM l ORDER BY f DESC NULLS LAST, k LIMIT 4");
    s.same("SELECT k FROM l ORDER BY k LIMIT 2 OFFSET 7");
    s.same(
        "SELECT k FROM (SELECT k, ROW_NUMBER() OVER (ORDER BY k NULLS FIRST) AS rn FROM l) t
         WHERE rn <= 3",
    );
    s.same(
        "SELECT k, v FROM l QUALIFY ROW_NUMBER() OVER (PARTITION BY v ORDER BY k NULLS LAST) = 1",
    );
    s.same(
        "SELECT k, rk FROM (SELECT k, RANK() OVER (ORDER BY v NULLS LAST) AS rk FROM l) t
         WHERE rk <= 2 AND k IS NOT NULL",
    );
    s.same(
        "SELECT v, n FROM (SELECT v, COUNT(*) OVER (PARTITION BY v) AS n FROM l) t
         WHERE v = 0 LIMIT 5",
    );
    s.same("SELECT COUNT(*) FROM (SELECT DISTINCT l.k FROM l JOIN r ON l.k = r.k) q");
    s.same("SELECT COUNT(*) FROM (SELECT l.k FROM l JOIN r ON l.k = r.k) q");
    s.same("SELECT COUNT(*) FROM (SELECT r.k FROM l LEFT JOIN r ON l.k = r.k) q");
    s.same("SELECT COUNT(*) FROM (SELECT l.k FROM l LEFT JOIN (SELECT DISTINCT k FROM r) r ON l.k = r.k) q");
    s.same("SELECT k FROM (SELECT k FROM l ORDER BY k NULLS FIRST) q ORDER BY k NULLS LAST");
    s.same("SELECT k FROM (SELECT k FROM l ORDER BY k DESC NULLS LAST) q ORDER BY k NULLS FIRST");
    s.same("SELECT k, f FROM (SELECT k, f FROM l ORDER BY f, k) q ORDER BY f DESC, k LIMIT 3");
    s.same("SELECT COUNT(*) FROM (SELECT DISTINCT f FROM (SELECT f FROM l GROUP BY f) q) t");
    s.same("SELECT COUNT(*) FROM (SELECT DISTINCT k, v FROM (SELECT k, MAX(v) AS v FROM l GROUP BY k) q) t");
    // -0.0 and 0.0 form one group, so a filter that tells them apart must stay above it.
    // The group's representative is either zero, but its count is always two.
    for zero in ["'-0'", "'0'"] {
        s.one_of(
            &format!(
                "SELECT c FROM (SELECT f, COUNT(*) AS c FROM l GROUP BY f) q
                 WHERE CAST(f AS VARCHAR) = {zero}"
            ),
            &[&[], &["2"]],
        );
        s.one_of(
            &format!("SELECT COUNT(*) FROM l GROUP BY f HAVING CAST(f AS VARCHAR) = {zero}"),
            &[&[], &["2"]],
        );
    }
    s.same("SELECT COUNT(*) AS c FROM l GROUP BY f HAVING f = 0");
    s.same("SELECT f, COUNT(*) AS c FROM l GROUP BY f HAVING f > 1 OR f IS NULL");
    s.one_of(
        "SELECT n FROM (SELECT f, COUNT(*) OVER (PARTITION BY f) AS n FROM l) t
         WHERE CAST(f AS VARCHAR) = '-0'",
        &[&["2"]],
    );
    s.one_of(
        "SELECT COUNT(*) FROM (SELECT DISTINCT f FROM l) t WHERE CAST(f AS VARCHAR) = '-0'",
        &[&["0"], &["1"]],
    );
    s.same("SELECT COUNT(*) FROM (SELECT f FROM l UNION ALL SELECT g FROM r) t WHERE CAST(f AS VARCHAR) = '0'");
    // Unreferenced non-volatile fallible outputs prune under one-way algebraic refinement.
    s.equiv(
        "WITH c AS (SELECT k, 10 / v AS q FROM l) SELECT k FROM c",
        "SELECT k FROM l",
    );
    for (source, ok) in [("l WHERE v <> 0", true), ("l", false)] {
        for ((consumer, reference), shared) in [
            (
                "SELECT k, 10 / v AS q FROM c",
                "SELECT a.k FROM l a JOIN l b ON a.k = b.k",
            ),
            (
                "SELECT k, SUM(10 / v) AS q FROM c GROUP BY k",
                "SELECT a.k FROM (SELECT k FROM l GROUP BY k) a JOIN l b ON a.k = b.k",
            ),
        ]
        .into_iter()
        .flat_map(|pair| [(pair, ""), (pair, "MATERIALIZED ")])
        {
            let sql = format!(
                "WITH c AS {shared}(SELECT k, v FROM {source}) SELECT a.k FROM ({consumer}) a
                 JOIN (SELECT k FROM c) b ON a.k = b.k"
            );
            if ok {
                s.same(&sql);
            } else {
                s.equiv(&sql, reference);
            }
        }
    }
    s.equiv(
        "WITH c AS (SELECT k, 10 / v AS q FROM l) SELECT a.k FROM c a JOIN c b ON a.k = b.k",
        "SELECT a.k FROM l a JOIN l b ON a.k = b.k",
    );
    s.same("SELECT k FROM l INTERSECT SELECT k FROM r");
    s.same("SELECT k FROM l EXCEPT SELECT k FROM r");
    s.same("SELECT COUNT(*) FROM (SELECT k FROM r EXCEPT ALL SELECT k FROM l) q");
    s.finish(30);
}

#[test]
fn folding_respects_nulls_nan_and_short_circuit() {
    let mut s = Suite::new();
    for predicate in [
        "k = k",
        "f = f",
        "v <> v",
        "f <> f",
        "v > 3 OR NOT (v > 3)",
        "v = v OR v IS NULL",
        "v * 0 = 0",
        "v - v = 0",
        "NOT (v IS DISTINCT FROM 0)",
        "v IN (0, NULL)",
        "v NOT IN (0, NULL)",
        "k BETWEEN 3 AND 1",
        "k NOT BETWEEN 3 AND 1",
        "f BETWEEN CAST('-Infinity' AS DOUBLE) AND CAST('Infinity' AS DOUBLE)",
        "f > 1 AND f < 3 OR f BETWEEN 2 AND 5",
        "f = 0.0",
        "f = -0.0",
        "f IN (0.0, 2.5)",
        "f > CAST('NaN' AS DOUBLE)",
        "f >= CAST('NaN' AS DOUBLE)",
        "f < CAST('NaN' AS DOUBLE)",
        "k > 9223372036854775806 OR k < -9223372036854775807",
        "k BETWEEN 1 AND 2 OR k BETWEEN 3 AND 4",
        "k >= 1 AND k <= 2 OR k BETWEEN 2 AND 4",
        "(k > 2 AND k < 5) OR (k > 4 AND k < 9)",
        "v + 0 = v",
        "v * 1 = v",
        "f + 0 = f",
        "COALESCE(v, v) IS NULL",
        "NULLIF(v, 0) IS NULL",
        "CASE WHEN v = 0 THEN NULL ELSE 10 / v END > 1",
        "k IN (1, 2) AND k IN (2, 3)",
        "k = 1 AND k = 2",
        "k = 1 OR k = 2 OR k IS NULL",
        "(k = 1 AND v = 10) OR (k = 1 AND v IS NULL)",
    ] {
        s.same(&format!("SELECT k FROM l WHERE {predicate}"));
    }
    for predicate in [
        "amt = 1.5",
        "amt = CAST(1.50 AS DECIMAL(5, 3))",
        "amt BETWEEN 1.499 AND 1.501",
        "amt IN (1.5, 2.250)",
        "amt > 1.5 AND amt < 2.26",
        "amt = CAST(1.5 AS DOUBLE)",
        "amt < 0.001",
        "dt = ts",
        "dt < ts",
        "ts BETWEEN dt AND dt + 1",
        "dt = DATE '2024-01-02'",
        "ts = TIMESTAMP '2024-01-02 00:00:00'",
    ] {
        s.same(&format!("SELECT id FROM d WHERE {predicate}"));
    }
    s.same("SELECT CASE WHEN false THEN 1 / 0 ELSE 1 END AS x");
    s.same("SELECT COALESCE(CAST(1 AS DOUBLE), 1 / 0) AS x");
    s.same("SELECT k, CASE WHEN v = 0 THEN NULL ELSE 10 / v END AS x FROM l");
    s.same("SELECT k, COALESCE(v, CAST(1 / 0 AS BIGINT)) AS x FROM l WHERE v IS NOT NULL");
    s.same("SELECT k, -0.0 = 0.0 AS z, f + 0 AS g FROM l");
    s.fails("SELECT 1 / 0 AS x");
    s.fails("SELECT k, COALESCE(v, CAST(1 / 0 AS BIGINT)) AS x FROM l");
    s.equiv(
        "SELECT 1 AS x WHERE FALSE AND (1 / 0 = 1)",
        "SELECT k FROM e",
    );
    s.equiv("SELECT 1 AS x WHERE TRUE OR (1 / 0 = 1)", "SELECT 1 AS x");
    s.equiv(
        "SELECT k FROM l WHERE FALSE AND 10 / v > 0",
        "SELECT k FROM e",
    );
    s.equiv(
        "SELECT k FROM l WHERE (k = 1 AND 10 / v > 0) OR (k = 1 AND v IS NULL)",
        "SELECT * FROM (VALUES (1)) t(k)",
    );
    s.equiv(
        "SELECT k FROM l WHERE v IS NULL OR v = 0 OR 10 / v > 1",
        "SELECT * FROM (VALUES (8), (3), (4), (CAST(NULL AS BIGINT)), (9007199254740993)) t(k)",
    );
    s.equiv(
        "SELECT k FROM l WHERE k IS NOT NULL AND v <> 0 AND 10 / v = 10",
        "SELECT * FROM (VALUES (9007199254740993)) t(k)",
    );
    s.finish(50);
}

#[test]
fn equivalences_respect_types_and_join_boundaries() {
    let mut s = Suite::new();
    s.same("SELECT l.k, r.k AS rk FROM l JOIN r ON l.k = r.k WHERE l.k = 9007199254740993");
    s.same("SELECT l.k, r.g FROM l JOIN r ON l.k = r.g");
    s.same("SELECT l.k, r.g FROM l JOIN r ON l.k = r.g WHERE l.k = 9007199254740993");
    s.same("SELECT l.k, r.k AS rk FROM l, r WHERE l.k = r.g AND r.g = r.k");
    s.same("SELECT l.k, r.k AS rk FROM l, r WHERE r.g = l.k AND r.k = r.g");
    s.same(
        "SELECT l.k, r.k AS rk, r2.k AS r2k FROM l JOIN r ON l.k = r.g
         JOIN r r2 ON r.g = r2.k",
    );
    s.same(
        "SELECT l.k, r.k AS rk, r2.k AS r2k FROM l, r, r r2
         WHERE l.k = r.g AND r.g = r2.g AND r2.k = 9007199254740992",
    );
    s.same("SELECT l.k, r.k AS rk FROM l JOIN r ON CAST(l.k AS DOUBLE) = r.g AND r.k = l.k");
    s.same("SELECT a.id, b.id AS bid FROM d a JOIN d b ON a.dt = b.ts");
    s.same("SELECT a.id, b.id AS bid, c.id AS cid FROM d a, d b, d c WHERE a.dt = b.ts AND b.ts = c.dt");
    s.same("SELECT a.id, b.id AS bid, c.id AS cid FROM d a, d b, d c WHERE a.ts = b.dt AND b.dt = c.ts");
    s.same("SELECT a.id, b.id AS bid FROM d a, d b WHERE a.dt = b.ts AND a.dt = DATE '2024-01-02'");
    s.same("SELECT d.id, l.k FROM d, l, r WHERE d.amt = r.g AND r.g = l.f");
    s.same("SELECT d.id, r.k FROM d JOIN r ON d.amt = r.g WHERE r.g = 1.5");
    s.same("SELECT l.k, r.k AS rk FROM l JOIN r ON l.f = r.g");
    s.same("SELECT l.k, r.k AS rk FROM l JOIN r ON l.f = r.g WHERE l.f = 0.0");
    s.same("SELECT l.k, r.k AS rk FROM l JOIN r ON l.f = r.g WHERE r.g <> r.g");
    s.same("SELECT l.k, r.k AS rk FROM l LEFT JOIN r ON l.k = r.k WHERE l.k = 1");
    s.same("SELECT l.k, r.k AS rk FROM l LEFT JOIN r ON l.k = r.k WHERE r.k = 1");
    s.same("SELECT l.k, r.k AS rk FROM l LEFT JOIN r ON l.k = r.k AND l.k = 1");
    s.same("SELECT l.k, r.k AS rk FROM l LEFT JOIN r ON l.k = r.k WHERE COALESCE(r.k, l.k) = 1");
    s.same("SELECT l.k, r.k AS rk FROM l FULL JOIN r ON l.k = r.k WHERE l.k = 1 OR r.k = 6");
    s.same("SELECT l.k, r.k AS rk FROM l RIGHT JOIN r ON l.k = r.k WHERE r.k = l.k OR l.k IS NULL");
    s.same("SELECT COUNT(*), COUNT(l.k), COUNT(r.k) FROM l FULL JOIN r ON l.k = r.k");
    s.same("SELECT COUNT(*), COUNT(r.k) FROM l LEFT JOIN r ON l.k = r.k AND r.w > 50");
    s.same("SELECT l.k, r.w FROM l JOIN r ON l.k IS NOT DISTINCT FROM r.k WHERE l.k IS NULL");
    s.same("SELECT l.k, r.w FROM l JOIN r ON l.k IS NOT DISTINCT FROM r.k WHERE r.k = 1");
    s.same("SELECT l.k, r.w FROM l LEFT JOIN r ON l.k IS NOT DISTINCT FROM r.k WHERE r.w IS NULL");
    s.same("SELECT l.k FROM l WHERE l.k IN (SELECT r.k FROM r) AND l.k IS NULL");
    s.same(
        "SELECT l.k, r.k AS rk, r2.w FROM l JOIN r ON l.k = r.k
         LEFT JOIN r r2 ON r2.k = r.k AND r2.w > 0 WHERE l.k < 6",
    );
    s.same(
        "SELECT l.k, x.k AS xk FROM l LEFT JOIN (SELECT r.k FROM r JOIN e ON r.k = e.k) x
         ON l.k = x.k",
    );
    s.same(
        "SELECT q.k, q.n FROM (SELECT l.k, COUNT(r.k) AS n FROM l LEFT JOIN r ON l.k = r.k
         GROUP BY l.k ORDER BY l.k NULLS LAST LIMIT 3) q",
    );
    s.finish(30);
}

#[test]
fn deterministic_errors_and_unknown_guards() {
    let mut suite = Suite::new();
    for &(sql, code) in REFINEMENT_ERROR_QUERIES {
        let expected = suite.oracle(sql);
        let (actual, message) = expected.as_ref().unwrap_err();
        assert_eq!(*actual, code, "{sql}: {message}");
        if code == ErrorCode::InvalidSql {
            assert!(message.contains("Scalar subquery returned more than one row"));
            assert!(
                check_refines(&expected, &Err((code, "planning failed".into())), false).is_err()
            );
        }
        assert!(check_refines(&expected, &Ok(vec![]), false).is_err());
        assert!(
            check_refines(&expected, &Err((ErrorCode::Internal, String::new())), false).is_err()
        );
        suite.compare(sql, &expected, false);
    }
    suite.succeeds("SELECT FALSE AND 1 DIV x = 1 FROM (VALUES (0)) t(x)");
    suite.finish(REFINEMENT_ERROR_QUERIES.len() + 1);
}

#[test]
fn refinement_preserves_typed_rows_and_multiplicity() {
    let rows = |a, b| Ok(vec![vec![a], vec![b]]);
    let nan = float(Some(f64::NAN));
    let negative = float(Some(-0.0));
    let expected = rows(nan.clone(), negative.clone());
    let swapped = rows(negative.clone(), nan.clone());
    check_refines(&expected, &swapped, false).unwrap();
    assert!(check_refines(&expected, &swapped, true).is_err());
    for other in [nan.clone(), float(Some(0.0)), int(Some(0)), float(None)] {
        assert!(check_refines(&expected, &rows(nan.clone(), other), false).is_err());
    }
    assert!(
        check_refines(
            &rows(int(None), int(None)),
            &rows(float(None), float(None)),
            false
        )
        .is_err()
    );
}
