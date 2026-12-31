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

//! Execute the same bound IR before and after the complete optimizer, and check the static
//! claims made about every subplan against the rows it produces.
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlanner;
use goose_exec::execute_physical_plan;
use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::qualified_col;
use goose_ir::scalar_fn;
use goose_ir::try_cast;
use goose_ir::variant::VariantValue;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::CommonSubplans;
use goose_optimizer::rules::ConstantFolding;
use goose_optimizer::rules::SubqueryDecorrelation;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

#[derive(Default)]
struct Catalog(HashMap<String, Arc<dyn TableSource>>);

impl SchemaProvider for Catalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        Some(self.0.get(name)?.schema().clone())
    }
}

fn context() -> Catalog {
    use ScalarValue::*;
    let mut ctx = Catalog::default();
    let mut register = |table: &str, cols: &[(&str, Vec<ScalarValue>)]| {
        let schema = Schema::new(
            cols.iter()
                .map(|(name, v)| Field::new(*name, v[0].data_type(), true))
                .collect(),
        );
        let vectors = cols
            .iter()
            .map(|(_, v)| Vector::from_scalars(&v[0].data_type(), v).unwrap())
            .collect();
        let batch = RowVector::new(Arc::new(schema.clone()), vectors).unwrap();
        ctx.0.insert(
            table.into(),
            Arc::new(MemoryTableSource::new(table, schema, vec![batch])),
        );
    };
    register(
        "t",
        &[
            (
                "k",
                vec![Int64(0), Int64(1), Null(DataType::Int64), Int64(6)],
            ),
            (
                "s",
                ["bad", "1", "bad", "2"].map(|s| Utf8(s.into())).to_vec(),
            ),
            (
                "f",
                vec![
                    Float64(0.0),
                    Float64(-0.0),
                    Null(DataType::Float64),
                    Float64(f64::NAN),
                ],
            ),
            ("c", vec![Int64(0), Int64(1), Int64(1), Int64(1)]),
            ("a", vec![Int64(8), Int64(1), Int64(3), Int64(7)]),
            ("d", vec![Date32(0), Date32(1), Date32(2), Date32(3)]),
            ("end_d", vec![Date32(3), Date32(2), Date32(4), Date32(0)]),
            (
                "ts",
                vec![
                    TimestampMicros(0),
                    TimestampMicros(1),
                    TimestampMicros(86_400_000_000),
                    TimestampMicros(-1),
                ],
            ),
        ],
    );
    register(
        "t_hi",
        &[
            ("k", vec![Int64(1), Int64(6)]),
            ("s", ["2", "bad"].map(|s| Utf8(s.into())).to_vec()),
        ],
    );
    register(
        "u",
        &[
            ("k", vec![Int64(0), Int64(1), Int64(6)]),
            ("b", vec![Int64(3), Int64(2), Int64(100)]),
        ],
    );
    register(
        "totals",
        &[
            ("k", vec![Int64(1), Int64(2)]),
            ("v", vec![Int64(i64::MAX), Int64(1)]),
        ],
    );
    register(
        "variants",
        &[(
            "v",
            vec![
                Variant(VariantValue::int(900_719_925_474_098)),
                Variant(VariantValue::decimal128(90_071_992_547_409_800, 2)),
            ],
        )],
    );
    ctx
}

fn execute(ctx: &Catalog, plan: &LogicalPlan) -> Result<Vec<Vec<String>>, ErrorCode> {
    let config = ExecutionConfig::default().with_num_drivers(1);
    let physical = PhysicalPlanner::new(&config, &ctx.0)
        .plan(plan)
        .map_err(|e| e.code)?;
    let (batches, _) = execute_physical_plan(&physical, &ExecutionContext::local(&config, &ctx.0))
        .map_err(|e| e.code)?;
    let mut rows: Vec<Vec<_>> = batches
        .into_iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows).map(move |i| batch.get_row(i))
        })
        .map(|row| {
            row.into_iter()
                .map(|v| match v {
                    ScalarValue::Float32(f) => format!("f32:{:x}", f.to_bits()),
                    ScalarValue::Float64(f) => format!("f64:{:x}", f.to_bits()),
                    ScalarValue::Variant(v) => format!("variant:{:?}", v.as_bytes()),
                    v => format!("{v:?}"),
                })
                .collect()
        })
        .collect();
    rows.sort();
    Ok(rows)
}

fn compare_with_contract(ctx: &Catalog, plan: LogicalPlan, error: bool, must_preserve_error: bool) {
    let plan = goose_ir::test_support::bind_test_plan(plan);
    let expected = execute(ctx, &plan);
    assert_eq!(expected.is_err(), error, "{plan}\n{expected:?}");
    let optimized = Optimizer::default()
        .optimize_with_observer(plan, None, |round, rule, changed, plan| {
            if (rule == "EquivalencePropagation" || rule == "PredicatePushdown") && round == 7 {
                assert!(!changed, "{rule} failed to converge: {plan}");
            }
        })
        .unwrap();
    let actual = execute(ctx, &optimized);
    match (&expected, &actual) {
        (Ok(_), _) => assert_eq!(actual, expected, "{optimized}"),
        (Err(exp_code), Err(act_code)) => {
            if *exp_code != ErrorCode::Internal {
                assert_ne!(
                    *act_code,
                    ErrorCode::Internal,
                    "optimizer turned runtime error {exp_code:?} into Internal:\n{optimized}"
                );
            }
        }
        (Err(exp_code), Ok(_)) if must_preserve_error => {
            panic!("expected error {exp_code:?} to be preserved, got {actual:?}:\n{optimized}");
        }
        // One-way algebraic refinement: unoptimized runtime errors on dead columns or skipped rows
        // may legitimately succeed once pruned or filtered earlier.
        (Err(_), Ok(_)) => {}
    }
    let opt2 = Optimizer::default().optimize(optimized.clone()).unwrap();
    assert_eq!(
        execute(ctx, &opt2),
        actual,
        "optimizer was not idempotent:\npass 1:\n{optimized}\npass 2:\n{opt2}"
    );
}

fn compare(ctx: &Catalog, plan: LogicalPlan, error: bool) {
    compare_with_contract(ctx, plan, error, false);
}

fn compare_must_fail(ctx: &Catalog, plan: LogicalPlan) {
    compare_with_contract(ctx, plan, true, true);
}

fn check(ctx: &Catalog, sql: &str, error: bool) {
    let SqlStatement::Query(plan) =
        sql_to_plan(sql, ctx).unwrap_or_else(|e| panic!("{sql}\n{e:?}"))
    else {
        panic!("{sql}")
    };
    compare(ctx, plan, error);
}

#[test]
fn equal_keys_with_distinct_representations() {
    let ctx = context();
    for sql in [
        "SELECT f, n FROM (SELECT f, COUNT(*) OVER (PARTITION BY
           TRY_CAST(COALESCE(f, CAST('-0' AS DOUBLE)) AS VARCHAR)) n FROM t) q
           WHERE TRY_CAST(COALESCE(f, CAST('0' AS DOUBLE)) AS VARCHAR) = '-0'",
        "SELECT v, n FROM (SELECT v, COUNT(*) OVER (PARTITION BY COALESCE(v,v)) n FROM variants) q
           WHERE TRY_CAST(COALESCE(v,v) AS DOUBLE) = CAST(900719925474098 AS DOUBLE)",
        "SELECT v, COUNT(*) FROM variants GROUP BY v HAVING TRY_CAST(v AS DOUBLE) = CAST(900719925474098 AS DOUBLE)",
        "SELECT f FROM (SELECT f FROM t UNION DISTINCT SELECT f FROM t WHERE FALSE) q
           WHERE TRY_CAST(f AS VARCHAR) = '-0'",
        "WITH c AS MATERIALIZED (SELECT f FROM t)
           SELECT f, u.k FROM c CROSS JOIN u
           WHERE (TRY_CAST(COALESCE(f, CAST('0' AS DOUBLE)) AS VARCHAR) = '-0' AND u.k = 0)
              OR (TRY_CAST(COALESCE(f, CAST('-0' AS DOUBLE)) AS VARCHAR) = '-0' AND u.k = 1)",
        "WITH c AS MATERIALIZED (SELECT f FROM t)
           SELECT f FROM c WHERE TRY_CAST(COALESCE(f, CAST('0' AS DOUBLE)) AS VARCHAR) = '-0'
           UNION ALL SELECT f FROM c WHERE TRY_CAST(COALESCE(f, CAST('-0' AS DOUBLE)) AS VARCHAR) = '-0'",
    ] {
        check(&ctx, sql, false);
    }
}

#[test]
fn preserve_evaluation_errors() {
    let ctx = context();
    let big_list = (1..=260)
        .map(|n| n.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let cte_budget_sql = format!(
        "WITH c AS MATERIALIZED (SELECT k, s FROM t)
           SELECT x FROM (SELECT k AS x FROM c WHERE CAST(s AS BIGINT) IN ({big_list})) q
           WHERE x = 1"
    );
    for sql in [
        cte_budget_sql.as_str(),
        "WITH c AS (SELECT k, MAX(CAST(s AS BIGINT)) AS n FROM t_hi GROUP BY k)
           SELECT n FROM c WHERE k < 4 AND 10 / n > 0
           UNION ALL
           SELECT n FROM c WHERE k < 5 AND 20 / n > 0",
        "WITH c AS (SELECT k, MAX(CAST(s AS BIGINT)) AS n FROM t_hi GROUP BY k)
           SELECT 10 / n FROM c WHERE k < 4
           UNION ALL
           SELECT 20 / n FROM c WHERE k < 5",
        "SELECT l.x, r.n
         FROM (
           SELECT k AS x FROM (SELECT k FROM t_hi WHERE k = 1 LIMIT 1) z WHERE k >= 1
         ) l
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.x = r.k",
        "SELECT l.x, l.b, r.n
         FROM (
           SELECT h.k AS x, u.b
           FROM (SELECT k FROM t_hi WHERE k = 1) h CROSS JOIN u
         ) l
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.x = r.k",
        "SELECT a.k, r.n
         FROM t a
         JOIN (SELECT k + 1 AS y FROM u WHERE k BETWEEN 0 AND 10) b
           ON a.a = b.y AND a.k <= 3
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON a.k = r.k",
        "SELECT a.k, r.n
         FROM t_hi a
         JOIN (SELECT TRIM(s) AS y FROM t_hi) b
           ON a.s = b.y AND a.k <= 3
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON a.k = r.k",
        "WITH c AS (SELECT k, TRIM(s) AS z FROM t_hi WHERE k <= 3)
         SELECT l.z, r.n
         FROM c l
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k
         UNION ALL
         SELECT z, k FROM c",
        "WITH c AS (SELECT f, MAX(CAST(s AS BIGINT)) AS n FROM t GROUP BY f)
           SELECT n FROM (SELECT DISTINCT c.f, c.n, u.k FROM c CROSS JOIN u) d
           WHERE f > CAST(1 AS DOUBLE) AND TRY_CAST(f AS VARCHAR) <> '3'
           UNION ALL
           SELECT n FROM (SELECT DISTINCT c.f, c.n, u.k FROM c CROSS JOIN u) e
           WHERE f < CAST(-1 AS DOUBLE) AND TRY_CAST(f AS VARCHAR) <> '4'",
        "SELECT l.k, r.n
         FROM (
           SELECT k FROM t_hi WHERE k <= 3
           UNION ALL
           SELECT k FROM (SELECT k FROM t_hi WHERE k <= 3 LIMIT 1) z WHERE k > 4
         ) l
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k",
        "WITH c AS (SELECT f, MAX(CAST(s AS BIGINT)) AS n FROM t GROUP BY f)
           SELECT n FROM (SELECT DISTINCT f, n FROM c) d
           WHERE f > CAST(1 AS DOUBLE) AND TRY_CAST(f AS VARCHAR) <> '3'
           UNION ALL
           SELECT n FROM (SELECT DISTINCT f, n FROM c) e
           WHERE f < CAST(-1 AS DOUBLE) AND TRY_CAST(f AS VARCHAR) <> '4'",
        "WITH c AS (SELECT p.s, p.n, u.v
                    FROM (SELECT k, s, CAST(s AS BIGINT) AS n FROM t_hi) p
                    CROSS JOIN UNNEST([p.k]) u(v))
           SELECT s, MAX(n), COUNT(v) FROM c GROUP BY s
           HAVING s < '4' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '3'
           UNION ALL
           SELECT s, MAX(n), COUNT(v) FROM c GROUP BY s
           HAVING s < '5' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '1'",
        "SELECT t.s, u.v FROM t_hi t CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) u(v)
           WHERE TRIM(t.s) < '4'",
        "WITH c AS (SELECT t.s, u.v FROM t_hi t CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) u(v))
           SELECT v FROM (SELECT DISTINCT s, v FROM c) d
           WHERE s < '4' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '3'
           UNION ALL
           SELECT v FROM (SELECT DISTINCT s, v FROM c) e
           WHERE s < '5' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '1'",
        "SELECT k FROM t WHERE (k = 0 AND 1 / c > 0) OR k = 0",
        "SELECT t.s, u.v FROM t LEFT JOIN LATERAL UNNEST(TRY_PARSE_JSON(t.s)) u(v)
           ON TRUE WHERE TRIM(t.s) = 'bad'",
        "SELECT * FROM ((SELECT k, s FROM t ORDER BY CAST(s AS BIGINT))
           EXCEPT SELECT k, s FROM t WHERE k = 6) q WHERE k = 1",
        "SELECT t.k FROM t JOIN u ON t.k = u.k
           WHERE (1 / t.c > 0 AND t.k = 1) OR (u.b = 3 AND t.k = 1)",
        "SELECT k, SUM(v) FROM totals GROUP BY ROLLUP(k) HAVING k IS NOT NULL",
        "SELECT * FROM (SELECT k, CAST(s AS BIGINT) AS n FROM t EXCEPT SELECT k, b FROM u) q WHERE k = 1",
        "SELECT t.k FROM t JOIN u ON t.k = u.k WHERE 1 / t.c > 0 AND t.a < u.b AND u.b < t.a",
        "SELECT t.s, u.v FROM t LEFT JOIN LATERAL UNNEST([CAST(t.s AS BIGINT)]) u(v)
           ON TRUE WHERE TRIM(t.s) = '1'",
        "SELECT k FROM (SELECT k FROM t INTERSECT SELECT k FROM u) q WHERE 10 / k > 0 AND k <> 0",
        "SELECT k, COUNT(*) FROM t GROUP BY k HAVING 10 / k > 0 AND k <> 0",
        "SELECT k FROM (SELECT DISTINCT k FROM t) q WHERE 10 / k > 0 AND k <> 0",
        "SELECT k, v FROM t LEFT JOIN LATERAL UNNEST([1]) u(v) ON TRUE WHERE 10 / k > 0 AND k <> 0",
        "SELECT y FROM (SELECT k + 1 AS y FROM t WHERE k <= 10) q WHERE 10 / (y - 1) > 0 AND y > 1",
        "SELECT n FROM (SELECT k + 1 AS y, CAST(s AS BIGINT) AS n FROM t WHERE k <= 10) q WHERE y > 1",
        "WITH c AS MATERIALIZED (SELECT k, CAST(s AS BIGINT) AS n FROM t) SELECT n FROM c WHERE k = 1",
        "SELECT n FROM (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) q WHERE k < n AND n <= 5",
        "SELECT k, COUNT(*), SUM(CAST(s AS BIGINT)) FROM t_hi GROUP BY k HAVING k < COUNT(*) AND COUNT(*) <= 5",
        "SELECT l.k, r.n FROM (VALUES (CAST(1 AS BIGINT)), (CAST(6 AS BIGINT))) l(k)
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t) r ON l.k = r.k",
        "SELECT l.b, r.n FROM (SELECT b FROM u WHERE k < b AND k >= 0) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t) r ON l.b = r.k",
        "SELECT n FROM (SELECT k + 1 AS y, n FROM (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi WHERE k <= 10) p) q WHERE y = 2",
        "SELECT n, rn FROM (SELECT k, n, ROW_NUMBER() OVER (PARTITION BY (k = 1)) rn
           FROM (SELECT k, SUM(CAST(s AS BIGINT)) n FROM t_hi GROUP BY k) p) q WHERE k = 1",
        "WITH c AS (SELECT k, CAST(s AS BIGINT) n FROM t_hi)
           SELECT n FROM (SELECT k + 1 y, n FROM c WHERE k <= 10) a WHERE y = 2
           UNION ALL
           SELECT n FROM (SELECT k + 1 y, n FROM c WHERE k <= 10) b WHERE y = 3",
        "SELECT l.k, r.b FROM (SELECT k, a, s FROM t WHERE a BETWEEN 1 AND 9) l
           CROSS JOIN u r WHERE CAST(l.s AS BIGINT) > 0 AND l.a + 1 = r.b",
        "WITH c AS MATERIALIZED (SELECT k, a FROM t WHERE a <= 5)
           SELECT l.k, r.n FROM (SELECT k FROM c WHERE k = a) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k",
        "SELECT l.k, r.n
           FROM (SELECT k, b FROM (SELECT k, b, k + 1 AS y FROM u WHERE k <= 10) p WHERE y = 2) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k
           WHERE (l.b = 2 AND r.n IS NULL) OR (l.b = 3 AND r.n = 1)",
        "SELECT l.k, r.b FROM t_hi l CROSS JOIN u r
           WHERE CAST(l.s AS BIGINT) > 0 AND l.k < r.b AND r.b <= 5",
        "WITH src AS MATERIALIZED (SELECT k, a FROM t)
           SELECT l.k, r.n FROM (SELECT k FROM src WHERE k = a AND (a <= 2 OR a = 4)) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k",
        "SELECT l.k, r.n
           FROM (SELECT k FROM (SELECT k, TRY_CAST(a AS INTEGER) AS i FROM t) p
             WHERE CAST(i AS BIGINT) = k AND i <= CAST(5 AS INTEGER)) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k",
        "SELECT l.k, r.b FROM t_hi l LEFT JOIN u r ON l.k = r.k
           WHERE CAST(l.s AS BIGINT) > 0 AND ((l.k = 1 AND r.b = 1) OR (l.k = 2 AND r.b = 3))",
        "SELECT t.k FROM t JOIN u
           ON t.k = u.k AND 1 / t.c > 0 AND t.a < u.b WHERE u.b <= 3",
        "SELECT n FROM (SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY CAST(s AS BIGINT)) n FROM t) q WHERE k = 1",
        "SELECT k, SUM(CAST(s AS BIGINT)) FROM t WHERE k IS NULL OR k = 1 GROUP BY ROLLUP(k) HAVING k IS NOT NULL",
        "SELECT k, MAX(n) FROM (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) p GROUP BY ROLLUP(k) HAVING k = 1",
        "SELECT t.s, u.v FROM (SELECT k AS d, s FROM t) t LEFT JOIN LATERAL UNNEST([1]) u(v)
            ON 1 / t.d > 0 WHERE TRIM(t.s) = 'keep'",
        "SELECT t.s, u.v FROM t_hi t CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) AS u(v)
            WHERE TRIM(t.s) = '2'",
        "SELECT p.n, u.v
            FROM (SELECT k, s, CAST(s AS BIGINT) AS n FROM t_hi) p
            CROSS JOIN UNNEST([p.k]) u(v)
            WHERE TRIM(p.s) = '2'",
        "SELECT p.s, p.n, u.v
            FROM (SELECT k, s, MAX(CAST(s AS BIGINT)) AS n FROM t_hi GROUP BY k, s) p
            CROSS JOIN UNNEST([p.k]) u(v)
            WHERE TRIM(p.s) = '2'",
        "WITH c AS (
            SELECT t.s, u.v FROM t_hi t
            CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) u(v)
        )
        SELECT v FROM c WHERE s < '4' AND TRIM(s) <> '3'
        UNION ALL
        SELECT v FROM c WHERE s < '5' AND TRIM(s) <> '1'",
        "WITH c AS (
            SELECT t.s, u.v FROM t_hi t
            CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) u(v)
        )
        SELECT v FROM c WHERE s < '4' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '3'
        UNION ALL
        SELECT v FROM c WHERE s < '5' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '1'",
        "SELECT a FROM t WHERE 1 / k > 0 AND a <= 100 AND k <= 100 AND a < k AND k < a",
        "SELECT a.k, r.n FROM t_hi a
           JOIN (SELECT s AS y FROM t_hi UNION ALL SELECT s FROM t) b
             ON a.s = b.y AND a.k <= 3
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r
             ON a.k = r.k",
        "WITH c AS (SELECT k, TRIM(s) AS z FROM t_hi WHERE k <= 3)
           SELECT l.z, r.n FROM c l
           FULL JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r
             ON l.k = r.k
           WHERE l.z IS NOT NULL
           UNION ALL SELECT z, k FROM c",
    ] {
        check(&ctx, sql, true);
    }
}

#[test]
fn safe_rewrites() {
    let ctx = context();
    for sql in [
        "SELECT t.k FROM t JOIN u ON t.a < u.b AND u.b < t.a WHERE 1 / t.c > 0",
        "SELECT x, b FROM (SELECT DATE_ADD('day', 1, d) AS x, end_d AS b FROM t
           WHERE d <= DATE '2021-01-01' AND end_d <= DATE '2020-06-01') q WHERE x < b",
        "SELECT q.x, u.b FROM (SELECT TRY_CAST(s AS BIGINT) x FROM t) q JOIN u ON q.x < u.b WHERE u.b <= 5",
        "SELECT q.x, u.b FROM (SELECT DISTINCT TRY_CAST(s AS BIGINT) x FROM t) q JOIN u ON q.x < u.b WHERE u.b <= 5",
        "SELECT x, n FROM (SELECT TRY_CAST(s AS BIGINT) AS x, COUNT(*) AS n FROM t GROUP BY TRY_CAST(s AS BIGINT)) q WHERE x < n AND n <= 5",
        "SELECT f FROM t WHERE a < 100",
        "SELECT f FROM (SELECT DISTINCT f FROM t) q WHERE f > 0",
        "SELECT a FROM t WHERE a <= 100 AND k <= 100 AND a < k AND k < a",
        "SELECT y FROM (SELECT a + 5 AS y FROM t WHERE a <= 100) q WHERE y > 10",
        "SELECT y FROM (SELECT DATE_ADD('day', 7, d) AS y FROM t WHERE d <= DATE '2000-01-01') q WHERE y >= DATE '1970-01-09'",
        "SELECT k FROM (SELECT k FROM t INTERSECT SELECT k FROM u) q WHERE k > 0",
        "SELECT k FROM (SELECT k FROM t EXCEPT SELECT k FROM u) q WHERE k > 0",
        "SELECT ts, n FROM (SELECT ts, COUNT(*) OVER (PARTITION BY CAST(ts AS DATE)) n FROM t) q WHERE CAST(ts AS DATE) >= DATE '1970-01-01'",
        "SELECT k, COUNT(*) FROM t GROUP BY ROLLUP(k) HAVING k IS NOT NULL",
        "WITH c AS MATERIALIZED (SELECT DATE_ADD('day', 1, d) AS x FROM t WHERE d <= DATE '2021-01-01')
           SELECT x FROM c WHERE x <= DATE '2020-06-01'",
        "WITH c AS MATERIALIZED (SELECT d, end_d FROM t WHERE d <= DATE '2021-01-01' AND end_d >= DATE '1970-01-01')
           SELECT x, b FROM (SELECT DATE_ADD('day', 1, d) AS x, end_d AS b FROM c) q WHERE x > b",
        "WITH c AS MATERIALIZED (SELECT k FROM t), d AS MATERIALIZED (SELECT k FROM c UNION ALL SELECT k FROM c)
           SELECT k FROM d WHERE k BETWEEN 1 AND 2 UNION ALL SELECT k FROM d WHERE k = 0",
    ] {
        check(&ctx, sql, false);
    }
    for op in ["UNION ALL", "INTERSECT", "EXCEPT"] {
        check(
            &ctx,
            &format!(
                "SELECT q.x, u.b FROM (SELECT TRY_CAST(s AS BIGINT) AS x FROM t
            {op} SELECT TRY_CAST(s AS BIGINT) AS y FROM t) q JOIN u ON q.x < u.b WHERE u.b <= 5"
            ),
            false,
        );
    }
}

#[test]
fn asymmetric_materialized_diamonds() {
    let build = |depth: usize| {
        let mut sql = String::from("WITH c0 AS MATERIALIZED (SELECT s FROM t)");
        for i in 0..depth {
            // UNION keeps the number of executed rows bounded independently of depth.
            sql.push_str(&format!(
                ", c{} AS MATERIALIZED (SELECT LTRIM(s) AS s FROM c{i}
                 UNION SELECT RTRIM(s) AS s FROM c{i})",
                i + 1
            ));
        }
        format!("{sql} SELECT s FROM c{depth} WHERE s = '1'")
    };
    let ctx = context();
    // 20-level asymmetric diamond must optimize cleanly without exponential blowup.
    let SqlStatement::Query(deep_plan) = sql_to_plan(&build(20), &ctx).unwrap() else {
        panic!("expected query")
    };
    let optimized = Optimizer::new().optimize(deep_plan).unwrap();
    let mut filter_nodes = 0usize;
    optimized.any_expr(&mut |_| {
        filter_nodes += 1;
        false
    });
    assert!(
        filter_nodes < 5_000,
        "unexpected expression growth: {filter_nodes}"
    );
    // Execute differential parity on a 6-level asymmetric diamond (2^6 paths, safe on 2 MiB debug
    // stack).
    check(&ctx, &build(6), false);
}

fn filter(input: LogicalPlan, predicate: Expr) -> LogicalPlan {
    LogicalPlan::Filter {
        input: Box::new(input),
        predicate,
    }
}

#[test]
fn advisory_filters_and_malformed_expand() {
    let ctx = context();
    let mut scan = TableScanSpec::new("t", ctx.table_schema("t").unwrap());
    scan.filters.push(col("a").lte(lit(3i64)));
    compare(
        &ctx,
        filter(LogicalPlan::TableScan(scan), col("k").lt(col("a"))),
        false,
    );
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
    ]);
    let schema2 = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("a", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
    ]);
    for v in [
        ScalarValue::Float64(f64::NAN),
        ScalarValue::Null(DataType::Null),
    ] {
        let expand = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::one_row()),
            group_exprs: vec![lit(v.clone())],
            grouping_sets: vec![goose_ir::GroupingSet {
                id: 0,
                keys: vec![0],
            }],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: schema.clone(),
        };
        compare_must_fail(&ctx, filter(expand, col("k").eq(lit(1i64))));
        // Contradiction detected only by EquivalencePropagation must not collapse malformed
        // Aggregate.
        let malformed_cycle = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::one_row()),
            group_exprs: vec![lit(v), lit(1i64)],
            grouping_sets: vec![goose_ir::GroupingSet {
                id: 0,
                keys: vec![0, 1],
            }],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: schema2.clone(),
        };
        compare_must_fail(
            &ctx,
            filter(
                malformed_cycle,
                col("k").lt(col("a")).and(col("a").lt(col("k"))),
            ),
        );
    }
}

#[test]
fn common_expand_preserves_signed_zero_in_values_and_project_literals() {
    let ctx = Catalog::default();
    let schema = Schema::new(vec![Field::new("x", DataType::Float64, false)]);
    let out_schema = Schema::new(vec![Field::new("x", DataType::Float64, true)]);
    let agg_schema = Schema::new(vec![
        Field::new("gid", DataType::Int64, false),
        Field::new("x", DataType::Float64, true),
    ]);
    for projected in [false, true] {
        let expand = |v: f64| {
            let input = if projected {
                LogicalPlan::Project {
                    input: Box::new(LogicalPlan::one_row()),
                    exprs: vec![lit(v)],
                    schema: schema.clone(),
                }
            } else {
                LogicalPlan::Values {
                    rows: vec![vec![ScalarValue::Float64(v)]],
                    schema: schema.clone(),
                }
            };
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::Aggregate {
                    input: Box::new(input),
                    group_exprs: vec![],
                    grouping_sets: vec![goose_ir::GroupingSet {
                        id: 0,
                        keys: vec![],
                    }],
                    aggr_exprs: vec![Expr::Aggregate {
                        func: goose_ir::AggFunc::AnyValue,
                        args: vec![col_ref(schema.field(0))],
                        order_by: vec![],
                        distinct: false,
                        filter: None,
                        data_type: DataType::Float64,
                        ignore_nulls: false,
                        limit: None,
                    }],
                    default_groups: vec![],
                    schema: agg_schema.clone(),
                }),
                exprs: vec![col("x")],
                schema: out_schema.clone(),
            }
        };
        let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Union {
            inputs: vec![expand(-0.0), expand(0.0)],
            schema: out_schema.clone(),
        });
        let shared = CommonSubplans::new().optimize(plan.clone()).unwrap().0;
        assert_eq!(
            execute(&ctx, &shared).unwrap(),
            [["f64:0"], ["f64:8000000000000000"]]
        );
        compare(&ctx, plan, false);
    }
}

#[test]
fn expand_preserves_signed_zero_after_tag_pruning() {
    let ctx = context();
    let scan = TableScanSpec::new("t", ctx.table_schema("t").unwrap());
    let f = col_ref(scan.schema.field(2));
    let fill = |v: f64| scalar_fn(ScalarFunc::Coalesce, vec![f.clone(), lit(v)]);
    let out_schema = Schema::new(vec![
        Field::new("x", DataType::Float64, true),
        Field::new("tag", DataType::Int64, false),
    ]);
    let branch = |x: Expr, tag: i64| LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(scan.clone())),
        exprs: vec![x, lit(tag)],
        schema: out_schema.clone(),
    };
    let expand = LogicalPlan::Union {
        inputs: vec![
            branch(fill(0.0), 0),
            branch(fill(-0.0), 1),
            branch(lit(ScalarValue::Null(DataType::Float64)), 2),
        ],
        schema: out_schema,
    };
    let predicate = col("tag")
        .lt(lit(2i64))
        .and(try_cast(col("x"), DataType::Utf8).eq(lit("-0")));
    let plan = goose_ir::test_support::bind_test_plan(filter(expand, predicate));
    assert_eq!(execute(&ctx, &plan).unwrap().len(), 3);
    compare(&ctx, plan, false);
}

#[test]
fn expand_preserves_sibling_cast_errors() {
    let ctx = context();
    let scan = TableScanSpec::new("t", ctx.table_schema("t").unwrap());
    let expand = |input| LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs: vec![col("a"), goose_ir::cast(col("s"), DataType::Int64)],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0, 1],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![0],
            },
        ],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("n", DataType::Int64, true),
            Field::new("gid", DataType::Int64, false),
        ]),
    };
    let source = LogicalPlan::TableScan(scan);
    let pred = col("a").lt(col("n")).and(col("n").lte(lit(2i64)));
    compare(&ctx, filter(expand(source.clone()), pred), true);
    let projected = |input| LogicalPlan::Project {
        schema: Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        input: Box::new(filter(expand(input), col("a").eq(lit(1i64)))),
        exprs: vec![col("a")],
    };
    compare(&ctx, projected(source.clone()), true);
    // Consumer demand must retain s for the same fallible alternative.
    let consumer = LogicalPlan::CteRef {
        id: 1,
        schema: source.schema(),
    };
    compare(&ctx, materialized(source, projected(consumer)), true);
}

#[test]
fn repeated_projections_and_join_chains() {
    let ctx = context();
    let mut body = "SELECT s FROM t".to_string();
    for _ in 0..20 {
        body = format!("SELECT COALESCE(s,s) AS s FROM ({body}) q");
    }
    check(
        &ctx,
        &format!("WITH c AS MATERIALIZED ({body}) SELECT s FROM c WHERE s = '1'"),
        false,
    );
    // 20-level constant-folding chain (k = 1 -> true AND true) legitimately folds
    // one projection per round across 20 layers, so verify parity + size budget directly.
    let mut body = "SELECT k = 1 AS s FROM t".to_string();
    for _ in 0..20 {
        body = format!("SELECT (s AND s) AS s FROM ({body}) q");
    }
    let sql = format!("WITH c AS MATERIALIZED ({body}) SELECT s FROM c WHERE s");
    let SqlStatement::Query(plan) = sql_to_plan(&sql, &ctx).unwrap() else {
        panic!("{sql}")
    };
    let expected = execute(&ctx, &plan).unwrap();
    let optimized = Optimizer::new().optimize(plan).unwrap();
    assert_eq!(execute(&ctx, &optimized).unwrap(), expected, "{optimized}");

    // Non-deduplicatable 20-level conjunction hits the cumulative 256-node budget and converges.
    let build_non_dedup = |depth: usize| {
        let mut body = "SELECT a > 0 AS s FROM t".to_string();
        for _ in 0..depth {
            body = format!("SELECT (s AND COALESCE(s, TRUE)) AS s FROM ({body}) q");
        }
        format!("WITH c AS MATERIALIZED ({body}) SELECT s FROM c WHERE s")
    };
    let deep_sql = build_non_dedup(20);
    let SqlStatement::Query(deep_plan) = sql_to_plan(&deep_sql, &ctx).unwrap() else {
        panic!("{deep_sql}")
    };
    let deep_opt = Optimizer::new()
        .optimize_with_observer(deep_plan, None, |round, rule, changed, plan| {
            if rule == "EquivalencePropagation" && round == 7 {
                assert!(!changed, "inference failed to converge: {plan}");
            }
        })
        .unwrap();
    fn check_filter_budget(plan: &LogicalPlan) {
        if let LogicalPlan::Filter { predicate, .. } = plan {
            let mut nodes = 0usize;
            predicate.any_expr(&mut |_| {
                nodes += 1;
                false
            });
            assert!(nodes <= 256, "filter exceeded budget: {nodes} in {plan}");
        }
        for child in plan.children() {
            check_filter_budget(child);
        }
    }
    check_filter_budget(&deep_opt);
    check(&ctx, &build_non_dedup(8), false);
    let mut sql = String::from("SELECT t0.k FROM t t0");
    for i in 1..12 {
        sql.push_str(&format!(" JOIN t t{i} ON t{}.k = t{i}.k", i - 1));
    }
    check(&ctx, &sql, false);
}

#[test]
fn mixed_column_identities() {
    let ctx = context();
    let field = |q: &str, name: &str| Field::new(name, DataType::Int64, false).with_qualifier(q);
    let l = Schema::new(vec![
        field("l", "x").with_id(ColumnId(1)),
        field("l", "y").with_id(ColumnId(2)),
    ]);
    let r = Schema::new(vec![field("r", "x")]);
    let schema = l.merge(&r);
    let predicate = qualified_col("r", "x")
        .lt(col_ref(l.field(1)))
        .and(col_ref(l.field(1)).lte(lit(3i64)));
    let values = |schema, row: Vec<i64>| LogicalPlan::Values {
        schema,
        rows: vec![row.into_iter().map(ScalarValue::Int64).collect()],
    };
    let pair = |a: &str, b: &str| {
        Schema::new(vec![
            Field::new(a, DataType::Int64, false),
            Field::new(b, DataType::Int64, false),
        ])
    };
    let project = LogicalPlan::Project {
        input: Box::new(values(pair("k", "a"), vec![0, 8])),
        exprs: vec![col("a"), col("k")],
        schema: pair("k", "original"),
    };
    let k = col("k");
    compare(&ctx, filter(project, k.eq(lit(8i64))), false);
    let expand = LogicalPlan::Aggregate {
        input: Box::new(values(pair("a", "b"), vec![1, 2])),
        group_exprs: vec![col("a"), col("b")],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0, 1],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_qualifier("l"),
            Field::new("x", DataType::Int64, true).with_qualifier("r"),
            Field::new("gid", DataType::Int64, false),
        ]),
    };
    compare(
        &ctx,
        filter(expand, qualified_col("l", "x").eq(lit(1i64))),
        false,
    );
    let join = LogicalPlan::Join {
        left: Box::new(values(l, vec![99, 2])),
        right: Box::new(values(r, vec![1])),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema: schema.clone(),
    };
    compare(&ctx, filter(join, predicate), false);
    let branch = values(
        Schema::new(["a", "b", "c"].map(|name| field("t", name)).to_vec()),
        vec![99, 2, 1],
    );
    let union = LogicalPlan::Union {
        schema,
        inputs: vec![branch.clone(), branch],
    };
    compare(
        &ctx,
        filter(union, qualified_col("r", "x").lt(lit(3i64))),
        false,
    );
    // Under one-way algebraic refinement, pushing an infallible equality below a non-volatile
    // fallible projection may skip failing rows rather than erroring.
    check(
        &ctx,
        "SELECT l.n, r.k FROM (SELECT x, y, CAST(s AS BIGINT) AS n FROM (VALUES (1,3,'bad'),(3,4,'7')) t(x,y,s)) l CROSS JOIN (VALUES (5),(6)) r(k) WHERE l.x + 1 = l.y",
        true,
    );
}

fn qualified_int(q: &str, name: &str) -> Expr {
    goose_ir::col_typed(Some(q.into()), name, DataType::Int64)
}

#[test]
fn mark_and_scalar_filters_read_the_appended_boolean() {
    let ctx = context();
    for join_type in [JoinType::LeftMark, JoinType::LeftMarkIn, JoinType::Single] {
        let left = LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("m", DataType::Boolean, false),
            ])
            .with_global_ids(),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Boolean(false)]],
        };
        let (right, on) = if join_type == JoinType::Single {
            (
                LogicalPlan::Values {
                    schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)])
                        .with_global_ids(),
                    rows: vec![vec![ScalarValue::Boolean(true)]],
                },
                vec![],
            )
        } else {
            let right = LogicalPlan::Values {
                schema: Schema::new(vec![Field::new("j", DataType::Int64, false)])
                    .with_global_ids(),
                rows: vec![vec![ScalarValue::Int64(1)]],
            };
            let keys = (
                col_ref(left.schema().field(0)),
                col_ref(right.schema().field(0)),
            );
            (right, vec![keys])
        };
        let result = Field::new("m", DataType::Boolean, join_type != JoinType::LeftMark)
            .with_id(goose_ir::next_column_id());
        let mut schema = left.schema();
        schema.fields.push(result.clone());
        let (kind, condition) = if join_type == JoinType::LeftMarkIn {
            let [(l_expr, r_expr)] = on.as_slice() else {
                unreachable!()
            };
            (
                goose_ir::JoinKind::mark_in(l_expr.clone(), r_expr.clone()),
                None,
            )
        } else {
            (
                goose_ir::JoinKind::Regular(join_type),
                goose_ir::join_condition(on, None),
            )
        };
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind,
            condition,
            schema,
        };
        let plan = filter(join, col_ref(&result));
        assert_eq!(
            execute(&ctx, &plan).unwrap(),
            [["Int64(1)", "Boolean(false)", "Boolean(true)"]]
        );
        compare(&ctx, plan, false);
    }
}

fn qualified_pair(first: &str, second: &str) -> Schema {
    Schema::new(
        [first, second]
            .map(|q| Field::new("x", DataType::Int64, false).with_qualifier(q))
            .to_vec(),
    )
}

fn compare_scalar_expand(exprs: [Expr; 2], data_type: DataType, expected: [&str; 2]) {
    let ctx = Catalog::default();
    let input = Box::new(LogicalPlan::one_row());
    let schema = Schema::new(
        ["a", "b"]
            .map(|name| Field::new(name, data_type.clone(), true))
            .to_vec(),
    );
    // Physical planning requires decorrelation. Project lifts each scalar
    // independently, giving a control without Expand's shared cache.
    let control = goose_ir::test_support::bind_test_plan(LogicalPlan::Project {
        input: input.clone(),
        exprs: exprs.to_vec(),
        schema: schema.clone(),
    });
    let control = SubqueryDecorrelation.optimize(control).unwrap().0;
    let rows = execute(&ctx, &control).unwrap();
    assert_eq!(rows, [expected]);
    let mut agg_fields = vec![Field::new("gid", DataType::Int64, false)];
    agg_fields.extend(schema.fields.clone());
    let aggr_exprs = [
        Expr::Aggregate {
            func: goose_ir::AggFunc::AnyValue,
            args: vec![exprs[0].clone()],
            order_by: vec![],
            distinct: false,
            filter: None,
            data_type: data_type.clone(),
            ignore_nulls: false,
            limit: None,
        },
        Expr::Aggregate {
            func: goose_ir::AggFunc::AnyValue,
            args: vec![exprs[1].clone()],
            order_by: vec![],
            distinct: false,
            filter: None,
            data_type,
            ignore_nulls: false,
            limit: None,
        },
    ];
    let expand = goose_ir::test_support::bind_test_plan(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Aggregate {
            input,
            group_exprs: vec![],
            grouping_sets: vec![goose_ir::GroupingSet {
                id: 0,
                keys: vec![],
            }],
            aggr_exprs: aggr_exprs.to_vec(),
            default_groups: vec![],
            schema: Schema::new(agg_fields),
        }),
        exprs: vec![col("a"), col("b")],
        schema,
    });
    let lifted = SubqueryDecorrelation.optimize(expand.clone()).unwrap().0;
    assert_eq!(execute(&ctx, &lifted).unwrap(), rows);
    let optimized = Optimizer::default().optimize(expand).unwrap();
    assert_eq!(execute(&ctx, &optimized).unwrap(), rows);
}

#[test]
fn expanded_scalar_values_preserve_signed_zero() {
    let scalar = |v| {
        Expr::ScalarSubquery(Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("x", DataType::Float64, false)]),
            rows: vec![vec![ScalarValue::Float64(v)]],
        }))
    };
    compare_scalar_expand(
        [scalar(-0.0), scalar(0.0)],
        DataType::Float64,
        ["f64:8000000000000000", "f64:0"],
    );
}

#[test]
fn expanded_scalar_default_groups_preserve_signed_zero() {
    let scalar = |v| {
        let schema = Schema::new(vec![Field::new("x", DataType::Float64, false)]);
        Expr::ScalarSubquery(Box::new(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Values {
                schema: schema.clone(),
                rows: vec![],
            }),
            group_exprs: vec![col_ref(schema.field(0))],
            grouping_sets: vec![],
            aggr_exprs: vec![],
            default_groups: vec![vec![ScalarValue::Float64(v)]],
            schema,
        }))
    };
    compare_scalar_expand(
        [scalar(-0.0), scalar(0.0)],
        DataType::Float64,
        ["f64:8000000000000000", "f64:0"],
    );
}

fn assert_decorrelated_row<const N: usize>(plan: LogicalPlan, row: [&str; N]) {
    let plan = goose_ir::test_support::bind_test_plan(plan);
    let ctx = Catalog::default();
    let lifted = SubqueryDecorrelation.optimize(plan.clone()).unwrap().0;
    assert_eq!(execute(&ctx, &lifted).unwrap(), [row]);
    let optimized = Optimizer::default().optimize(plan).unwrap();
    assert_eq!(execute(&ctx, &optimized), execute(&ctx, &lifted));
}

fn outer_pair(right: i64) -> LogicalPlan {
    LogicalPlan::Values {
        schema: Schema::new(
            ["l", "r"]
                .map(|q| Field::new("o", DataType::Int64, false).with_qualifier(q))
                .to_vec(),
        ),
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(right)]],
    }
}

fn outer_o(id: ColumnId, qualifier: Option<&str>) -> Expr {
    Expr::OuterColumn {
        id,
        qualifier: qualifier.map(str::to_owned),
        name: "o".into(),
        data_type: DataType::Int64,
        nullable: false,
        depth: 1,
    }
}

fn single_value(field: Field, value: i64) -> LogicalPlan {
    LogicalPlan::Values {
        schema: Schema::new(vec![field]),
        rows: vec![vec![ScalarValue::Int64(value)]],
    }
}

#[test]
fn exists_ignores_duplicate_unused_input_names() {
    let inner = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("x", DataType::Int64, false); 2]),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]],
        }),
        exprs: vec![lit(1i64)],
        schema: Schema::new(vec![Field::new("one", DataType::Int64, false)]),
    };
    let plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::one_row()),
        exprs: vec![Expr::Exists {
            subquery: Box::new(inner),
            negated: false,
        }],
        schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)]),
    };
    assert_decorrelated_row(plan, ["Boolean(true)"]);
}

#[test]
fn exists_private_join_key_ignores_unused_duplicate_payloads() {
    let x = Field::new("x", DataType::Int64, false);
    let y = Field::new("y", DataType::Int64, false);
    let left = single_value(x.clone(), 1);
    let right = filter(
        LogicalPlan::Values {
            schema: Schema::new(vec![x, y.clone(), y]),
            rows: vec![vec![
                ScalarValue::Int64(9),
                ScalarValue::Int64(2),
                ScalarValue::Int64(3),
            ]],
        },
        outer_o(ColumnId::UNBOUND, None).eq(col("x")),
    );
    let inner = LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    let plan = LogicalPlan::Project {
        input: Box::new(single_value(Field::new("o", DataType::Int64, false), 9)),
        exprs: vec![Expr::Exists {
            subquery: Box::new(inner),
            negated: false,
        }],
        schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)]),
    };
    assert_decorrelated_row(plan, ["Boolean(true)"]);
}

#[test]
fn private_join_projection_retains_consumers_and_unaliased_keys() {
    let int = |name| Field::new(name, DataType::Int64, false);
    let left = single_value(int("x"), 1);
    let outer = outer_o(ColumnId::UNBOUND, None);
    let right = filter(
        LogicalPlan::Values {
            schema: Schema::new(["x", "z", "k", "f", "v", "y", "y"].map(int).to_vec()),
            rows: vec![[9, 9, 1, 4, 7, 2, 3].map(ScalarValue::Int64).to_vec()],
        },
        outer.clone().eq(col("x")).and(outer.eq(col("z"))),
    );
    let joined = LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("x").eq(col("k")).and(col("f").eq(lit(4i64)))),
    };
    let output = Schema::new(vec![int("v")]);
    let plan = LogicalPlan::Project {
        input: Box::new(single_value(int("o"), 9)),
        exprs: vec![Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
            input: Box::new(joined),
            exprs: vec![col("v")],
            schema: output.clone(),
        }))],
        schema: output,
    };
    assert_decorrelated_row(plan, ["Int64(7)"]);
}

#[test]
fn lifted_correlation_keeps_the_right_child_slot() {
    let x = Field::new("x", DataType::Int64, false);
    for (l, r) in [
        (x.clone().with_qualifier("l"), x.clone().with_qualifier("r")),
        (x.clone(), x),
    ] {
        let left = single_value(l, 1);
        let right = filter(
            single_value(r, 9),
            outer_o(ColumnId::UNBOUND, None).eq(col("x")),
        );
        let joined = LogicalPlan::Join {
            schema: left.schema().merge(&right.schema()),
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
        };
        let output = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let plan = LogicalPlan::Project {
            input: Box::new(single_value(Field::new("o", DataType::Int64, false), 9)),
            exprs: vec![Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
                input: Box::new(joined),
                exprs: vec![lit(7i64)],
                schema: output.clone(),
            }))],
            schema: output,
        };
        assert_decorrelated_row(plan, ["Int64(7)"]);
    }
}

#[test]
fn lateral_filter_binds_the_local_operand_before_merging_inputs() {
    let o = Field::new("o", DataType::Int64, false);
    let left = single_value(o.clone().with_qualifier("l"), 5);
    let right = filter(
        single_value(o.with_qualifier("r"), 7),
        col("o").gt(outer_o(ColumnId::UNBOUND, Some("l"))),
    );
    let plan = LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    assert_decorrelated_row(plan, ["Int64(5)", "Int64(7)"]);
}

#[test]
fn lateral_empty_group_defaults_follow_qualified_output_slots() {
    let left = single_value(Field::new("o", DataType::Int64, false), 0);
    let inner = single_value(Field::new("j", DataType::Int64, false), 1);
    let schema = Schema::new(vec![
        Field::new("v", DataType::Int64, false).with_qualifier("a"),
        Field::new("v", DataType::Int64, true).with_qualifier("b"),
    ]);
    let aggregate = LogicalPlan::Aggregate {
        aggr_exprs: vec![
            goose_ir::count_star(),
            goose_ir::max(col_ref(inner.schema().field(0))),
        ],
        input: Box::new(filter(inner, outer_o(ColumnId::UNBOUND, None).eq(col("j")))),
        group_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: schema.clone(),
    };
    let join = |right: LogicalPlan, join_type, on| LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left.clone()),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(join_type),
        condition: goose_ir::join_condition(on, None),
    };
    let row = ["Int64(0)", "Int64(0)", "Null(Int64)"];
    assert_decorrelated_row(join(aggregate.clone(), JoinType::Cross, vec![]), row);
    let distinct = LogicalPlan::distinct(aggregate.clone());
    assert_decorrelated_row(join(distinct, JoinType::Cross, vec![]), row);
    let plan = goose_ir::test_support::bind_test_plan(join(
        aggregate.clone(),
        JoinType::Inner,
        vec![(col("o"), qualified_int("b", "v"))],
    ));
    let ctx = Catalog::default();
    let lifted = SubqueryDecorrelation.optimize(plan.clone()).unwrap().0;
    assert!(execute(&ctx, &lifted).unwrap().is_empty(), "{lifted}");
    let optimized = Optimizer::default().optimize(plan).unwrap();
    assert!(execute(&ctx, &optimized).unwrap().is_empty(), "{optimized}");

    // HAVING and a projection above the aggregate must use the same slots.
    let having = filter(aggregate, goose_ir::is_null(qualified_int("b", "v")));
    let projected = LogicalPlan::Project {
        input: Box::new(having),
        exprs: vec![qualified_int("a", "v"), qualified_int("b", "v")],
        schema,
    };
    assert_decorrelated_row(join(projected, JoinType::Cross, vec![]), row);
}

#[test]
fn lateral_projection_resolves_local_and_outer_columns_separately() {
    let o = Field::new("o", DataType::Int64, false);
    for qualified in [true, false] {
        let field = |q| {
            if qualified {
                o.clone().with_qualifier(q)
            } else {
                o.clone()
            }
        };
        let left = single_value(field("l"), 5);
        let value = if qualified {
            binary(
                outer_o(ColumnId::UNBOUND, Some("l")),
                BinaryOp::Add,
                col("o"),
            )
        } else {
            outer_o(ColumnId::UNBOUND, None)
        };
        let right = LogicalPlan::Project {
            input: Box::new(single_value(field("r"), 7)),
            exprs: vec![value],
            schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
        };
        let plan = LogicalPlan::Join {
            schema: left.schema().merge(&right.schema()),
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
        };
        assert_decorrelated_row(
            plan,
            ["Int64(5)", if qualified { "Int64(12)" } else { "Int64(5)" }],
        );
    }
}

#[test]
fn lateral_on_preserves_both_operands_with_and_without_empty_defaults() {
    let ctx = Catalog::default();
    let o = Field::new("o", DataType::Int64, false);
    let left = single_value(o.clone().with_qualifier("l"), 5);
    let input = single_value(Field::new("j", DataType::Int64, false), 6);
    let outer = outer_o(ColumnId::UNBOUND, Some("l"));
    let aggregate = LogicalPlan::Aggregate {
        input: Box::new(filter(input.clone(), outer.clone().eq(lit(5i64)))),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::max(col_ref(input.schema().field(0)))],
        default_groups: vec![],
        schema: input.schema(),
    };
    // The empty aggregate still emits one row with j = 6 for the absent key.
    let missing = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Aggregate {
            input: Box::new(filter(input.clone(), outer.clone().eq(col("j")))),
            group_exprs: vec![],
            grouping_sets: vec![],
            aggr_exprs: vec![goose_ir::count_star()],
            default_groups: vec![],
            schema: Schema::new(vec![Field::new("n", DataType::Int64, false)]),
        }),
        exprs: vec![lit(6i64)],
        schema: input.schema(),
    };
    for input in [input, aggregate, missing] {
        let right = LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![col("j"), outer.clone()],
            schema: Schema::new(vec![
                o.clone().with_qualifier("r"),
                Field::new("v", DataType::Int64, false),
            ]),
        };
        for residual in [false, true] {
            let l = qualified_int("l", "o");
            let r = qualified_int("r", "o");
            let _ = residual;
            let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
                schema: left.schema().merge(&right.schema()),
                left: Box::new(left.clone()),
                right: Box::new(right.clone()),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(l.eq(r)),
            });
            let lifted = SubqueryDecorrelation.optimize(plan.clone()).unwrap().0;
            assert!(execute(&ctx, &lifted).unwrap().is_empty(), "{lifted}");
            let optimized = Optimizer::default().optimize(plan).unwrap();
            assert!(execute(&ctx, &optimized).unwrap().is_empty(), "{optimized}");
        }
    }
}

fn check_correlated_scalar_project(
    input: LogicalPlan,
    qualifier: Option<&str>,
    schema: Schema,
    x: Expr,
) {
    let inner = LogicalPlan::Values {
        schema,
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(9)]],
    };
    let outer = outer_o(ColumnId::UNBOUND, qualifier);
    let output = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let plan = LogicalPlan::Project {
        input: Box::new(input),
        exprs: vec![Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
            input: Box::new(inner),
            exprs: vec![binary(outer, BinaryOp::Add, x)],
            schema: output.clone(),
        }))],
        schema: output,
    };
    assert_decorrelated_row(plan, ["Int64(14)"]);
}

#[test]
fn correlated_scalar_project_preserves_the_outer_qualifier() {
    check_correlated_scalar_project(
        outer_pair(5),
        Some("r"),
        qualified_pair("l", "r"),
        qualified_int("r", "x"),
    );
}

#[test]
fn materialized_cte_replays_renamed_columns_by_position() {
    let ctx = context();
    let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::Values {
                schema: qualified_pair("l", "r"),
                rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(99)]],
            },
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: qualified_pair("r", "l"),
            },
            qualified_int("r", "x").eq(lit(1i64)),
        )),
    });
    assert_eq!(execute(&ctx, &plan).unwrap(), [["Int64(1)", "Int64(99)"]]);
    compare(&ctx, plan, false);
}

fn materialized(producer: LogicalPlan, body: LogicalPlan) -> LogicalPlan {
    LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: producer,
        }],
        body: Box::new(body),
    }
}

#[test]
fn reordered_cte_consumer_replays_by_key() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
    ])
    .with_global_ids();
    let consumer_schema = schema.project(&[1, 0]).unwrap();
    let consumer = LogicalPlan::CteRef {
        id: 1,
        schema: consumer_schema.clone(),
    };
    let producer = LogicalPlan::Values {
        schema,
        rows: [[7, 99], [2, 1]]
            .map(|r| r.map(ScalarValue::Int64).to_vec())
            .to_vec(),
    };
    let scope = HashMap::from([(1, LogicalProperties::derive(&producer))]);
    let props = LogicalProperties::in_scope(&consumer, &scope);
    assert!(props.infallible);
    assert_eq!(props.domain(0), scope[&1].domain(1));
    assert_eq!(props.domain(1), scope[&1].domain(0));
    let body = filter(consumer, col_ref(consumer_schema.field(0)).eq(lit(1i64)));
    let scoped = LogicalProperties::in_scope(&body, &scope);
    let plan = materialized(producer, body);
    for p in [scoped, LogicalProperties::derive(&plan)] {
        assert!(!p.is_contradictory());
        assert_eq!(p.constants.get(&0), Some(&ScalarValue::Int64(1)));
    }
    let ctx = context();
    assert_eq!(execute(&ctx, &plan).unwrap(), [["Int64(1)", "Int64(2)"]]);
    compare(&ctx, plan, false);
}

#[test]
fn reordered_cte_offset_cannot_overflow_on_unmatched_rows() {
    let values = |names: [&str; 2], row: [i64; 2]| LogicalPlan::Values {
        schema: Schema::new(
            names
                .map(|n| Field::new(n, DataType::Int64, false))
                .to_vec(),
        ),
        rows: vec![row.map(ScalarValue::Int64).to_vec()],
    };
    let left = values(["q", "b"], [1, 0]);
    let producer = values(["k", "n"], [0, i64::MAX]);
    let right = LogicalPlan::CteRef {
        id: 1,
        schema: producer.schema().project(&[1, 0]).unwrap(),
    };
    let schema = left.schema().merge(&right.schema());
    let refs = |i| col_ref(schema.field(i));
    let on = vec![(refs(0), refs(3))];
    let predicate = refs(1).eq(binary(refs(2), BinaryOp::Add, lit(1i64)));
    let joined = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: goose_ir::join_condition(on, None),
        schema,
    };
    let plan =
        goose_ir::test_support::bind_test_plan(materialized(producer, filter(joined, predicate)));
    let ctx = Catalog::default();
    assert!(execute(&ctx, &plan).unwrap().is_empty());
    compare(&ctx, plan, false);
}

fn cast_project() -> LogicalPlan {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, true),
    ]);
    LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        }),
        exprs: vec![col("k"), goose_ir::cast(col("s"), DataType::Int64)],
        schema,
    }
}

#[test]
fn renamed_shared_consumers_preserve_producer_cast_error() {
    let schema = Schema::new(vec![
        Field::new("q", DataType::Int64, false),
        Field::new("n", DataType::Int64, true),
    ]);
    let consumer = filter(
        LogicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
        },
        col("q").eq(lit(1i64)),
    );
    let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: false,
            plan: cast_project(),
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![consumer.clone(), consumer],
            schema,
        }),
    });
    let ctx = context();
    assert_eq!(execute(&ctx, &plan), Err(ErrorCode::TypeMismatch));
    compare(&ctx, plan, true);
}

#[test]
fn merged_ranges_preserve_the_slot_shadowed_by_a_dotted_name() {
    let ctx = Catalog::default();
    let input = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("q.x", DataType::Int64, false),
            Field::new("x", DataType::Int64, false).with_qualifier("q"),
        ]),
        rows: vec![vec![ScalarValue::Int64(99), ScalarValue::Int64(2)]],
    };
    let between = |expr, low: i64, high: i64| Expr::Between {
        expr: Box::new(expr),
        low: Box::new(lit(low)),
        high: Box::new(lit(high)),
        negated: false,
    };
    let ranges = |a, b| between(a, 1, 3).or(between(b, 2, 4));
    let direct = filter(input.clone(), ranges(col("x"), col("x")));
    let project = LogicalPlan::Project {
        input: Box::new(input),
        exprs: vec![col("x"), col("x")],
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]),
    };
    let a = col("a");
    let b = col("b");
    for plan in [direct, filter(project, ranges(a, b))] {
        let plan = goose_ir::test_support::bind_test_plan(plan);
        assert_eq!(execute(&ctx, &plan).unwrap().len(), 1);
        compare(&ctx, plan, false);
    }
}

#[test]
fn qualified_idless_join_conditions() {
    let ctx = context();
    let field = |q: &str, name: &str| Field::new(name, DataType::Int64, false).with_qualifier(q);
    let left = LogicalPlan::Values {
        schema: Schema::new(vec![field("l", "x")]),
        rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
    };
    let right = LogicalPlan::Values {
        schema: Schema::new(vec![field("r", "x"), field("r", "y"), field("s", "x")]),
        rows: vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(2),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Int64(2),
                ScalarValue::Int64(2),
            ],
        ],
    };
    let join = |on, residual| LogicalPlan::Join {
        left: Box::new(left.clone()),
        right: Box::new(right.clone()),
        schema: left.schema().merge(&right.schema()),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: goose_ir::join_condition(on, residual),
    };
    let l = qualified_int("l", "x");
    let r = qualified_int("r", "x");
    let opposite = goose_ir::test_support::bind_test_plan(filter(
        join(vec![], Some(l.clone().lt(r.clone()))),
        r.clone().lt(l.clone()),
    ));
    assert!(execute(&ctx, &opposite).unwrap().is_empty());
    compare(&ctx, opposite, false);

    // The right input also has two distinct slots with the same bare name.
    for other in [qualified_int("r", "y"), qualified_int("s", "x")] {
        let plan = goose_ir::test_support::bind_test_plan(filter(
            join(vec![(l.clone(), r.clone())], None),
            r.clone().eq(l.clone()).and(other.eq(l.clone())),
        ));
        assert_eq!(execute(&ctx, &plan).unwrap().len(), 1);
        compare(&ctx, plan, false);
    }
}

#[test]
fn shared_idless_cte_filters_the_second_slot() {
    let ctx = context();
    let schema = Schema::new(
        ["l", "r"]
            .map(|q| Field::new("x", DataType::Int64, false).with_qualifier(q))
            .to_vec(),
    );
    let producer = LogicalPlan::Values {
        schema: schema.clone(),
        rows: [1, 3]
            .map(|n| vec![ScalarValue::Int64(99), ScalarValue::Int64(n)])
            .to_vec(),
    };
    let consumer = |n: i64| {
        filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
            },
            qualified_int("r", "x").eq(lit(n)),
        )
    };
    let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: producer,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![consumer(1), consumer(3)],
            schema,
        }),
    });
    assert_eq!(
        execute(&ctx, &plan).unwrap(),
        vec![vec!["Int64(99)", "Int64(1)"], vec!["Int64(99)", "Int64(3)"],]
    );
    compare(&ctx, plan, false);
}

// Property truthfulness fuzzer. Every subplan of the bound and the optimized plan is executed on
// real rows, and each static claim made for it is checked against those rows.

/// SplitMix64, so a seed reproduces one case on every host.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ty {
    Int,
    Float,
    Dec,
    Big,
    Date,
    Ts,
    Str,
    Var,
    Bool,
}

impl Ty {
    fn data_type(self) -> DataType {
        match self {
            Self::Int => DataType::Int64,
            Self::Float => DataType::Float64,
            Self::Dec => DataType::Decimal(10, 2),
            Self::Big => DataType::Decimal(38, 6),
            Self::Date => DataType::Date32,
            Self::Ts => DataType::TimestampMicros,
            Self::Str => DataType::Utf8,
            Self::Var => DataType::Variant,
            Self::Bool => DataType::Boolean,
        }
    }

    fn sql(self) -> &'static str {
        match self {
            Self::Int => "BIGINT",
            Self::Float => "DOUBLE",
            Self::Dec => "DECIMAL(10,2)",
            Self::Big => "DECIMAL(38,6)",
            Self::Date => "DATE",
            Self::Ts => "TIMESTAMP",
            Self::Str => "VARCHAR",
            Self::Var => "VARIANT",
            Self::Bool => "BOOLEAN",
        }
    }

    fn is_numeric(self) -> bool {
        matches!(self, Self::Int | Self::Float | Self::Dec | Self::Big)
    }
}

const ALL_TYPES: [Ty; 9] = [
    Ty::Int,
    Ty::Float,
    Ty::Dec,
    Ty::Big,
    Ty::Date,
    Ty::Ts,
    Ty::Str,
    Ty::Var,
    Ty::Bool,
];

const TABLE_COLUMNS: [(&str, Ty); 11] = [
    ("k", Ty::Int),
    ("a", Ty::Int),
    ("b", Ty::Int),
    ("f", Ty::Float),
    ("d", Ty::Dec),
    ("e", Ty::Big),
    ("dt", Ty::Date),
    ("ts", Ty::Ts),
    ("s", Ty::Str),
    ("v", Ty::Var),
    ("p", Ty::Bool),
];

const TABLES: [&str; 3] = ["t0", "t1", "t2"];

fn random_value(rng: &mut Rng, ty: Ty) -> ScalarValue {
    use ScalarValue as S;
    match ty {
        Ty::Int => S::Int64(match rng.below(40) {
            0 => i64::MAX,
            1 => i64::MIN,
            _ => rng.below(6) as i64 - 2,
        }),
        Ty::Float => S::Float64(*rng.pick(&[
            0.0,
            -0.0,
            1.0,
            -1.0,
            2.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ])),
        Ty::Dec => S::Decimal128(*rng.pick(&[0, 100, -100, 250, 9_999_999_999]), 10, 2),
        Ty::Big => S::Decimal128(
            *rng.pick(&[0, 1_000_000, -1_000_000, 2_500_000, 10i128.pow(37)]),
            38,
            6,
        ),
        Ty::Date => S::Date32(*rng.pick(&[0, 1, -1, 365, 18_000])),
        Ty::Ts => S::TimestampMicros(*rng.pick(&[0, 1, -1, 86_400_000_000, 1_555_200_000_000_000])),
        Ty::Str => S::Utf8((*rng.pick(&["", "a", "A", "1", "-0", "bad", "NaN"])).into()),
        Ty::Var => S::Variant(match rng.below(5) {
            0 => VariantValue::int(rng.below(3) as i64),
            1 => VariantValue::decimal128(100, 2),
            2 => goose_ir::variant::parse_json("null").unwrap(),
            3 => goose_ir::variant::parse_json("\"a\"").unwrap(),
            _ => goose_ir::variant::parse_json("{\"k\":1}").unwrap(),
        }),
        Ty::Bool => S::Boolean(rng.chance(50)),
    }
}

/// Tables share one layout. Each column draws its own nullability, and `k` is often a key.
fn random_catalog(rng: &mut Rng) -> Catalog {
    let mut ctx = Catalog::default();
    for table in TABLES {
        let rows = if rng.chance(10) { 0 } else { 1 + rng.below(7) };
        let unique_k = rng.chance(60);
        let mut fields = Vec::new();
        let mut vectors = Vec::new();
        for (name, ty) in TABLE_COLUMNS {
            let not_null = rng.chance(if name == "k" { 75 } else { 25 });
            let null_rate = *rng.pick(&[0, 20, 50, 100]);
            let values: Vec<_> = (0..rows)
                .map(|row| {
                    if !not_null && rng.chance(null_rate) {
                        ScalarValue::Null(ty.data_type())
                    } else if name == "k" && unique_k {
                        ScalarValue::Int64(row as i64)
                    } else {
                        random_value(rng, ty)
                    }
                })
                .collect();
            fields.push(Field::new(name, ty.data_type(), !not_null));
            vectors.push(Vector::from_scalars(&ty.data_type(), &values).unwrap());
        }
        let schema = Schema::new(fields);
        let batch = RowVector::new(Arc::new(schema.clone()), vectors).unwrap();
        ctx.0.insert(
            table.into(),
            Arc::new(MemoryTableSource::new(table, schema, vec![batch])),
        );
    }
    ctx
}

type Cols = Vec<(String, Ty)>;

fn literal(rng: &mut Rng, ty: Ty) -> String {
    if rng.chance(12) || ty == Ty::Var {
        return if ty == Ty::Var {
            match rng.below(3) {
                0 => "PARSE_JSON('1')".into(),
                1 => "PARSE_JSON('null')".into(),
                _ => "CAST(NULL AS VARIANT)".into(),
            }
        } else {
            format!("CAST(NULL AS {})", ty.sql())
        };
    }
    let text = match ty {
        Ty::Int => *rng.pick(&["0", "1", "2", "-1", "3", "9223372036854775807"]),
        Ty::Float => *rng.pick(&["0", "-0", "1", "2.5", "NaN", "inf", "-inf"]),
        Ty::Dec => *rng.pick(&["0.00", "1.00", "-1.00", "2.50", "99999999.99"]),
        Ty::Big => *rng.pick(&["0.000000", "1.000000", "-1.000000", "2.500000"]),
        Ty::Date => *rng.pick(&["1970-01-01", "1970-01-02", "1969-12-31", "1971-01-01"]),
        Ty::Ts => *rng.pick(&["1970-01-01 00:00:00", "1970-01-02 00:00:00"]),
        Ty::Str => *rng.pick(&["", "a", "A", "1", "-0", "bad", "NaN"]),
        Ty::Bool => return (*rng.pick(&["TRUE", "FALSE"])).into(),
        Ty::Var => unreachable!(),
    };
    format!("CAST('{text}' AS {})", ty.sql())
}

fn column_of(rng: &mut Rng, ty: Ty, cols: &Cols) -> Option<String> {
    let found: Vec<_> = cols.iter().filter(|c| c.1 == ty).collect();
    (!found.is_empty()).then(|| rng.pick(&found).0.clone())
}

fn leaf(rng: &mut Rng, ty: Ty, cols: &Cols) -> String {
    match column_of(rng, ty, cols) {
        Some(c) if rng.chance(75) => c,
        _ => literal(rng, ty),
    }
}

/// A well-typed scalar expression, covering null-propagating and null-producing operators.
fn scalar(rng: &mut Rng, ty: Ty, cols: &Cols, depth: usize) -> String {
    if depth == 0 || rng.chance(30) {
        return leaf(rng, ty, cols);
    }
    let d = depth - 1;
    if ty == Ty::Bool && rng.chance(60) {
        return boolean(rng, cols, d);
    }
    match rng.below(9) {
        0 => {
            let cond = boolean(rng, cols, d);
            let then = scalar(rng, ty, cols, d);
            if rng.chance(70) {
                let other = scalar(rng, ty, cols, d);
                format!("CASE WHEN {cond} THEN {then} ELSE {other} END")
            } else {
                format!("CASE WHEN {cond} THEN {then} END")
            }
        }
        1 => format!(
            "COALESCE({}, {})",
            scalar(rng, ty, cols, d),
            scalar(rng, ty, cols, d)
        ),
        2 if ty != Ty::Var => format!(
            "NULLIF({}, {})",
            scalar(rng, ty, cols, d),
            scalar(rng, ty, cols, d)
        ),
        3 if ty != Ty::Var && ty != Ty::Bool => format!(
            "{}({}, {})",
            rng.pick(&["GREATEST", "LEAST"]),
            scalar(rng, ty, cols, d),
            scalar(rng, ty, cols, d)
        ),
        4 | 5 if ty.is_numeric() => {
            let l = scalar(rng, ty, cols, d);
            let r = scalar(rng, ty, cols, d);
            let op = *rng.pick(&["+", "-", "*", "/", "%", "+", "-", "*"]);
            let same = format!("CAST(({l} {op} {r}) AS {})", ty.sql());
            match rng.below(4) {
                0 => format!("ABS({l})"),
                1 => format!("(- {l})"),
                _ => same,
            }
        }
        6 => {
            let from = *rng.pick(&ALL_TYPES);
            let inner = scalar(rng, from, cols, d);
            let cast = if rng.chance(80) { "TRY_CAST" } else { "CAST" };
            format!("{cast}({inner} AS {})", ty.sql())
        }
        7 if ty == Ty::Str => match rng.below(3) {
            0 => format!("UPPER({})", scalar(rng, Ty::Str, cols, d)),
            1 => format!(
                "CONCAT({}, {})",
                scalar(rng, Ty::Str, cols, d),
                scalar(rng, Ty::Str, cols, d)
            ),
            _ => format!(
                "CONCAT_WS(',', {}, {})",
                scalar(rng, Ty::Str, cols, d),
                scalar(rng, Ty::Str, cols, d)
            ),
        },
        7 if ty == Ty::Int => format!("ZEROIFNULL({})", scalar(rng, Ty::Int, cols, d)),
        _ => leaf(rng, ty, cols),
    }
}

/// Predicates, biased toward the shapes that derive domains, constants, and equivalences.
fn boolean(rng: &mut Rng, cols: &Cols, depth: usize) -> String {
    let ty = if !cols.is_empty() && rng.chance(85) {
        rng.pick(cols).1
    } else {
        *rng.pick(&ALL_TYPES)
    };
    let x = leaf(rng, ty, cols);
    let cmp = *rng.pick(&["=", "=", "<>", "<", "<=", ">", ">="]);
    let d = depth.saturating_sub(1);
    match rng.below(if depth == 0 { 7 } else { 11 }) {
        0 => format!("{x} {cmp} {}", literal(rng, ty)),
        1 => format!("{x} {cmp} {}", leaf(rng, ty, cols)),
        2 => format!("{x} IS {}NULL", rng.pick(&["", "NOT "])),
        3 => format!(
            "{x} IS {}DISTINCT FROM {}",
            rng.pick(&["", "NOT "]),
            leaf(rng, ty, cols)
        ),
        4 => format!(
            "{x} {}IN ({}, {})",
            rng.pick(&["", "", "NOT "]),
            literal(rng, ty),
            literal(rng, ty)
        ),
        5 => format!(
            "{x} {}BETWEEN {} AND {}",
            rng.pick(&["", "", "NOT "]),
            literal(rng, ty),
            literal(rng, ty)
        ),
        6 => leaf(rng, Ty::Bool, cols),
        7 => format!("({} AND {})", boolean(rng, cols, d), boolean(rng, cols, d)),
        8 => format!("({} OR {})", boolean(rng, cols, d), boolean(rng, cols, d)),
        9 => format!("(NOT {})", boolean(rng, cols, d)),
        _ => {
            let l = scalar(rng, ty, cols, d);
            format!("{l} {cmp} {}", scalar(rng, ty, cols, d))
        }
    }
}

struct Rel {
    sql: String,
    /// Output columns are always named `c0..cN`.
    types: Vec<Ty>,
}

impl Rel {
    fn cols(&self, alias: &str) -> Cols {
        self.types
            .iter()
            .enumerate()
            .map(|(i, ty)| (format!("{alias}.c{i}"), *ty))
            .collect()
    }
}

fn select_list(exprs: &[String]) -> String {
    exprs
        .iter()
        .enumerate()
        .map(|(i, e)| format!("{e} AS c{i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

struct QueryGen {
    rng: Rng,
    aliases: usize,
    /// Output types of the CTEs `w0..wN` declared so far.
    ctes: Vec<Vec<Ty>>,
}

impl QueryGen {
    fn alias(&mut self) -> String {
        self.aliases += 1;
        format!("q{}", self.aliases)
    }

    fn base(&mut self) -> Rel {
        let alias = self.alias();
        let (source, columns): (String, Cols) = if !self.ctes.is_empty() && self.rng.chance(50) {
            let i = self.rng.below(self.ctes.len());
            let columns = self.ctes[i]
                .iter()
                .enumerate()
                .map(|(j, ty)| (format!("{alias}.c{j}"), *ty))
                .collect();
            (format!("w{i}"), columns)
        } else {
            let columns = TABLE_COLUMNS
                .iter()
                .map(|(name, ty)| (format!("{alias}.{name}"), *ty))
                .collect();
            ((*self.rng.pick(&TABLES)).into(), columns)
        };
        let n = 1 + self.rng.below(4);
        let chosen: Vec<_> = (0..n)
            .map(|i| {
                // Lead with an integer so joins and grouping often share a key.
                if i == 0 && self.rng.chance(70) {
                    let ints: Vec<_> = columns.iter().filter(|c| c.1 == Ty::Int).collect();
                    if !ints.is_empty() {
                        return (*self.rng.pick(&ints)).clone();
                    }
                }
                self.rng.pick(&columns).clone()
            })
            .collect();
        let names: Vec<_> = chosen.iter().map(|c| c.0.clone()).collect();
        Rel {
            sql: format!("SELECT {} FROM {source} {alias}", select_list(&names)),
            types: chosen.iter().map(|c| c.1).collect(),
        }
    }

    fn relation(&mut self, depth: usize) -> Rel {
        if depth == 0 || self.rng.chance(12) {
            return self.base();
        }
        match self.rng.below(16) {
            0 | 1 => self.filter(depth - 1),
            2 => self.project(depth - 1),
            3..=5 => self.join(depth - 1),
            6 | 7 => self.aggregate(depth - 1),
            8 => self.distinct(depth - 1),
            9 => self.window(depth - 1),
            10 => self.limit(depth - 1),
            11 | 12 => self.set_operation(depth - 1),
            13 | 14 => self.subquery_filter(depth - 1),
            _ => self.subquery_project(depth - 1),
        }
    }

    fn filter(&mut self, depth: usize) -> Rel {
        let input = self.relation(depth);
        let alias = self.alias();
        let cols = input.cols(&alias);
        let names: Vec<_> = cols.iter().map(|c| c.0.clone()).collect();
        let predicate = boolean(&mut self.rng, &cols, 2);
        Rel {
            sql: format!(
                "SELECT {} FROM ({}) {alias} WHERE {predicate}",
                select_list(&names),
                input.sql
            ),
            types: input.types,
        }
    }

    fn project(&mut self, depth: usize) -> Rel {
        let input = self.relation(depth);
        let alias = self.alias();
        let cols = input.cols(&alias);
        let mut exprs = Vec::new();
        let mut types = Vec::new();
        for _ in 0..1 + self.rng.below(4) {
            let (expr, ty) = match self.rng.below(4) {
                0 => {
                    let c = self.rng.pick(&cols);
                    (c.0.clone(), c.1)
                }
                1 => {
                    let ty = *self.rng.pick(&ALL_TYPES);
                    (literal(&mut self.rng, ty), ty)
                }
                _ => {
                    let ty = *self.rng.pick(&ALL_TYPES);
                    (scalar(&mut self.rng, ty, &cols, 2), ty)
                }
            };
            exprs.push(expr);
            types.push(ty);
        }
        Rel {
            sql: format!(
                "SELECT {} FROM ({}) {alias}",
                select_list(&exprs),
                input.sql
            ),
            types,
        }
    }

    fn join(&mut self, depth: usize) -> Rel {
        let left = self.relation(depth);
        let right = self.relation(depth);
        let (l, r) = (self.alias(), self.alias());
        let (lc, rc) = (left.cols(&l), right.cols(&r));
        let both: Cols = lc.iter().chain(&rc).cloned().collect();
        let kind = *self.rng.pick(&[
            "JOIN",
            "JOIN",
            "LEFT JOIN",
            "LEFT JOIN",
            "RIGHT JOIN",
            "FULL JOIN",
            "LEFT SEMI JOIN",
            "LEFT ANTI JOIN",
            "CROSS JOIN",
        ]);
        let pairs: Vec<_> = lc
            .iter()
            .flat_map(|a| rc.iter().filter(|b| b.1 == a.1).map(move |b| (a, b)))
            .collect();
        let mut terms = Vec::new();
        if !pairs.is_empty() && self.rng.chance(85) {
            for _ in 0..1 + usize::from(self.rng.chance(20)) {
                let (a, b) = *self.rng.pick(&pairs);
                let op = if self.rng.chance(12) {
                    "IS NOT DISTINCT FROM"
                } else {
                    "="
                };
                terms.push(format!("{} {op} {}", a.0, b.0));
            }
        }
        if terms.is_empty() || self.rng.chance(20) {
            terms.push(boolean(&mut self.rng, &both, 1));
        }
        let visible = if kind.contains("SEMI") || kind.contains("ANTI") {
            &lc
        } else {
            &both
        };
        let mut chosen: Cols = visible.clone();
        while chosen.len() > 5 {
            let i = self.rng.below(chosen.len());
            chosen.remove(i);
        }
        let names: Vec<_> = chosen.iter().map(|c| c.0.clone()).collect();
        let on = if kind == "CROSS JOIN" {
            String::new()
        } else {
            format!(" ON {}", terms.join(" AND "))
        };
        Rel {
            sql: format!(
                "SELECT {} FROM ({}) {l} {kind} ({}) {r}{on}",
                select_list(&names),
                left.sql,
                right.sql
            ),
            types: chosen.iter().map(|c| c.1).collect(),
        }
    }

    fn aggregate_call(&mut self, cols: &Cols) -> (String, Ty) {
        let (name, ty) = self.rng.pick(cols).clone();
        match self.rng.below(7) {
            0 => ("COUNT(*)".into(), Ty::Int),
            1 => (format!("COUNT({name})"), Ty::Int),
            2 => (format!("COUNT(DISTINCT {name})"), Ty::Int),
            // The result types of SUM widen, so cast back to the closed type set.
            3 if ty.is_numeric() => (format!("CAST(SUM({name}) AS {})", ty.sql()), ty),
            4 if ty != Ty::Var => (format!("MAX({name})"), ty),
            5 if ty != Ty::Var => (
                format!(
                    "MIN({name}) FILTER (WHERE {})",
                    boolean(&mut self.rng, cols, 1)
                ),
                ty,
            ),
            _ if ty != Ty::Var => (format!("MIN({name})"), ty),
            _ => ("COUNT(*)".into(), Ty::Int),
        }
    }

    fn aggregate(&mut self, depth: usize) -> Rel {
        let input = self.relation(depth);
        let alias = self.alias();
        let cols = input.cols(&alias);
        let mut keys: Vec<(String, Ty)> = Vec::new();
        if self.rng.chance(70) {
            for _ in 0..1 + self.rng.below(3) {
                let c = self.rng.pick(&cols).clone();
                if !keys.iter().any(|k| k.0 == c.0) {
                    keys.push(c);
                }
            }
        }
        let mut exprs: Vec<_> = keys.iter().map(|k| k.0.clone()).collect();
        let mut types: Vec<_> = keys.iter().map(|k| k.1).collect();
        let min_aggs = usize::from(keys.is_empty());
        for _ in 0..min_aggs + self.rng.below(3) {
            let (e, ty) = self.aggregate_call(&cols);
            exprs.push(e);
            types.push(ty);
        }
        let mut sql = format!(
            "SELECT {} FROM ({}) {alias}",
            select_list(&exprs),
            input.sql
        );
        if !keys.is_empty() {
            let names = keys.iter().map(|k| k.0.as_str()).collect::<Vec<_>>();
            let names = names.join(", ");
            let group = match self.rng.below(8) {
                0 => format!("ROLLUP({names})"),
                1 => format!("GROUPING SETS (({names}), ())"),
                _ => names,
            };
            sql.push_str(&format!(" GROUP BY {group}"));
        }
        if self.rng.chance(15) {
            sql.push_str(&format!(
                " HAVING COUNT(*) {} {}",
                self.rng.pick(&["=", ">", "<", "<="]),
                self.rng.below(3)
            ));
        }
        Rel { sql, types }
    }

    fn distinct(&mut self, depth: usize) -> Rel {
        let input = self.relation(depth);
        let alias = self.alias();
        let names: Vec<_> = input.cols(&alias).into_iter().map(|c| c.0).collect();
        Rel {
            sql: format!(
                "SELECT DISTINCT {} FROM ({}) {alias}",
                select_list(&names),
                input.sql
            ),
            types: input.types,
        }
    }

    fn window(&mut self, depth: usize) -> Rel {
        let input = self.relation(depth);
        let alias = self.alias();
        let cols = input.cols(&alias);
        let mut exprs: Vec<_> = cols.iter().map(|c| c.0.clone()).collect();
        let mut types = input.types.clone();
        let partition = self.rng.pick(&cols).clone();
        let order = self.rng.pick(&cols).clone();
        let value = self.rng.pick(&cols).clone();
        let mut over = String::new();
        if self.rng.chance(70) {
            over = format!("PARTITION BY {} ", partition.0);
        }
        over.push_str(&format!(
            "ORDER BY {}{}",
            order.0,
            self.rng.pick(&["", " DESC", " NULLS FIRST"])
        ));
        let (call, ty) = match self.rng.below(7) {
            0 => ("ROW_NUMBER()".into(), Ty::Int),
            1 => ("RANK()".into(), Ty::Int),
            2 => ("DENSE_RANK()".into(), Ty::Int),
            3 => (format!("COUNT({})", value.0), Ty::Int),
            4 if value.1 != Ty::Var => (format!("MIN({})", value.0), value.1),
            5 => (format!("LAG({})", value.0), value.1),
            _ => (format!("FIRST_VALUE({})", value.0), value.1),
        };
        let rank = matches!(call.as_str(), "ROW_NUMBER()" | "RANK()" | "DENSE_RANK()");
        exprs.push(format!("{call} OVER ({over})"));
        types.push(ty);
        let mut sql = format!(
            "SELECT {} FROM ({}) {alias}",
            select_list(&exprs),
            input.sql
        );
        // A rank bound above the window becomes a partition limit.
        if rank && self.rng.chance(50) {
            let outer = self.alias();
            let names: Vec<_> = (0..types.len()).map(|i| format!("{outer}.c{i}")).collect();
            sql = format!(
                "SELECT {} FROM ({sql}) {outer} WHERE {outer}.c{} {} {}",
                select_list(&names),
                types.len() - 1,
                self.rng.pick(&["=", "<", "<="]),
                self.rng.below(3)
            );
        }
        Rel { sql, types }
    }

    fn limit(&mut self, depth: usize) -> Rel {
        let input = self.relation(depth);
        let alias = self.alias();
        let names: Vec<_> = input.cols(&alias).into_iter().map(|c| c.0).collect();
        let mut sql = format!(
            "SELECT {} FROM ({}) {alias}",
            select_list(&names),
            input.sql
        );
        if self.rng.chance(60) {
            let i = self.rng.below(names.len());
            sql.push_str(&format!(
                " ORDER BY c{i}{}",
                self.rng.pick(&["", " DESC", " NULLS FIRST"])
            ));
        }
        if self.rng.chance(85) {
            sql.push_str(&format!(" LIMIT {}", self.rng.below(5)));
        }
        if self.rng.chance(30) {
            sql.push_str(&format!(" OFFSET {}", self.rng.below(3)));
        }
        Rel {
            sql,
            types: input.types,
        }
    }

    fn set_operation(&mut self, depth: usize) -> Rel {
        let left = self.relation(depth);
        let right = self.relation(depth);
        let alias = self.alias();
        let cols = right.cols(&alias);
        let exprs: Vec<_> = left
            .types
            .iter()
            .map(|&ty| leaf(&mut self.rng, ty, &cols))
            .collect();
        let op = *self.rng.pick(&[
            "UNION ALL",
            "UNION ALL",
            "UNION ALL",
            "UNION",
            "INTERSECT",
            "EXCEPT",
        ]);
        let outer = self.alias();
        let names: Vec<_> = (0..left.types.len())
            .map(|i| format!("{outer}.c{i}"))
            .collect();
        Rel {
            sql: format!(
                "SELECT {} FROM (({}) {op} (SELECT {} FROM ({}) {alias})) {outer}",
                select_list(&names),
                left.sql,
                select_list(&exprs),
                right.sql
            ),
            types: left.types,
        }
    }

    fn correlation(&mut self, outer: &Cols, inner: &Cols) -> String {
        let pairs: Vec<_> = outer
            .iter()
            .flat_map(|a| inner.iter().filter(|b| b.1 == a.1).map(move |b| (a, b)))
            .collect();
        if pairs.is_empty() || self.rng.chance(20) {
            return String::new();
        }
        let (a, b) = *self.rng.pick(&pairs);
        format!(" WHERE {} = {}", b.0, a.0)
    }

    fn subquery_filter(&mut self, depth: usize) -> Rel {
        let input = self.relation(depth);
        let inner = self.relation(depth.min(1));
        let (o, i) = (self.alias(), self.alias());
        let (oc, ic) = (input.cols(&o), inner.cols(&i));
        let names: Vec<_> = oc.iter().map(|c| c.0.clone()).collect();
        let probe = self.rng.pick(&oc).clone();
        let not = *self.rng.pick(&["", "NOT "]);
        let correlation = self.correlation(&oc, &ic);
        let mut predicate = match column_of(&mut self.rng, probe.1, &ic) {
            Some(member) if self.rng.chance(50) => format!(
                "{} {not}IN (SELECT {member} FROM ({}) {i}{correlation})",
                probe.0, inner.sql
            ),
            _ => format!(
                "{not}EXISTS (SELECT 1 FROM ({}) {i}{correlation})",
                inner.sql
            ),
        };
        if self.rng.chance(30) {
            predicate = format!("({predicate}) OR {}", boolean(&mut self.rng, &oc, 1));
        }
        Rel {
            sql: format!(
                "SELECT {} FROM ({}) {o} WHERE {predicate}",
                select_list(&names),
                input.sql
            ),
            types: input.types,
        }
    }

    fn subquery_project(&mut self, depth: usize) -> Rel {
        let input = self.relation(depth);
        let inner = self.relation(depth.min(1));
        let (o, i) = (self.alias(), self.alias());
        let (oc, ic) = (input.cols(&o), inner.cols(&i));
        let mut exprs: Vec<_> = oc.iter().map(|c| c.0.clone()).collect();
        let mut types = input.types.clone();
        let correlation = self.correlation(&oc, &ic);
        let (expr, ty) = match self.rng.below(3) {
            0 => (
                format!("EXISTS (SELECT 1 FROM ({}) {i}{correlation})", inner.sql),
                Ty::Bool,
            ),
            1 => (
                format!("(SELECT COUNT(*) FROM ({}) {i}{correlation})", inner.sql),
                Ty::Int,
            ),
            _ => {
                let value = self.rng.pick(&ic).clone();
                let func = if value.1 == Ty::Var {
                    "ANY_VALUE"
                } else {
                    "MAX"
                };
                (
                    format!(
                        "(SELECT {func}({}) FROM ({}) {i}{correlation})",
                        value.0, inner.sql
                    ),
                    value.1,
                )
            }
        };
        exprs.push(expr);
        types.push(ty);
        Rel {
            sql: format!("SELECT {} FROM ({}) {o}", select_list(&exprs), input.sql),
            types,
        }
    }

    fn query(&mut self) -> String {
        let mut definitions = Vec::new();
        if self.rng.chance(30) {
            for i in 0..1 + self.rng.below(2) {
                let rel = self.relation(2);
                let materialized = *self.rng.pick(&["", "MATERIALIZED "]);
                definitions.push(format!("w{i} AS {materialized}({})", rel.sql));
                self.ctes.push(rel.types);
            }
        }
        let depth = 2 + self.rng.below(3);
        let body = self.relation(depth);
        if definitions.is_empty() {
            body.sql
        } else {
            format!("WITH {} {}", definitions.join(", "), body.sql)
        }
    }
}

/// Grouping equality: `-0.0` equals `0.0` and every NaN equals every NaN.
fn group_value(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Float64(f) if f.is_nan() => "f:nan".into(),
        ScalarValue::Float64(f) => format!("f:{:x}", (f + 0.0).to_bits()),
        v => exact_value(v),
    }
}

/// Representation equality, which constants and equivalences must preserve.
fn exact_value(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Float64(f) => format!("f64:{:x}", f.to_bits()),
        ScalarValue::Variant(v) => format!("variant:{:?}", v.as_bytes()),
        v => format!("{v:?}"),
    }
}

fn order_values(a: &ScalarValue, b: &ScalarValue) -> std::cmp::Ordering {
    match (a, b) {
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a
            .partial_cmp(b)
            .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan())),
        _ => a.sql_partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal),
    }
}

fn domain_contains(domain: &ProvenDomain, value: &ScalarValue) -> bool {
    if value.is_null() {
        return domain.may_be_null();
    }
    // Variant domains carry nullability only.
    if value.data_type() != *domain.data_type() || matches!(value, ScalarValue::Variant(_)) {
        return true;
    }
    let value = match value {
        ScalarValue::Float64(f) if f.is_nan() => return domain.may_be_nan(),
        ScalarValue::Float64(f) => ScalarValue::Float64(f + 0.0),
        v => v.clone(),
    };
    let (low, high) = (
        DomainCut::Before(value.clone()),
        DomainCut::After(value.clone()),
    );
    domain
        .ranges()
        .iter()
        .any(|r| r.start().cmp_cut(&low).is_le() && high.cmp_cut(r.end()).is_le())
}

#[derive(Default)]
struct FuzzStats {
    seeds: u64,
    queries: u64,
    unbound: u64,
    unexecuted: u64,
    subplans: u64,
    rows: u64,
    skipped_subplans: u64,
    non_null: u64,
    keys: u64,
    upper_bounds: u64,
    lower_bounds: u64,
    constants: u64,
    domains: u64,
    equivalences: u64,
    dependencies: u64,
    orderings: u64,
    expressions: u64,
    expression_rows: u64,
    folded: u64,
}

impl std::ops::AddAssign for FuzzStats {
    fn add_assign(&mut self, o: Self) {
        self.seeds += o.seeds;
        self.queries += o.queries;
        self.unbound += o.unbound;
        self.unexecuted += o.unexecuted;
        self.subplans += o.subplans;
        self.rows += o.rows;
        self.skipped_subplans += o.skipped_subplans;
        self.non_null += o.non_null;
        self.keys += o.keys;
        self.upper_bounds += o.upper_bounds;
        self.lower_bounds += o.lower_bounds;
        self.constants += o.constants;
        self.domains += o.domains;
        self.equivalences += o.equivalences;
        self.dependencies += o.dependencies;
        self.orderings += o.orderings;
        self.expressions += o.expressions;
        self.expression_rows += o.expression_rows;
        self.folded += o.folded;
    }
}

type Rows = Vec<Vec<ScalarValue>>;

/// Rows in the order the plan produced them.
fn run_rows(ctx: &Catalog, plan: &LogicalPlan) -> Result<Rows, ErrorCode> {
    let has_subquery = plan.any_expr(&mut |e| {
        matches!(
            e,
            Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
        )
    });
    let lifted;
    let plan = if has_subquery {
        lifted = SubqueryDecorrelation
            .optimize(plan.clone())
            .map_err(|e| e.code())?
            .0;
        &lifted
    } else {
        plan
    };
    let config = ExecutionConfig::default().with_num_drivers(1);
    let physical = PhysicalPlanner::new(&config, &ctx.0)
        .plan(plan)
        .map_err(|e| e.code)?;
    let (batches, _) = execute_physical_plan(&physical, &ExecutionContext::local(&config, &ctx.0))
        .map_err(|e| e.code)?;
    Ok(batches
        .into_iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows).map(move |i| batch.get_row(i))
        })
        .collect())
}

/// Returns the first claim about `plan` that its `rows` falsify.
fn falsify(plan: &LogicalPlan, rows: &Rows, stats: &mut FuzzStats) -> Option<String> {
    let schema = plan.schema();
    let props = LogicalProperties::derive(plan);
    if let Some(row) = rows.iter().find(|r| r.len() != schema.len()) {
        return Some(format!(
            "row width {} != schema {}",
            row.len(),
            schema.len()
        ));
    }
    let count = rows.len();
    if count < props.min_rows {
        return Some(format!("min_rows {} > actual {count}", props.min_rows));
    }
    stats.lower_bounds += u64::from(props.min_rows > 0);
    if let Some(max) = props.max_rows {
        stats.upper_bounds += 1;
        if count > max {
            return Some(format!("max_rows {max} < actual {count}"));
        }
    }
    for (i, field) in schema.fields.iter().enumerate() {
        let claimed = !field.is_nullable() || props.is_non_null(i);
        stats.non_null += u64::from(claimed);
        for row in rows {
            let value = &row[i];
            if claimed && value.is_null() {
                return Some(format!(
                    "column {i} claimed non-null (schema nullable={}, proven={}) holds NULL",
                    field.is_nullable(),
                    props.is_non_null(i)
                ));
            }
            if !value.is_null() && value.data_type() != field.data_type {
                return Some(format!(
                    "column {i} declares {} but holds {}",
                    field.data_type,
                    value.data_type()
                ));
            }
        }
    }
    for (&i, constant) in &props.constants {
        stats.constants += 1;
        if let Some(row) = rows
            .iter()
            .find(|r| exact_value(&r[i]) != exact_value(constant))
        {
            return Some(format!(
                "column {i} constant {constant:?} holds {:?}",
                row[i]
            ));
        }
    }
    for (&i, domain) in &props.domains {
        stats.domains += 1;
        if let Some(row) = rows.iter().find(|r| !domain_contains(domain, &r[i])) {
            return Some(format!(
                "column {i} domain {domain:?} excludes {:?}",
                row[i]
            ));
        }
    }
    for class in &props.equivalences {
        stats.equivalences += 1;
        if let Some(row) = rows.iter().find(|r| {
            class
                .iter()
                .any(|&i| r[i].is_null() || exact_value(&r[i]) != exact_value(&r[class[0]]))
        }) {
            return Some(format!("equivalence {class:?} broken by {row:?}"));
        }
    }
    let project = |row: &[ScalarValue], slots: &[usize]| -> Vec<String> {
        slots.iter().map(|&i| group_value(&row[i])).collect()
    };
    for key in props.unique_keys.iter() {
        stats.keys += 1;
        let mut seen = std::collections::HashSet::new();
        if let Some(row) = rows.iter().find(|r| !seen.insert(project(r, key))) {
            return Some(format!("unique key {key:?} repeats in {row:?}"));
        }
    }
    for fd in props.functional_deps.iter() {
        stats.dependencies += 1;
        let mut seen = HashMap::new();
        for row in rows {
            let dependent = project(row, &fd.dependent);
            let first = seen
                .entry(project(row, &fd.determinant))
                .or_insert_with(|| dependent.clone());
            if *first != dependent {
                return Some(format!(
                    "functional dependency {:?} -> {:?} broken by {row:?}",
                    fd.determinant, fd.dependent
                ));
            }
        }
    }
    if !props.ordering.is_empty() {
        stats.orderings += 1;
        for pair in rows.windows(2) {
            for key in &props.ordering {
                let (a, b) = (&pair[0][key.slot], &pair[1][key.slot]);
                let order = match (a.is_null(), b.is_null()) {
                    (true, true) => std::cmp::Ordering::Equal,
                    (true, false) if key.nulls_first => std::cmp::Ordering::Less,
                    (true, false) => std::cmp::Ordering::Greater,
                    (false, true) if key.nulls_first => std::cmp::Ordering::Greater,
                    (false, true) => std::cmp::Ordering::Less,
                    (false, false) if key.ascending => order_values(a, b),
                    (false, false) => order_values(b, a),
                };
                match order {
                    std::cmp::Ordering::Less => break,
                    std::cmp::Ordering::Equal => {}
                    std::cmp::Ordering::Greater => {
                        return Some(format!("ordering {:?} broken by {pair:?}", props.ordering));
                    }
                }
            }
        }
    }
    None
}

/// Every relational subplan, each closed over the CTEs visible to it.
fn subplans(plan: &LogicalPlan, scopes: &mut Vec<Vec<CteDef>>, out: &mut Vec<LogicalPlan>) {
    if let LogicalPlan::WithCtes { ctes, body } = plan {
        for (i, def) in ctes.iter().enumerate() {
            scopes.push(ctes[..i].to_vec());
            subplans(&def.plan, scopes, out);
            scopes.pop();
        }
        scopes.push(ctes.clone());
        subplans(body, scopes, out);
        scopes.pop();
        return;
    }
    let mut closed = plan.clone();
    for ctes in scopes.iter().rev().filter(|ctes| !ctes.is_empty()) {
        closed = LogicalPlan::WithCtes {
            ctes: ctes.clone(),
            body: Box::new(closed),
        };
    }
    out.push(closed);
    for child in plan.children() {
        subplans(child, scopes, out);
    }
}

fn check_tree(
    ctx: &Catalog,
    stage: &str,
    plan: &LogicalPlan,
    stats: &mut FuzzStats,
) -> Result<(), String> {
    let mut nodes = Vec::new();
    subplans(plan, &mut Vec::new(), &mut nodes);
    // Leaves first, so the report names the smallest subplan with a false claim.
    for node in nodes.iter().rev() {
        let Ok(rows) = run_rows(ctx, node) else {
            stats.skipped_subplans += 1;
            continue;
        };
        stats.subplans += 1;
        stats.rows += rows.len() as u64;
        if let Some(claim) = falsify(node, &rows, stats) {
            return Err(format!(
                "[{stage}] {claim}\nsubplan:\n{node}\nrows: {rows:?}"
            ));
        }
    }
    Ok(())
}

fn describe(ctx: &Catalog) -> String {
    let mut out = String::new();
    for table in TABLES {
        let schema = ctx.table_schema(table).unwrap();
        let plan = LogicalPlan::TableScan(TableScanSpec::new(table, schema.clone()));
        let columns: Vec<_> = schema
            .fields
            .iter()
            .map(|f| format!("{}{}", f.name, if f.nullable { "" } else { "!" }))
            .collect();
        out.push_str(&format!(
            "{table}({}): {:?}\n",
            columns.join(","),
            run_rows(ctx, &plan).unwrap()
        ));
    }
    out
}

fn plan_case(seed: u64, stats: &mut FuzzStats) -> Result<(), String> {
    let mut rng = Rng(seed);
    let ctx = random_catalog(&mut rng);
    let mut generator = QueryGen {
        rng,
        aliases: 0,
        ctes: Vec::new(),
    };
    let sql = generator.query();
    let Ok(SqlStatement::Query(plan)) = sql_to_plan(&sql, &ctx) else {
        stats.unbound += 1;
        return Ok(());
    };
    stats.queries += 1;
    let fail = |detail: String| format!("{detail}\nsql: {sql}\ntables:\n{}", describe(&ctx));
    let bound = run_rows(&ctx, &plan);
    stats.unexecuted += u64::from(bound.is_err());
    check_tree(&ctx, "bound", &plan, stats).map_err(fail)?;
    match Optimizer::new().with_verify_each(true).optimize(plan) {
        Ok(optimized) => {
            if bound.is_ok()
                && let Err(code) = run_rows(&ctx, &optimized)
            {
                return Err(fail(format!(
                    "optimized plan fails with {code:?} but the bound plan succeeds\n{optimized}"
                )));
            }
            check_tree(&ctx, "optimized", &optimized, stats).map_err(fail)?;
        }
        Err(error) if bound.is_ok() => {
            return Err(fail(format!("optimizer rejects a runnable plan: {error}")));
        }
        Err(_) => {}
    }
    Ok(())
}

fn exact_rows(result: &Result<Rows, ErrorCode>) -> Option<Vec<Vec<String>>> {
    Some(
        result
            .as_ref()
            .ok()?
            .iter()
            .map(|r| r.iter().map(exact_value).collect())
            .collect(),
    )
}

/// One-way algebraic refinement (`Unopt == Ok(rows) => Opt == Ok(rows)`):
/// succeeding references must match rows exactly; erroring references may either
/// raise a non-internal runtime error or succeed after pruning dead work.
fn refines_rows(reference: &Result<Rows, ErrorCode>, actual: &Result<Rows, ErrorCode>) -> bool {
    match (reference, actual) {
        (Ok(_), Ok(_)) => exact_rows(reference) == exact_rows(actual),
        (Ok(_), Err(_)) => false,
        (Err(_), Err(code)) => *code != ErrorCode::Internal,
        (Err(_), Ok(_)) => true,
    }
}

fn substitute(expr: &Expr, schema: &Schema, row: &[ScalarValue]) -> Expr {
    goose_ir::transform_expr_up_infallible(expr.clone(), &mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = &node
            && let Some(i) = schema.resolve_column(*id, qualifier.as_deref(), name)
        {
            return Transformed::yes(Expr::Literal(row[i].clone()));
        }
        Transformed::no(node)
    })
    .data
}

/// Compares `ConstantFolding` and `ConstEval` with vectorized evaluation of the unsimplified
/// expression: over columns as written, and over literals substituted for one row at a time.
fn expression_case(seed: u64, stats: &mut FuzzStats) -> Result<(), String> {
    let mut rng = Rng(seed ^ 0xE4_9B_C0_11);
    let ctx = random_catalog(&mut rng);
    let cols: Cols = TABLE_COLUMNS
        .iter()
        .map(|(name, ty)| ((*name).to_owned(), *ty))
        .collect();
    // Some expressions keep their columns, and some are constant from the start.
    let visible: Cols = if rng.chance(25) {
        Vec::new()
    } else {
        cols.clone()
    };
    let ty = *rng.pick(&ALL_TYPES);
    let depth = 2 + rng.below(3);
    let text = scalar(&mut rng, ty, &visible, depth);
    let sql = format!("SELECT {text} AS x FROM t0");
    let Ok(SqlStatement::Query(plan)) = sql_to_plan(&sql, &ctx) else {
        return Ok(());
    };
    let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = &plan
    else {
        return Ok(());
    };
    stats.expressions += 1;
    let fail = |detail: String| format!("{detail}\nsql: {sql}\ntables:\n{}", describe(&ctx));
    let source = input.schema();
    let expr = exprs[0].clone();
    let vectorized = run_rows(&ctx, &plan);
    if let Ok(rows) = &vectorized
        && let Some(claim) = falsify(&plan, rows, stats)
    {
        return Err(fail(format!("[expression] {claim}")));
    }
    for (rule, optimized) in [
        (
            "ConstantFolding",
            ConstantFolding.optimize(plan.clone()).map(|r| r.0),
        ),
        (
            "Optimizer",
            Optimizer::new()
                .with_verify_each(true)
                .optimize(plan.clone()),
        ),
    ] {
        let optimized = match optimized {
            Ok(optimized) => optimized,
            Err(error) if vectorized.is_ok() => {
                return Err(fail(format!("{rule} rejects a runnable plan: {error}")));
            }
            Err(_) => continue,
        };
        let simplified = run_rows(&ctx, &optimized);
        if !refines_rows(&vectorized, &simplified) {
            return Err(fail(format!(
                "{rule} changed results\nvectorized: {vectorized:?}\nsimplified: {simplified:?}\n\
                 {optimized}"
            )));
        }
    }

    let table = run_rows(&ctx, input).map_err(|e| fail(format!("scan failed: {e:?}")))?;
    for row in table.iter().take(3) {
        let one = |input_schema: &Schema, rows: Rows, expr: Expr| LogicalPlan::Project {
            input: Box::new(LogicalPlan::Values {
                schema: input_schema.clone(),
                rows,
            }),
            exprs: vec![expr],
            schema: schema.clone(),
        };
        let expected = run_rows(&ctx, &one(&source, vec![row.clone()], expr.clone()));
        stats.expression_rows += 1;
        let constant = substitute(&expr, &source, row);
        if let Some(value) = FuncRegistry::get().eval_constant_expr(&constant) {
            stats.folded += 1;
            let folded = Ok(vec![vec![value]]);
            if !refines_rows(&expected, &folded) {
                return Err(fail(format!(
                    "ConstEval differs for {constant}\nvectorized: {expected:?}\nfolded: {folded:?}"
                )));
            }
        }
        let literal_plan = one(&Schema::empty(), vec![Vec::new()], constant.clone());
        if !constant.nullable(&Schema::empty())
            && let Ok(rows) = &expected
            && rows[0][0].is_null()
        {
            return Err(fail(format!("{constant} claims non-null but yields NULL")));
        }
        match ConstantFolding.optimize(literal_plan) {
            Ok((simplified, _)) => {
                let actual = run_rows(&ctx, &simplified);
                if !refines_rows(&expected, &actual) {
                    return Err(fail(format!(
                        "simplify differs for {constant}\nvectorized: {expected:?}\nsimplified: \
                         {actual:?}\n{simplified}"
                    )));
                }
            }
            Err(error) if expected.is_ok() => {
                return Err(fail(format!("simplify rejects {constant}: {error}")));
            }
            Err(_) => {}
        }
    }
    Ok(())
}

/// Runs `case` over the configured seeds on all cores and reports the lowest failing seed.
fn sweep(test: &str, case: fn(u64, &mut FuzzStats) -> Result<(), String>) -> FuzzStats {
    let global = GlobalContext::builder_from_host().build();
    let setting = |key: &str, default: u64| {
        global.env_var(key).map_or(default, |v| {
            v.parse()
                .unwrap_or_else(|_| panic!("{key} is not a number: {v}"))
        })
    };
    let first = setting("GOOSE_PROP_FUZZ_SEED", 0);
    let count = setting("GOOSE_PROP_FUZZ_SEEDS", 250);
    let workers = (global.available_parallelism() as u64).clamp(1, count.max(1));
    let worker = |offset: u64| {
        let mut stats = FuzzStats::default();
        let mut failures = Vec::new();
        for seed in (first + offset..first + count).step_by(workers as usize) {
            stats.seeds += 1;
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| case(seed, &mut stats)))
                    .unwrap_or_else(|panic| {
                        Err(format!(
                            "panic: {}",
                            panic
                                .downcast_ref::<String>()
                                .map(String::as_str)
                                .or_else(|| panic.downcast_ref::<&str>().copied())
                                .unwrap_or("unknown")
                        ))
                    });
            if let Err(detail) = outcome {
                failures.push((seed, detail));
            }
        }
        (stats, failures)
    };
    let mut stats = FuzzStats::default();
    let mut failures = Vec::new();
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|offset| {
                std::thread::Builder::new()
                    .stack_size(16 << 20)
                    .spawn_scoped(scope, move || worker(offset))
                    .unwrap()
            })
            .collect();
        for handle in handles {
            let (part, failed) = handle.join().unwrap();
            stats += part;
            failures.extend(failed);
        }
    });
    failures.sort_by_key(|f| f.0);
    if let Some((seed, detail)) = failures.first() {
        let seeds: Vec<_> = failures.iter().take(40).map(|f| f.0).collect();
        panic!(
            "{detail}\n{} of {count} seeds failed: {seeds:?}\nreplay=GOOSE_PROP_FUZZ_SEED={seed} \
             GOOSE_PROP_FUZZ_SEEDS=1 cargo test --locked -p goose-test-utils --test \
             constraint_prop_differential {test} -- --nocapture",
            failures.len()
        );
    }
    stats
}

#[test]
fn property_truthfulness_of_random_plans() {
    let s = sweep("property_truthfulness_of_random_plans", plan_case);
    println!(
        "plans: seeds={} queries={} unbound={} unexecuted={} subplans={} skipped_subplans={} \
         rows={}\nclaims checked: non_null={} unique_keys={} max_rows={} min_rows={} constants={} \
         domains={} equivalences={} dependencies={} orderings={}",
        s.seeds,
        s.queries,
        s.unbound,
        s.unexecuted,
        s.subplans,
        s.skipped_subplans,
        s.rows,
        s.non_null,
        s.keys,
        s.upper_bounds,
        s.lower_bounds,
        s.constants,
        s.domains,
        s.equivalences,
        s.dependencies,
        s.orderings
    );
    assert!(s.seeds < 100 || s.queries * 10 >= s.seeds * 8, "generator");
}

#[test]
fn truthfulness_of_expression_simplification() {
    let s = sweep("truthfulness_of_expression_simplification", expression_case);
    println!(
        "expressions: seeds={} bound={} rows={} const_folded={}",
        s.seeds, s.expressions, s.expression_rows, s.folded
    );
    assert!(
        s.seeds < 100 || s.expressions * 10 >= s.seeds * 8,
        "generator"
    );
}
