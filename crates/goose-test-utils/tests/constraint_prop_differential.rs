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

//! Execute the same bound IR before and after the complete optimizer.
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlanner;
use goose_exec::execute_physical_plan;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::qualified_col;
use goose_ir::scalar_fn;
use goose_ir::try_cast;
use goose_ir::variant::VariantValue;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::SubqueryDecorrelation;
use goose_optimizer::rules::common_subplans::CommonSubplans;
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

fn compare(ctx: &Catalog, plan: LogicalPlan, error: bool) {
    let plan = goose_ir::test_support::bind_test_plan(plan);
    let expected = execute(ctx, &plan);
    assert_eq!(expected.is_err(), error, "{plan}\n{expected:?}");
    let optimized = Optimizer::default()
        .optimize_with_observer(plan, None, |round, rule, changed, plan| {
            if (rule == "EquivalencePropagation" || rule == "SharedCteFilters") && round == 7 {
                assert!(!changed, "{rule} failed to converge: {plan}");
            }
        })
        .unwrap();
    assert_eq!(execute(ctx, &optimized), expected, "{optimized}");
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
        compare(&ctx, filter(expand, col("k").eq(lit(1i64))), true);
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
        compare(
            &ctx,
            filter(
                malformed_cycle,
                col("k").lt(col("a")).and(col("a").lt(col("k"))),
            ),
            true,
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
        let shared = CommonSubplans.optimize(plan.clone()).unwrap().0;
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
    // One-sided offset::safe_equality must not push below a fallible projection and drop failing
    // rows.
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
            ]),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Boolean(false)]],
        };
        let (right, on) = if join_type == JoinType::Single {
            (
                LogicalPlan::Values {
                    schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)]),
                    rows: vec![vec![ScalarValue::Boolean(true)]],
                },
                vec![],
            )
        } else {
            let right = LogicalPlan::Values {
                schema: Schema::new(vec![Field::new("j", DataType::Int64, false)]),
                rows: vec![vec![ScalarValue::Int64(1)]],
            };
            let keys = (
                col_ref(left.schema().field(0)),
                col_ref(right.schema().field(0)),
            );
            (right, vec![keys])
        };
        let result = Field::new("m", DataType::Boolean, join_type != JoinType::LeftMark)
            .with_id(ColumnId(17));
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
