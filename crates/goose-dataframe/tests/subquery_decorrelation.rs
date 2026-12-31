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

//! Correlated subqueries whose inner rows must exist per outer binding before an operator reads
//! them. Each case compares one correlated query with a brute-force reference that substitutes
//! every outer row as literals and evaluates the body on its own.

use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_session::SqlOutput;

#[path = "common/rows.rs"]
mod rows;

type Row = Vec<Option<i64>>;

/// Columns `o(id, k, v)`, `b(k, v)` and `c(k, v)`.
struct Tables {
    o: Vec<Row>,
    b: Vec<Row>,
    c: Vec<Row>,
}

/// Duplicate outer rows (id 1 and 5), an unmatched key (9), NULL keys (6 and 7) and NULL values.
fn fixed_tables() -> Tables {
    let (n, s) = (None, Some::<i64>);
    Tables {
        o: vec![
            vec![s(1), s(1), s(1)],
            vec![s(1), s(1), s(1)],
            vec![s(2), s(1), s(3)],
            vec![s(3), s(2), s(0)],
            vec![s(4), s(3), s(-1)],
            vec![s(5), s(9), s(0)],
            vec![s(5), s(9), s(0)],
            vec![s(6), n, s(0)],
            vec![s(7), n, n],
            vec![s(8), s(2), n],
            vec![s(9), s(9), s(-1)],
        ],
        b: vec![
            vec![s(1), s(1)],
            vec![s(1), s(1)],
            vec![s(1), s(4)],
            vec![s(2), n],
            vec![s(2), s(2)],
            vec![s(3), n],
            vec![n, s(5)],
            vec![n, n],
        ],
        c: vec![
            vec![s(1), s(1)],
            vec![s(1), s(3)],
            vec![s(2), s(2)],
            vec![s(2), n],
            vec![n, s(5)],
            vec![s(4), s(0)],
        ],
    }
}

/// Small key and value domains, so matches, empty groups and NULLs all occur.
fn seeded_tables(seed: u64) -> Tables {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut draw = |lo: i64, hi: i64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let span = (hi - lo + 2) as u64;
        let pick = (state >> 33) % span;
        (pick + 1 < span).then_some(lo + pick as i64)
    };
    let mut o: Vec<Row> = (0..7)
        .map(|id| vec![Some(id), draw(0, 4), draw(-1, 3)])
        .collect();
    o.push(o[0].clone());
    Tables {
        o,
        b: (0..9).map(|_| vec![draw(0, 3), draw(-1, 4)]).collect(),
        c: (0..6).map(|_| vec![draw(0, 3), draw(-1, 4)]).collect(),
    }
}

fn context(tables: &Tables) -> SessionContext {
    let mut ctx = SessionContext::new();
    for (name, columns, data) in [
        ("o", &["id", "k", "v"][..], &tables.o),
        ("b", &["k", "v"][..], &tables.b),
        ("c", &["k", "v"][..], &tables.c),
    ] {
        let schema = Schema::new(
            columns
                .iter()
                .map(|c| Field::new(*c, DataType::Int64, true))
                .collect(),
        );
        let values: Vec<Vec<ScalarValue>> = (0..columns.len())
            .map(|i| {
                data.iter()
                    .map(|r| r[i].map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
                    .collect()
            })
            .collect();
        let slices: Vec<_> = values.iter().map(Vec::as_slice).collect();
        let batch = rows::rows_from_columns(&schema, &slices);
        ctx.register_memory(name, schema, vec![batch]);
    }
    ctx
}

fn query(ctx: &mut SessionContext, sql: &str) -> Vec<Row> {
    let output = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|e| panic!("{}\n{sql}", e.message));
    let SqlOutput::Rows { batches, .. } = output else {
        panic!("expected rows from {sql}")
    };
    let mut out: Vec<Row> = rows::collect_rows(&batches)
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| match value {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Int64(v) => Some(v),
                    ScalarValue::Boolean(v) => Some(i64::from(v)),
                    other => panic!("unexpected {other:?} from {sql}"),
                })
                .collect()
        })
        .collect();
    out.sort();
    out
}

/// `{k}` and `{v}` stand for the outer columns.
fn bind(body: &str, k: &str, v: &str) -> String {
    body.replace("{k}", k).replace("{v}", v)
}

fn literal(value: Option<i64>) -> String {
    value.map_or("CAST(NULL AS BIGINT)".into(), |v| {
        format!("CAST({v} AS BIGINT)")
    })
}

const EXPRESSIONS: &[(&str, &str)] = &[
    // An outer reference above a scalar aggregate.
    (
        "having_count",
        "(SELECT COUNT(*) FROM b WHERE b.k = {k} HAVING COUNT(*) > {v})",
    ),
    (
        "having_sum",
        "(SELECT COALESCE(SUM(b.v), 0) FROM b WHERE b.k = {k} HAVING COUNT(b.v) <= {v} OR {v} IS NULL)",
    ),
    (
        "having_min_max",
        "(SELECT MAX(b.v) FROM b WHERE b.k = {k} HAVING MIN(b.v) IS DISTINCT FROM {v})",
    ),
    (
        "having_null_safe",
        "(SELECT COUNT(*) + 1 FROM b WHERE b.k IS NOT DISTINCT FROM {k} HAVING COUNT(*) > {v})",
    ),
    (
        "having_range",
        "(SELECT COUNT(*) FROM b WHERE b.k < {k} HAVING COUNT(*) + 1 > {v})",
    ),
    (
        "having_exists",
        "EXISTS (SELECT COUNT(*) FROM b WHERE b.k = {k} HAVING COUNT(*) >= {v})",
    ),
    (
        "having_not_exists",
        "NOT EXISTS (SELECT COUNT(*) FROM b WHERE b.k = {k} HAVING COUNT(*) >= {v})",
    ),
    (
        "having_in",
        "{v} IN (SELECT COUNT(*) FROM b WHERE b.k = {k} HAVING COUNT(*) <> {k})",
    ),
    (
        "derived_filter",
        "(SELECT x.n + 1 FROM (SELECT COUNT(*) n FROM b WHERE b.k = {k}) x WHERE x.n <> {v})",
    ),
    (
        "guarded_fallible_having",
        "CASE WHEN {k} = 1 THEN (SELECT COUNT(*) FROM b WHERE b.k = {k} HAVING 10 / COUNT(*) > {v}) END",
    ),
    // Joins over correlated scalar aggregates.
    (
        "joined_cross",
        "(SELECT COALESCE(x.s, 0) * 100 + y.n FROM (SELECT SUM(b.v) s FROM b WHERE b.k = {k}) x, (SELECT COUNT(*) n FROM c WHERE c.k = {k}) y)",
    ),
    (
        "joined_on",
        "(SELECT x.n FROM (SELECT COUNT(*) n FROM b WHERE b.k = {k}) x JOIN (SELECT COUNT(*) n FROM c WHERE c.k = {k}) y ON x.n = y.n)",
    ),
    (
        "joined_table",
        "EXISTS (SELECT 1 FROM c JOIN (SELECT COUNT(*) n FROM b WHERE b.k = {k}) x ON c.v = x.n + {v})",
    ),
    (
        "joined_uncorrelated",
        "(SELECT x.n - y.n FROM (SELECT COUNT(*) n FROM b WHERE b.k = {k}) x, (SELECT COUNT(*) n FROM c) y)",
    ),
    (
        "joined_limit",
        "(SELECT c.v FROM (SELECT COUNT(*) n FROM b WHERE b.k = {k}) x JOIN c ON c.v >= x.n ORDER BY c.v LIMIT 1)",
    ),
    // Semi, anti, mark and single joins that read the aggregate or correlate their build side.
    (
        "probe_scalar",
        "(SELECT COUNT(*) FROM b WHERE b.k = {k} HAVING COUNT(*) >= (SELECT MAX(c.v) - 3 FROM c))",
    ),
    (
        "probe_exists",
        "(SELECT x.n FROM (SELECT COUNT(*) n FROM b WHERE b.k = {k}) x WHERE EXISTS (SELECT 1 FROM c WHERE c.v = x.n AND c.k = 1))",
    ),
    (
        "probe_not_in",
        "(SELECT COUNT(*) FROM b WHERE b.k = {k} HAVING COUNT(*) NOT IN (SELECT c.v FROM c WHERE c.v > 0))",
    ),
    (
        "build_intersect",
        "EXISTS (SELECT b.v FROM b INTERSECT SELECT c.v FROM c WHERE c.k = {k})",
    ),
    (
        "build_except",
        "EXISTS (SELECT b.v FROM b WHERE b.k = {k} EXCEPT SELECT c.v FROM c WHERE c.k = {k})",
    ),
    (
        "build_semi",
        "EXISTS (SELECT 1 FROM b SEMI JOIN c ON c.v = b.v AND c.k = {k})",
    ),
    (
        "build_anti_range",
        "(SELECT COUNT(*) FROM b ANTI JOIN c ON c.v >= b.v AND c.k > {v})",
    ),
    // As-of joins accept only plain equality keys, so NULL bindings need their own identity.
    (
        "asof_left",
        "(SELECT SUM(x.v) FROM (SELECT * FROM b WHERE b.k = {k}) y ASOF JOIN c x ON y.v >= x.v)",
    ),
    (
        "asof_right",
        "(SELECT SUM(x.v) FROM b ASOF JOIN (SELECT * FROM c WHERE c.k IS NOT DISTINCT FROM {k}) x ON b.v >= x.v)",
    ),
    (
        "asof_time",
        "(SELECT SUM(x.v) FROM b ASOF JOIN c x ON b.v >= x.v + {v})",
    ),
    // Grouping sets without an empty set.
    (
        "grouping_sets",
        "{v} IN (SELECT COUNT(*) FROM b WHERE b.k = {k} GROUP BY GROUPING SETS ((b.k), (b.v)))",
    ),
    // References that cross a lateral input inside the subquery.
    (
        "lateral_count",
        "(SELECT SUM(x.n) FROM b CROSS JOIN LATERAL (SELECT COUNT(*) n FROM c WHERE c.k = b.k AND c.v > {v}) x WHERE b.k = {k})",
    ),
    (
        "lateral_having",
        "(SELECT SUM(x.n) FROM b CROSS JOIN LATERAL (SELECT COUNT(*) n FROM c WHERE c.k = b.k HAVING COUNT(*) > {v}) x WHERE b.k = {k})",
    ),
    (
        "lateral_nested",
        "(SELECT SUM(x.n) FROM b CROSS JOIN LATERAL (SELECT COUNT(*) n FROM c WHERE c.k = b.k AND c.v > (SELECT COUNT(*) FROM b d WHERE d.k = {v})) x WHERE b.k = {k})",
    ),
];

const LATERALS: &[(&str, &str)] = &[
    (
        "having",
        "SELECT COUNT(*) n FROM b WHERE b.k = {k} HAVING COUNT(*) > {v}",
    ),
    (
        "joined",
        "SELECT p.n * 10 + q.n + {v} n FROM (SELECT COUNT(*) n FROM b WHERE b.k = {k}) p JOIN (SELECT COUNT(*) n FROM c WHERE c.k = {k}) q ON p.n >= q.n",
    ),
    (
        "nested",
        "SELECT COUNT(*) n FROM c WHERE c.v > (SELECT COUNT(*) FROM b WHERE b.k = {k} AND b.v > {v})",
    ),
];

#[test]
fn correlated_results_match_per_row_evaluation() {
    let fixed = std::iter::once(("fixed".to_owned(), fixed_tables()));
    let seeded = (1..=2).map(|seed| (format!("seed {seed}"), seeded_tables(seed)));
    for (label, tables) in fixed.chain(seeded) {
        let mut ctx = context(&tables);
        for (name, body) in EXPRESSIONS {
            let correlated = format!("SELECT o.id, {} FROM o", bind(body, "o.k", "o.v"));
            let mut expected = Vec::new();
            for row in &tables.o {
                let sql = format!("SELECT {}", bind(body, &literal(row[1]), &literal(row[2])));
                let value = query(&mut ctx, &sql);
                assert_eq!(value.len(), 1, "[{label}] {name}: {sql}");
                expected.push(vec![row[0], value[0][0]]);
            }
            expected.sort();
            assert_eq!(
                query(&mut ctx, &correlated),
                expected,
                "[{label}] {name}: {correlated}"
            );
            if label == "fixed" {
                let outcomes: HashSet<_> = expected.iter().map(|row| row[1]).collect();
                assert!(outcomes.len() > 1, "{name} cannot tell outer rows apart");
            }
        }
        for (name, body) in LATERALS {
            let lateral = bind(body, "o.k", "o.v");
            for (join, pads) in [("CROSS JOIN LATERAL", false), ("LEFT JOIN LATERAL", true)] {
                let on = if pads { "ON TRUE" } else { "" };
                let correlated = format!("SELECT o.id, x.n FROM o {join} ({lateral}) x {on}");
                let mut expected = Vec::new();
                for row in &tables.o {
                    let mut inner =
                        query(&mut ctx, &bind(body, &literal(row[1]), &literal(row[2])));
                    if inner.is_empty() && pads {
                        inner.push(vec![None]);
                    }
                    expected.extend(inner.into_iter().map(|r| vec![row[0], r[0]]));
                }
                expected.sort();
                assert_eq!(
                    query(&mut ctx, &correlated),
                    expected,
                    "[{label}] {name}: {correlated}"
                );
            }
        }
    }
}

/// Hand-computed values, independent of the engine, for every row of the fixed tables.
#[test]
fn empty_groups_duplicates_and_null_keys_have_exact_values() {
    let mut ctx = context(&fixed_tables());
    let ids = [1, 1, 2, 3, 4, 5, 5, 6, 7, 8, 9];
    let (n, s) = (None, Some::<i64>);
    for (body, values) in [
        // An empty group yields COUNT(*) + 1 = 1 when HAVING keeps it (id 9), else NULL (id 5).
        (
            "(SELECT COUNT(*) + 1 FROM b WHERE b.k = o.k HAVING COUNT(*) > o.v)",
            [s(4), s(4), n, s(3), s(2), n, n, n, n, n, s(1)],
        ),
        // SUM is NULL over an empty group and over an all-NULL group; both counts are zero-based.
        (
            "(SELECT COALESCE(x.s, 0) * 100 + x.n * 10 + y.n
              FROM (SELECT SUM(b.v) s, COUNT(*) n FROM b WHERE b.k = o.k) x,
                   (SELECT COUNT(*) n FROM c WHERE c.k = o.k) y)",
            [632, 632, 632, 222, 10, 0, 0, 0, 0, 222, 0].map(s),
        ),
        (
            "(SELECT x.s FROM (SELECT SUM(b.v) s FROM b WHERE b.k = o.k) x,
                              (SELECT COUNT(b.v) n FROM b WHERE b.k = o.k) y WHERE y.n < 3)",
            [n, n, n, s(2), n, n, n, n, n, s(2), n],
        ),
        // A NULL key matches the NULL group only through IS NOT DISTINCT FROM.
        (
            "(SELECT x.n * 10 + y.n
              FROM (SELECT COUNT(*) n FROM b WHERE b.k IS NOT DISTINCT FROM o.k) x,
                   (SELECT COUNT(*) n FROM c WHERE c.k = o.k) y)",
            [32, 32, 32, 22, 10, 0, 0, 20, 20, 22, 0].map(s),
        ),
        // The aggregate row of an empty group reaches the nested comparison (0 < 3).
        (
            "(SELECT COALESCE(SUM(b.v), 0) FROM b WHERE b.k = o.k
              HAVING COUNT(*) < (SELECT MAX(c.v) FROM c WHERE c.k = 1))",
            [n, n, n, s(2), s(0), s(0), s(0), s(0), s(0), s(2), s(0)],
        ),
        // Nested correlated aggregates over two enclosing scopes.
        (
            "(SELECT SUM(x.n) FROM b CROSS JOIN LATERAL
                (SELECT COUNT(*) n FROM c WHERE c.k = b.k AND c.v > o.v) x WHERE b.k = o.k)",
            [s(3), s(3), s(0), s(2), s(0), n, n, n, n, s(0), n],
        ),
    ] {
        let expected: Vec<Row> = ids
            .iter()
            .zip(values)
            .map(|(id, v)| vec![s(*id), v])
            .collect();
        let sql = format!("SELECT o.id, {body} FROM o");
        assert_eq!(query(&mut ctx, &sql), expected, "{sql}");
    }
}

#[test]
fn semi_and_anti_joins_evaluate_subqueries_in_on() {
    let mut ctx = context(&fixed_tables());
    for (join, ids) in [
        ("SEMI", vec![1, 1, 2, 3, 8]),
        ("ANTI", vec![4, 5, 5, 6, 7, 9]),
    ] {
        let sql = format!(
            "SELECT o.id FROM o {join} JOIN c ON c.k = o.k
             AND c.v > (SELECT COUNT(*) FROM b WHERE b.k = c.k AND b.v = o.v)"
        );
        let expected: Vec<Row> = ids.into_iter().map(|id| vec![Some(id)]).collect();
        assert_eq!(query(&mut ctx, &sql), expected, "{sql}");
    }
}

#[test]
fn multi_table_domain_gate_avoids_cross_join_and_guards_dead_branches() {
    let register = |ctx: &mut SessionContext, name: &str, cols: &[(&str, Vec<Option<i64>>)]| {
        let fields: Vec<Field> = cols
            .iter()
            .map(|(c, _)| Field::new(*c, DataType::Int64, true))
            .collect();
        let schema = Schema::new(fields);
        let len = cols.first().map_or(0, |(_, v)| v.len());
        let batches = if len == 0 {
            vec![]
        } else {
            let values: Vec<Vec<ScalarValue>> = cols
                .iter()
                .map(|(_, vals)| {
                    vals.iter()
                        .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
                        .collect()
                })
                .collect();
            let slices: Vec<_> = values.iter().map(Vec::as_slice).collect();
            vec![rows::rows_from_columns(&schema, &slices)]
        };
        ctx.register_memory(name, schema, batches);
    };

    let mut ctx = SessionContext::new();
    register(&mut ctx, "t_null", &[("k", vec![None])]);
    register(&mut ctx, "t_empty", &[("k", vec![])]);
    register(&mut ctx, "t_one", &[("k", vec![Some(1)])]);
    register(&mut ctx, "t_two", &[("k", vec![Some(2)])]);
    register(&mut ctx, "t_dup", &[("k", vec![Some(1), Some(2)])]);
    register(
        &mut ctx,
        "p_1_null",
        &[("k1", vec![Some(1)]), ("k2", vec![None])],
    );
    register(
        &mut ctx,
        "p_2_null",
        &[("k1", vec![Some(2)]), ("k2", vec![None])],
    );
    register(
        &mut ctx,
        "p_1_99",
        &[("k1", vec![Some(1)]), ("k2", vec![Some(99)])],
    );
    register(
        &mut ctx,
        "p_null_null",
        &[("k1", vec![None]), ("k2", vec![None])],
    );
    register(&mut ctx, "p_empty", &[("k1", vec![]), ("k2", vec![])]);

    let mut run = |sql: &str, expect_err: bool| {
        let bound = ctx.query_logical_plan(sql).unwrap();
        let plan = ctx.optimize_logical(&bound).unwrap().display_tree();
        assert!(
            !plan.contains("Join (Cross)"),
            "expected non-Cross domain-gate plan for {sql}:\n{plan}"
        );
        let res = ctx.execute_etl_sql(sql);
        assert_eq!(res.is_err(), expect_err, "{sql}: {res:?}\nplan:\n{plan}");
    };

    // Dead outer join (empty, disjoint, or NULL join key) yields 0 domain rows => no spurious
    // cardinality error. Matched outer join yields >= 1 domain row => raises cardinality error.
    for (sql, expect_err) in [
        (
            "SELECT l.k FROM t_null l, t_empty r
             WHERE l.k = r.k AND l.k = (SELECT k FROM t_dup)",
            false,
        ),
        (
            "SELECT l.k FROM t_null l, t_two r
             WHERE l.k = r.k AND l.k = (SELECT k FROM t_dup)",
            false,
        ),
        (
            "SELECT l.k FROM t_one l, t_two r
             WHERE l.k = r.k AND l.k = (SELECT k FROM t_dup)",
            false,
        ),
        (
            "SELECT l.k FROM t_one l, t_one r
             WHERE l.k = r.k AND l.k = (SELECT k FROM t_dup)",
            true,
        ),
        (
            "SELECT l.k FROM t_null l, t_two r
             WHERE l.k = r.k AND r.k = 99 AND l.k = (SELECT k FROM t_dup)",
            false,
        ),
        (
            "SELECT a.k FROM t_one a, t_two b, t_null c
             WHERE a.k = b.k AND b.k = c.k AND a.k = (SELECT k FROM t_dup)",
            false,
        ),
        (
            "SELECT a.k FROM t_one a, t_one b, t_one c
             WHERE a.k = b.k AND b.k = c.k AND a.k = (SELECT k FROM t_dup)",
            true,
        ),
        (
            "SELECT a.k1 FROM p_1_null a, p_2_null b
             WHERE a.k1 = b.k1 AND a.k2 = b.k2 AND a.k1 = (SELECT k FROM t_dup)",
            false,
        ),
        (
            "SELECT a.k1 FROM p_1_null a, p_1_99 b
             WHERE a.k1 = b.k1 AND a.k2 = b.k2 AND a.k1 = (SELECT k FROM t_dup)",
            false,
        ),
        (
            "SELECT a.k1 FROM p_1_99 a, p_1_99 b
             WHERE a.k1 = b.k1 AND a.k2 = b.k2 AND a.k1 = (SELECT k FROM t_dup)",
            true,
        ),
        (
            "SELECT a.k1 FROM p_null_null a, p_empty b
             WHERE a.k1 = b.k1 AND a.k2 = b.k2 AND a.k1 = (SELECT k FROM t_dup)",
            false,
        ),
        (
            "SELECT l.k FROM t_null l, t_empty r
             WHERE l.k = r.k AND l.k IN (SELECT k FROM t_one WHERE k = (SELECT k FROM t_dup))",
            false,
        ),
        (
            "SELECT l.k FROM t_one l, t_one r
             WHERE l.k = r.k AND l.k IN (SELECT k FROM t_one WHERE k = (SELECT k FROM t_dup))",
            true,
        ),
    ] {
        run(sql, expect_err);
    }
}

#[test]
fn domain_gate_guards_valid_queries_and_preserves_live_errors() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionMode;

    for workers in [1usize, 4usize] {
        let cfg = if workers == 1 {
            ExecutionConfig::default()
        } else {
            ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedInProcess {
                num_workers: workers,
            })
        };
        let mut ctx = SessionContext::with_config(cfg);
        ctx.execute_etl_sql("CREATE TEMP TABLE t_false (flag BOOLEAN, x BIGINT, y BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO t_false VALUES (false, 0, 10), (false, -1, 20)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE t_mixed (flag BOOLEAN, x BIGINT, y BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO t_mixed VALUES (false, 0, 10), (true, 5, 20)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE t_null_bool (a BOOLEAN)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO t_null_bool VALUES (NULL)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE one_row (x BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO one_row VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE two_rows (z BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO two_rows VALUES (10), (20)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE sub_zero (sk BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE sub_one (sk BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO sub_one VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE outer_a (k BIGINT, x BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO outer_a VALUES (1, 2)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE fact_d (k BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_d VALUES (1), (2), (3), (4)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE dim_d (dk BIGINT, dseq BIGINT, dyr BIGINT)")
            .unwrap();
        ctx.execute_etl_sql(
            "INSERT INTO dim_d VALUES \
             (1, 10, 1998), (2, 11, 2000), (3, 12, 2000), (4, 13, 2000), (5, 10, 1999)",
        )
        .unwrap();

        let query_scalars = |ctx: &mut SessionContext, sql: &str| -> Vec<Vec<ScalarValue>> {
            let output = ctx
                .execute_etl_sql(sql)
                .unwrap_or_else(|e| panic!("{}\n{sql}", e.message));
            let SqlOutput::Rows { batches, .. } = output else {
                panic!("expected rows from {sql}")
            };
            rows::collect_rows(&batches)
        };

        // 1. Statically dead scalar subquery.
        assert!(query_scalars(&mut ctx, "SELECT (SELECT 1 / 0) WHERE FALSE").is_empty());

        // 2. CASE WHEN guarding fallible scalar subquery: dead arm succeeds, live arm errors.
        assert_eq!(
            query_scalars(
                &mut ctx,
                "SELECT CASE WHEN flag THEN (SELECT 1 / 0) ELSE 0 END FROM t_false"
            ),
            vec![
                vec![ScalarValue::Float64(0.0)],
                vec![ScalarValue::Float64(0.0)],
            ]
        );
        assert!(
            ctx.execute_etl_sql(
                "SELECT CASE WHEN flag THEN (SELECT 1 / 0) ELSE 0 END FROM t_mixed"
            )
            .is_err(),
            "workers={workers}: live CASE arm must still error"
        );

        // 3. Leading filter rejects all rows before a 2-row scalar subquery.
        assert!(
            query(
                &mut ctx,
                "SELECT y FROM t_false WHERE x > 0 AND y = (SELECT z FROM two_rows)"
            )
            .is_empty()
        );
        assert!(
            ctx.execute_etl_sql(
                "SELECT y FROM t_mixed WHERE x > 0 AND y = (SELECT z FROM two_rows)"
            )
            .is_err(),
            "workers={workers}: live outer row reaching 2-row scalar subquery must error"
        );

        // 4. COALESCE / OR short-circuiting and 3VL `NULL AND FALSE = FALSE`, `NULL OR TRUE =
        //    TRUE`.
        assert_eq!(
            query_scalars(
                &mut ctx,
                "SELECT COALESCE(CAST(y AS DOUBLE), (SELECT 1 / 0)) AS c FROM t_false ORDER BY c"
            ),
            vec![
                vec![ScalarValue::Float64(10.0)],
                vec![ScalarValue::Float64(20.0)],
            ]
        );
        assert_eq!(
            query(
                &mut ctx,
                "SELECT (NOT flag) OR ((SELECT 1 / 0) = 1) FROM t_false"
            ),
            vec![vec![Some(1)], vec![Some(1)]]
        );
        assert_eq!(
            query(
                &mut ctx,
                "SELECT a AND ((SELECT x FROM one_row) = 99) FROM t_null_bool"
            ),
            vec![vec![Some(0)]]
        );
        assert_eq!(
            query(
                &mut ctx,
                "SELECT a OR ((SELECT x FROM one_row) = 1) FROM t_null_bool"
            ),
            vec![vec![Some(1)]]
        );

        // 5. Chained multi-subquery non-Cartesian join without CrossJoin blowup.
        let chained_sql = "\
            SELECT COUNT(*) FROM fact_d f, dim_d d \
            WHERE f.k = d.dk \
              AND d.dseq >= (SELECT DISTINCT dseq + 1 FROM dim_d WHERE dyr = 1998) \
              AND d.dseq <= (SELECT DISTINCT dseq + 3 FROM dim_d WHERE dyr = 1999)";
        let bound = ctx.query_logical_plan(chained_sql).unwrap();
        let plan = ctx.optimize_logical(&bound).unwrap().display_tree();
        assert!(
            !plan.contains("Join (Cross)"),
            "workers={workers}: chained join must not produce CrossJoin:\n{plan}"
        );
        assert_eq!(query(&mut ctx, chained_sql), vec![vec![Some(3)]]);

        // First subquery filters out all rows -> second 2-row scalar subquery is short-circuited.
        assert_eq!(
            query(
                &mut ctx,
                "SELECT COUNT(*) FROM fact_d f, dim_d d \
                 WHERE f.k = d.dk \
                   AND d.dseq >= (SELECT DISTINCT dseq + 100 FROM dim_d WHERE dyr = 1998) \
                   AND d.dseq <= (SELECT z FROM two_rows)"
            ),
            vec![vec![Some(0)]]
        );

        // 6. Fallible outer filter/CASE before multi-table IN subquery with internal join.
        assert_eq!(
            query(
                &mut ctx,
                "SELECT COUNT(*) FROM outer_a a \
                 WHERE 1 / a.x = 1 \
                   AND a.k IN (SELECT d.sk FROM sub_one d JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON d.sk = u.v)"
            ),
            vec![vec![Some(0)]]
        );
        assert_eq!(
            query(
                &mut ctx,
                "SELECT CASE WHEN 1 / a.x = 1 \
                   THEN a.k IN (SELECT d.sk FROM sub_one d JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON d.sk = u.v) \
                   ELSE FALSE END \
                 FROM outer_a a"
            ),
            vec![vec![Some(0)]]
        );

        // 7. Inner empty join short-circuits fallible sibling under live outer join.
        assert_eq!(
            query(
                &mut ctx,
                "SELECT COUNT(*) FROM outer_a a, one_row b WHERE a.k = b.x \
                 AND NOT EXISTS (SELECT 1 FROM sub_zero t JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON t.sk = u.v)"
            ),
            vec![vec![Some(1)]]
        );
        assert_eq!(
            query(
                &mut ctx,
                "SELECT COUNT(*) FROM outer_a a, one_row b WHERE a.k = b.x \
                 AND a.k IN (SELECT t.sk FROM sub_zero t JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON t.sk = u.v)"
            ),
            vec![vec![Some(0)]]
        );

        // 8. Correlated + guarded uncorrelated mix.
        assert_eq!(
            query(
                &mut ctx,
                "SELECT f.k, CAST((SELECT CASE WHEN d.dseq > 100 THEN (SELECT 1 / 0) ELSE CAST(d.dseq AS DOUBLE) END \
                              FROM dim_d d WHERE d.dk = f.k LIMIT 1) AS BIGINT) \
                 FROM fact_d f"
            ),
            vec![
                vec![Some(1), Some(10)],
                vec![Some(2), Some(11)],
                vec![Some(3), Some(12)],
                vec![Some(4), Some(13)],
            ]
        );

        // 9. Volatile outer projection with guarded fallible subquery evaluates UUID() once/row.
        assert_eq!(
            query(
                &mut ctx,
                "SELECT CAST(CASE WHEN u = 'never' THEN (SELECT 1 / 0) ELSE CASE WHEN u = u THEN CAST(1 AS DOUBLE) ELSE CAST(0 AS DOUBLE) END END AS BIGINT) \
                 FROM (SELECT UUID() AS u FROM t_false) s"
            ),
            vec![vec![Some(1)], vec![Some(1)]]
        );
    }
}
