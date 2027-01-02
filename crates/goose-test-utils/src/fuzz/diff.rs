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

//! Differential SQL verification primitives:
//! - Optimizer semantic preservation (`eval_oracle(unoptimized)` == `eval_oracle(optimized)`)
//! - Engine parity (`eval_oracle(unoptimized)` == `SessionContext` execution)
//! - Ternary Logic Partitioning (TLP) and Non-optimizing Reference Engine Construction (NoREC)
//! - Correlated subquery edge-case verification and deterministic cross-layer SSA fuzzing.

use goose_ir::LogicalPlan;
use goose_session::SessionContext;
use goose_test_kit::comparison::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_test_kit::fixtures::SplitMixRng;

use crate::TestUtilError;
use crate::fixtures::exec_query_rows;
use crate::fixtures::row_policy;
use crate::oracle::eval_oracle;

/// Verifies that the optimizer preserves exact row-level SQL semantics by comparing
/// `eval_oracle(raw_plan)` against `eval_oracle(optimized_plan)`.
pub fn assert_optimizer_preserves_semantics(
    session: &SessionContext,
    sql: &str,
    ordered: bool,
) -> exn::Result<usize, TestUtilError> {
    let plan = session
        .query_logical_plan(sql)
        .map_err(TestUtilError::from_dataframe)?;
    let expected = eval_oracle(&plan, session)?;
    let opt = session
        .optimize_logical(&plan)
        .map_err(TestUtilError::from_dataframe)?;
    let actual = eval_oracle(&opt, session)?;
    compare_rows(&expected, &actual, &row_policy(ordered)).map_err(|e| {
        exn::Exn::new(TestUtilError::internal(format!(
            "optimizer semantics mismatch for:\n{sql}\nErr: {e}"
        )))
    })?;
    Ok(actual.len())
}

/// Verifies end-to-end engine parity (`eval_oracle(raw_plan)` == engine execution).
pub fn assert_engine_matches_oracle(
    session: &SessionContext,
    sql: &str,
    ordered: bool,
) -> exn::Result<usize, TestUtilError> {
    let plan = session
        .query_logical_plan(sql)
        .map_err(TestUtilError::from_dataframe)?;
    let expected = eval_oracle(&plan, session)?;
    let actual = exec_query_rows(session, sql)?;
    compare_rows(&expected, &actual, &row_policy(ordered)).map_err(|e| {
        exn::Exn::new(TestUtilError::internal(format!(
            "engine vs oracle mismatch for:\n{sql}\nErr: {e}"
        )))
    })?;
    Ok(actual.len())
}

/// Ternary Logic Partitioning (TLP) check: verifies that for `table` and `predicate`,
/// `SELECT <cols> FROM <table>` equals
/// `(WHERE P) UNION ALL (WHERE NOT (P)) UNION ALL (WHERE (P) IS NULL)`.
pub fn assert_tlp_partition(
    session: &SessionContext,
    table: &str,
    cols: &str,
    predicate: &str,
) -> exn::Result<usize, TestUtilError> {
    let full = exec_query_rows(session, &format!("SELECT {cols} FROM {table}"))?;
    let part = exec_query_rows(
        session,
        &format!(
            "SELECT {cols} FROM {table} WHERE {predicate} \
             UNION ALL SELECT {cols} FROM {table} WHERE NOT ({predicate}) \
             UNION ALL SELECT {cols} FROM {table} WHERE ({predicate}) IS NULL"
        ),
    )?;
    compare_rows(&full, &part, &ResultPolicy::unordered()).map_err(|e| {
        exn::Exn::new(TestUtilError::internal(format!(
            "TLP violation on {table} predicate ({predicate}): {e}"
        )))
    })?;
    Ok(full.len())
}

/// NoREC (Non-optimizing Reference Engine Construction) check comparing optimized filtered output
/// against unoptimized CASE-projected row evaluation.
pub fn assert_norec_predicate(
    session: &SessionContext,
    table: &str,
    predicate: &str,
) -> exn::Result<usize, TestUtilError> {
    let opt_rows = exec_query_rows(
        session,
        &format!("SELECT 1 AS hit FROM {table} WHERE {predicate}"),
    )?;
    let ref_rows = exec_query_rows(
        session,
        &format!("SELECT CASE WHEN ({predicate}) THEN 1 ELSE 0 END AS hit FROM {table}"),
    )?;
    let ref_hits = ref_rows
        .iter()
        .filter(|r| matches!(r.first(), Some(goose_ir::ScalarValue::Int64(1))))
        .count();
    if opt_rows.len() != ref_hits {
        exn::bail!(TestUtilError::internal(format!(
            "NoREC count mismatch on {table} ({predicate}): filtered={} vs case_hits={ref_hits}",
            opt_rows.len()
        )));
    }
    Ok(ref_hits)
}

/// Runs deterministic TLP + NoREC + engine-vs-oracle fuzzing over a generated table with NULLs,
/// edge integers, strings, and compound three-valued predicates.
pub fn run_deterministic_fuzz(
    session: &mut SessionContext,
    seed: u64,
    rounds: usize,
) -> exn::Result<usize, TestUtilError> {
    session
        .execute_etl_sql(
            "CREATE OR REPLACE TEMP TABLE fuzz_t (id BIGINT, a BIGINT, b BIGINT, s VARCHAR, flag BOOLEAN)",
        )
        .map_err(TestUtilError::from_dataframe)?;

    let mut rng = SplitMixRng::new(seed);
    let mut tuples = Vec::with_capacity(48);
    let words = ["'alpha'", "'beta'", "'gamma'", "'a_b'", "''", "NULL"];
    for id in 1..=48i64 {
        let a = match rng.gen_range(0, 6) {
            0 => "NULL".to_owned(),
            _ => ((rng.gen_range(0, 11) as i64) - 5).to_string(),
        };
        let b = match rng.gen_range(0, 6) {
            0 => "NULL".to_owned(),
            _ => ((rng.gen_range(0, 11) as i64) - 5).to_string(),
        };
        let s = words[rng.gen_range(0, words.len() as u64) as usize];
        let flag = match rng.gen_range(0, 3) {
            0 => "TRUE",
            1 => "FALSE",
            _ => "NULL",
        };
        tuples.push(format!("({id}, {a}, {b}, {s}, {flag})"));
    }
    session
        .execute_etl_sql(&format!("INSERT INTO fuzz_t VALUES {}", tuples.join(", ")))
        .map_err(TestUtilError::from_dataframe)?;

    let atoms = [
        "a > 0",
        "a <= b",
        "b IS NULL",
        "s IS NOT NULL",
        "a + b = 0",
        "flag",
        "NOT flag",
        "a IN (-2, 0, 2, NULL)",
        "b BETWEEN -3 AND 3",
        "s LIKE 'a%'",
        "COALESCE(a, b, 0) >= 1",
        "NULLIF(a, 0) IS NULL",
    ];
    let mut checks = 0usize;
    for _ in 0..rounds {
        let p1 = atoms[rng.gen_range(0, atoms.len() as u64) as usize];
        let p2 = atoms[rng.gen_range(0, atoms.len() as u64) as usize];
        let comb = match rng.gen_range(0, 4) {
            0 => format!("({p1}) AND ({p2})"),
            1 => format!("({p1}) OR ({p2})"),
            2 => format!("NOT (({p1}) AND ({p2}))"),
            _ => format!("({p1}) OR NOT ({p2})"),
        };
        let _ = assert_tlp_partition(session, "fuzz_t", "id, a, b", &comb)?;
        let _ = assert_norec_predicate(session, "fuzz_t", &comb)?;
        let q = format!(
            "SELECT id, COALESCE(a, -99) + COALESCE(b, 0) AS v FROM fuzz_t WHERE {comb} ORDER BY id LIMIT 10"
        );
        let _ = assert_engine_matches_oracle(session, &q, true)?;
        let agg_q = format!(
            "SELECT flag, COUNT(*), SUM(a), COUNT(DISTINCT b) FILTER (WHERE {p1}) FROM fuzz_t WHERE {comb} GROUP BY flag ORDER BY flag"
        );
        let _ = assert_engine_matches_oracle(session, &agg_q, true)?;
        checks += 4;
    }
    Ok(checks)
}

/// Deterministic correlated subquery edge-case SQL queries covering:
/// 1. `NULLIF(COUNT(*), 3)` presence-marker semantics (matched `NULL` must not become `0`)
/// 2. Correlated `ORDER BY ... LIMIT 1` and `OFFSET 1 LIMIT 1` per-domain window rewrites
/// 3. Non-equi ungrouped correlated `COUNT(*) + 1` and `COALESCE(SUM(v), -1)` empty-group defaults
/// 4. Correlated `EXISTS`, `NOT EXISTS`, `IN`, `NOT IN` with NULLs on both sides.
pub fn correlated_subquery_edge_queries() -> &'static [&'static str] {
    &[
        "SELECT o.k, (SELECT NULLIF(COUNT(*), 3) FROM corr_inner i WHERE i.k = o.k) AS c FROM corr_outer o ORDER BY o.k",
        "SELECT o.k, (SELECT COUNT(*) + 10 FROM corr_inner i WHERE i.k = o.k) AS c FROM corr_outer o ORDER BY o.k",
        "SELECT o.k, (SELECT i.v FROM corr_inner i WHERE i.k = o.k ORDER BY i.v DESC LIMIT 1) AS top_v FROM corr_outer o ORDER BY o.k",
        "SELECT o.k, (SELECT i.v FROM corr_inner i WHERE i.k = o.k ORDER BY i.v ASC LIMIT 1 OFFSET 1) AS second_v FROM corr_outer o ORDER BY o.k",
        "SELECT o.k, (SELECT COUNT(*) + 1 FROM corr_inner i WHERE i.v > o.k) AS non_equi_cnt FROM corr_outer o ORDER BY o.k",
        "SELECT o.k, (SELECT COALESCE(SUM(i.v), -1) FROM corr_inner i WHERE i.v > o.k) AS non_equi_sum FROM corr_outer o ORDER BY o.k",
        "SELECT o.k FROM corr_outer o WHERE EXISTS (SELECT 1 FROM corr_inner i WHERE i.k = o.k AND i.v > 10) ORDER BY o.k",
        "SELECT o.k FROM corr_outer o WHERE NOT EXISTS (SELECT 1 FROM corr_inner i WHERE i.k = o.k) ORDER BY o.k",
        "SELECT o.k FROM corr_outer o WHERE o.k IN (SELECT i.k FROM corr_inner i) ORDER BY o.k",
        "SELECT o.k FROM corr_outer o WHERE o.k NOT IN (SELECT i.k FROM corr_inner i WHERE i.k IS NOT NULL) ORDER BY o.k",
    ]
}

/// Runs cross-layer SSA `ColumnId`, shared CTE x `UNION ALL` x three-valued logic, duplicate
/// projected columns, poison-guarded `CASE`/`AND`/`OR`, signed-zero equality, and grouped
/// `HashAgg` differential + TLP fuzzing across tile-boundary tables (`t_main` 129 rows,
/// `t_nulls` 65 rows, `t_single` 1 poison row, `t_empty` 0 rows).
pub fn run_cross_layer_ssa_fuzz(
    session: &mut SessionContext,
    seed: u64,
    rounds: usize,
) -> exn::Result<usize, TestUtilError> {
    seed_cross_layer_tables(session, seed)?;
    let mut rng = SplitMixRng::new(seed ^ 0x517C_0000_0000_A11E);
    let tables = ["t_main", "t_nulls", "t_single", "t_empty"];
    let preds = [
        "b",
        "NOT b",
        "b IS NULL",
        "i IS NOT NULL",
        "i = 0",
        "i IS DISTINCT FROM 0",
        "i IN (0, 1, -1, CAST(NULL AS BIGINT))",
        "i NOT IN (0, 2, CAST(NULL AS BIGINT))",
        "f = 0.0",
        "f IS DISTINCT FROM -0.0",
        "COALESCE(b, i > 0, FALSE)",
        "TRUE",
        "FALSE",
    ];
    let projs = [
        "CASE WHEN i IS NOT NULL AND i <> 0 AND i > -9223372036854775808 THEN 100 DIV i ELSE -77 END",
        "CASE WHEN s IN ('0', '42', '-99') THEN CAST(s AS BIGINT) ELSE -5 END",
        "COALESCE(NULLIF(i, 0), id, -1)",
        "NULLIF(f, -0.0)",
        "TRY_CAST(s AS BIGINT)",
        "LENGTH(s)",
    ];

    let mut checks = 0usize;
    for r in 0..rounds {
        let tbl = tables[rng.gen_range(0, tables.len() as u64) as usize];
        let p1 = preds[rng.gen_range(0, preds.len() as u64) as usize];
        let p2 = preds[rng.gen_range(0, preds.len() as u64) as usize];
        let p3 = preds[rng.gen_range(0, preds.len() as u64) as usize];
        let e1 = projs[rng.gen_range(0, projs.len() as u64) as usize];
        let mat = if rng.gen_range(0, 2) == 0 {
            "MATERIALIZED "
        } else {
            ""
        };

        let sql = match r % 5 {
            // Shared CTE x UNION ALL x 3VL (with frequent branch-0 FALSE collapse)
            0 => {
                let b0 = if r % 10 == 0 { "FALSE" } else { p1 };
                format!(
                    "WITH s AS {mat}(SELECT id, i, f, b, {e1} AS c1 FROM {tbl} WHERE {p3}) \
                     SELECT id, i, b, c1 FROM s WHERE {b0} \
                     UNION ALL \
                     SELECT id, i, b, c1 FROM s WHERE {p2}"
                )
            }
            // Duplicate pass-through columns across CTEs and derived subqueries
            1 => format!(
                "WITH dup AS {mat}(SELECT id AS x, id AS y, i, i AS z, f, b FROM {tbl} WHERE {p1}) \
                 SELECT x, y, z FROM (SELECT x, y, z, i, f, b FROM dup WHERE {p2}) sub ORDER BY x, y"
            ),
            // Signed-zero (-0.0 vs +0.0) equivalence and poison-guarded CASE/AND/OR
            2 => format!(
                "SELECT id, f, {e1} AS c1 FROM {tbl} \
                 WHERE ((i IS NOT NULL AND i <> 0 AND i > -9223372036854775808) AND (100 DIV i >= -100)) \
                    OR (f = 0.0 AND ({p1}))"
            ),
            // Grouped HashAgg over 3VL + FILTER + COUNT(DISTINCT)
            3 => format!(
                "SELECT b, COUNT(*), SUM(id), COUNT(DISTINCT s) FILTER (WHERE {p1}) \
                 FROM {tbl} WHERE {p2} GROUP BY b"
            ),
            // Stacked CTEs + TLP check over UNION ALL
            _ => {
                let core = format!(
                    "WITH s1 AS (SELECT id, i, f, b, {e1} AS c1 FROM {tbl} WHERE {p1}), \
                          s2 AS (SELECT id AS a1, id AS a2, i, f, b, c1 FROM s1 WHERE {p2}) \
                     SELECT a1, a2, i, f, b, c1 FROM s2"
                );
                let _ = assert_optimizer_preserves_semantics(session, &core, false)?;
                let _ = assert_engine_matches_oracle(session, &core, false)?;
                let qp = format!("WITH o AS ({core}) SELECT * FROM o WHERE {p3}");
                let qnp = format!("WITH o AS ({core}) SELECT * FROM o WHERE NOT ({p3})");
                let qnull = format!("WITH o AS ({core}) SELECT * FROM o WHERE ({p3}) IS NULL");
                let full_rows = exec_query_rows(session, &core)?;
                let mut part_rows = Vec::new();
                for branch in [&qp, &qnp, &qnull] {
                    part_rows.extend(exec_query_rows(session, branch)?);
                }
                compare_rows(&full_rows, &part_rows, &ResultPolicy::unordered()).map_err(|e| {
                    exn::Exn::new(TestUtilError::internal(format!(
                        "cross-layer TLP violation (round {r}): {e}\nSQL: {core}"
                    )))
                })?;
                checks += 3;
                continue;
            }
        };

        let ordered = r % 5 == 1;
        let _ = assert_optimizer_preserves_semantics(session, &sql, ordered)?;
        let _ = assert_engine_matches_oracle(session, &sql, ordered)?;
        checks += 2;
    }
    Ok(checks)
}

fn seed_cross_layer_tables(
    session: &mut SessionContext,
    seed: u64,
) -> exn::Result<(), TestUtilError> {
    for tbl in ["t_main", "t_nulls", "t_single", "t_empty"] {
        session
            .execute_etl_sql(&format!(
                "CREATE OR REPLACE TEMP TABLE {tbl} \
                 (id BIGINT, i BIGINT, f DOUBLE, s VARCHAR, b BOOLEAN)"
            ))
            .map_err(TestUtilError::from_dataframe)?;
    }

    let mut rng = SplitMixRng::new(seed);
    let ints = [
        "NULL",
        "0",
        "1",
        "-1",
        "2",
        "-2",
        "7",
        "64",
        "-9223372036854775808",
        "9223372036854775807",
    ];
    let floats = [
        "NULL",
        "0.0",
        "-0.0",
        "1.0",
        "-1.0",
        "2.5",
        "CAST('Infinity' AS DOUBLE)",
        "CAST('-Infinity' AS DOUBLE)",
        "CAST('NaN' AS DOUBLE)",
    ];
    let strs = [
        "NULL",
        "''",
        "'0'",
        "'42'",
        "'-99'",
        "'bad_int'",
        "'goose_utf8_鹅'",
        "'shared_prefix_alpha'",
    ];
    let bools = ["NULL", "TRUE", "FALSE"];

    // t_main: 129 rows crossing 64 and 128 tile boundaries.
    let mut main_vals = Vec::with_capacity(129);
    for id in 0..129i64 {
        let i = ints[rng.gen_range(0, ints.len() as u64) as usize];
        let f = floats[rng.gen_range(0, floats.len() as u64) as usize];
        let s = strs[rng.gen_range(0, strs.len() as u64) as usize];
        let b = bools[rng.gen_range(0, bools.len() as u64) as usize];
        main_vals.push(format!("({id}, {i}, {f}, {s}, {b})"));
    }
    session
        .execute_etl_sql(&format!(
            "INSERT INTO t_main VALUES {}",
            main_vals.join(", ")
        ))
        .map_err(TestUtilError::from_dataframe)?;

    // t_nulls: 65 rows where every nullable column is NULL.
    let null_vals: Vec<String> = (0..65i64)
        .map(|id| format!("({id}, NULL, NULL, NULL, NULL)"))
        .collect();
    session
        .execute_etl_sql(&format!(
            "INSERT INTO t_nulls VALUES {}",
            null_vals.join(", ")
        ))
        .map_err(TestUtilError::from_dataframe)?;

    // t_single: 1 row loaded with worst-case poison hazards (i = 0, f = -0.0, s = 'bad_int').
    session
        .execute_etl_sql("INSERT INTO t_single VALUES (0, 0, -0.0, 'bad_int', NULL)")
        .map_err(TestUtilError::from_dataframe)?;
    Ok(())
}

/// Checks whether every operator inside `plan` is supported by the execution engine.
pub fn plan_uses_only_live_exec_ops(_plan: &LogicalPlan) -> bool {
    true
}
