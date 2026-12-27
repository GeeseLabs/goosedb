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

use goose_dataframe::SessionContext;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::runtime::SimRuntime;
use goose_optimizer::Optimizer;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;
use goose_test_utils::run_slt_str;

#[test]
fn sql_3vl_decimal_lane_ir_iejoin_and_subquery_soundness_regressions() {
    let sim_ctx = GlobalContext::isolated()
        .env("GOOSE_VERIFY_EACH_RULE", "1")
        .simulation(SimRuntime::from_seed(42))
        .build();
    let _guard = sim_ctx.enter();
    let mut session = SessionContext::new();

    // Verify per-rule plan invariants (`verify_each = true`) on all optimizer/binder SQL cases.
    for sql in [
        "SELECT TYPEOF(NOT (NOT (CASE WHEN x > 0 THEN NULL END))) FROM (VALUES (1)) t(x)",
        "SELECT 1 WHERE NULL",
        "SELECT 1 FROM (SELECT 1 AS x WHERE FALSE) t HAVING TRUE",
        "SELECT (CASE WHEN RANDOM() < 0.5 THEN 1 ELSE 2 END, 0) NOT IN ((1, 0), (2, 0))",
        "SELECT a.id FROM (VALUES (1, 0), (2, 5)) a(id, denom) \
         LEFT JOIN (SELECT 1 AS y WHERE FALSE) b_empty ON 10 / a.denom < b_empty.y",
        "SELECT a.id FROM (VALUES (1, 10), (2, 20)) a(id, val) \
         LEFT JOIN (VALUES (1, 0), (2, 2)) b(id, denom) \
         ON EXISTS (SELECT 1 FROM (VALUES (1)) g(x) WHERE b.denom > 0) AND 10 / b.denom = a.val",
        "SELECT a.id, (SELECT COUNT(*) FROM (VALUES ('0'), ('10'), ('-5')) b(s) \
                       WHERE CAST(b.s AS INT) > 0 AND 100 / CAST(b.s AS INT) = a.target) \
         FROM (VALUES (1, 10), (2, 99)) a(id, target)",
        "SELECT a.id, (SELECT COUNT(*) FROM (VALUES (1, '0'), (1, '10')) b(id, s) \
                       INNER JOIN (VALUES (1)) c(id) \
                       ON b.id = c.id AND CAST(b.s AS INT) > 0 AND 100 / CAST(b.s AS INT) = a.target) \
         FROM (VALUES (1, 10), (2, 99)) a(id, target)",
        "SELECT (SELECT (sub.x = sub.y) AND (a.z = 0) \
                 FROM (SELECT u AS x, u AS y FROM (SELECT UUID() AS u) raw) sub) \
         FROM (VALUES (0)) a(z)",
    ] {
        let bound = (*session
            .query_logical_plan(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e:?}")))
        .clone();
        verify_plan(&bound, Phase::Bound).unwrap_or_else(|e| panic!("bound {sql}: {e}"));
        let opt = Optimizer::new()
            .with_verify_each(true)
            .optimize(bound)
            .unwrap_or_else(|e| panic!("optimize {sql}: {e}"));
        verify_plan(&opt, Phase::Optimized).unwrap_or_else(|e| panic!("optimized {sql}: {e}"));
    }

    // 1. UnaryOp::Not & require_boolean DataType::Null coercion + ConstantFolding type invariant.
    // 2. CORR IEEE-754 NaN propagation vs finite zero-variance NULL.
    // 3(a). FusedAggPlan wide-decimal Mul128 (`0.5::DECIMAL(38,20) * 0.5::DECIMAL(38,20)`) and
    //       pre-addition Scale128 (`10^37 * 10` before opposite-sign cancellation).
    // 4. IEJoin fallible inequality guard & empty-side short-circuit.
    // 6. SubqueryDecorrelation lift_join_on, pull_filter, pull_inner_join, and volatile UUID().
    // 7. Volatile tuple NOT IN single-evaluation & HAVING without GROUP BY.
    run_slt_str(
        &mut session,
        r#"
query T
SELECT TYPEOF(NOT (NOT (CASE WHEN x > 0 THEN NULL END))) FROM (VALUES (1)) t(x)
----
Boolean

query I
SELECT COUNT(*) FROM (VALUES (1), (2)) t(x) WHERE NULL
----
0

query T
SELECT IS_NAN(CORR(x, y)) FROM (VALUES (1.0::DOUBLE, 2.0::DOUBLE), ('NaN'::DOUBLE, 3.0::DOUBLE)) t(x, y)
----
true

query R
SELECT CORR(x, y) FROM (VALUES (5.0::DOUBLE, 1.0::DOUBLE), (5.0::DOUBLE, 2.0::DOUBLE)) t(x, y)
----
NULL

query T
SELECT CAST(SUM(a * b) AS VARCHAR) = CAST(0.25::DECIMAL(38, 38) AS VARCHAR)
FROM (VALUES (0.5::DECIMAL(38, 20), 0.5::DECIMAL(38, 20))) t(a, b)
----
true

query T
SELECT SUM(x + y) = 5000000000000000000000000000000000000.0::DECIMAL(38, 1)
FROM (VALUES (
    10000000000000000000000000000000000000::DECIMAL(38, 0),
    -5000000000000000000000000000000000000.0::DECIMAL(38, 1)
)) t(x, y)
----
true

query T
SELECT SUM(x + y) = 9000000000000000000000000000000000000.0::DECIMAL(38, 1)
FROM (VALUES (
    18000000000000000000000000000000000000::DECIMAL(38, 0),
    -9000000000000000000000000000000000000.0::DECIMAL(38, 1)
)) t(x, y)
----
true

query I rowsort
SELECT a.id
FROM (VALUES (1, 0), (2, 5)) a(id, denom)
LEFT JOIN (SELECT 1 AS y WHERE FALSE) b_empty
ON 10 / a.denom < b_empty.y
----
1
2

query I rowsort
SELECT a.id
FROM (VALUES (1, 10, 0), (2, 20, 5)) a(id, x, denom)
LEFT JOIN (SELECT 1 AS y, 1 AS z WHERE FALSE) b_empty
ON a.x < b_empty.y AND 10 / a.denom = b_empty.z
----
1
2

query II rowsort
SELECT a.id, b.denom
FROM (VALUES (1, 5), (2, 99)) a(id, val)
LEFT JOIN (VALUES (1, 0), (1, 2)) b(id, denom)
ON EXISTS (SELECT 1 FROM (VALUES (1)) g(x) WHERE b.denom > 0) AND 10 / b.denom = a.val
----
1 2
2 NULL

query II rowsort
SELECT a.id,
       (SELECT COUNT(*) FROM (VALUES ('0'), ('10'), ('-5')) b(s)
        WHERE CAST(b.s AS INT) > 0 AND 100 / CAST(b.s AS INT) = a.target)
FROM (VALUES (1, 10), (2, 99)) a(id, target)
----
1 1
2 0

query II rowsort
SELECT a.id,
       (SELECT COUNT(*) FROM (VALUES (1, '0'), (1, '10')) b(id, s)
        INNER JOIN (VALUES (1)) c(id)
        ON b.id = c.id AND CAST(b.s AS INT) > 0 AND 100 / CAST(b.s AS INT) = a.target)
FROM (VALUES (1, 10), (2, 99)) a(id, target)
----
1 1
2 0

query T
SELECT (SELECT (sub.x = sub.y) AND (a.z = 0)
        FROM (SELECT u AS x, u AS y FROM (SELECT UUID() AS u) raw) sub)
FROM (VALUES (0)) a(z)
----
true

query I
SELECT COUNT(*)
FROM generate_series(1, 64) g(i)
WHERE (CASE WHEN RANDOM() < 0.5 THEN 1 ELSE 2 END, 0) NOT IN ((1, 0), (2, 0))
----
0

query I
SELECT 1 FROM (SELECT 1 AS x WHERE FALSE) t HAVING TRUE
----
1

query I
SELECT 1 FROM (SELECT 1 AS x WHERE FALSE) t HAVING FALSE
----

query I
SELECT COUNT(*)
FROM (
    SELECT a.k, COUNT(*) AS cnt
    FROM (SELECT i AS k FROM generate_series(1, 32) s(i)
          WHERE EXISTS (SELECT 1 FROM (VALUES (1)) b(v) WHERE b.v = 1 AND RANDOM() < 0.5)) a
    INNER JOIN (SELECT a_k, j FROM generate_series(1, 32) s1(a_k), generate_series(1, 8) s2(j)) dim
    ON a.k = dim.a_k
    GROUP BY a.k
) grouped
WHERE cnt <> 8
----
0
"#,
        "ssot_regressions",
    )
    .unwrap();

    // 3(b). FusedAggPlan Cast64 out-of-range / NaN / Inf casts must map to ErrorCode::Overflow.
    for bad_cast_sql in [
        "SELECT SUM(CAST(x AS BIGINT)) FROM (VALUES ('NaN'::DOUBLE)) t(x)",
        "SELECT SUM(CAST(x AS BIGINT)) FROM (VALUES ('Infinity'::DOUBLE)) t(x)",
        "SELECT SUM(CAST(x AS BIGINT)) FROM (VALUES (1e30::DOUBLE)) t(x)",
        "SELECT SUM(CAST(x AS UBIGINT)) FROM (VALUES (-1::BIGINT)) t(x)",
        "SELECT SUM(CAST(x AS BIGINT)) FROM (VALUES (18446744073709551615::UBIGINT)) t(x)",
    ] {
        let err = session
            .execute_etl_sql(bad_cast_sql)
            .expect_err(&format!("expected overflow for {bad_cast_sql}"));
        assert_eq!(
            err.code,
            ErrorCode::Overflow,
            "expected ErrorCode::Overflow for {bad_cast_sql}, got {err:?}"
        );
    }
}
