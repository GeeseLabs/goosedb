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

//! Golden Oracle differential tests:
//! - SSA `ColumnId` regressions (single-branch `Union` collapse and duplicate projected aliases)
//! - Correlated subquery edge-case differential verification (`NULLIF(COUNT(*), 3)`, correlated
//!   `ORDER BY ... LIMIT 1` / `OFFSET 1`, non-equi `COUNT(*) + 1`, three-valued `IN` / `NOT IN`)
//! - TLP, NoREC, and cross-layer shared CTE x `UNION ALL` x three-valued logic meta-fuzzing
//! - TPC-H SF=0.001 dual-checksum and optimizer semantic preservation
//! - Five-oracle `MetaFuzzHarness` self-verification and predicate shrinker
//! - Outer join + correlated subquery + grouped `LIMIT 0` + window `IGNORE NULLS` & `RANGE` parity.

use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::verify::Phase;
use goose_sample::DEFAULT_SAMPLE_SEED;
use goose_sample::SampleDataset;
use goose_sample::SampleTableSource;
use goose_session::SessionContext;
use goose_test_utils::MetaFuzzHarness;
use goose_test_utils::TestDir;
use goose_test_utils::TestUtilError;
use goose_test_utils::compute_result_checksum;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::exec_query_rows;
use goose_test_utils::fixtures::exec_unoptimized_rows;
use goose_test_utils::fuzz::assert_engine_matches_oracle;
use goose_test_utils::fuzz::assert_optimizer_preserves_semantics;
use goose_test_utils::fuzz::correlated_subquery_edge_queries;
use goose_test_utils::fuzz::run_cross_layer_ssa_fuzz;
use goose_test_utils::fuzz::run_deterministic_fuzz;
use goose_test_utils::new_test_session;

fn register_tpch_sample(session: &mut SessionContext, sf: f64) -> usize {
    let tables = SampleDataset::Tpch.tables();
    for &table in tables {
        let src =
            SampleTableSource::new(table, SampleDataset::Tpch, table, sf, DEFAULT_SAMPLE_SEED)
                .unwrap_or_else(|e| panic!("failed to build TPC-H sample table `{table}`: {e}"));
        session.register_table(table, Arc::new(src));
    }
    tables.len()
}

#[test]
fn ssa_column_id_union_collapse_and_duplicate_alias_regressions() {
    let mut session = new_test_session(64 * 1024 * 1024);
    session
        .execute_etl_sql("CREATE TEMP TABLE t (id BIGINT, i BIGINT, b BOOLEAN)")
        .unwrap();
    session
        .execute_etl_sql(
            "INSERT INTO t VALUES (1, 10, TRUE), (2, -5, FALSE), (3, NULL, NULL), (4, 0, TRUE)",
        )
        .unwrap();

    // Single-branch Union collapse after branch 0 folds to an empty relation must preserve
    // outer ColumnIds via a rebinding Project instead of pruning the surviving branch.
    let union_collapse_cases = [
        "WITH s AS MATERIALIZED (SELECT id, i, b FROM t) \
         SELECT id, i, b FROM s WHERE FALSE \
         UNION ALL \
         SELECT id, i, b FROM s WHERE b",
        "WITH s AS MATERIALIZED (SELECT id, i, b FROM t) \
         SELECT id, i, b FROM s WHERE b \
         UNION ALL \
         SELECT id, i, b FROM s WHERE FALSE",
        "WITH s AS MATERIALIZED (SELECT id, i, b FROM t) \
         SELECT id, i, b FROM s WHERE FALSE \
         UNION ALL \
         SELECT id, i, b FROM s WHERE NULL \
         UNION ALL \
         SELECT id, i, b FROM s WHERE NOT b",
    ];
    for sql in union_collapse_cases {
        let n = assert_optimizer_preserves_semantics(&session, sql, false).unwrap();
        let m = assert_engine_matches_oracle(&session, sql, false).unwrap();
        assert_eq!(n, m);
        assert!(n > 0, "surviving union branch must emit rows for `{sql}`");
    }

    // Duplicate pass-through columns (`SELECT id AS x, id AS y`) must allocate distinct
    // ColumnIds so inlined CTEs and derived subqueries never collide.
    let duplicate_alias_cases = [
        "SELECT x, y FROM (SELECT id AS x, id AS y FROM t) sub WHERE x > 0 ORDER BY x",
        "WITH c AS (SELECT id AS x, id AS y FROM t) SELECT x, y FROM c WHERE x > 1 ORDER BY y DESC",
        "SELECT id AS x, id AS y, id AS z FROM t WHERE id >= 2 ORDER BY z ASC",
    ];
    for sql in duplicate_alias_cases {
        let plan = session.query_logical_plan(sql).unwrap();
        plan.verify(Phase::Bound).unwrap();
        let opt = session.optimize_logical(&plan).unwrap();
        opt.verify(Phase::Optimized).unwrap();
        let n = assert_optimizer_preserves_semantics(&session, sql, true).unwrap();
        let m = assert_engine_matches_oracle(&session, sql, true).unwrap();
        assert_eq!(n, m);
    }

    // Direct negative IR verifier check: duplicate ColumnIds in Project schema must be rejected.
    let col_id = ColumnId(1);
    let base_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_id(col_id),
    ]);
    let dup_schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false).with_id(col_id),
        Field::new("y", DataType::Int64, false).with_id(col_id),
    ]);
    let bad_plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: base_schema,
            rows: vec![vec![ScalarValue::Int64(1)]],
        }),
        exprs: vec![
            Expr::Column {
                id: col_id,
                qualifier: None,
                name: "id".to_owned(),
                data_type: DataType::Int64,
            },
            Expr::Column {
                id: col_id,
                qualifier: None,
                name: "id".to_owned(),
                data_type: DataType::Int64,
            },
        ],
        schema: dup_schema,
    };
    let err = bad_plan.verify(Phase::Bound).unwrap_err();
    assert!(
        matches!(
            err.kind,
            goose_ir::verify::VerifyErrorKind::DuplicateSchemaColumnId { .. }
        ),
        "expected DuplicateSchemaColumnId error, got: {err}"
    );
}

#[test]
fn correlated_subquery_differential_oracle() {
    let mut session = new_test_session(64 * 1024 * 1024);
    session
        .execute_etl_sql("CREATE TEMP TABLE corr_outer (k BIGINT)")
        .unwrap();
    session
        .execute_etl_sql("CREATE TEMP TABLE corr_inner (k BIGINT, v BIGINT)")
        .unwrap();
    session
        .execute_etl_sql(
            "INSERT INTO corr_outer VALUES (-1), (0), (1), (2), (3), (10), (100), (NULL)",
        )
        .unwrap();
    // k=1 has exactly 3 rows -> NULLIF(COUNT(*), 3) must yield NULL (not 0).
    // k=2 has 1 row; k=3 has 2 rows (one NULL v); k=0, 10, 100 have 0 matching rows; k=NULL has 1.
    session
        .execute_etl_sql(
            "INSERT INTO corr_inner VALUES \
             (1, 10), (1, 20), (1, 30), \
             (2, 5), \
             (3, NULL), (3, 15), \
             (NULL, 40)",
        )
        .unwrap();

    for sql in correlated_subquery_edge_queries() {
        let count = assert_optimizer_preserves_semantics(&session, sql, true).unwrap_or_else(|e| {
            panic!("correlated subquery optimizer differential failed:\n{sql}\n{e}")
        });
        assert!(
            count > 0 || sql.contains("NOT IN"),
            "unexpected empty result: {sql}"
        );
        assert_engine_matches_oracle(&session, sql, true).unwrap_or_else(|e| {
            panic!("correlated subquery engine differential failed:\n{sql}\n{e}")
        });
    }

    let eval_opt = |sql: &str| {
        let plan = session.query_logical_plan(sql).unwrap();
        let opt = session.optimize_logical(&plan).unwrap();
        eval_oracle(&opt, &session).unwrap()
    };

    // Trap 1: NULLIF(COUNT(*), 3) -> k=1 must be NULL, while unmatched k=0 must be 0.
    let rows_nullif = eval_opt(
        "SELECT o.k, (SELECT NULLIF(COUNT(*), 3) FROM corr_inner i WHERE i.k = o.k) AS c \
         FROM corr_outer o WHERE o.k IN (0, 1, 2, 3) ORDER BY o.k",
    );
    assert_eq!(
        rows_nullif,
        vec![
            vec![ScalarValue::Int64(0), ScalarValue::Int64(0)],
            vec![ScalarValue::Int64(1), ScalarValue::Null(DataType::Int64)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(3), ScalarValue::Int64(2)],
        ]
    );

    // Trap 2: Correlated ORDER BY ... LIMIT 1 (DESC defaults to NULLS LAST; explicit NULLS FIRST).
    let rows_top1 = eval_opt(
        "SELECT o.k, (SELECT i.v FROM corr_inner i WHERE i.k = o.k ORDER BY i.v DESC LIMIT 1) AS top_v \
         FROM corr_outer o WHERE o.k IN (0, 1, 2, 3) ORDER BY o.k",
    );
    assert_eq!(
        rows_top1,
        vec![
            vec![ScalarValue::Int64(0), ScalarValue::Null(DataType::Int64)],
            vec![ScalarValue::Int64(1), ScalarValue::Int64(30)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(5)],
            vec![ScalarValue::Int64(3), ScalarValue::Int64(15)],
        ]
    );
    let rows_top1_nulls_first = eval_opt(
        "SELECT o.k, (SELECT i.v FROM corr_inner i WHERE i.k = o.k ORDER BY i.v DESC NULLS FIRST LIMIT 1) AS top_v \
         FROM corr_outer o WHERE o.k IN (0, 1, 2, 3) ORDER BY o.k",
    );
    assert_eq!(
        rows_top1_nulls_first,
        vec![
            vec![ScalarValue::Int64(0), ScalarValue::Null(DataType::Int64)],
            vec![ScalarValue::Int64(1), ScalarValue::Int64(30)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(5)],
            vec![ScalarValue::Int64(3), ScalarValue::Null(DataType::Int64)],
        ]
    );

    // Trap 3: Non-equi ungrouped correlated COUNT(*) + 1 (k=100 matches 0 rows -> 0 + 1 = 1).
    let rows_nonequi = eval_opt(
        "SELECT o.k, (SELECT COUNT(*) + 1 FROM corr_inner i WHERE i.v > o.k) AS c \
         FROM corr_outer o WHERE o.k IN (10, 100) ORDER BY o.k",
    );
    assert_eq!(
        rows_nonequi,
        vec![
            vec![ScalarValue::Int64(10), ScalarValue::Int64(5)],
            vec![ScalarValue::Int64(100), ScalarValue::Int64(1)],
        ]
    );
}

#[test]
fn tlp_norec_and_cross_layer_meta_fuzz() {
    let mut session = new_test_session(64 * 1024 * 1024);
    let checks_basic = run_deterministic_fuzz(&mut session, 0x2026_0101, 24).unwrap();
    assert_eq!(checks_basic, 96);

    let checks_cross = run_cross_layer_ssa_fuzz(&mut session, 0xC0FF_EE42_2026_0001, 60).unwrap();
    assert!(checks_cross >= 120);
}

#[test]
fn tpch_sample_dual_checksum_and_optimizer_differential() {
    let mut session = new_test_session(128 * 1024 * 1024);
    let tables = register_tpch_sample(&mut session, 0.001);
    assert_eq!(tables, 8);

    // Live-exec TPC-H queries: triple oracle (eval_oracle == unoptimized exec == optimized exec)
    // plus bit-for-bit dual checksum check.
    let live_queries = [
        (
            "SELECT SUM(l_extendedprice * l_discount) AS revenue \
             FROM lineitem \
             WHERE l_shipdate >= DATE '1994-01-01' \
               AND l_shipdate < DATE '1995-01-01' \
               AND l_discount BETWEEN 0.05 AND 0.07 \
               AND l_quantity < 24",
            false,
        ),
        (
            "SELECT l_returnflag, l_linestatus, \
                    SUM(l_quantity) AS sum_qty, \
                    SUM(l_extendedprice) AS sum_base_price, \
                    COUNT(*) AS count_order \
             FROM lineitem \
             WHERE l_shipdate <= DATE '1998-09-02' \
             GROUP BY l_returnflag, l_linestatus \
             ORDER BY l_returnflag, l_linestatus",
            true,
        ),
        (
            "SELECT o_orderstatus, COUNT(*), COUNT(DISTINCT o_custkey) FILTER (WHERE o_totalprice > 50000) \
             FROM orders \
             GROUP BY GROUPING SETS ((o_orderstatus), ())",
            false,
        ),
    ];

    for (sql, ordered) in live_queries {
        assert_engine_matches_oracle(&session, sql, ordered)
            .unwrap_or_else(|e| panic!("TPC-H live oracle failed:\n{sql}\n{e}"));

        let opt_rows = exec_query_rows(&session, sql).unwrap();
        let unopt_rows = exec_unoptimized_rows(&session, sql).unwrap();
        assert_eq!(
            compute_result_checksum(&opt_rows, ordered),
            compute_result_checksum(&unopt_rows, ordered),
            "dual checksum mismatch (optimized vs unoptimized) for:\n{sql}"
        );
    }

    // Multi-join, correlated subquery, window, and set-op optimizer soundness differential tests
    // verified via independent row-by-row `eval_oracle` and engine execution over TPC-H SF=0.001.
    let analytical_queries = [
        (
            "SELECT l.l_orderkey, SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue, \
                    o.o_orderdate, o.o_shippriority \
             FROM customer c \
             JOIN orders o ON c.c_custkey = o.o_custkey \
             JOIN lineitem l ON l.l_orderkey = o.o_orderkey \
             WHERE c.c_mktsegment = 'BUILDING' \
               AND o.o_orderdate < DATE '1995-03-15' \
               AND l.l_shipdate > DATE '1995-03-15' \
             GROUP BY l.l_orderkey, o.o_orderdate, o.o_shippriority \
             ORDER BY revenue DESC, o.o_orderdate \
             LIMIT 10",
            true,
        ),
        (
            "SELECT o.o_orderpriority, COUNT(*) AS order_count \
             FROM orders o \
             WHERE o.o_orderdate >= DATE '1993-07-01' \
               AND o.o_orderdate < DATE '1993-10-01' \
               AND EXISTS ( \
                   SELECT 1 FROM lineitem l \
                   WHERE l.l_orderkey = o.o_orderkey AND l.l_commitdate < l.l_receiptdate \
               ) \
             GROUP BY o.o_orderpriority \
             ORDER BY o.o_orderpriority",
            true,
        ),
        (
            "WITH top_orders AS ( \
                 SELECT o_custkey, o_orderkey, o_totalprice, \
                        ROW_NUMBER() OVER (PARTITION BY o_custkey ORDER BY o_totalprice DESC, o_orderkey ASC) AS rn \
                 FROM orders \
             ) \
             SELECT o_custkey, o_orderkey, o_totalprice FROM top_orders WHERE rn <= 2 \
             ORDER BY o_custkey, rn LIMIT 20",
            true,
        ),
        (
            "SELECT r_regionkey FROM region \
             EXCEPT \
             SELECT DISTINCT n_regionkey FROM nation WHERE n_nationkey < 5",
            false,
        ),
    ];
    for (sql, ordered) in analytical_queries {
        let plan = session
            .query_logical_plan(sql)
            .unwrap_or_else(|e| panic!("TPC-H bind failed:\n{sql}\n{e}"));
        let opt = session
            .optimize_logical(&plan)
            .unwrap_or_else(|e| panic!("TPC-H optimize failed:\n{sql}\n{e}"));
        let bound_rows = eval_oracle(&plan, &session)
            .unwrap_or_else(|e| panic!("TPC-H bound oracle failed:\n{sql}\n{e}"));
        let opt_oracle_rows = eval_oracle(&opt, &session)
            .unwrap_or_else(|e| panic!("TPC-H optimized oracle failed:\n{sql}\n{e}"));
        let exec_rows = exec_query_rows(&session, sql)
            .unwrap_or_else(|e| panic!("TPC-H engine execution failed:\n{sql}\n{e}"));
        let policy = goose_test_utils::fixtures::row_policy(ordered);
        goose_test_kit::comparison::compare_rows(&bound_rows, &opt_oracle_rows, &policy)
            .unwrap_or_else(|e| panic!("TPC-H optimizer differential failed:\n{sql}\n{e}"));
        goose_test_kit::comparison::compare_rows(&bound_rows, &exec_rows, &policy)
            .unwrap_or_else(|e| panic!("TPC-H engine differential failed:\n{sql}\n{e}"));
    }
}

#[test]
fn meta_fuzz_harness_five_oracles_and_shrinker() {
    let harness = MetaFuzzHarness::new(0xBEEF_CAFE_2026);
    let mut session = new_test_session(64 * 1024 * 1024);
    let pq_dir = TestDir::new("mf-oracle3");
    session
        .execute_etl_sql("CREATE TEMP TABLE mf (id BIGINT, v BIGINT, tag VARCHAR)")
        .unwrap();
    session
        .execute_etl_sql(
            "INSERT INTO mf \
             SELECT i, CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 19) - 9 END, \
                    CASE WHEN i % 5 = 0 THEN NULL ELSE CONCAT('t', CAST(i % 4 AS VARCHAR)) END \
             FROM range(0, 400) t(i)",
        )
        .unwrap();

    // Oracle 1 (Opt == Unopt == Reference Oracle) + Oracle 2 (TLP) + Oracle 3 (Pruning Equivalence)
    let preds = [
        "v > 0 AND tag IS NOT NULL",
        "v <= -3 OR v IS NULL",
        "id BETWEEN 50 AND 250 AND tag = 't1'",
        "NOT (v = 0) AND id < 120",
    ];
    for (idx, pred) in preds.iter().enumerate() {
        let q = format!("SELECT id, v, tag FROM mf WHERE {pred} ORDER BY id");
        MetaFuzzHarness::check_opt_eq_unopt(&session, &q, true).unwrap();
        MetaFuzzHarness::check_tlp(&session, "mf", "id, v, tag", pred).unwrap();
        let pq_path = pq_dir.join(format!("mf_prune_{idx}.parquet"));
        MetaFuzzHarness::check_pruning_equivalence(
            &mut session,
            "mf",
            "id, v, tag",
            pred,
            &pq_path,
        )
        .unwrap();
    }

    // Oracle 4 (Four-Pillar Resource Conservation over real disk spill directory)
    let host = GlobalContext::isolated().build();
    let spill_dir = TestDir::new("mf-oracle4-spill");
    let data_dir = TestDir::new("mf-oracle4-data");
    let o4_parquet = data_dir.join("o4.parquet");
    let copy_sql = format!(
        "COPY (SELECT * FROM o4) TO '{}' WITH (FORMAT PARQUET, OVERWRITE true)",
        o4_parquet.display()
    );
    let scan_sql = format!("SELECT id, p FROM '{}' ORDER BY id", o4_parquet.display());
    MetaFuzzHarness::check_resource_conservation(
        &host,
        spill_dir.path(),
        &[
            "CREATE TEMP TABLE o4 (id BIGINT, g BIGINT, p VARCHAR)",
            "INSERT INTO o4 SELECT i, i % 41, CONCAT('p_', CAST(i AS VARCHAR), '_aaaaaaaaaa') FROM range(0, 2000) t(i)",
            &copy_sql,
        ],
        "SELECT g, COUNT(*), SUM(id), MAX(p) FROM o4 GROUP BY g ORDER BY g",
        64 * 1024,
        Some(&scan_sql),
    )
    .unwrap();

    // Oracle 5 (O(1) Peak Memory Slope: 2,000 vs 8,000 rows streaming TopN stays O(1))
    let slope = MetaFuzzHarness::check_o1_memory_slope(2_000, 8_000, 2.5, 32 * 1024 * 1024, |n| {
        format!(
            "SELECT i, CONCAT('row_', CAST(i AS VARCHAR)) AS s \
             FROM range(0, {n}) t(i) ORDER BY i DESC LIMIT 16"
        )
    })
    .unwrap();
    assert!(
        slope.growth_ratio <= 2.5,
        "unexpected TopN peak memory growth: {slope:?}"
    );

    // Deterministic failing-seed shrinker check: minimizes a 4-conjunct failing predicate to the
    // single triggering conjunct (`bad_atom`).
    let failure = harness
        .run_seeds(
            10,
            |_| "a > 0 AND b < 5 AND bad_atom AND c IS NOT NULL".to_owned(),
            |pred| {
                if pred.contains("bad_atom") {
                    Err(exn::Exn::new(TestUtilError::internal("triggered bad_atom")))
                } else {
                    Ok(())
                }
            },
            |pred| MetaFuzzHarness::shrink_predicate_conjuncts(pred),
        )
        .unwrap_err();
    assert_eq!(failure.seed, 0);
    assert_eq!(failure.minimal_case, "bad_atom");
}

#[test]
fn outer_join_correlated_subquery_and_window_regressions() {
    let mut session = new_test_session(64 * 1024 * 1024);
    for ddl in [
        "CREATE TEMP TABLE t_a (id BIGINT, k1 BIGINT, k2 BIGINT, grp VARCHAR)",
        "INSERT INTO t_a VALUES \
            (1, 1, 10, 'aaaaaaaaaaaa1'), (2, 1, 10, 'aaaaaaaaaaaa1'), \
            (3, 1, NULL, 'aaaaaaaaaaaa2'), (4, 2, 20, 'aaaaaaaaaaaa2'), \
            (5, 2, 20, 'beta'), (6, 3, 0, ''), (7, NULL, 10, 'aaaaaaaaaaaa1'), \
            (8, NULL, NULL, NULL), (9, 4, -5, 'gamma'), (10, 1, 30, 'beta'), \
            (11, 99, 100, 'orphan_a'), (12, 0, 0, '')",
        "CREATE TEMP TABLE t_b (id BIGINT, k1 BIGINT, k2 BIGINT, grp VARCHAR, val BIGINT)",
        "INSERT INTO t_b VALUES \
            (101, 1, 10, 'aaaaaaaaaaaa1', 5), (102, 1, 15, 'aaaaaaaaaaaa2', 15), \
            (103, 2, 20, 'aaaaaaaaaaaa2', 20), (104, 2, NULL, 'beta', NULL), \
            (105, NULL, 10, 'aaaaaaaaaaaa1', 0), (106, 5, 50, 'orphan_b', -10), \
            (107, 0, 0, '', 0), (108, 4, -5, 'gamma', 7), \
            (109, 1, 10, 'aaaaaaaaaaaa1', 5), (110, NULL, NULL, NULL, NULL)",
        "CREATE TEMP TABLE t_c (id BIGINT, k1 BIGINT, grp VARCHAR, score BIGINT, tag VARCHAR)",
        "INSERT INTO t_c VALUES \
            (201, 1, 'aaaaaaaaaaaa1', 100, 'x'), (202, 1, 'aaaaaaaaaaaa1', 200, 'y'), \
            (203, 2, 'beta', NULL, 'x'), (204, 3, '', 0, NULL), \
            (205, NULL, 'aaaaaaaaaaaa2', 50, 'z'), (206, 88, 'orphan_c', -20, 'w'), \
            (207, 0, '', 0, 'x')",
    ] {
        session.execute_etl_sql(ddl).unwrap();
    }

    let right_join_corr = "SELECT COALESCE(a.id * 1000 + b.id, a.id, b.id) AS rid, \
                       COALESCE(a.k1, b.k1) AS rk, COALESCE(a.grp, b.grp) AS rg, \
                       (SELECT COUNT(*) FROM t_c sq WHERE sq.k1 = COALESCE(a.k1, b.k1)) AS rsq \
                FROM t_a a RIGHT JOIN t_c b ON a.k1 = b.k1 AND (a.grp = b.grp OR a.grp IS NULL) \
                WHERE NOT EXISTS (SELECT 1 FROM t_c sq WHERE sq.k1 = COALESCE(a.k1, b.k1) AND sq.tag = 'y') \
                ORDER BY rid ASC NULLS FIRST";
    let plan = session.query_logical_plan(right_join_corr).unwrap();
    let opt = session.optimize_logical(&plan).unwrap();
    let oracle_bound = eval_oracle(&plan, &session).unwrap();
    let oracle_opt = eval_oracle(&opt, &session).unwrap();
    let exec_opt = exec_query_rows(&session, right_join_corr).unwrap();
    assert_eq!(
        oracle_bound, oracle_opt,
        "optimizer changed RIGHT JOIN correlated subquery semantics"
    );
    assert_eq!(
        oracle_bound, exec_opt,
        "executor differed from oracle on RIGHT JOIN correlated subquery"
    );

    // Correlated ORDER BY ... LIMIT 1 scalar subquery in grouped SELECT rebinds OuterColumn
    // to Aggregate output group fields.
    let grouped_corr_top1 = "SELECT a.k1, a.grp, COUNT(*), SUM(a.k2), \
                       (SELECT sq.val FROM t_b sq WHERE sq.k1 = a.k1 \
                        ORDER BY sq.val DESC NULLS LAST, sq.id ASC LIMIT 1) \
                FROM t_a a GROUP BY a.k1, a.grp ORDER BY a.k1 NULLS FIRST, a.grp NULLS FIRST";
    assert_engine_matches_oracle(&session, grouped_corr_top1, true).unwrap();

    // WHERE correlated scalar + GROUP BY SELECT correlated scalar + LIMIT 0 must verify and
    // match oracle cleanly.
    let grouped_corr_limit0 = "SELECT a.k1, a.grp, COUNT(*), SUM(a.k2), \
                              (SELECT COALESCE(SUM(sq.val), -1) FROM t_b sq WHERE sq.grp = a.grp) \
                       FROM t_a a \
                       WHERE COALESCE(a.k2, 0) >= COALESCE((SELECT MIN(sq.val) FROM t_b sq WHERE sq.k1 = a.k1 AND sq.val > -100), -999) \
                       GROUP BY a.k1, a.grp LIMIT 0";
    let grouped_corr_full = grouped_corr_limit0.trim_end_matches(" LIMIT 0");
    assert_engine_matches_oracle(&session, grouped_corr_limit0, false).unwrap();
    assert_engine_matches_oracle(&session, grouped_corr_full, false).unwrap();

    // Window IGNORE NULLS + numeric RANGE BETWEEN frame parity against eval_oracle.
    let window_ignore_nulls_range = "SELECT id, k1, \
                           LAG(k2, 1, -1) IGNORE NULLS OVER (PARTITION BY grp ORDER BY id), \
                           LEAD(k2, 1, -2) IGNORE NULLS OVER (PARTITION BY grp ORDER BY id), \
                           FIRST_VALUE(k2) IGNORE NULLS OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                           LAST_VALUE(k2) IGNORE NULLS OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                           NTH_VALUE(k2, 2) IGNORE NULLS OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                           SUM(k2) OVER (ORDER BY id ASC RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING), \
                           SUM(k2) OVER (ORDER BY id DESC RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) \
                    FROM t_a ORDER BY id";
    assert_engine_matches_oracle(&session, window_ignore_nulls_range, true).unwrap();
}
