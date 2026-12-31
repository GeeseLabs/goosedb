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

use goose_exec::PhysicalPlanner;
use goose_ir::ScalarValue;
use goose_optimizer::Optimizer;
use goose_session::SessionContext;
use goose_session::context::StatementPlan;
use goose_test_utils::eval_oracle;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::RowVector;

fn rows(batches: Vec<RowVector>) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch.compact();
        rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
    }
    rows.sort();
    rows
}

fn compare(ctx: &SessionContext, sql: &str, fails: bool) {
    let query = ctx
        .fixture_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let bound = query.logical_plan();
    // Interpret the bound tree directly, including correlated subqueries.
    let mut expected = eval_oracle(bound, ctx).map_err(|e| e.code);
    if let Ok(rows) = &mut expected {
        rows.sort();
    }
    assert_eq!(expected.is_err(), fails, "reference: {sql}: {expected:?}");
    let actual = query.collect().map(rows).map_err(|e| {
        assert!(fails, "{sql}: {e:?}");
        e.code
    });
    assert_eq!(actual, expected, "default: {sql}");

    let plan = Optimizer::new()
        .with_verify_each(true)
        .optimize_with_stats(bound.clone(), Some(ctx))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let catalog = ctx
        .catalog_for_plan_tables(&plan.referenced_tables(), false)
        .unwrap();
    let physical = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(ctx))
        .plan(&plan)
        .unwrap();
    let verified = ctx
        .execute_physical(StatementPlan::standalone(&physical))
        .map(|(batches, _)| rows(batches))
        .map_err(|e| e.code);
    assert_eq!(verified, expected, "verify each: {sql}");
}

#[test]
fn short_circuit() {
    let ctx = SessionContext::new();
    for (sql, fails) in [
        (
            "SELECT x FROM (VALUES (0)) t(x) WHERE EXISTS (SELECT 1 WHERE t.x = 1) AND 1 DIV x > 0",
            false,
        ),
        (
            "SELECT x FROM (VALUES (0)) t(x) WHERE x IN (SELECT 1) AND 1 DIV x > 0",
            false,
        ),
        (
            "SELECT x FROM (VALUES (0)) t(x) WHERE 1 DIV x > 0 AND EXISTS (SELECT 1 WHERE t.x = 1)",
            true,
        ),
        (
            "SELECT x FROM (VALUES (0),(1),(1)) t(x) WHERE x = 0 OR 1 DIV x IN (SELECT 1)",
            false,
        ),
        (
            "SELECT x FROM (VALUES (0)) t(x) WHERE x = 0 OR (SELECT y FROM (VALUES (1),(2)) s(y)) = 1",
            false,
        ),
        (
            "SELECT x FROM (VALUES (0),(1)) t(x) WHERE x = 0 OR EXISTS (SELECT 1 WHERE 1 DIV t.x = 1)",
            false,
        ),
        (
            "SELECT x FROM (VALUES (0),(1)) t(x) WHERE x = 0 OR (SELECT y FROM (VALUES (0),(0),(1)) s(y) WHERE y=t.x) = 1",
            false,
        ),
        (
            "SELECT x FROM (VALUES (0),(1)) t(x) WHERE x <> 0 AND (SELECT y FROM (VALUES (0),(0),(1)) s(y) WHERE y=t.x) = 1",
            false,
        ),
        (
            "SELECT 1 FROM (VALUES (1)) t(x) WHERE x = 0 AND (SELECT y FROM (VALUES (1),(2)) s(y)) = 1",
            false,
        ),
    ] {
        compare(&ctx, sql, fails);
    }
    // Under one-way algebraic refinement, top-level WHERE conjuncts that are UNKNOWN (`NULL`)
    // never emit rows, so the 1-row domain gate legally suppresses the dead scalar subquery error.
    for sql in [
        "SELECT 1 FROM (VALUES (CAST(NULL AS INT))) t(x) WHERE x = 0 AND (SELECT y FROM (VALUES (1),(2)) s(y)) = 1",
        "SELECT 1 WHERE NULL AND (SELECT y FROM (VALUES (1),(2)) t(y)) = 1",
    ] {
        let query = ctx
            .fixture_query(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let bound = query.logical_plan();
        assert!(eval_oracle(bound, &ctx).is_err(), "reference: {sql}");
        if let Ok(batches) = query.collect() {
            assert!(
                rows(batches).is_empty(),
                "default must return 0 rows: {sql}"
            );
        }
        let plan = Optimizer::new()
            .with_verify_each(true)
            .optimize_with_stats(bound.clone(), Some(&ctx))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let catalog = ctx
            .catalog_for_plan_tables(&plan.referenced_tables(), false)
            .unwrap();
        let physical = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(&ctx))
            .plan(&plan)
            .unwrap();
        if let Ok((batches, _)) = ctx.execute_physical(StatementPlan::standalone(&physical)) {
            assert!(
                rows(batches).is_empty(),
                "verify each must return 0 rows: {sql}"
            );
        }
    }
    for (guard, fails) in [
        ("TRUE OR", false),
        ("FALSE AND", false),
        ("FALSE OR", true),
        ("TRUE AND", true),
        ("NULL OR", true),
    ] {
        compare(
            &ctx,
            &format!("SELECT 1 WHERE {guard} (SELECT y FROM (VALUES (1),(2)) t(y)) = 1"),
            fails,
        );
    }
}

#[test]
fn unused_outputs() {
    let ctx = SessionContext::new();
    for window in ["", " OVER ()"] {
        for (expr, values, expected_rows) in [
            (
                "x",
                "(9223372036854775807),(1)",
                if window.is_empty() { 1 } else { 2 },
            ),
            (
                "CAST(x AS DECIMAL(38,0))",
                "('99999999999999999999999999999999999999'),('1')",
                if window.is_empty() { 1 } else { 2 },
            ),
            ("CAST(x AS BIGINT)", "('bad')", 1),
            ("1 DIV x", "(0)", 1),
            ("x", "(1),(1)", if window.is_empty() { 1 } else { 2 }),
        ] {
            let sql = format!(
                "SELECT 1 FROM (SELECT SUM({expr}){window} AS s FROM (VALUES {values}) t(x)) z"
            );
            let query = ctx
                .fixture_query(&sql)
                .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            let bound = query.logical_plan();
            let actual = rows(query.collect().unwrap_or_else(|e| panic!("{sql}: {e:?}")));
            let expected = vec![vec![ScalarValue::Int64(1)]; expected_rows];
            assert_eq!(actual, expected, "default: {sql}");

            let plan = Optimizer::new()
                .with_verify_each(true)
                .optimize_with_stats(bound.clone(), Some(&ctx))
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            let catalog = ctx
                .catalog_for_plan_tables(&plan.referenced_tables(), false)
                .unwrap();
            let physical = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(&ctx))
                .plan(&plan)
                .unwrap();
            let verified = rows(
                ctx.execute_physical(StatementPlan::standalone(&physical))
                    .unwrap_or_else(|e| panic!("verify each: {sql}: {e:?}"))
                    .0,
            );
            assert_eq!(verified, expected, "verify each: {sql}");
        }
    }
}

#[test]
fn literal_types_and_cte_scopes() {
    let ctx = SessionContext::new();
    for sql in [
        "SELECT DATE_ADD(LOWER('DAY'), 1, d) FROM (VALUES (DATE '2025-01-01'),(DATE '2025-01-02')) t(d)",
        "SELECT ROUND(CAST(a AS DECIMAL(12,3)), 1+0) FROM (VALUES (1)) t(a)",
        "SELECT DATE_ADD(LOWER('DAY'), 1, DATE '2025-01-01')",
        "SELECT k FROM (SELECT k FROM (WITH c AS MATERIALIZED
         (SELECT * FROM (VALUES (1),(2)) v(k)) SELECT k FROM c) a
         WHERE 1 DIV k > 0) q WHERE k < 5",
        "WITH a AS MATERIALIZED (SELECT 1 AS k), b AS MATERIALIZED (SELECT k FROM a)
         SELECT k FROM b UNION ALL SELECT k FROM a",
    ] {
        compare(&ctx, sql, false);
    }
}

#[test]
fn correlated_table_scan_sum_skips_overflowing_unreferenced_keys() {
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_vector::Vector;

    let make_batch = |schema: &Schema, cols: Vec<Vec<ScalarValue>>| {
        let vectors = schema
            .fields
            .iter()
            .zip(cols)
            .map(|(f, vals)| Vector::from_scalars(&f.data_type, &vals).unwrap())
            .collect();
        RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
    };

    let mut ctx = SessionContext::new();
    let orders_schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    ctx.register_memory(
        "orders",
        orders_schema.clone(),
        vec![make_batch(
            &orders_schema,
            vec![vec![ScalarValue::Int64(1)]],
        )],
    );

    let orders_both_schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    ctx.register_memory(
        "orders_both",
        orders_both_schema.clone(),
        vec![make_batch(
            &orders_both_schema,
            vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]],
        )],
    );

    let items_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    ctx.register_memory(
        "items",
        items_schema.clone(),
        vec![make_batch(
            &items_schema,
            vec![
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(2),
                ],
                vec![
                    ScalarValue::Int64(3),
                    ScalarValue::Int64(4),
                    ScalarValue::Int64(i64::MAX),
                    ScalarValue::Int64(1),
                ],
            ],
        )],
    );

    // 1. Unreferenced inner group `k = 2` (`i64::MAX + 1`) must NOT overflow when `orders` only
    //    contains `k = 1`; the query must decorrelate into hash/semi-joins and return `7`.
    let sql = "SELECT (SELECT SUM(i.v) FROM items i WHERE i.k = o.k) FROM orders o";
    compare(&ctx, sql, false);
    let actual = rows(ctx.fixture_query(sql).unwrap().collect().unwrap());
    assert_eq!(actual, vec![vec![ScalarValue::Int64(7)]]);

    let bound = ctx.fixture_query(sql).unwrap().logical_plan().clone();
    let opt = Optimizer::new()
        .with_verify_each(true)
        .optimize_with_stats(bound, Some(&ctx))
        .unwrap();
    assert!(
        !opt.any_expr(&mut Expr::contains_subquery),
        "correlated SUM subquery must fully decorrelate:\n{}",
        opt.display_tree()
    );
    let catalog = ctx
        .catalog_for_plan_tables(&opt.referenced_tables(), false)
        .unwrap();
    let phys_tree = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(&ctx))
        .plan(&opt)
        .unwrap()
        .display_tree();
    assert!(
        phys_tree.contains("HashJoinExec") && !phys_tree.contains("NestedLoop"),
        "domain-restricted correlated SUM must plan with HashJoinExec:\n{phys_tree}"
    );

    // 2. When `orders_both` actively references `k = 2`, overflow MUST still be raised.
    compare(
        &ctx,
        "SELECT (SELECT SUM(i.v) FROM items i WHERE i.k = o.k) FROM orders_both o",
        true,
    );

    // 3. `AVG` and `Float64` `SUM` cannot overflow on unreferenced keys and still decorrelate
    //    cleanly.
    let float_sql =
        "SELECT (SELECT SUM(CAST(i.v AS DOUBLE)) FROM items i WHERE i.k = o.k) FROM orders o";
    compare(&ctx, float_sql, false);
    let float_rows = rows(ctx.fixture_query(float_sql).unwrap().collect().unwrap());
    assert_eq!(float_rows, vec![vec![ScalarValue::Float64(7.0)]]);
}

#[test]
fn volatile_windows_distinct_join_and_multi_use_cte_preserve_independent_draws() {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::LogicalPlan;
    use goose_ir::Schema;
    use goose_vector::Vector;

    let make_batch = |schema: &Schema, cols: Vec<Vec<ScalarValue>>| {
        let vectors = schema
            .fields
            .iter()
            .zip(cols)
            .map(|(f, vals)| Vector::from_scalars(&f.data_type, &vals).unwrap())
            .collect();
        RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
    };

    let mut ctx = SessionContext::new();

    // 64-row table for two independent `ROW_NUMBER() OVER (ORDER BY RANDOM())` stages.
    let t64_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    ctx.register_memory(
        "t64",
        t64_schema.clone(),
        vec![make_batch(
            &t64_schema,
            vec![(0..64i64).map(ScalarValue::Int64).collect()],
        )],
    );

    let win_sql = "SELECT ROW_NUMBER() OVER (ORDER BY RANDOM()) AS r1, \
                          ROW_NUMBER() OVER (ORDER BY RANDOM()) AS r2 \
                   FROM t64";
    let win_bound = ctx.fixture_query(win_sql).unwrap().logical_plan().clone();
    let win_opt = Optimizer::new()
        .with_verify_each(true)
        .optimize_with_stats(win_bound, Some(&ctx))
        .unwrap();
    let mut window_stages = 0usize;
    let _ = win_opt.try_visit(&mut |node| -> Result<(), ()> {
        if matches!(node, LogicalPlan::Window { .. }) {
            window_stages += 1;
        }
        Ok(())
    });
    assert_eq!(
        window_stages,
        2,
        "independent ORDER BY RANDOM() windows must remain in 2 separate stages:\n{}",
        win_opt.display_tree()
    );
    let win_rows = rows(ctx.fixture_query(win_sql).unwrap().collect().unwrap());
    assert_eq!(win_rows.len(), 64);
    let expected_perm: BTreeSet<i64> = (1..=64).collect();
    let r1_set: BTreeSet<i64> = win_rows
        .iter()
        .map(|r| match &r[0] {
            ScalarValue::Int64(v) => *v,
            other => panic!("expected Int64, got {other:?}"),
        })
        .collect();
    let r2_set: BTreeSet<i64> = win_rows
        .iter()
        .map(|r| match &r[1] {
            ScalarValue::Int64(v) => *v,
            other => panic!("expected Int64, got {other:?}"),
        })
        .collect();
    assert_eq!(r1_set, expected_perm);
    assert_eq!(r2_set, expected_perm);
    assert!(
        win_rows.iter().any(|r| r[0] != r[1]),
        "independent ORDER BY RANDOM() window stages must not produce identical permutations"
    );

    // 100-row repetitive fact + 5-row dim for `SELECT DISTINCT r, r + 1.0` over `RANDOM()` + join.
    let fact_schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
    ctx.register_memory(
        "fact_vol",
        fact_schema.clone(),
        vec![make_batch(
            &fact_schema,
            vec![
                (0..100i32)
                    .map(|i| ScalarValue::Int32((i % 5) + 1))
                    .collect(),
            ],
        )],
    );
    let dim_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Utf8, false),
    ]);
    ctx.register_memory(
        "dim_vol",
        dim_schema.clone(),
        vec![make_batch(
            &dim_schema,
            vec![
                (1..=5i32).map(ScalarValue::Int32).collect(),
                (1..=5i32)
                    .map(|i| ScalarValue::Utf8(format!("label_{i}")))
                    .collect(),
            ],
        )],
    );

    let distinct_rand_sql = "SELECT DISTINCT r, r + 1.0 AS r1, v \
                             FROM (SELECT RANDOM() AS r, d.v \
                                   FROM fact_vol f JOIN dim_vol d ON f.k = d.k)";
    let distinct_rows = rows(
        ctx.fixture_query(distinct_rand_sql)
            .unwrap()
            .collect()
            .unwrap(),
    );
    assert_eq!(distinct_rows.len(), 100);
    for row in &distinct_rows {
        let (ScalarValue::Float64(r), ScalarValue::Float64(r1)) = (&row[0], &row[1]) else {
            panic!("expected Float64 pair, got {row:?}");
        };
        assert_eq!(
            *r1,
            *r + 1.0,
            "EagerDistinctPushdown must not duplicate RANDOM() into independent draws"
        );
    }

    for fn_sql in ["UUID()", "UUID_V7()"] {
        let distinct_uuid_sql = format!(
            "SELECT DISTINCT u, CONCAT(u, '_x') AS ux, v \
             FROM (SELECT {fn_sql} AS u, d.v \
                   FROM fact_vol f JOIN dim_vol d ON f.k = d.k)"
        );
        let uuid_rows = rows(
            ctx.fixture_query(&distinct_uuid_sql)
                .unwrap()
                .collect()
                .unwrap(),
        );
        assert_eq!(uuid_rows.len(), 100);
        for row in &uuid_rows {
            let (ScalarValue::Utf8(u), ScalarValue::Utf8(ux)) = (&row[0], &row[1]) else {
                panic!("expected Utf8 pair, got {row:?}");
            };
            assert_eq!(ux, &format!("{u}_x"));
        }
    }

    // 3-row table for multi-use CTE with volatile `UUID()` / `UUID_V7()` / `RANDOM()` self-join.
    let t3_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    ctx.register_memory(
        "t3",
        t3_schema.clone(),
        vec![make_batch(
            &t3_schema,
            vec![vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(3),
            ]],
        )],
    );
    for fn_sql in ["UUID()", "UUID_V7()", "RANDOM()"] {
        let cte_sql = format!(
            "WITH c AS (SELECT id, {fn_sql} AS u FROM t3) \
             SELECT COUNT(*) FROM c a JOIN c b ON a.id = b.id AND a.u = b.u"
        );
        let out = rows(ctx.fixture_query(&cte_sql).unwrap().collect().unwrap());
        assert_eq!(
            out,
            vec![vec![ScalarValue::Int64(3)]],
            "multi-use CTE with {fn_sql} must share one evaluation across self-join consumers"
        );
    }
}
