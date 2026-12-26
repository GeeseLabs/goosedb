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
use goose_dataframe::context::StatementPlan;
use goose_exec::PhysicalPlanner;
use goose_ir::ScalarValue;
use goose_optimizer::Optimizer;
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
        (
            "SELECT 1 FROM (VALUES (CAST(NULL AS INT))) t(x) WHERE x = 0 AND (SELECT y FROM (VALUES (1),(2)) s(y)) = 1",
            true,
        ),
    ] {
        compare(&ctx, sql, fails);
    }
    for (guard, fails) in [
        ("TRUE OR", false),
        ("FALSE AND", false),
        ("FALSE OR", true),
        ("TRUE AND", true),
        ("NULL OR", true),
        ("NULL AND", true),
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
        for (expr, values, fails) in [
            ("x", "(9223372036854775807),(1)", true),
            (
                "CAST(x AS DECIMAL(38,0))",
                "('99999999999999999999999999999999999999'),('1')",
                true,
            ),
            ("CAST(x AS BIGINT)", "('bad')", true),
            ("1 DIV x", "(0)", true),
            ("x", "(1),(1)", false),
        ] {
            compare(
                &ctx,
                &format!(
                    "SELECT 1 FROM (SELECT SUM({expr}){window} AS s FROM (VALUES {values}) t(x)) z"
                ),
                fails,
            );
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
