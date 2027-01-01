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

use std::sync::Arc;

use goose_exec::test_utils::operators::hash_agg::AggSpec;
use goose_exec::test_utils::operators::hash_agg::DecimalAverage;
use goose_exec::test_utils::operators::hash_agg::filtered;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::lit;
use goose_ir::runtime::SimRuntime;
use goose_ir::scalar_fn;
use goose_session::SessionContext;
use goose_test_utils::run_slt_str;
use goose_vector::RowVector;

fn check(sql: &str) {
    run_slt_str(&mut SessionContext::new(), sql, "expression evaluation").unwrap();
}

#[test]
fn case_masks_the_membership_probe() {
    check(
        "query T
           SELECT CASE WHEN k <> 0 THEN 1 / k NOT IN (SELECT 1) ELSE FALSE END
           FROM (VALUES (0), (1)) t(k)
           ----
           false
           false",
    );
}

#[test]
fn unused_groups_cannot_fail_during_projection() {
    for aggregate in ["SUM(v)", "MAX(v)"] {
        check(&format!(
            "query R
            SELECT (SELECT 10 / {aggregate} FROM (VALUES (1, 1), (2, 0)) i(k,v)
                    WHERE i.k = o.k) FROM (VALUES (1)) o(k)
            ----
            10"
        ));
    }
}

#[test]
fn only_requested_groups_finalize_sum() {
    check(
        "query I
           SELECT (SELECT SUM(v) FROM (VALUES (1, 1), (2, 9223372036854775807), (2, 1)) i(k,v)
                   WHERE i.k = o.k) FROM (VALUES (1)) o(k)
           ----
           1",
    );
}

#[test]
fn having_precedes_scalar_projection() {
    check(
        "query R nosort
           SELECT (SELECT 10 / SUM(v) FROM (VALUES (1, 1), (2, 0)) i(k,v)
                   WHERE i.k = o.k HAVING SUM(v) > 0)
           FROM (VALUES (1), (2), (3)) o(k) ORDER BY o.k
           ----
           10
           NULL
           NULL",
    );
}

#[test]
fn membership_preserves_projection_errors() {
    check(
        "statement error Overflow
           SELECT x FROM (SELECT a, CAST(b AS TINYINT) AS x
                          FROM (VALUES (1, 1), (2, 300)) t(a, b)) s
           WHERE a IN (SELECT 1)",
    );
}

#[test]
fn different_aggregates_draw_independent_filter_masks() {
    let context = GlobalContext::isolated()
        .simulation(SimRuntime::from_seed(7))
        .build();
    let _entered = context.enter();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
    // Exercise the mask cache directly too. The physical planner can give
    // each volatile filter its own projected column before aggregation.
    let batch = RowVector::new_with_rows(Schema::new(vec![]).into(), vec![], 128).unwrap();
    let specs = [goose_ir::count_star(), goose_ir::sum(lit(1i64))].map(|expr| {
        let mut spec = AggSpec::from_expr(&expr, &batch.schema).unwrap();
        spec.filter_expr = Some(scalar_fn(ScalarFunc::Random, vec![]).lt(lit(0.5)));
        spec
    });
    let args = filtered::arguments(&specs, &batch).unwrap();
    let mask = |arg: &filtered::Argument| match arg {
        filtered::Argument::Filtered { selected, .. } => selected.to_indices(),
        _ => panic!("expected a filtered aggregate"),
    };
    assert_ne!(mask(&args[0]), mask(&args[1]));
    check(
        "query T
           SELECT COUNT(*) > 0 FROM (
             SELECT COUNT(*) FILTER (WHERE RANDOM() < 0.5) AS n,
                    SUM(x) FILTER (WHERE RANDOM() < 0.5) AS s
             FROM (SELECT i, 1 AS x FROM generate_series(1, 128) t(i)) u GROUP BY i
           ) counts WHERE n <> COALESCE(s, 0)
           ----
           true",
    );
}

#[test]
fn random_order_is_evaluated_once_above_union() {
    let ctx = SessionContext::new();
    for sql in [
        "(SELECT 1 AS x) UNION ALL (SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4)
         ORDER BY RANDOM() LIMIT 1",
        "SELECT 1 AS x UNION ALL SELECT * FROM (VALUES (2),(3),(4)) t(x)
         ORDER BY RANDOM() LIMIT 1",
    ] {
        let bound = ctx.query_logical_plan(sql).unwrap();
        let plan = ctx.optimize_logical(&bound).unwrap();
        assert_eq!(plan.display_tree().matches("RANDOM()").count(), 1);
    }
}

#[test]
fn volatile_extrema_still_aggregate_every_row() {
    let ctx = SessionContext::new();
    for func in ["MIN", "MAX"] {
        let bound = ctx
            .query_logical_plan(&format!(
                "SELECT a, {func}(RANDOM() + v) FROM (VALUES (1), (1), (1)) t(a)
             CROSS JOIN (SELECT 0 AS v) y GROUP BY a"
            ))
            .unwrap();
        let plan = ctx.optimize_logical(&bound).unwrap();
        assert!(
            plan.any_expr(&mut |e| matches!(e, Expr::Aggregate { args, .. }
            if args.iter().any(|a| !a.is_deterministic_scalar())))
        );
    }
}

#[test]
fn exists_ignores_limited_select_lists_but_keeps_offsets() {
    check(
        "query TTTTT
           SELECT EXISTS (SELECT 1 / 0 LIMIT 1),
                  EXISTS (SELECT (SELECT x FROM (VALUES (1), (2)) u(x)) LIMIT 1),
                  EXISTS (SELECT 1 / 0 LIMIT 0),
                  EXISTS (SELECT 1 / 0 LIMIT 1 OFFSET 1),
                  EXISTS (SELECT 1 / 0 FROM (VALUES (1), (2)) t(x) LIMIT 1 OFFSET 1)
           ----
           true true false false true",
    );
}

#[test]
fn decimal_average_rounds_once() {
    check(
        "query R
           SELECT AVG(v) - CAST(MAX(v) AS DOUBLE)
           FROM (SELECT CAST('562949953421311.9375' AS DECIMAL(38,4)) AS v) t
           ----
           0

           query R
           SELECT AVG(v) OVER (ORDER BY v ROWS BETWEEN CURRENT ROW AND CURRENT ROW)
                  - CAST(v AS DOUBLE)
           FROM (SELECT CAST('562949953421311.9375' AS DECIMAL(38,4)) AS v) t
           ----
           0

           query R
           SELECT AVG(v)
           FROM (SELECT CAST(x AS DECIMAL(38,4)) AS v
                 FROM (VALUES ('-562949953421311.9375'), ('-562949953421311.9376')) t(x)) u
           ----
           -562949953421311.94

           query R
           SELECT AVG(CAST(x AS DECIMAL(38,0))) FROM (VALUES (9007199254740993), (2), (0)) t(x)
           ----
           3002399751580331.5",
    );
}

#[test]
fn integer_average_rounds_once() {
    assert_eq!(
        DecimalAverage::int_value(i128::MIN, (1u64 << 53) + 1),
        -1.8889465931478579e22
    );
    check(
        "query R
         SELECT AVG(CAST(x AS BIGINT)) FROM (VALUES (9007199254740993), (2), (0)) t(x)
         ----
         3002399751580331.5",
    );
    for frame in ["UNBOUNDED PRECEDING", "2 PRECEDING"] {
        check(&format!(
            "query R
             SELECT a FROM (
               SELECT i, AVG(x) OVER (ORDER BY i ROWS BETWEEN {frame} AND CURRENT ROW) AS a
               FROM (VALUES (1, 9007199254740993), (2, 2), (3, 0)) t(i,x)
             ) w WHERE i = 3
             ----
             3002399751580331.5"
        ));
    }
}

#[test]
fn decimal_partition_and_prefix_averages_round_once() {
    for window in ["PARTITION BY k", "ORDER BY i ROWS UNBOUNDED PRECEDING"] {
        check(&format!(
            "query R
             SELECT AVG(v) OVER ({window})
             FROM (SELECT i, k, CAST(x AS DECIMAL(38,4)) AS v FROM (VALUES
               (1, 1, '562949953421311.9375'), (2, 1, '562949953421311.9375')
             ) t(i,k,x)) u
             ----
             562949953421311.94
             562949953421311.94"
        ));
    }
}
