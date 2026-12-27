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

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::execute_physical_plan;
use goose_io::spill::DiskSpillRuntime;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_optimizer::Optimizer;
use goose_optimizer::rules::SubqueryDecorrelation;
use goose_test_utils::ResultPolicy;
use goose_test_utils::comparison::compare_rows;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::collect_rows;
use goose_test_utils::fixtures::row_batch;
use goose_vector::SpillRuntime;

#[test]
fn optimizer_purity_blocks_volatile_inline_mirror_cse_and_semi_collapse() {
    let mut ctx = SessionContext::new();
    let t_schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let t_batch = row_batch(
        &t_schema,
        &[vec![
            ScalarValue::Int64(5),
            ScalarValue::Int64(5),
            ScalarValue::Null(DataType::Int64),
        ]],
    );
    ctx.register_memory("t", t_schema, vec![t_batch]);

    let dim_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    ctx.register_memory(
        "dim",
        dim_schema.clone(),
        vec![row_batch(&dim_schema, &[vec![ScalarValue::Int64(1)]])],
    );
    ctx.register_memory(
        "fact",
        dim_schema.clone(),
        vec![row_batch(
            &dim_schema,
            &[vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(1),
                ScalarValue::Int64(1),
            ]],
        )],
    );

    // 1. Projected UUID() must be evaluated once per row before `WHERE u = u`.
    let rows = collect_rows(
        &ctx,
        "SELECT u FROM (SELECT UUID() AS u FROM t) sub WHERE u = u",
    );
    assert_eq!(rows.rows.len(), 3);

    // 2. Self-anti-join must never mirror a volatile predicate into the right side.
    for _ in 0..32 {
        let rows = collect_rows(
            &ctx,
            "SELECT DISTINCT l.k FROM t l \
             WHERE NOT EXISTS (SELECT 1 FROM t r WHERE l.k IS NOT DISTINCT FROM r.k) \
               AND l.k > RANDOM() * 10.0",
        );
        assert!(
            rows.rows.is_empty(),
            "self-anti-join must always return 0 rows, got {:?}",
            rows.rows
        );
    }

    // 3. `SELECT DISTINCT d.id, UUID() FROM dim JOIN fact` (1-to-3) must keep 3 rows.
    let rows = collect_rows(
        &ctx,
        "SELECT DISTINCT d.id, UUID() FROM dim d JOIN fact f ON d.id = f.id",
    );
    assert_eq!(rows.rows.len(), 3);

    // 4. Separate scalar subqueries calling `MIN(UUID())` must not be CSE-merged.
    let rows = collect_rows(
        &ctx,
        "SELECT (SELECT MIN(UUID()) FROM dim) AS u1, (SELECT MIN(UUID()) FROM dim) AS u2",
    );
    assert_eq!(rows.rows.len(), 1);
    assert_ne!(rows.rows[0][0], rows.rows[0][1]);

    // 5. Volatile join predicates remain at the join boundary and as residual filters.
    for clause in ["AND", "WHERE"] {
        let sql = format!("SELECT l.k FROM t l JOIN t r ON l.k = r.k {clause} RANDOM() < l.k");
        let bound = ctx.query_logical_plan(&sql).unwrap();
        let plan = ctx.optimize_logical(&bound).unwrap();
        let mut found_join = false;
        plan.try_visit(&mut |node| {
            if let LogicalPlan::Join { left, right, .. } = node {
                found_join = true;
                for side in [left, right] {
                    assert!(
                        !side.any_expr(&mut |e| !e.is_deterministic_scalar()),
                        "{sql}"
                    );
                }
            }
            Ok::<_, ()>(())
        })
        .unwrap();
        assert!(found_join && plan.any_expr(&mut |e| !e.is_deterministic_scalar()));
    }
    let phys = ctx
        .physical_query_plan(
            &ctx.query_logical_plan(
                "SELECT l.k FROM t l JOIN t r ON l.k = r.k AND l.k + RANDOM() = r.k",
            )
            .unwrap(),
        )
        .unwrap();
    let mut found_residual = false;
    phys.visit(&mut |node| {
        if let PhysicalPlan::HashJoin { on, filter, .. } = node {
            found_residual = true;
            assert_eq!(on.len(), 1);
            assert!(
                filter
                    .as_ref()
                    .is_some_and(|e| !e.is_deterministic_scalar())
            );
        }
    });
    assert!(found_residual);

    // 6. COALESCE strips leading NULL literals without narrowing the bound output type.
    let res = collect_rows(
        &ctx,
        "SELECT COALESCE(CAST(NULL AS BIGINT), CAST(1 AS INT)) AS c",
    );
    assert_eq!(res.schema.field(0).data_type, DataType::Int64);
    assert_eq!(res.rows, vec![vec![ScalarValue::Int64(1)]]);

    // 7. Join narrowing must never push volatile OR arms below an Inner Join.
    let l_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("a", DataType::Float64, false),
        Field::new("b", DataType::Float64, false),
    ]);
    ctx.register_memory(
        "nl",
        l_schema.clone(),
        vec![row_batch(
            &l_schema,
            &[
                vec![ScalarValue::Int64(1); 256],
                vec![ScalarValue::Int64(0); 256],
            ],
        )],
    );
    ctx.register_memory(
        "nr",
        r_schema.clone(),
        vec![row_batch(
            &r_schema,
            &[
                vec![ScalarValue::Int64(1)],
                vec![ScalarValue::Float64(0.5)],
                vec![ScalarValue::Float64(0.5)],
            ],
        )],
    );
    for sql in [
        "SELECT COUNT(*) FROM nl l JOIN nr r ON l.k = r.k \
         WHERE r.a > RANDOM() OR r.b > RANDOM() OR l.x = 1",
        "SELECT COUNT(*) FROM nl l JOIN nr r ON l.k = r.k \
         WHERE r.a > RANDOM() OR l.x = 1",
        "SELECT COUNT(*) FROM nr r JOIN nl l ON r.k = l.k \
         WHERE r.a > RANDOM() OR r.b > RANDOM() OR l.x = 1",
    ] {
        let bound = ctx.query_logical_plan(sql).unwrap();
        let plan = ctx.optimize_logical(&bound).unwrap();
        let mut found_join = false;
        plan.try_visit(&mut |node| {
            if let LogicalPlan::Join { left, right, .. } = node {
                found_join = true;
                for side in [left, right] {
                    assert!(
                        !side.any_expr(&mut |e| !e.is_deterministic_scalar()),
                        "volatile OR arm leaked below join for: {sql}\n{plan:?}"
                    );
                }
            }
            Ok::<_, ()>(())
        })
        .unwrap();
        assert!(found_join);
    }
    let rows = collect_rows(
        &ctx,
        "SELECT COUNT(*) FROM nl l JOIN nr r ON l.k = r.k \
         WHERE r.a > RANDOM() OR r.b > RANDOM() OR l.x = 1",
    );
    let ScalarValue::Int64(cnt) = rows.rows[0][0] else {
        panic!("expected Int64 count, got {:?}", rows.rows);
    };
    assert!(
        cnt > 0 && cnt < 256,
        "expected per-row binomial evaluation (0 < cnt < 256), got {cnt}"
    );
}

#[test]
fn subquery_join_extracts_null_equals_null_keys_and_spills_under_tight_pool() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("m", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]);
    let mut l_k = Vec::new();
    let mut l_m = Vec::new();
    let mut l_v = Vec::new();
    let mut r_k = Vec::new();
    let mut r_m = Vec::new();
    let mut r_v = Vec::new();
    let pad = "x".repeat(256);

    for i in 0..80i64 {
        let key = if i == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(i)
        };
        l_k.push(key.clone());
        l_m.push(if i % 5 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(i * 10)
        });
        l_v.push(ScalarValue::Utf8(format!("l{i}_{pad}")));

        if i < 60 {
            r_k.push(key);
            r_m.push(if i % 7 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(i * 10)
            });
            r_v.push(ScalarValue::Utf8(format!("r{i}_{pad}")));
        }
    }

    let cfg = ExecutionConfig::default()
        .with_batch_size(16)
        .with_num_drivers(2);
    let mut ref_ctx = SessionContext::with_config(cfg.clone());
    ref_ctx.register_memory(
        "l",
        schema.clone(),
        vec![row_batch(&schema, &[l_k, l_m, l_v])],
    );
    ref_ctx.register_memory(
        "r",
        schema.clone(),
        vec![row_batch(&schema, &[r_k, r_m, r_v])],
    );

    let queries = [
        (
            JoinType::Single,
            "SELECT l.k, (SELECT r.v FROM r WHERE r.k IS NOT DISTINCT FROM l.k) AS rv FROM l",
        ),
        (
            JoinType::LeftMark,
            "SELECT l.k, EXISTS (SELECT 1 FROM r WHERE r.k IS NOT DISTINCT FROM l.k) AS hit FROM l",
        ),
        (
            JoinType::LeftMarkIn,
            "SELECT l.k, l.m IN (SELECT r.m FROM r WHERE r.k IS NOT DISTINCT FROM l.k) AS hit FROM l",
        ),
    ];

    let spill_dir = tempfile::tempdir().unwrap();

    for (expected_jt, sql) in queries {
        let logical = ref_ctx.query_logical_plan(sql).unwrap();
        let phys = ref_ctx.physical_query_plan(&logical).unwrap();

        let mut saw_null_eq_hash = false;
        phys.visit(&mut |node| {
            if let PhysicalPlan::HashJoin {
                join_type,
                on,
                null_equals_null,
                ..
            } = node
                && *join_type == expected_jt
            {
                assert!(
                    !on.is_empty(),
                    "expected hash keys for {expected_jt:?}, got empty on: {}",
                    phys.display_tree()
                );
                assert!(
                    null_equals_null.iter().any(|&b| b),
                    "expected null_equals_null key for {expected_jt:?}: {}",
                    phys.display_tree()
                );
                if expected_jt == JoinType::LeftMarkIn {
                    assert_eq!(null_equals_null.last().copied(), Some(false));
                }
                saw_null_eq_hash = true;
            }
        });
        assert!(
            saw_null_eq_hash,
            "expected {expected_jt:?} HashJoin with null_equals_null in:\n{}",
            phys.display_tree()
        );

        let expected = collect_rows(&ref_ctx, sql).rows;
        // Verify NULL key (`l.k IS NULL`) matched the `r.k IS NULL` build row!
        let null_row = expected
            .iter()
            .find(|r| r[0].is_null())
            .expect("NULL outer row present");
        match expected_jt {
            JoinType::Single => assert_eq!(null_row[1], ScalarValue::Utf8(format!("r0_{pad}"))),
            JoinType::LeftMark => assert_eq!(null_row[1], ScalarValue::Boolean(true)),
            JoinType::LeftMarkIn => assert!(null_row[1].is_null()),
            _ => unreachable!(),
        }

        // Verify tight MemoryPool Grace Spill produces identical rows and releases 100% memory.
        // `LeftMark` prunes `r.v` and `l.v`, so its build table is key-only (`Int64`) and needs a
        // tighter budget (`12 KiB`) to deterministically exercise Grace spill across all CPU
        // counts.
        let tight_pool = MemoryPool::new(if expected_jt == JoinType::LeftMark {
            12 * 1024
        } else {
            48 * 1024
        });
        let runtime = Arc::new(DiskSpillRuntime::new(spill_dir.path()));
        let exec_ctx = ExecutionContext::local(&cfg, ref_ctx.catalog())
            .with_memory_pool(tight_pool.clone())
            .with_spill_runtime(runtime.clone());
        let (batches, _) = execute_physical_plan(&phys, &exec_ctx).unwrap();
        let mut actual = Vec::new();
        for batch in batches {
            for r in batch.active_indices() {
                actual.push(batch.get_row(r));
            }
        }
        compare_rows(&expected, &actual, &ResultPolicy::unordered())
            .unwrap_or_else(|e| panic!("Grace spill mismatch for {expected_jt:?}: {e}"));
        assert!(
            runtime.bytes_spilled() > 0,
            "expected tight pool to exercise Grace spill for {expected_jt:?}"
        );
        drop(exec_ctx);
        assert_eq!(tight_pool.reserved_bytes(), 0);
    }

    // Duplicate NULL-key build rows must raise a cardinality violation for Single join
    // and preserve 3VL semantics for LeftMarkIn (NULL IN {NULL, 77} -> NULL, 77 -> true, 99 ->
    // NULL).
    let edge_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("m", DataType::Int64, true),
    ]);
    ref_ctx.register_memory(
        "l_null",
        edge_schema.clone(),
        vec![row_batch(
            &edge_schema,
            &[
                vec![
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Null(DataType::Int64),
                ],
                vec![
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(77),
                    ScalarValue::Int64(99),
                ],
            ],
        )],
    );
    ref_ctx.register_memory(
        "r_dup_null",
        edge_schema.clone(),
        vec![row_batch(
            &edge_schema,
            &[
                vec![
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Null(DataType::Int64),
                ],
                vec![ScalarValue::Null(DataType::Int64), ScalarValue::Int64(77)],
            ],
        )],
    );
    let single_dup = ref_ctx.query_logical_plan(
        "SELECT l.m, (SELECT r.m FROM r_dup_null r WHERE r.k IS NOT DISTINCT FROM l.k) FROM l_null l",
    ).unwrap();
    let single_dup_phys = ref_ctx.physical_query_plan(&single_dup).unwrap();
    let exec_ctx = ExecutionContext::local(&cfg, ref_ctx.catalog());
    assert!(
        execute_physical_plan(&single_dup_phys, &exec_ctx).is_err(),
        "Single join with duplicate NULL-key build rows must fail cardinality check"
    );

    let mark_in_rows = collect_rows(
        &ref_ctx,
        "SELECT l.m, l.m IN (SELECT r.m FROM r_dup_null r WHERE r.k IS NOT DISTINCT FROM l.k) AS hit \
         FROM l_null l ORDER BY l.m NULLS FIRST",
    )
    .rows;
    assert_eq!(
        mark_in_rows,
        vec![
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Null(DataType::Boolean),
            ],
            vec![ScalarValue::Int64(77), ScalarValue::Boolean(true)],
            vec![ScalarValue::Int64(99), ScalarValue::Null(DataType::Boolean)],
        ]
    );
}

/// A fallible subquery is evaluated only if an outer row exists, including when the outer
/// relation contains a join that emits rows for an empty left input (`RIGHT`, `FULL`).
#[test]
fn fallible_subquery_above_row_preserving_join_requires_an_outer_row() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let mut ctx = SessionContext::new();
    for (name, values) in [("none", vec![]), ("zero", vec![ScalarValue::Int64(0)])] {
        let batch = row_batch(&schema, &[values]);
        ctx.register_memory(name, schema.clone(), vec![batch]);
    }
    let cfg = ExecutionConfig::default();
    let planner = PhysicalPlanner::new_with_stats(&cfg, ctx.catalog(), Some(&ctx));
    let exec_ctx = ExecutionContext::local(&cfg, ctx.catalog());

    let check_sql = |sql: &str, expected: Result<usize, ErrorCode>| {
        let bound = ctx.query_logical_plan(sql).unwrap();
        // Without predicate pushdown the subquery join stays above the outer join.
        let decorrelated = Optimizer::with_rules(vec![Box::new(SubqueryDecorrelation)], 4)
            .optimize_with_stats((*bound).clone(), Some(&ctx))
            .unwrap();
        let decorrelated = planner.plan(&decorrelated).unwrap();
        let optimized = ctx.physical_query_plan(&bound).unwrap();

        let oracle = eval_oracle(&bound, &ctx);
        assert_eq!(
            oracle.map(|r| r.len()).map_err(|e| e.code),
            expected,
            "{sql}"
        );
        for plan in [&decorrelated, &*optimized] {
            let actual = execute_physical_plan(plan, &exec_ctx)
                .map(|(batches, _)| batches.iter().map(|b| b.active_indices().count()).sum())
                .map_err(|e| e.code);
            assert_eq!(actual, expected, "{sql}\n{}", plan.display_tree());
        }
    };

    for (outer, subquery, has_outer_row) in [
        ("none a RIGHT JOIN none b", "EXISTS", false),
        ("zero a RIGHT JOIN none b", "NOT EXISTS", false),
        ("none a FULL JOIN none b", "EXISTS", false),
        ("none a RIGHT JOIN zero b", "EXISTS", true),
        ("zero a FULL JOIN none b", "NOT EXISTS", true),
    ] {
        let sql = format!(
            "SELECT b.k FROM {outer} ON a.k = b.k \
             WHERE {subquery} (SELECT 1 FROM zero s WHERE 100 / s.k = 1)"
        );
        let expected = if has_outer_row {
            Err(ErrorCode::DivisionByZero)
        } else {
            Ok(0)
        };
        check_sql(&sql, expected);
    }

    // Stacked fallible subqueries separated by row-preserving outer joins (`FULL` / `RIGHT`):
    // short-circuiting a lower empty probe must not drop the guard for upper fallible joins.
    for (sql, expected) in [
        (
            "SELECT c.k \
             FROM (SELECT a.k FROM none a WHERE EXISTS (SELECT 1 FROM zero s1 WHERE 100 / s1.k = 1)) t \
             FULL JOIN none c ON t.k = c.k \
             WHERE EXISTS (SELECT 1 FROM zero s2 WHERE 100 / s2.k = 1)",
            Ok(0),
        ),
        (
            "SELECT c.k \
             FROM (SELECT a.k FROM none a WHERE EXISTS (SELECT 1 FROM zero s1 WHERE 100 / s1.k = 1)) t \
             RIGHT JOIN none c ON t.k = c.k \
             WHERE NOT EXISTS (SELECT 1 FROM zero s2 WHERE 100 / s2.k = 1)",
            Ok(0),
        ),
        // Lower fallible subquery is short-circuited while the FULL JOIN still emits the
        // unmatched right row, so an infallible upper EXISTS returns 1 and a fallible one errors.
        (
            "SELECT c.k \
             FROM (SELECT a.k FROM none a WHERE EXISTS (SELECT 1 FROM zero s1 WHERE 100 / s1.k = 1)) t \
             FULL JOIN zero c ON t.k = c.k \
             WHERE EXISTS (SELECT 1 FROM zero s2 WHERE s2.k = 0)",
            Ok(1),
        ),
        (
            "SELECT c.k \
             FROM (SELECT a.k FROM none a WHERE EXISTS (SELECT 1 FROM zero s1 WHERE 100 / s1.k = 1)) t \
             FULL JOIN zero c ON t.k = c.k \
             WHERE EXISTS (SELECT 1 FROM zero s2 WHERE 100 / s2.k = 1)",
            Err(ErrorCode::DivisionByZero),
        ),
        // Three interleaved fallible layers across FULL and RIGHT joins.
        (
            "SELECT d.k \
             FROM ( \
                 SELECT c.k \
                 FROM (SELECT a.k FROM none a WHERE EXISTS (SELECT 1 FROM zero s1 WHERE 100 / s1.k = 1)) t \
                 FULL JOIN none c ON t.k = c.k \
                 WHERE EXISTS (SELECT 1 FROM zero s2 WHERE 100 / s2.k = 1) \
             ) u \
             RIGHT JOIN none d ON u.k = d.k \
             WHERE NOT EXISTS (SELECT 1 FROM zero s3 WHERE 100 / s3.k = 1)",
            Ok(0),
        ),
    ] {
        check_sql(sql, expected);
    }
}
