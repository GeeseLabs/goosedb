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

//! End-to-end behavior of `WITH RECURSIVE`: results, limits, memory accounting and distribution.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionMode;
use goose_exec::MemoryPool;
use goose_exec::error::ExecError;
use goose_exec::execute_physical_plan_stream;
use goose_ir::ErrorCode;
use goose_session::SessionContext;

const SETUP: &[&str] = &[
    "CREATE TEMP TABLE emp AS SELECT * FROM (VALUES (1, NULL, 'ceo'), (2, 1, 'cto'), \
     (3, 1, 'cfo'), (4, 2, 'dev'), (5, 4, 'intern'), (9, 8, 'orphan')) t(id, boss, name)",
    "CREATE TEMP TABLE edge AS SELECT * FROM (VALUES (1, 2), (2, 3), (3, 1), (3, 4), (4, NULL), \
     (7, 8)) t(src, dst)",
    "CREATE TEMP TABLE part AS SELECT * FROM (VALUES ('car', 'wheel', 4), ('car', 'engine', 1), \
     ('wheel', 'bolt', 5), ('engine', 'bolt', 20), ('engine', 'piston', 6)) t(whole, piece, qty)",
];

const NATURALS: &str = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r)";

/// Query and its rows in ascending order. Cells join with a space, rows with a comma.
const CASES: &[(&str, &str)] = &[
    // Org chart: level and path accumulate along each branch, and the orphan is unreachable.
    (
        "WITH RECURSIVE org(id, lvl, path) AS (SELECT id, 0, name FROM emp WHERE boss IS NULL \
         UNION ALL SELECT e.id, o.lvl + 1, o.path || '/' || e.name FROM org o \
         JOIN emp e ON e.boss = o.id) SELECT id, lvl, path FROM org",
        "1 0 ceo,2 1 ceo/cto,3 1 ceo/cfo,4 2 ceo/cto/dev,5 3 ceo/cto/dev/intern",
    ),
    // A cycle terminates under UNION. NULL is one distinct value and joins nothing.
    (
        "WITH RECURSIVE reach(node) AS (SELECT 1 UNION SELECT e.dst FROM reach r \
         JOIN edge e ON e.src = r.node) SELECT node FROM reach",
        "1,2,3,4,NULL",
    ),
    // Every pair of the transitive closure, with duplicates in the base term removed as well.
    (
        "WITH RECURSIVE tc AS (SELECT src, dst FROM edge WHERE dst IS NOT NULL UNION \
         SELECT tc.src, e.dst FROM tc JOIN edge e ON tc.dst = e.src WHERE e.dst IS NOT NULL) \
         SELECT src, COUNT(*) FROM tc GROUP BY src",
        "1 4,2 4,3 4,7 1",
    ),
    (
        "WITH RECURSIVE d(n) AS (SELECT * FROM (VALUES (1), (1), (2)) v(x) UNION \
         SELECT n % 3 + 1 FROM d) SELECT n FROM d",
        "1,2,3",
    ),
    // Bill of materials, aggregated outside the recursion.
    (
        "WITH RECURSIVE bom(piece, qty) AS (SELECT piece, qty FROM part WHERE whole = 'car' \
         UNION ALL SELECT p.piece, b.qty * p.qty FROM bom b JOIN part p ON p.whole = b.piece) \
         SELECT piece, SUM(qty) FROM bom GROUP BY piece",
        "bolt 40,engine 1,piston 6,wheel 4",
    ),
    // The recursive term widens both columns, so the base term is coerced as well.
    (
        "WITH RECURSIVE w(i, x) AS (SELECT CAST(1 AS INTEGER), 1 UNION ALL \
         SELECT i + CAST(1 AS BIGINT), x + CAST(0.5 AS DOUBLE) FROM w WHERE i < 3) \
         SELECT TYPEOF(i), TYPEOF(x), i, x FROM w",
        "Int64 Float64 1 1,Int64 Float64 2 1.5,Int64 Float64 3 2",
    ),
    (
        "WITH RECURSIVE m(x) AS (SELECT 1 UNION ALL SELECT x + 0.25 FROM m WHERE x < 1.5) \
         SELECT x FROM m",
        "1.00,1.25,1.50",
    ),
    // NULL appears only in the recursive term, and an untyped NULL takes the recursive type.
    (
        "WITH RECURSIVE z(n) AS (SELECT 1 UNION ALL SELECT NULLIF(n + 1, 3) FROM z WHERE n < 5) \
         SELECT n, n IS NULL FROM z",
        "1 false,2 false,NULL true",
    ),
    (
        "WITH RECURSIVE z(d, v) AS (SELECT 0, NULL UNION ALL SELECT d + 1, d * 10 FROM z \
         WHERE d < 2) SELECT d, v FROM z",
        "0 NULL,1 0,2 10",
    ),
    (
        "WITH RECURSIVE e(id) AS (SELECT id FROM emp WHERE id > 100 UNION ALL \
         SELECT e.id + 1 FROM e) SELECT COUNT(*) FROM e",
        "0",
    ),
    // Several references share one evaluation, each with its own filter.
    (
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 6) \
         SELECT a.n, b.n FROM r a JOIN r b ON a.n = b.n * 2 WHERE a.n > (SELECT MIN(n) + 1 FROM r)",
        "4 2,6 3",
    ),
    (
        "WITH RECURSIVE sub(id) AS (SELECT 2 UNION ALL SELECT e.id FROM sub s \
         JOIN emp e ON e.boss = s.id) SELECT e.name FROM emp e JOIN sub ON sub.id = e.id \
         WHERE e.id <> 2",
        "dev,intern",
    ),
    // Later definitions read an earlier recursive one, directly and through an ordinary CTE.
    (
        "WITH RECURSIVE a(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM a WHERE n < 3), \
         big AS (SELECT n * 10 AS n FROM a), \
         b(n) AS (SELECT MAX(n) FROM big UNION ALL SELECT b.n + a.n FROM b JOIN a ON a.n = 1 \
         WHERE b.n < 32), plain AS (SELECT 7 AS n) \
         SELECT n FROM b UNION ALL SELECT n FROM plain UNION ALL SELECT SUM(n) FROM a",
        "30,31,32,6,7",
    ),
    // The step may use ordinary CTEs, outer joins that preserve it, and unrelated subqueries.
    (
        "WITH RECURSIVE hop AS MATERIALIZED (SELECT src, MIN(dst) AS dst FROM edge GROUP BY src), \
         walk(node, d) AS (SELECT 1, 0 UNION ALL SELECT h.dst, w.d + 1 FROM walk w \
         LEFT JOIN hop h ON h.src = w.node WHERE w.d < (SELECT COUNT(*) FROM hop) - 1) \
         SELECT d, node FROM walk",
        "0 1,1 2,2 3,3 1,4 2",
    ),
    (
        "WITH RECURSIVE r(id) AS (SELECT 1 UNION ALL SELECT e.id FROM r JOIN emp e \
         ON e.boss = r.id WHERE NOT EXISTS (SELECT 1 FROM edge x WHERE x.src = e.id AND x.dst = 3)) \
         SELECT id FROM r",
        "1,3",
    ),
    // Outside predicates and limits must not reach into the recursion.
    (
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 50) \
         SELECT n FROM r WHERE n > 48",
        "49,50",
    ),
    (
        "SELECT x.n FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r \
         WHERE n < 9) SELECT n FROM r ORDER BY n DESC LIMIT 2) x",
        "8,9",
    ),
    (
        "SELECT (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) \
         SELECT SUM(n) FROM r)",
        "10",
    ),
    // Nested WITH RECURSIVE reading outer working table snapshot + multiple refs + GROUP BY
    // (#970).
    (
        "WITH RECURSIVE t AS ( \
             SELECT 1 lv, 1 jc UNION ALL ( \
                 WITH RECURSIVE t2 AS ( \
                     SELECT 1 lv2, lv, 1 jc FROM t UNION ALL \
                     SELECT lv2 + 1, lv, jc * (lv2 + 1) FROM t2 WHERE lv2 < lv \
                 ) \
                 SELECT t.lv + 1, MAX(t2.jc) FROM t2, t WHERE t.jc < 120 GROUP BY t.lv \
             ) \
         ) SELECT lv, jc FROM t",
        "1 1,2 1,3 2,4 6,5 24,6 120",
    ),
    // Nested WITH RECURSIVE referencing outer working table in both base and recursive step,
    // and 3-level nested recursion.
    (
        "WITH RECURSIVE t1(n) AS ( \
             SELECT 1 UNION ALL ( \
                 WITH RECURSIVE t2(k, cap) AS ( \
                     SELECT 1, n FROM t1 UNION ALL \
                     SELECT t2.k + 1, t2.cap FROM t2 JOIN t1 ON t1.n = t2.cap WHERE t2.k < t1.n \
                 ) \
                 SELECT cap + 1 FROM t2 WHERE k = cap AND cap < 4 \
             ) \
         ) SELECT n FROM t1",
        "1,2,3,4",
    ),
    (
        "WITH RECURSIVE a(x) AS ( \
             SELECT 1 UNION ALL ( \
                 WITH RECURSIVE b(y) AS ( \
                     SELECT x FROM a UNION ALL ( \
                         WITH RECURSIVE c(z) AS ( \
                             SELECT y FROM b UNION ALL \
                             SELECT z + 1 FROM c WHERE z < 2 \
                         ) \
                         SELECT MAX(z) + 1 FROM c, b WHERE b.y < 2 GROUP BY b.y \
                     ) \
                 ) \
                 SELECT MAX(b.y) + a.x FROM b, a WHERE a.x < 3 GROUP BY a.x \
             ) \
         ) SELECT x FROM a",
        "1,4",
    ),
    // Multiple references to the current-iteration working table in one recursive step.
    (
        "WITH RECURSIVE r(n) AS ( \
             SELECT 1 UNION ALL \
             SELECT a.n + b.n FROM r a JOIN r b ON a.n = b.n WHERE a.n < 16 \
         ) SELECT n FROM r",
        "1,16,2,4,8",
    ),
    (
        "WITH RECURSIVE tree(n) AS ( \
             SELECT 1 UNION ALL ( \
                 SELECT n * 2 FROM tree WHERE n < 4 UNION ALL \
                 SELECT n * 2 + 1 FROM tree WHERE n < 4 \
             ) \
         ) SELECT n FROM tree",
        "1,2,3,4,5,6,7",
    ),
    // DISTINCT inside recursive term deduplicates each iteration's frontier.
    (
        "WITH RECURSIVE r(n) AS ( \
             SELECT 1 UNION ALL \
             SELECT DISTINCT n + 1 FROM r JOIN (VALUES (1), (2)) d(k) ON true WHERE n < 4 \
         ) SELECT n FROM r",
        "1,2,3,4",
    ),
];

fn session(config: ExecutionConfig) -> SessionContext {
    let mut ctx = SessionContext::with_config(config);
    for sql in SETUP {
        ctx.execute_etl_sql(sql).unwrap();
    }
    ctx
}

fn check(ctx: &mut SessionContext, sql: &str, expected: &str) {
    let output = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    let goose_session::SqlOutput::Rows { batches, .. } = output else {
        panic!("{sql}: expected rows")
    };
    assert_eq!(render(&batches), expected, "{sql}");
}

fn render(batches: &[goose_vector::RowVector]) -> String {
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| batch.active_indices().map(|row| batch.get_row(row)))
        .map(|row| {
            let cells: Vec<_> = row.iter().map(ToString::to_string).collect();
            cells.join(" ")
        })
        .collect();
    rows.sort();
    rows.join(",")
}

/// Runs `sql` against `pool` and returns the sorted rows once every reservation is gone.
fn run(
    ctx: &SessionContext,
    sql: &str,
    pool: &Arc<MemoryPool>,
    cancelled: &Arc<AtomicBool>,
) -> exn::Result<String, ExecError> {
    let plan = ctx
        .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
        .unwrap();
    let catalog = ctx.effective_catalog();
    let exec = ExecutionContext::local(ctx.config(), &catalog)
        .with_memory_pool(Arc::clone(pool))
        .with_shared_cancelled(Arc::clone(cancelled));
    let result = execute_physical_plan_stream(&plan, &exec)
        .and_then(|stream| stream.collect::<Result<Vec<_>, _>>());
    let result = result.map(|batches| render(&batches));
    assert_eq!(pool.reserved_bytes(), 0, "{sql}");
    result
}

#[test]
fn recursive_queries_return_the_fixpoint_and_release_memory() {
    for drivers in [1, 4] {
        let mut ctx = session(ExecutionConfig::default().with_num_drivers(drivers));
        for (sql, expected) in CASES {
            check(&mut ctx, sql, expected);
            let pool = MemoryPool::new(64 << 20);
            let rows = run(&ctx, sql, &pool, &Arc::default()).unwrap();
            assert_eq!(rows, *expected, "{sql}");
            assert!(pool.peak_bytes() > 0, "{sql}");
        }
    }
}

#[test]
fn tcp_workers_return_the_same_rows() {
    let config = ExecutionConfig::default().with_num_drivers(2);
    let nodes: Vec<_> = (0..3)
        .map(|_| {
            let storage = goose_lakehouse::io_storage_provider_with_spill_dir(None);
            WorkerNode::start_with_storage("127.0.0.1:0", config.clone(), storage).unwrap()
        })
        .collect();
    for workers in [1, 3] {
        let mut ctx = session(ExecutionConfig {
            execution_mode: ExecutionMode::DistributedTcp {
                worker_addrs: nodes[..workers].iter().map(WorkerNode::addr).collect(),
            },
            ..config.clone().with_max_recursion_iterations(60)
        });
        for (sql, expected) in CASES {
            check(&mut ctx, sql, expected);
        }
        let error = ctx
            .execute_etl_sql(&format!("{NATURALS} SELECT COUNT(*) FROM r"))
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest, "{error:?}");
        assert!(error.to_string().contains("60 iterations"), "{error:?}");
    }
}

#[test]
fn recursion_depth_and_scalar_headers() {
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    let sql = "SELECT (SELECT 1 a), (WITH RECURSIVE r(n) AS \
               (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<10001) SELECT SUM(n) FROM r)";
    let expected_row = |val: &str| {
        format!(
            "max_recursion_depth {val} 10000 false Maximum iterations of a recursive CTE; 0 disables the cap"
        )
    };
    check(
        &mut ctx,
        "SET LOCAL max_recursion_depth = 0; SELECT * FROM system.settings WHERE name = 'max_recursion_depth'",
        &expected_row("0"),
    );
    check(
        &mut ctx,
        "SET max_recursion_depth = 20000",
        &expected_row("20000"),
    );
    assert!(ctx.execute_etl_sql("SET max_recursion_depth = -1").is_err());
    assert!(ctx.execute_etl_sql("SHOW max_recursion_depth").is_err());
    let goose_session::SqlOutput::Rows {
        schema, batches, ..
    } = ctx.execute_etl_sql(sql).unwrap()
    else {
        panic!("expected rows")
    };
    assert_eq!(schema.field(0).name, "a");
    assert_eq!(schema.field(1).name, "SUM(n)");
    assert_eq!(render(&batches), "1 50015001");
    check(
        &mut ctx,
        "RESET max_recursion_depth; SELECT * FROM system.settings WHERE name = 'max_recursion_depth'",
        &expected_row("10000"),
    );
    let error = ctx.execute_etl_sql(sql).unwrap_err();
    assert!(error.message.contains("10000 iterations"));
    assert!(error.message.contains("SET max_recursion_depth"));
}

#[test]
fn runaway_recursion_stops_at_the_iteration_limit() {
    let default_limit = ExecutionConfig::default().max_recursion_iterations;
    assert_eq!(default_limit, 10_000);
    let ctx = session(ExecutionConfig::default().with_num_drivers(1));
    for (ctx, limit) in [
        (ctx, default_limit),
        (
            session(ExecutionConfig::default().with_max_recursion_iterations(7)),
            7,
        ),
    ] {
        let pool = MemoryPool::new(256 << 20);
        let never = Arc::default();
        let error = run(&ctx, &format!("{NATURALS} SELECT n FROM r"), &pool, &never).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest, "{error:?}");
        assert!(!error.code.is_retryable());
        assert!(
            error
                .message
                .contains(&format!("limit of {limit} iterations")),
            "{error:?}"
        );
    }
    // A recursion that needs exactly the limit succeeds. One more row does not.
    let ctx = session(ExecutionConfig::default().with_max_recursion_iterations(5));
    let pool = MemoryPool::new(64 << 20);
    for (bound, fits) in [(5, true), (6, false)] {
        let sql = format!("{NATURALS} SELECT n FROM r")
            .replace("FROM r)", &format!("FROM r WHERE n < {bound})"));
        assert_eq!(
            run(&ctx, &sql, &pool, &Arc::default()).is_ok(),
            fits,
            "{sql}"
        );
    }
}

#[test]
fn memory_limits_and_cancellation_release_every_reservation() {
    let ctx = session(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_max_recursion_iterations(u64::MAX),
    );
    for union in ["UNION ALL", "UNION"] {
        // Doubles the rows each iteration, all of them distinct.
        let growing = format!(
            "WITH RECURSIVE r(n) AS (SELECT 1 {union} SELECT r.n * 2 + b.x FROM r \
             CROSS JOIN (VALUES (0), (1)) b(x) WHERE r.n < 4000000) SELECT COUNT(*) FROM r"
        );
        let pool = MemoryPool::new(4 << 20);
        let error = run(&ctx, &growing, &pool, &Arc::default()).unwrap_err();
        assert_eq!(error.code, ErrorCode::MemoryLimitExceeded, "{error:?}");

        // Raise the flag once the recursion holds memory.
        let endless = format!(
            "WITH RECURSIVE r(n) AS (SELECT 1 {union} SELECT n + 1 FROM r) SELECT n FROM r"
        );
        let pool = MemoryPool::new(256 << 20);
        let flag = Arc::new(AtomicBool::new(false));
        let error = std::thread::scope(|scope| {
            scope.spawn(|| {
                while pool.peak_bytes() == 0 {
                    std::thread::yield_now();
                }
                flag.store(true, Ordering::Release);
            });
            run(&ctx, &endless, &pool, &flag).unwrap_err()
        });
        assert_eq!(error.code, ErrorCode::Cancelled, "{error:?}");
    }
}

#[test]
fn views_tables_and_explain_accept_recursive_queries() {
    let mut ctx = session(ExecutionConfig::default().with_num_drivers(2));
    let reach = CASES[1].0;
    for sql in [
        format!("CREATE TEMP TABLE reached AS {reach}"),
        format!("CREATE TEMP VIEW reachable AS {reach}"),
    ] {
        ctx.execute_etl_sql(&sql).unwrap();
    }
    check(&mut ctx, "SELECT node FROM reached", CASES[1].1);
    // Each reference expands the view, and the outer query recurses over it.
    check(
        &mut ctx,
        "WITH RECURSIVE up(n) AS (SELECT MAX(node) FROM reachable UNION ALL SELECT up.n - 1 \
         FROM up JOIN reachable r ON r.node = up.n - 1) \
         SELECT up.n, a.node FROM up JOIN reachable a ON a.node = up.n",
        "1 1,2 2,3 3,4 4",
    );
    for explain in ["EXPLAIN", "EXPLAIN VERBOSE", "EXPLAIN ANALYZE"] {
        ctx.execute_etl_sql(&format!("{explain} {reach}"))
            .unwrap_or_else(|error| panic!("{explain}: {error:?}"));
    }
    let plan = ctx
        .physical_query_plan(&ctx.query_logical_plan(reach).unwrap())
        .unwrap();
    let tree = plan.display_tree();
    assert!(tree.contains("RecursiveUnionExec"), "{tree}");
    assert!(tree.contains("max_iterations=10000"), "{tree}");
    assert!(!tree.contains('\u{1}'), "{tree}");
}

#[test]
fn recursive_sudoku_decorrelates_directly_to_left_anti_and_preserves_fallibility() {
    let sudoku = "WITH RECURSIVE \
        input(sud) AS (VALUES('53..7....6..195....98....6.8...6...34..8.3..17...2...6.6....28....419..5....8..79')), \
        digits(z, lp) AS (VALUES('1', 1) UNION ALL SELECT CAST(lp+1 AS TEXT), lp+1 FROM digits WHERE lp<9), \
        x(s, ind) AS ( \
            SELECT sud, instr(sud, '.') FROM input \
            UNION ALL \
            SELECT substr(s, 1, ind-1) || z || substr(s, ind+1), \
                   instr(substr(s, 1, ind-1) || z || substr(s, ind+1), '.') \
            FROM x, digits AS z \
            WHERE ind > 0 AND NOT EXISTS ( \
                SELECT 1 FROM digits AS lp \
                WHERE z.z = substr(s, ((ind-1) div 9)*9 + lp, 1) \
                   OR z.z = substr(s, ((ind-1)%9) + (lp-1)*9 + 1, 1) \
                   OR z.z = substr(s, (((ind-1) div 3) % 3) * 3 + ((ind-1) div 27) * 27 + lp + ((lp-1) div 3) * 6, 1) \
            ) \
        ) \
        SELECT s FROM x WHERE ind = 0";
    let expected =
        "534678912672195348198342567859761423426853791713924856961537284287419635345286179";

    for drivers in [1, 4] {
        let mut ctx = session(ExecutionConfig::default().with_num_drivers(drivers));
        let plan = ctx
            .physical_query_plan(&ctx.query_logical_plan(sudoku).unwrap())
            .unwrap();
        let tree = plan.display_tree();
        assert!(tree.contains("HashJoinExec (LeftAnti)"), "{tree}");
        assert!(
            !tree.contains("HashAggExec"),
            "non-equi NOT EXISTS should decorrelate directly without binding-domain HashAgg:\n{tree}"
        );
        let pool = MemoryPool::new(64 << 20);
        let rows = run(&ctx, sudoku, &pool, &Arc::default()).unwrap();
        assert_eq!(rows, expected);

        // Edge matrix for direct LeftSemi/LeftAnti keyless residual probe & guarded fallibility:
        // 1. Empty outer with fallible correlated non-equi / equi inner key must not divide by
        //    zero.
        // 2. Local fallible conjunct (`1 / inner.c > 0`) on unmatched inner row must stay guarded.
        // 3. NULLs, pre-filtered probe rows, probe-only / build-only filters, and LIMIT
        //    cancellation.
        for (sql, want) in [
            (
                "SELECT a FROM (VALUES (1)) o(a) WHERE a > 10 AND EXISTS \
                 (SELECT 1 FROM (VALUES (0)) i(b) WHERE o.a > 1 / i.b)",
                "",
            ),
            (
                "SELECT a FROM (VALUES (1)) o(a) WHERE a > 10 AND EXISTS \
                 (SELECT 1 FROM (VALUES (0)) i(b) WHERE o.a = 1 / i.b)",
                "",
            ),
            (
                "SELECT a FROM (VALUES (1)) o(a) WHERE EXISTS \
                 (SELECT 1 FROM (VALUES (1, 1), (2, 0)) i(b, c) WHERE o.a = i.b AND 1 / i.c > 0)",
                "1",
            ),
            (
                "SELECT a FROM (VALUES (0)) o(a) WHERE NOT EXISTS \
                 (SELECT 1 FROM (VALUES (1)) i(b) WHERE o.a != 0 AND 1 / o.a = i.b)",
                "0",
            ),
            (
                "SELECT a FROM (VALUES (1), (2), (NULL), (5)) o(a) WHERE a IS DISTINCT FROM 2 \
                 AND NOT EXISTS (SELECT 1 FROM (VALUES (NULL), (3), (4)) i(b) WHERE o.a + i.b > 7)",
                "1,NULL",
            ),
            (
                "SELECT a FROM (VALUES (1), (2), (NULL), (5)) o(a) WHERE EXISTS \
                 (SELECT 1 FROM (VALUES (NULL), (3), (4)) i(b) WHERE o.a + i.b > 7)",
                "5",
            ),
            (
                "SELECT a FROM (VALUES (1), (2), (3)) o(a) WHERE NOT EXISTS \
                 (SELECT 1 FROM (VALUES (10), (20)) i(b) WHERE o.a > 1)",
                "1",
            ),
            (
                "SELECT a FROM (VALUES (1), (2), (3)) o(a) WHERE EXISTS \
                 (SELECT 1 FROM (VALUES (10), (20)) i(b) WHERE i.b > 15) LIMIT 2",
                "1,2",
            ),
        ] {
            let rows = run(&ctx, sql, &pool, &Arc::default()).unwrap();
            assert_eq!(rows, want, "{sql}");
        }
        check(&mut ctx, sudoku, expected);
    }
}

#[test]
fn recursive_union_coalesces_tiny_iteration_batches_and_shares_dependency_ctes() {
    let mut ctx = session(
        ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(512),
    );
    let sql = "WITH RECURSIVE seq(n) AS ( \
                   VALUES (1) UNION ALL SELECT n + 1 FROM seq WHERE n < 2000 \
               ) SELECT n FROM seq";
    let goose_session::SqlOutput::Rows {
        batches, profile, ..
    } = ctx.execute_etl_sql(sql).unwrap()
    else {
        panic!("expected rows");
    };
    let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
    assert_eq!(total_rows, 2000);
    // Coalescing collapses 2,000 1-row iteration outputs into <= 4 dense 512-row batches.
    fn find_recursive_batches_out(node: &goose_exec::ExecutionProfileNode) -> Option<u64> {
        if node.operator.starts_with("RecursiveUnionExec") {
            return Some(node.metrics.batches_out);
        }
        node.children.iter().find_map(find_recursive_batches_out)
    }
    let rec_batches = profile
        .root
        .as_ref()
        .and_then(find_recursive_batches_out)
        .expect("RecursiveUnionExec profile node");
    assert!(
        rec_batches <= 8,
        "expected coalesced dense batches from RecursiveUnionExec, got batches_out={rec_batches}"
    );
    assert!(
        batches.len() <= 8,
        "expected coalesced result batches, got {}",
        batches.len()
    );
    check(
        &mut ctx,
        "WITH RECURSIVE seq(n) AS ( \
             VALUES (1) UNION ALL SELECT n + 1 FROM seq WHERE n < 2000 \
         ) SELECT COUNT(*), SUM(n) FROM seq",
        "2000 2001000",
    );

    // Chained recursive CTEs (`a` referenced in both `b`'s base and step):
    // local plan (`workers=1`) keeps a single `RecursiveUnionExec` per CTE (no cloning into
    // `b`'s branches) while evaluating accurately via inherited `CteResults`.
    let chained = "WITH RECURSIVE \
        a(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM a WHERE n < 5), \
        b(n) AS (SELECT n FROM a WHERE n = 1 UNION ALL SELECT a.n FROM b JOIN a ON a.n = b.n + 1) \
        SELECT b.n, a.n AS a_n FROM b JOIN a ON a.n = b.n ORDER BY b.n";
    let local_plan = ctx
        .physical_query_plan(&ctx.query_logical_plan(chained).unwrap())
        .unwrap();
    let local_tree = local_plan.display_tree();
    assert_eq!(
        local_tree.matches("RecursiveUnionExec").count(),
        2,
        "local plan should not duplicate dependency recursive CTEs:\n{local_tree}"
    );
    check(&mut ctx, chained, "1 1,2 2,3 3,4 4,5 5");

    // Distributed plan (`workers=2`): `b`'s `OrderedProducer` attaches `a` once in its `WithCtes`
    // rather than cloning `a` separately into `b`'s `base` and `step`.
    let dist_ctx = session(ExecutionConfig {
        execution_mode: goose_exec::ExecutionMode::DistributedInProcess { num_workers: 2 },
        num_drivers: 1,
        ..ExecutionConfig::default()
    });
    let dist_plan = dist_ctx
        .physical_query_plan(&dist_ctx.query_logical_plan(chained).unwrap())
        .unwrap();
    let dist_tree = dist_plan.display_tree();
    assert_eq!(
        dist_tree.matches("RecursiveUnionExec").count(),
        3,
        "distributed plan should have outer a, outer b, and a single shared a inside b's stage:\n{dist_tree}"
    );
}
