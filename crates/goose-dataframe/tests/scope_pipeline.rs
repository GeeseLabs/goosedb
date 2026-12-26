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

//! End-to-end execution and optimizer verification tests for ScopeQL pipelines.

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_ir::ScalarValue;
use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;

fn query_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let SqlOutput::Rows { batches, .. } = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed `{sql}`: {e:?}"))
    else {
        panic!("expected rows for `{sql}`");
    };
    let mut rows = Vec::new();
    for frame in batches {
        for r in frame.active_indices() {
            rows.push(frame.columns.iter().map(|col| col.get_scalar(r)).collect());
        }
    }
    rows
}

fn setup_ctx() -> SessionContext {
    let mut ctx = SessionContext::new();
    for ddl in [
        "CREATE TEMP TABLE events (id BIGINT, service VARCHAR, val BIGINT, note VARCHAR)",
        "INSERT INTO events VALUES
            (1, 'auth', 10, 'ok'),
            (2, 'auth', 30, 'slow'),
            (3, 'auth', 20, NULL),
            (4, 'api', 50, 'ok'),
            (5, 'api', 50, ''),
            (6, 'edge', -9223372036854775808, 'min'),
            (7, NULL, NULL, NULL)",
        "CREATE TEMP TABLE meta (service VARCHAR, tier VARCHAR)",
        "INSERT INTO meta VALUES ('auth', 'core'), ('api', 'core'), ('unused', 'ext')",
    ] {
        ctx.execute_etl_sql(ddl).unwrap();
    }
    ctx
}

#[test]
fn scope_pipelines_match_equivalent_sql_results() {
    let mut ctx = setup_ctx();

    let pairs = [
        // Filter + GROUP BY + AGGREGATE (0-arg COUNT & COUNT_DISTINCT) + post-agg WHERE + ORDER +
        // LIMIT
        (
            "FROM events
             WHERE service IS NOT NULL
             GROUP BY service
             AGGREGATE count() AS cnt, count_distinct(val) AS uniq_vals, sum(val) AS total
             WHERE cnt >= 2
             ORDER BY cnt DESC, service ASC
             LIMIT 10",
            "SELECT service, COUNT(*) AS cnt, COUNT(DISTINCT val) AS uniq_vals, SUM(val) AS total
             FROM events
             WHERE service IS NOT NULL
             GROUP BY service
             HAVING COUNT(*) >= 2
             ORDER BY cnt DESC, service ASC
             LIMIT 10",
        ),
        // GROUP BY expr AS alias
        (
            "FROM events
             WHERE id <= 5
             GROUP BY id % 2 AS parity
             AGGREGATE count() AS n
             ORDER BY parity",
            "SELECT id % 2 AS parity, COUNT(*) AS n
             FROM events
             WHERE id <= 5
             GROUP BY id % 2
             ORDER BY parity",
        ),
        // Bare GROUP BY (FROM-first fix)
        (
            "FROM events WHERE service IS NOT NULL GROUP BY service ORDER BY service",
            "SELECT DISTINCT service FROM events WHERE service IS NOT NULL ORDER BY service",
        ),
        // GROUP BY ALL
        (
            "FROM meta GROUP BY ALL ORDER BY service",
            "SELECT DISTINCT * FROM meta ORDER BY service",
        ),
        // WITHIN GROUP ORDER BY + WINDOW (1-based ROW_NUMBER, LAG, aggregate window expression)
        (
            "FROM events
             WHERE id <= 5
             GROUP BY service
             WITHIN GROUP ORDER BY val DESC, id ASC
             WINDOW row_number() AS rn, lag(val) AS prev_val, sum(val) AS svc_total
             WHERE rn = 1
             SELECT service, val, prev_val, svc_total
             ORDER BY service",
            "SELECT service, val, prev_val, svc_total FROM (
                SELECT service, val,
                       ROW_NUMBER() OVER (PARTITION BY service ORDER BY val DESC, id ASC) AS rn,
                       LAG(val) OVER (PARTITION BY service ORDER BY val DESC, id ASC) AS prev_val,
                       SUM(val) OVER (PARTITION BY service ORDER BY val DESC, id ASC) AS svc_total
                FROM events
                WHERE id <= 5
             ) s
             WHERE rn = 1
             ORDER BY service",
        ),
        // DISTINCT ON decoupled from final ORDER BY
        (
            "FROM events
             WHERE service IS NOT NULL AND id <= 5
             DISTINCT ON service BY val DESC, id ASC
             SELECT service, id, val
             ORDER BY service ASC",
            "SELECT service, id, val FROM (
                SELECT service, id, val,
                       ROW_NUMBER() OVER (PARTITION BY service ORDER BY val DESC, id ASC) AS rn
                FROM events
                WHERE service IS NOT NULL AND id <= 5
             ) s
             WHERE rn = 1
             ORDER BY service ASC",
        ),
        // Mid-pipeline LEFT JOIN with parenthesized ScopeQL RHS + preserved table qualifier
        (
            "FROM events AS e
             WHERE e.id <= 4
             LEFT JOIN (FROM meta WHERE tier = 'core') AS m ON e.service = m.service
             SELECT e.id, m.tier
             ORDER BY id",
            "SELECT e.id, m.tier
             FROM events AS e
             LEFT JOIN (SELECT * FROM meta WHERE tier = 'core') AS m ON e.service = m.service
             WHERE e.id <= 4
             ORDER BY e.id",
        ),
        // Bare JOIN as CROSS JOIN in pipeline
        (
            "FROM events WHERE id = 1 SELECT id JOIN meta SELECT id, service ORDER BY service",
            "SELECT e.id, m.service FROM (SELECT id FROM events WHERE id = 1) e CROSS JOIN meta m ORDER BY m.service",
        ),
        // Positional $0/$1 on VALUES
        (
            "VALUES (1, 'a'), (2, 'b'), (3, NULL)
             SELECT $0 AS id, $1 AS label
             WHERE id >= 2
             ORDER BY $0 DESC",
            "SELECT column1 AS id, column2 AS label
             FROM (VALUES (1, 'a'), (2, 'b'), (3, NULL)) v
             WHERE column1 >= 2
             ORDER BY column1 DESC",
        ),
        // Pipeline UNION ALL + trailing ORDER BY / LIMIT
        (
            "FROM events WHERE id = 1 SELECT id, service
             UNION ALL (FROM events WHERE id = 4 SELECT id, service)
             ORDER BY id DESC
             LIMIT 2",
            "SELECT id, service FROM events WHERE id = 1
             UNION ALL
             SELECT id, service FROM events WHERE id = 4
             ORDER BY id DESC
             LIMIT 2",
        ),
        // WITH CTE + ScopeQL pipeline
        (
            "WITH core AS (FROM events WHERE id <= 5 SELECT id, service, val)
             FROM core GROUP BY service AGGREGATE max(val) AS peak ORDER BY service",
            "WITH core AS (SELECT id, service, val FROM events WHERE id <= 5)
             SELECT service, MAX(val) AS peak FROM core GROUP BY service ORDER BY service",
        ),
    ];

    for (scope_sql, std_sql) in pairs {
        assert_eq!(
            query_rows(&mut ctx, scope_sql),
            query_rows(&mut ctx, std_sql),
            "mismatch between ScopeQL:\n{scope_sql}\nand SQL:\n{std_sql}"
        );
    }
}

#[test]
fn scope_limit_before_where_and_dml_summarize_sample_behave_correctly() {
    let mut ctx = setup_ctx();

    // LIMIT before WHERE must filter ONLY the sliced prefix (NOT push predicate past LIMIT).
    let sliced = query_rows(
        &mut ctx,
        "FROM events ORDER BY id ASC LIMIT 3 WHERE service = 'api' SELECT id",
    );
    assert!(sliced.is_empty(), "id 1..=3 are all 'auth', got {sliced:?}");

    // Deterministic SAMPLE 0 PERCENT, 100 PERCENT, and seeded 50 PERCENT.
    assert!(query_rows(&mut ctx, "FROM events SAMPLE 0 PERCENT").is_empty());
    assert_eq!(
        query_rows(&mut ctx, "FROM events SAMPLE 100 PERCENT").len(),
        7
    );
    let s1 = query_rows(
        &mut ctx,
        "FROM events SAMPLE 50 PERCENT SEED (42) ORDER BY id",
    );
    let s2 = query_rows(
        &mut ctx,
        "FROM events SAMPLE 50 PERCENT SEED (42) ORDER BY id",
    );
    assert_eq!(s1, s2);

    // SUMMARIZE mid-pipeline followed by WHERE + SELECT.
    let summary = query_rows(
        &mut ctx,
        "FROM events WHERE id <= 5 SUMMARIZE WHERE column_name = 'id' SELECT column_name, count",
    );
    assert_eq!(
        summary,
        vec![vec![
            ScalarValue::Utf8("id".to_owned()),
            ScalarValue::Int64(5),
        ]]
    );

    // Postfix INSERT INTO and prefix INSERT INTO (FROM ...), plus CREATE VIEW.
    ctx.execute_etl_sql("CREATE TEMP TABLE sink (id BIGINT, service VARCHAR)")
        .unwrap();
    ctx.execute_etl_sql("FROM events WHERE id IN (1, 4) SELECT id, service INSERT INTO sink")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO sink (FROM events WHERE id = 2 SELECT id, service)")
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "FROM sink ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("auth".to_owned())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("auth".to_owned())],
            vec![ScalarValue::Int64(4), ScalarValue::Utf8("api".to_owned())],
        ]
    );

    ctx.execute_etl_sql(
        "CREATE TEMP VIEW v_auth AS FROM events WHERE service = 'auth' SELECT id, val",
    )
    .unwrap();
    assert_eq!(query_rows(&mut ctx, "FROM v_auth ORDER BY id").len(), 3);

    // CREATE TABLE AS and EXPLAIN ANALYZE work with ScopeQL pipelines.
    ctx.execute_etl_sql("CREATE TEMP TABLE ctas_out AS FROM events WHERE id <= 2 SELECT id, val")
        .unwrap();
    assert_eq!(query_rows(&mut ctx, "FROM ctas_out ORDER BY id").len(), 2);
    let explain = ctx
        .execute_etl_sql("EXPLAIN FROM events WHERE id <= 2 SELECT id")
        .unwrap();
    assert!(matches!(explain, SqlOutput::Explain(_)));
}

#[test]
fn scope_pipeline_boundary_cases_empty_nulls_subqueries_set_ops_and_within_group() {
    let mut ctx = setup_ctx();
    ctx.execute_etl_sql("CREATE TEMP TABLE empty_t (id BIGINT, service VARCHAR, val DOUBLE)")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE floats (k VARCHAR, v DOUBLE)")
        .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO floats VALUES
            ('z', 0.0), ('z', -0.0),
            ('n', CAST('NaN' AS DOUBLE)), ('n', CAST('NaN' AS DOUBLE)),
            ('inf', CAST('Infinity' AS DOUBLE)), ('inf', CAST('-Infinity' AS DOUBLE)),
            (NULL, NULL)",
    )
    .unwrap();

    // Empty table: ungrouped AGGREGATE emits 1 row (0, NULL); grouped emits 0 rows; DISTINCT ON
    // emits 0 rows.
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM empty_t AGGREGATE count() AS n, sum(val) AS s"
        ),
        vec![vec![
            ScalarValue::Int64(0),
            ScalarValue::Null(goose_ir::DataType::Float64),
        ]]
    );
    assert!(
        query_rows(
            &mut ctx,
            "FROM empty_t GROUP BY service AGGREGATE count() AS n"
        )
        .is_empty()
    );
    assert!(query_rows(&mut ctx, "FROM empty_t DISTINCT ON service BY val DESC").is_empty());

    // Extreme floats (±0.0, NaN, ±inf, NULL) under GROUP BY + COUNT_DISTINCT.
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM floats GROUP BY k AGGREGATE count() AS cnt, count_distinct(v) AS uniq ORDER BY k NULLS LAST"
        ),
        query_rows(
            &mut ctx,
            "SELECT k, COUNT(*) AS cnt, COUNT(DISTINCT v) AS uniq FROM floats GROUP BY k ORDER BY k NULLS LAST"
        )
    );

    // Correlated EXISTS and IN subqueries using ScopeQL pipelines.
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM events AS e
             WHERE EXISTS (FROM meta WHERE meta.service = e.service AND meta.tier = 'core')
             SELECT id ORDER BY id"
        ),
        query_rows(
            &mut ctx,
            "FROM events
             WHERE service IN (FROM meta WHERE tier = 'core' SELECT service)
             SELECT id ORDER BY id"
        )
    );

    // WITHIN GROUP ORDER BY with STRING_AGG and PERCENTILE_CONT.
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM events
             WHERE service = 'auth' AND note IS NOT NULL
             GROUP BY service
             WITHIN GROUP ORDER BY id ASC
             AGGREGATE string_agg(note, ',') AS notes, percentile_cont(0.5) AS p50"
        ),
        vec![vec![
            ScalarValue::Utf8("auth".to_owned()),
            ScalarValue::Utf8("ok,slow".to_owned()),
            ScalarValue::Float64(1.5),
        ]]
    );

    // ROLLUP + GROUPING() in ScopeQL AGGREGATE.
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM events
             WHERE id <= 5
             GROUP BY ROLLUP(service)
             AGGREGATE grouping(service) AS is_total, count() AS n
             ORDER BY is_total, service NULLS LAST"
        ),
        query_rows(
            &mut ctx,
            "SELECT service, GROUPING(service) AS is_total, COUNT(*) AS n
             FROM events
             WHERE id <= 5
             GROUP BY ROLLUP(service)
             ORDER BY is_total, service NULLS LAST"
        )
    );

    // UNION ALL BY NAME, INTERSECT, and EXCEPT as composable pipeline clauses.
    assert_eq!(
        query_rows(
            &mut ctx,
            "VALUES (1, 'a') SELECT $0 AS id, $1 AS tag
             UNION ALL BY NAME (VALUES ('b', 2) SELECT $0 AS tag, $1 AS id)
             ORDER BY id"
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("a".to_owned())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("b".to_owned())],
        ]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM events WHERE id <= 3 SELECT service
             INTERSECT (FROM meta SELECT service)
             ORDER BY service"
        ),
        vec![vec![ScalarValue::Utf8("auth".to_owned())]]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM meta SELECT service
             EXCEPT (FROM events WHERE id <= 3 SELECT service)
             ORDER BY service"
        ),
        vec![
            vec![ScalarValue::Utf8("api".to_owned())],
            vec![ScalarValue::Utf8("unused".to_owned())],
        ]
    );

    // SELECT * REPLACE avoids duplicate-column ambiguity, whereas SELECT *, expr AS existing
    // shadows.
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM events WHERE id = 1 SELECT * REPLACE (val * 2 AS val) WHERE val = 20 SELECT val"
        ),
        vec![vec![ScalarValue::Int64(20)]]
    );
    assert!(
        ctx.execute_etl_sql("FROM events WHERE id = 1 SELECT *, val * 2 AS val WHERE val = 20")
            .is_err()
    );

    // USING join + ORDER BY ordinal sorts by visible columns (col #2 = id, not hidden
    // events.service), while qualified ORDER BY events.service still resolves.
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM events JOIN meta USING (service) ORDER BY 2 DESC LIMIT 3 SELECT id, service"
        ),
        vec![
            vec![ScalarValue::Int64(5), ScalarValue::Utf8("api".to_owned())],
            vec![ScalarValue::Int64(4), ScalarValue::Utf8("api".to_owned())],
            vec![ScalarValue::Int64(3), ScalarValue::Utf8("auth".to_owned())],
        ]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "FROM events JOIN meta USING (service) ORDER BY events.service ASC, 2 ASC LIMIT 3 SELECT id, service"
        ),
        vec![
            vec![ScalarValue::Int64(4), ScalarValue::Utf8("api".to_owned())],
            vec![ScalarValue::Int64(5), ScalarValue::Utf8("api".to_owned())],
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("auth".to_owned())],
        ]
    );
}

#[test]
fn scope_pipeline_optimizer_pushes_filter_and_blocks_across_limit() {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql("CREATE TEMP TABLE t (a INT, b INT, c INT)")
        .unwrap();

    let scope_bound = ctx
        .query_logical_plan("FROM t WHERE a > 1 SELECT b")
        .unwrap();
    let sql_bound = ctx
        .query_logical_plan("SELECT b FROM t WHERE a > 1")
        .unwrap();
    let scope_select_where = ctx
        .query_logical_plan("FROM t SELECT b, a WHERE a > 1")
        .unwrap();

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("PredicatePushdown");

    let opt_scope = Optimizer::new()
        .optimize_with_trace_options((*scope_bound).clone(), None, &options)
        .unwrap();
    let opt_sql = Optimizer::new()
        .optimize_with_trace_options((*sql_bound).clone(), None, &options)
        .unwrap();
    let opt_select_where = Optimizer::new()
        .optimize_with_trace_options((*scope_select_where).clone(), None, &options)
        .unwrap();

    assert!(!opt_scope.has_verify_errors());
    assert!(!opt_sql.has_verify_errors());
    assert!(!opt_select_where.has_verify_errors());
    assert_eq!(
        opt_scope.plan.display_tree(),
        opt_sql.plan.display_tree(),
        "FROM t WHERE a > 1 SELECT b must optimize identically to SELECT b FROM t WHERE a > 1"
    );
    assert!(
        opt_select_where.plan.display_tree().contains("filters=["),
        "FROM t SELECT b, a WHERE a > 1 must push predicate into TableScan:\n{}",
        opt_select_where.plan.display_tree()
    );

    // Negative guard: LIMIT blocks PredicatePushdown in `FROM t LIMIT 10 WHERE a > 1`.
    let guarded_bound = ctx
        .query_logical_plan("FROM t LIMIT 10 WHERE a > 1")
        .unwrap();
    let opt_guarded = Optimizer::new()
        .optimize_with_trace_options((*guarded_bound).clone(), None, &options)
        .unwrap();
    assert!(!opt_guarded.has_verify_errors());
    let final_tree = opt_guarded.plan.display_tree();
    let filter_pos = final_tree
        .find("Filter:")
        .expect("Filter must stay above Limit");
    let limit_pos = final_tree
        .find("Limit:")
        .expect("Limit must stay below Filter");
    assert!(
        filter_pos < limit_pos,
        "Filter must NOT be pushed below Limit:\n{final_tree}"
    );
}
