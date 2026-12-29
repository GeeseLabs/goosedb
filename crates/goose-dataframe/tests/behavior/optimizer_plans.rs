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
use goose_dataframe::internal::SqlOutput;

use crate::sql_fixture::SqlFixture;

const SQL_OPTIMIZER_PLAN_CASES: &[(&str, &str)] = &[
    (
        "grouped_join",
        "WITH events(user_id, score) AS (VALUES (1, 4), (2, 2), (1, 3)),
     users(id, region) AS (VALUES (1, 'west'), (2, 'east'))
SELECT u.region, SUM(e.score) AS total
FROM users AS u JOIN events AS e ON u.id = e.user_id
GROUP BY u.region
ORDER BY total DESC",
    ),
    (
        "pushdown",
        "WITH orders(id, amount) AS (VALUES (1, 20), (2, 50)),
     customers(id, active) AS (VALUES (1, true), (2, false))
SELECT o.id, o.amount
FROM orders AS o JOIN customers AS c ON o.id = c.id
WHERE c.active AND o.amount > 10 + 5
ORDER BY o.amount DESC
LIMIT 1",
    ),
];

#[test]
fn sql_optimizer_plans() {
    let ctx = SessionContext::new();
    for &(name, sql) in SQL_OPTIMIZER_PLAN_CASES {
        let SqlOutput::Explain(tree) = ctx.fixture_output(&format!("EXPLAIN {sql}")).unwrap()
        else {
            panic!("expected a plan for {name}")
        };
        let rendered = format!("== SQL ==\n{sql}\n\n{tree}");
        insta::with_settings!({ snapshot_path => "../../../../tests/optimizer", prepend_module_to_snapshot => false, omit_expression => true }, {
            insta::assert_snapshot!(name, rendered);
        });
    }
}

#[test]
fn explain_analyze_tree() {
    // Keep the sort's peak reservation independent of the host's memory limit.
    let _host = goose_ir::GlobalContext::isolated().build().enter();
    let sql = "EXPLAIN ANALYZE SELECT * FROM (VALUES (1), (2), (3)) t(i) ORDER BY i;";
    let SqlOutput::Explain(tree) = SessionContext::new().fixture_output(sql).unwrap() else {
        panic!("expected an execution tree")
    };
    let lines = tree
        .lines()
        .map(|line| {
            for label in ["elapsed ", "operator wall "] {
                if let Some((prefix, tail)) = line.split_once(label) {
                    let (time, rest) = tail.split_once(" ms").unwrap();
                    assert!(time.parse::<f64>().unwrap() >= 0.0);
                    return format!("{prefix}{label}<time> ms{rest}");
                }
            }
            line.to_owned()
        })
        .collect::<Vec<_>>()
        .join("\n");
    let rendered = format!("== SQL ==\n{sql}\n\n{lines}");
    insta::with_settings!({ snapshot_path => "../../../../tests/optimizer/analyze", prepend_module_to_snapshot => false, omit_expression => true }, {
        insta::assert_snapshot!("values", rendered);
    });
}

#[test]
fn compact_profile_continues_branches_until_the_last_input() {
    let (_, profile) = SessionContext::new()
        .fixture_query("SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3")
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let tree = profile.format_tree();
    assert!(tree.contains("\nUnionExec [rows_in="), "{tree}");
    assert_eq!(tree.matches("\n├─ ProjectExec ").count(), 2, "{tree}");
    assert_eq!(
        tree.matches("\n│  └─ EmptyRelationExec ").count(),
        2,
        "{tree}"
    );
    assert!(tree.contains("\n└─ ProjectExec "), "{tree}");
    assert!(tree.contains("\n   └─ EmptyRelationExec "), "{tree}");
}

#[test]
fn explain_reuses_cte_labels_across_definitions_and_references() {
    let ctx = SessionContext::new();
    let sql = "EXPLAIN VERBOSE WITH a(k) AS MATERIALIZED (VALUES (1), (2)),
        b(k) AS MATERIALIZED (SELECT k FROM a WHERE EXISTS (SELECT k FROM a))
        SELECT k FROM a UNION ALL SELECT k FROM b";
    let render = || {
        let SqlOutput::Explain(tree) = ctx.fixture_output(sql).unwrap() else {
            panic!("expected EXPLAIN output");
        };
        tree
    };
    let first = render();
    assert_eq!(first, render());
    for label in [
        "├─ CTE 1:\n│  └─ ",
        "├─ CTE 2:\n│  └─ ",
        "└─ Body:\n   └─ UnionAll",
        "CteRef 1",
        "CteRef 2",
        "├─ SharedCteExec 1:\n│  └─ ",
        "├─ SharedCteExec 2:\n│  └─ ",
        "└─ Body:\n   └─ UnionExec",
        "CteRefExec 1",
        "CteRefExec 2",
    ] {
        assert!(first.contains(label), "{label} missing from {first}");
    }
}

#[test]
fn explain_physical_limits_and_residual_join_filter() {
    let mut ctx = SessionContext::new();
    let rows = ctx
        .fixture_query("SELECT * FROM (VALUES (1, 3), (2, 4), (1, 5)) t(k, v)")
        .unwrap();
    ctx.register_memory("pairs", rows.schema(), rows.collect().unwrap());
    let explain = |sql: &str| ctx.fixture_query(sql).unwrap().explain().unwrap();

    let plan = explain("SELECT * FROM pairs LIMIT 2");
    assert!(plan.contains("LimitExec: skip=0, fetch=2"), "{plan}");
    assert!(
        plan.lines()
            .any(|line| line.contains("MorselScanExec: pairs") && line.ends_with(", limit=2")),
        "{plan}"
    );

    let plan = explain("SELECT * FROM pairs a LEFT JOIN pairs b ON a.k = b.k AND a.v < b.v");
    assert!(
        plan.lines()
            .any(|line| line.contains("HashJoinExec (Left):")
                && line.contains(", filter=")
                && line.contains(" < ")),
        "{plan}"
    );

    let window = "SELECT RANK() OVER (PARTITION BY k ORDER BY v) AS r FROM pairs";
    for (sql, limit) in [
        (window.to_owned(), None),
        (
            format!("SELECT * FROM ({window}) t WHERE r <= 2"),
            Some("2"),
        ),
    ] {
        let plan = explain(&sql);
        let line = plan
            .lines()
            .find(|line| line.contains("WindowExec:"))
            .expect(&plan);
        assert_eq!(
            line.split_once(", partition_limit=").map(|(_, n)| n),
            limit,
            "{plan}"
        );
    }
}

#[test]
fn explain_json_is_one_utf8_document() {
    let db = goose_dataframe::Database::from_context(SessionContext::new());
    for (options, operator, count) in [("", "Explain", 2), ("ANALYZE ", "Execution Profile", 1)] {
        let sql = format!("EXPLAIN {options}FORMAT JSON SELECT 'x\"\\y\n雪' AS v");
        let mut stream = db.query(&sql, &[]).unwrap();
        assert_eq!(stream.schema().len(), 1);
        assert_eq!(stream.schema().field(0).data_type, goose_ir::DataType::Utf8);
        let batch = stream.next_batch().unwrap().unwrap();
        assert_eq!(batch.active_rows(), 1);
        assert!(stream.next_batch().unwrap().is_none());
        let goose_ir::ScalarValue::Utf8(json) = batch.columns[0].get_scalar(0) else {
            panic!("expected JSON text")
        };
        let value = goose_ir::variant::parse_json(&json).unwrap();
        let root = value.as_ref();
        assert_eq!(root.get_field("operator").unwrap().as_str(), Some(operator));
        assert_eq!(
            root.get_field("children")
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            count
        );
        assert_eq!(root.get_field("metrics").is_some(), !options.is_empty());
    }
}

#[test]
fn explain_json_snapshots() {
    let _host = goose_ir::GlobalContext::isolated().build().enter();
    let ctx =
        SessionContext::with_config(goose_exec::ExecutionConfig::default().with_num_drivers(1));
    let join = "SELECT * FROM (VALUES (1), (2)) a(x)
JOIN (VALUES (1), (2)) b(y) ON a.x = b.y
JOIN (VALUES (1), (2)) c(z) ON b.y = c.z";
    let cte = "WITH x(k) AS MATERIALIZED (VALUES (1), (2))
SELECT k FROM x UNION ALL SELECT k FROM x";
    let snapshot = |options: &str, query: &str| {
        let sql = format!("EXPLAIN {options}FORMAT JSON {query}");
        let SqlOutput::Explain(mut json) = ctx.fixture_output(&sql).unwrap() else {
            panic!("expected a plan for {sql}")
        };
        goose_ir::variant::parse_json(&json).unwrap();
        for key in ["elapsed_ms", "wall_ms"] {
            let marker = format!(r#""{key}":""#);
            let mut offset = 0;
            while let Some(index) = json[offset..].find(&marker) {
                let start = offset + index + marker.len();
                let end = start + json[start..].find('"').unwrap();
                assert!(json[start..end].parse::<f64>().unwrap() >= 0.0);
                json.replace_range(start..end, "<time>");
                offset = start + "<time>".len();
            }
        }
        // One line per node keeps the ordered JSON readable in snapshot diffs.
        let json = json.replace(r#"{"operator":"#, "\n{\"operator\":");
        format!("{sql}\n{json}")
    };
    insta::assert_snapshot!(snapshot("", join), @r#"
    EXPLAIN FORMAT JSON SELECT * FROM (VALUES (1), (2)) a(x)
    JOIN (VALUES (1), (2)) b(y) ON a.x = b.y
    JOIN (VALUES (1), (2)) c(z) ON b.y = c.z

    {"operator":"Explain","attributes":{},"children":[
    {"operator":"Optimized Logical Plan","attributes":{},"children":[
    {"operator":"Join","attributes":{"join_type":"Inner","on":"[y = z]"},"children":[
    {"operator":"Join","attributes":{"join_type":"Inner","on":"[x = y]"},"children":[
    {"operator":"Project","attributes":{"exprs":"[column1 AS x]"},"children":[
    {"operator":"Values","attributes":{"rows":"2","schema":"[column1: Int64]"},"children":[]}]},
    {"operator":"Project","attributes":{"exprs":"[column1 AS y]"},"children":[
    {"operator":"Values","attributes":{"rows":"2","schema":"[column1: Int64]"},"children":[]}]}]},
    {"operator":"Project","attributes":{"exprs":"[column1 AS z]"},"children":[
    {"operator":"Values","attributes":{"rows":"2","schema":"[column1: Int64]"},"children":[]}]}]}]},
    {"operator":"Physical Plan","attributes":{},"children":[
    {"operator":"HashJoinExec","attributes":{"join_type":"Inner","on":"[y = z]","build":"right"},"children":[
    {"operator":"HashJoinExec","attributes":{"join_type":"Inner","on":"[x = y]","build":"right"},"children":[
    {"operator":"ProjectExec","attributes":{"exprs":"[column1 AS x]"},"children":[
    {"operator":"ValuesExec","attributes":{"rows":"2"},"children":[]}]},
    {"operator":"ProjectExec","attributes":{"exprs":"[column1 AS y]"},"children":[
    {"operator":"ValuesExec","attributes":{"rows":"2"},"children":[]}]}]},
    {"operator":"ProjectExec","attributes":{"exprs":"[column1 AS z]"},"children":[
    {"operator":"ValuesExec","attributes":{"rows":"2"},"children":[]}]}]}]}]}
    "#);
    insta::assert_snapshot!(snapshot("ANALYZE ", join), @r#"
    EXPLAIN ANALYZE FORMAT JSON SELECT * FROM (VALUES (1), (2)) a(x)
    JOIN (VALUES (1), (2)) b(y) ON a.x = b.y
    JOIN (VALUES (1), (2)) c(z) ON b.y = c.z

    {"operator":"Execution Profile","attributes":{},"metrics":{"elapsed_ms":"<time>","peak_reserved_bytes":"3664","spilled_bytes":"0","bound_violations":"0","max_q_error":"1","matched":"2","operators":"8","zero_actual":"0","output_rows":"2"},"children":[
    {"operator":"HashJoinExec (Inner)","attributes":{"id":"1","detail":"y = z"},"metrics":{"rows_in":"4","rows_out":"2","wall_ms":"<time>","estimated":"2","actual":"2","q_error":"1","basis":"model with defaults"},"children":[
    {"operator":"HashJoinExec (Inner)","attributes":{"id":"2","detail":"x = y"},"metrics":{"rows_in":"4","rows_out":"2","wall_ms":"<time>","estimated":"2","actual":"2","q_error":"1","basis":"model with defaults"},"children":[
    {"operator":"ProjectExec","attributes":{"id":"3"},"metrics":{"rows_in":"2","rows_out":"2","wall_ms":"<time>"},"children":[
    {"operator":"ValuesExec","attributes":{"id":"4"},"metrics":{"rows_in":"0","rows_out":"2","wall_ms":"<time>","planned_bytes":"0","morsels":"1","spilled_bytes":"0","spill_files":"0"},"children":[]}]},
    {"operator":"ProjectExec","attributes":{"id":"5"},"metrics":{"rows_in":"2","rows_out":"2","wall_ms":"<time>"},"children":[
    {"operator":"ValuesExec","attributes":{"id":"6"},"metrics":{"rows_in":"0","rows_out":"2","wall_ms":"<time>","planned_bytes":"0","morsels":"1","spilled_bytes":"0","spill_files":"0"},"children":[]}]}]},
    {"operator":"ProjectExec","attributes":{"id":"7"},"metrics":{"rows_in":"2","rows_out":"2","wall_ms":"<time>"},"children":[
    {"operator":"ValuesExec","attributes":{"id":"8"},"metrics":{"rows_in":"0","rows_out":"2","wall_ms":"<time>","planned_bytes":"0","morsels":"1","spilled_bytes":"0","spill_files":"0"},"children":[]}]}]}]}
    "#);
    insta::assert_snapshot!(snapshot("", cte), @r#"
    EXPLAIN FORMAT JSON WITH x(k) AS MATERIALIZED (VALUES (1), (2))
    SELECT k FROM x UNION ALL SELECT k FROM x

    {"operator":"Explain","attributes":{},"children":[
    {"operator":"Optimized Logical Plan","attributes":{},"children":[
    {"operator":"WithCtes","attributes":{},"children":[
    {"operator":"CTE","attributes":{"id":"1"},"children":[
    {"operator":"Project","attributes":{"exprs":"[column1 AS k]"},"children":[
    {"operator":"Values","attributes":{"rows":"2","schema":"[column1: Int64]"},"children":[]}]}]},
    {"operator":"Body","attributes":{},"children":[
    {"operator":"UnionAll","attributes":{},"children":[
    {"operator":"CteRef","attributes":{"id":"1"},"children":[]},
    {"operator":"CteRef","attributes":{"id":"1"},"children":[]}]}]}]}]},
    {"operator":"Physical Plan","attributes":{},"children":[
    {"operator":"WithCtesExec","attributes":{},"children":[
    {"operator":"SharedCteExec","attributes":{"id":"1"},"children":[
    {"operator":"ProjectExec","attributes":{"exprs":"[column1 AS k]"},"children":[
    {"operator":"ValuesExec","attributes":{"rows":"2"},"children":[]}]}]},
    {"operator":"Body","attributes":{},"children":[
    {"operator":"UnionExec","attributes":{},"children":[
    {"operator":"CteRefExec","attributes":{"id":"1"},"children":[]},
    {"operator":"CteRefExec","attributes":{"id":"1"},"children":[]}]}]}]}]}]}
    "#);
    insta::assert_snapshot!(snapshot("ANALYZE ", cte), @r#"
    EXPLAIN ANALYZE FORMAT JSON WITH x(k) AS MATERIALIZED (VALUES (1), (2))
    SELECT k FROM x UNION ALL SELECT k FROM x

    {"operator":"Execution Profile","attributes":{},"metrics":{"elapsed_ms":"<time>","peak_reserved_bytes":"1256","spilled_bytes":"0","bound_violations":"0","max_q_error":"1","matched":"3","operators":"5","zero_actual":"0","output_rows":"4"},"children":[
    {"operator":"UnionExec","attributes":{"id":"1"},"metrics":{"rows_in":"0","rows_out":"4","wall_ms":"<time>","estimated":"4","actual":"4","q_error":"1","basis":"model"},"children":[
    {"operator":"MaterializeCte","attributes":{"cte":"1","id":"2"},"metrics":{"rows_in":"2","rows_out":"2","wall_ms":"<time>"},"children":[
    {"operator":"ProjectExec","attributes":{"id":"3"},"metrics":{"rows_in":"2","rows_out":"2","wall_ms":"<time>","estimated":"2","actual":"2","q_error":"1","basis":"exact","bound":"2","within_bound":"true"},"children":[
    {"operator":"ValuesExec","attributes":{"id":"4"},"metrics":{"rows_in":"0","rows_out":"2","wall_ms":"<time>","planned_bytes":"0","morsels":"1","spilled_bytes":"0","spill_files":"0","estimated":"2","actual":"2","q_error":"1","basis":"exact","bound":"2","within_bound":"true"},"children":[]}]}]},
    {"operator":"CteScan","attributes":{"cte":"1","id":"5"},"metrics":{"rows_in":"0","rows_out":"2","wall_ms":"<time>"},"children":[]}]}]}
    "#);
}

#[test]
fn ds58_non_nullable_join_keys_lift_fallible_in_subquery_without_cross_join() {
    use goose_ir::ScalarValue;

    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE store_sales (ss_item_sk BIGINT NOT NULL, ss_sold_date_sk BIGINT NOT NULL, ss_ext_sales_price DOUBLE NOT NULL)",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE item (i_item_sk BIGINT NOT NULL, i_item_id VARCHAR NOT NULL)",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE date_dim (d_date_sk BIGINT NOT NULL, d_date VARCHAR NOT NULL, d_week_seq BIGINT NOT NULL)",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO store_sales VALUES (1, 10, 12.5), (1, 11, 7.5), (2, 12, 99.0)",
    )
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO item VALUES (1, 'A'), (2, 'B')")
        .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO date_dim VALUES (10, '2000-01-03', 42), (11, '2000-01-04', 42), (12, '2000-01-10', 43)",
    )
    .unwrap();

    for sql in [
        // Exact DS58 shape: non-nullable leading equi-join + fallible IN subquery + trailing join.
        "SELECT i_item_id, SUM(ss_ext_sales_price) AS rev \
         FROM store_sales, item, date_dim \
         WHERE ss_item_sk = i_item_sk \
           AND d_date IN (SELECT d_date FROM date_dim WHERE d_week_seq = (SELECT d_week_seq FROM date_dim WHERE d_date = '2000-01-03')) \
           AND ss_sold_date_sk = d_date_sk \
         GROUP BY i_item_id ORDER BY i_item_id",
        // Fallible IN subquery before all join keys (`plain_len == 0`).
        "SELECT i_item_id, SUM(ss_ext_sales_price) AS rev \
         FROM store_sales, item, date_dim \
         WHERE d_date IN (SELECT d_date FROM date_dim WHERE d_week_seq = (SELECT d_week_seq FROM date_dim WHERE d_date = '2000-01-03')) \
           AND ss_item_sk = i_item_sk \
           AND ss_sold_date_sk = d_date_sk \
         GROUP BY i_item_id ORDER BY i_item_id",
        // Single-table leading predicate only (`edge_map.is_empty()`).
        "SELECT i_item_id, SUM(ss_ext_sales_price) AS rev \
         FROM store_sales, item, date_dim \
         WHERE i_item_id = 'A' \
           AND d_date IN (SELECT d_date FROM date_dim WHERE d_week_seq = (SELECT d_week_seq FROM date_dim WHERE d_date = '2000-01-03')) \
           AND ss_item_sk = i_item_sk \
           AND ss_sold_date_sk = d_date_sk \
         GROUP BY i_item_id ORDER BY i_item_id",
    ] {
        let SqlOutput::Explain(explain) = ctx.execute_etl_sql(&format!("EXPLAIN {sql}")).unwrap()
        else {
            panic!("expected explain");
        };
        assert!(
            !explain.contains("CrossJoinExec") && !explain.contains("Join (Cross)"),
            "plan must not contain a CrossJoin for {sql}:\n{explain}"
        );
        let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
            panic!("expected rows");
        };
        let rows: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                let c = b.compact();
                (0..c.num_rows).map(move |r| c.get_row(r))
            })
            .collect();
        assert_eq!(
            rows,
            vec![vec![
                ScalarValue::Utf8("A".into()),
                ScalarValue::Float64(20.0)
            ]],
            "unexpected result for {sql}"
        );
    }

    // Strict short-circuit soundness: make the inner scalar subquery return 2 rows (cardinality
    // error when evaluated). When `leading_plain` matches zero rows (`i_item_id = 'MISSING'` or
    // empty join match), the fallible subquery MUST NOT fire; when a row survives, it MUST error.
    ctx.execute_etl_sql("INSERT INTO date_dim VALUES (13, '2000-01-03', 99)")
        .unwrap();
    let short_circuit_sql = "SELECT i_item_id FROM store_sales, item, date_dim \
         WHERE i_item_id = 'MISSING' \
           AND d_date IN (SELECT d_date FROM date_dim WHERE d_week_seq = (SELECT d_week_seq FROM date_dim WHERE d_date = '2000-01-03')) \
           AND ss_item_sk = i_item_sk \
           AND ss_sold_date_sk = d_date_sk";
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(short_circuit_sql).unwrap() else {
        panic!("expected empty rows");
    };
    assert_eq!(
        batches.iter().map(|b| b.active_rows()).sum::<usize>(),
        0,
        "fallible subquery must short-circuit when leading predicate eliminates all rows"
    );

    let firing_sql = "SELECT i_item_id FROM store_sales, item, date_dim \
         WHERE ss_item_sk = i_item_sk \
           AND d_date IN (SELECT d_date FROM date_dim WHERE d_week_seq = (SELECT d_week_seq FROM date_dim WHERE d_date = '2000-01-03')) \
           AND ss_sold_date_sk = d_date_sk";
    assert!(
        ctx.execute_etl_sql(firing_sql).is_err(),
        "fallible scalar subquery must error when leading join produces >= 1 row"
    );
}

#[test]
fn infallible_scalar_subquery_guard_short_circuits_and_preserves_strict_3vl() {
    use goose_ir::ScalarValue;

    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql("CREATE TEMP TABLE dim_a (a_k INT, a_tag VARCHAR)")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE fact_s (f_ak INT, f_dk INT, val INT)")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE dim_d (d_k INT, d_seq INT, d_yr INT)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO dim_a VALUES (1, 'ok')")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO fact_s VALUES (1, 10, 42)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO dim_d VALUES (10, 200, 2001)")
        .unwrap();

    // 1. Common case (`COUNT(*) <= 1`): returns exact result AND short-circuits the outer
    //    `permission` join tree with `EmptyBuildShortCircuit` (zero guard scans of `fact_s`).
    let sql = "SELECT a_tag, val FROM dim_a, fact_s, dim_d \
               WHERE a_k = f_ak AND f_dk = d_k \
                 AND d_seq = (SELECT DISTINCT d_seq FROM dim_d WHERE d_yr = 2001)";
    let SqlOutput::Explain(profile) = ctx
        .execute_etl_sql(&format!("EXPLAIN ANALYZE {sql}"))
        .unwrap()
    else {
        panic!("expected EXPLAIN ANALYZE");
    };
    assert_eq!(
        profile.matches("MorselScanExec (fact_s)").count(),
        1,
        "expected cnt <= 1 short-circuit to scan fact_s exactly once (zero guard scan):\n{profile}"
    );
    assert!(
        !profile.contains("LeftMark"),
        "expected cnt <= 1 short-circuit to avoid executing LeftMark guard:\n{profile}"
    );
    assert!(
        profile.contains("runtime filters: d_seq exact"),
        "expected exact runtime filter pushdown from scalar subquery to dim_d:\n{profile}"
    );
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected rows");
    };
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            let c = b.compact();
            (0..c.num_rows).map(move |r| c.get_row(r))
        })
        .collect();
    assert_eq!(
        rows,
        vec![vec![ScalarValue::Utf8("ok".into()), ScalarValue::Int32(42)]]
    );

    // 2. Multi-scalar infallible conjunct (`k = (SELECT ...) + (SELECT ...)`): exact result on `cnt
    //    <= 1` and zero duplicate CTE IDs.
    let multi_sql = "SELECT val FROM dim_a, fact_s, dim_d \
                     WHERE a_k = f_ak AND f_dk = d_k \
                       AND d_seq + d_seq = (SELECT DISTINCT d_seq FROM dim_d WHERE d_yr = 2001) \
                                         + (SELECT DISTINCT d_seq FROM dim_d WHERE d_yr = 2001)";
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(multi_sql).unwrap() else {
        panic!("expected rows");
    };
    assert_eq!(batches.iter().map(|b| b.active_rows()).sum::<usize>(), 1);

    // 3. Subquery returns 2 distinct rows (`cnt == 2`) with a matching outer row -> MUST error.
    ctx.execute_etl_sql("INSERT INTO dim_d VALUES (11, 201, 2001)")
        .unwrap();
    let err = ctx
        .execute_etl_sql(sql)
        .expect_err("cnt == 2 with surviving outer row must raise cardinality error");
    assert!(
        err.to_string().contains("more than one row"),
        "unexpected error: {err}"
    );
    let err_multi = ctx
        .execute_etl_sql(multi_sql)
        .expect_err("multi-scalar cnt == 2 with surviving outer row must error");
    assert!(
        err_multi.to_string().contains("more than one row"),
        "unexpected error: {err_multi}"
    );

    // 4. Subquery returns 2 distinct rows (`cnt == 2`), all leading predicates are FALSE -> MUST
    //    return 0 rows with NO error.
    let all_false_sql = "SELECT a_tag, val FROM dim_a, fact_s, dim_d \
                         WHERE a_k = f_ak AND f_dk = d_k AND a_tag = 'nope' \
                           AND d_seq = (SELECT DISTINCT d_seq FROM dim_d WHERE d_yr = 2001)";
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(all_false_sql).unwrap() else {
        panic!("expected empty rows");
    };
    assert_eq!(
        batches.iter().map(|b| b.active_rows()).sum::<usize>(),
        0,
        "all-FALSE leading predicates must suppress scalar subquery cardinality error"
    );

    // 5. Strict 3VL: `NULL = NULL` produces UNKNOWN (NOT FALSE) -> permission is non-empty, so `cnt
    //    == 2` MUST still raise `"more than one row"`.
    ctx.execute_etl_sql("CREATE TEMP TABLE n_a (k INT)")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE n_b (k INT, seq INT)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO n_a VALUES (NULL)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO n_b VALUES (NULL, 10)")
        .unwrap();
    let unknown_sql = "SELECT seq FROM n_a, n_b \
                       WHERE n_a.k = n_b.k \
                         AND n_b.seq = (SELECT DISTINCT d_seq FROM dim_d WHERE d_yr = 2001)";
    let err_unknown = ctx
        .execute_etl_sql(unknown_sql)
        .expect_err("UNKNOWN leading join predicate must still fire scalar subquery error");
    assert!(
        err_unknown.to_string().contains("more than one row"),
        "unexpected 3VL error: {err_unknown}"
    );
}

#[test]
fn case_projected_multi_distinct_exits_expand_on_low_ndv_decimal_parquet() {
    use goose_ir::ScalarValue;

    let dir = tempfile::tempdir().unwrap();
    let pq = dir.path().join("sales.parquet");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "COPY (\
            SELECT (i % 30)::INT AS qty, \
                   CAST((1 + (i % 200)) AS DECIMAL(7, 2)) AS price, \
                   CAST((i % 1000) AS DECIMAL(7, 2)) AS coupon, \
                   CAST((i % 100) AS DECIMAL(7, 2)) AS cost \
            FROM range(200000) t(i)\
         ) TO '{}' WITH (FORMAT PARQUET)",
        pq.display()
    ))
    .unwrap();

    // Register directly as a Parquet table so Parquet footer `[min, max]` decimal NDV applies.
    let mut ctx2 = SessionContext::new();
    ctx2.register_parquet("sales_pq", vec![pq]).unwrap();
    let sql = "SELECT * FROM \
        (SELECT AVG(price) b1_lp, COUNT(price) b1_cnt, COUNT(DISTINCT price) b1_cntd \
         FROM sales_pq WHERE qty BETWEEN 0 AND 5 AND (price BETWEEN 8 AND 18 OR coupon BETWEEN 10 AND 50 OR cost BETWEEN 10 AND 20)) t1, \
        (SELECT AVG(price) b2_lp, COUNT(price) b2_cnt, COUNT(DISTINCT price) b2_cntd \
         FROM sales_pq WHERE qty BETWEEN 6 AND 10 AND (price BETWEEN 20 AND 30 OR coupon BETWEEN 60 AND 90 OR cost BETWEEN 25 AND 35)) t2";
    let SqlOutput::Explain(plan) = ctx2.execute_etl_sql(&format!("EXPLAIN {sql}")).unwrap() else {
        panic!("expected EXPLAIN");
    };
    assert!(
        !plan.contains("ExpandExec"),
        "low-NDV Decimal CASE multi-distinct should avoid ExpandExec on single-node:\n{plan}"
    );
    let SqlOutput::Rows { batches, .. } = ctx2.execute_etl_sql(sql).unwrap() else {
        panic!("expected rows");
    };
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            let c = b.compact();
            (0..c.num_rows).map(move |r| c.get_row(r))
        })
        .collect();
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0][2], ScalarValue::Int64(n) if n > 0));
    assert!(matches!(rows[0][5], ScalarValue::Int64(n) if n > 0));
}
