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

#[test]
fn ds54_ds58_and_distributed_ds06_short_circuit_fact_scans_and_preserve_errors() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionMode;
    use goose_ir::ScalarValue;

    fn collect_rows(ctx: &mut SessionContext, sql: &str) -> Result<Vec<Vec<ScalarValue>>, String> {
        match ctx.execute_etl_sql(sql) {
            Ok(SqlOutput::Rows { batches, .. }) => Ok(batches
                .iter()
                .flat_map(|b| {
                    let c = b.compact();
                    (0..c.num_rows).map(move |r| c.get_row(r))
                })
                .collect()),
            Ok(other) => Err(format!("unexpected output: {other:?}")),
            Err(err) => Err(err.to_string()),
        }
    }

    for workers in [1usize, 4usize] {
        let cfg = if workers == 1 {
            ExecutionConfig::default()
        } else {
            ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedInProcess {
                num_workers: workers,
            })
        };
        let mut ctx = SessionContext::with_config(cfg);
        ctx.execute_etl_sql("CREATE TEMP TABLE dim_a (a_k INT, a_tag VARCHAR)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE fact_s (f_ak INT, f_dk INT, val INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE dim_d (d_k INT, d_seq INT, d_yr INT, d_wk INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO dim_a VALUES (1, 'ok')")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_s VALUES (1, 10, 42), (1, 11, 58)")
            .unwrap();
        ctx.execute_etl_sql(
            "INSERT INTO dim_d VALUES (10, 100, 1998, 7), (11, 101, 1999, 7), (12, 103, 1999, 8)",
        )
        .unwrap();

        // 1. DS06 shape (infallible scalar): on BOTH workers=1 and distributed workers=4, `fact_s`
        //    must be scanned ONLY ONCE (zero guard-stage pre-scans, zero LeftMark).
        let ds06_sql = "SELECT val FROM dim_a, fact_s, dim_d \
                        WHERE a_k = f_ak AND f_dk = d_k \
                          AND d_seq = (SELECT DISTINCT d_seq FROM dim_d WHERE d_yr = 1998) \
                        ORDER BY val";
        let SqlOutput::Explain(profile_06) = ctx
            .execute_etl_sql(&format!("EXPLAIN ANALYZE {ds06_sql}"))
            .unwrap()
        else {
            panic!("expected EXPLAIN ANALYZE");
        };
        assert_eq!(
            profile_06.matches("MorselScanExec (fact_s)").count(),
            1,
            "workers={workers} DS06 must scan fact_s exactly once (zero guard stage):\n{profile_06}"
        );
        assert!(
            !profile_06.contains("LeftMark"),
            "workers={workers} DS06 must skip LeftMark guard completely:\n{profile_06}"
        );
        assert_eq!(
            collect_rows(&mut ctx, ds06_sql).unwrap(),
            vec![vec![ScalarValue::Int32(42)]]
        );

        // 2. DS54 shape (checked arithmetic `d_seq + 1` and `d_seq + 3` in BETWEEN): `fact_s`
        //    scanned ONLY ONCE on BOTH workers=1 and distributed workers=4!
        let ds54_sql = "SELECT val FROM dim_a, fact_s, dim_d \
                        WHERE a_k = f_ak AND f_dk = d_k \
                          AND d_seq BETWEEN \
                              (SELECT DISTINCT d_seq + 1 FROM dim_d WHERE d_yr = 1998) AND \
                              (SELECT DISTINCT d_seq + 3 FROM dim_d WHERE d_yr = 1998) \
                        ORDER BY val";
        let SqlOutput::Explain(profile_54) = ctx
            .execute_etl_sql(&format!("EXPLAIN ANALYZE {ds54_sql}"))
            .unwrap()
        else {
            panic!("expected EXPLAIN ANALYZE");
        };
        assert_eq!(
            profile_54.matches("MorselScanExec (fact_s)").count(),
            1,
            "workers={workers} DS54 must scan fact_s exactly once (zero guard stage):\n{profile_54}"
        );
        assert!(
            !profile_54.contains("LeftMark"),
            "workers={workers} DS54 must skip LeftMark guard completely:\n{profile_54}"
        );
        assert_eq!(
            collect_rows(&mut ctx, ds54_sql).unwrap(),
            vec![vec![ScalarValue::Int32(58)]]
        );

        // 3. DS58 shape (nested uncorrelated scalar inside IN & EXISTS): `fact_s` scanned ONLY ONCE
        //    on BOTH workers=1 and distributed workers=4!
        let ds58_sql = "SELECT val FROM dim_a, fact_s, dim_d \
                        WHERE a_k = f_ak \
                          AND d_k IN (SELECT d_k FROM dim_d WHERE d_wk = (SELECT d_wk FROM dim_d WHERE d_yr = 1998)) \
                          AND f_dk = d_k \
                        ORDER BY val";
        let SqlOutput::Explain(profile_58) = ctx
            .execute_etl_sql(&format!("EXPLAIN ANALYZE {ds58_sql}"))
            .unwrap()
        else {
            panic!("expected EXPLAIN ANALYZE");
        };
        assert_eq!(
            profile_58.matches("MorselScanExec (fact_s)").count(),
            1,
            "workers={workers} DS58 must scan fact_s exactly once (zero guard stage):\n{profile_58}"
        );
        assert!(
            !profile_58.contains("LeftMark"),
            "workers={workers} DS58 must skip LeftMark guard completely:\n{profile_58}"
        );
        assert_eq!(
            collect_rows(&mut ctx, ds58_sql).unwrap(),
            vec![vec![ScalarValue::Int32(42)], vec![ScalarValue::Int32(58)],]
        );

        // 4. Overflow soundness for DS54 (`i64::MAX + 1` on BIGINT, matching TPC-DS `d_month_seq`):
        //    - non-empty outer -> MUST raise overflow error;
        //    - all-FALSE outer -> MUST return 0 rows with ZERO error;
        //    - UNKNOWN (`NULL = NULL`) outer -> MUST raise overflow error!
        ctx.execute_etl_sql("CREATE TEMP TABLE dim_ovf (d_k INT, d_seq BIGINT, d_yr INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO dim_ovf VALUES (10, 9223372036854775807, 1998)")
            .unwrap();
        let ovf_fire = "SELECT val FROM dim_a, fact_s, dim_d \
                        WHERE a_k = f_ak AND f_dk = d_k \
                          AND d_seq = (SELECT DISTINCT d_seq + 1 FROM dim_ovf WHERE d_yr = 1998)";
        assert!(
            collect_rows(&mut ctx, ovf_fire).is_err(),
            "workers={workers}: DS54 overflow must fire when outer is non-empty"
        );
        let ovf_false = "SELECT val FROM dim_a, fact_s, dim_d \
                         WHERE a_k = f_ak AND f_dk = d_k AND a_tag = 'nope' \
                           AND d_seq = (SELECT DISTINCT d_seq + 1 FROM dim_ovf WHERE d_yr = 1998)";
        assert_eq!(
            collect_rows(&mut ctx, ovf_false).unwrap(),
            Vec::<Vec<ScalarValue>>::new(),
            "workers={workers}: DS54 overflow must be suppressed when outer is all-FALSE"
        );
        ctx.execute_etl_sql("CREATE TEMP TABLE null_l (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE null_r (k INT, seq INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO null_l VALUES (NULL)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO null_r VALUES (NULL, 1)")
            .unwrap();
        let ovf_unknown = "SELECT seq FROM null_l, null_r \
                           WHERE null_l.k = null_r.k \
                             AND null_r.seq = (SELECT DISTINCT d_seq + 1 FROM dim_ovf WHERE d_yr = 1998)";
        assert!(
            collect_rows(&mut ctx, ovf_unknown).is_err(),
            "workers={workers}: DS54 overflow must fire on 3VL UNKNOWN outer predicate"
        );

        // 5. >1-row soundness for DS58 & EXISTS/NOT EXISTS on both workers=1 and workers=4!
        ctx.execute_etl_sql("INSERT INTO dim_d VALUES (13, 105, 1998, 9)")
            .unwrap();
        let ds58_err = collect_rows(&mut ctx, ds58_sql)
            .expect_err("DS58 >1 row inner scalar must error when outer is non-empty");
        assert!(
            ds58_err.contains("more than one row"),
            "workers={workers}: unexpected DS58 error: {ds58_err}"
        );
        let ds58_false = "SELECT val FROM dim_a, fact_s, dim_d \
                          WHERE a_k = f_ak AND a_tag = 'nope' \
                            AND d_k IN (SELECT d_k FROM dim_d WHERE d_wk = (SELECT d_wk FROM dim_d WHERE d_yr = 1998)) \
                            AND f_dk = d_k";
        assert_eq!(
            collect_rows(&mut ctx, ds58_false).unwrap(),
            Vec::<Vec<ScalarValue>>::new(),
            "workers={workers}: DS58 >1 row must be suppressed when outer is all-FALSE"
        );
        let ds58_unknown = "SELECT seq FROM null_l, null_r \
                            WHERE null_l.k = null_r.k \
                              AND null_r.seq IN (SELECT d_k FROM dim_d WHERE d_wk = (SELECT d_wk FROM dim_d WHERE d_yr = 1998))";
        assert!(
            collect_rows(&mut ctx, ds58_unknown).is_err(),
            "workers={workers}: DS58 >1 row must fire on 3VL UNKNOWN outer predicate"
        );
    }
}

#[test]
fn randomized_uncorrelated_scalar_guard_matches_strict_3vl_oracle() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionMode;
    use goose_ir::ScalarValue;

    // Seeded deterministic differential fuzzer covering:
    // - outer join states: empty, all-FALSE, 3VL UNKNOWN (NULL keys), matching rows;
    // - inner subquery states: 0 rows, 1 safe row, 1 overflow row (i32::MAX / i32::MIN), 2 distinct
    //   rows, 2 duplicate rows (DISTINCT collapses to 1), NULL rows;
    // - query families: DS06 scalar, DS54 checked-arithmetic (+1 / -1 / *2 / -x), DS58 IN with
    //   nested scalar, EXISTS / NOT EXISTS with nested scalar.
    let mut seed: u64 = 0x5EED_0054_0058_0006;
    let mut next_u64 = || -> u64 {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        seed
    };

    fn opt_eq_3vl(a: Option<i32>, b: Option<i32>) -> Option<bool> {
        match (a, b) {
            (Some(x), Some(y)) => Some(x == y),
            _ => None,
        }
    }

    fn sql_opt_i32(v: Option<i32>) -> String {
        v.map_or_else(|| "NULL".to_owned(), |n| n.to_string())
    }

    for case_idx in 0..48usize {
        let a_len = (next_u64() % 3) as usize;
        let b_len = (next_u64() % 3) as usize;
        let sub_len = (next_u64() % 4) as usize;
        let pool: [Option<i32>; 7] = [
            None,
            Some(1),
            Some(2),
            Some(10),
            Some(i32::MAX),
            Some(i32::MIN),
            Some(i32::MAX - 1),
        ];

        let mut a_rows = Vec::with_capacity(a_len);
        for _ in 0..a_len {
            let k = pool[(next_u64() % 4) as usize];
            a_rows.push(k);
        }
        let mut b_rows = Vec::with_capacity(b_len);
        for _ in 0..b_len {
            let k = pool[(next_u64() % 4) as usize];
            let v = pool[(next_u64() % 4) as usize];
            b_rows.push((k, v));
        }
        let mut s_rows = Vec::with_capacity(sub_len);
        for _ in 0..sub_len {
            let s = pool[(next_u64() as usize) % pool.len()];
            s_rows.push(s);
        }

        // Reference 3VL permission: exists (a, b) where (a.k = b.k) is NOT FALSE (i.e. TRUE or
        // UNKNOWN).
        let mut outer_not_false = false;
        let mut matching_b_vals = Vec::new();
        for &ak in &a_rows {
            for &(bk, bv) in &b_rows {
                match opt_eq_3vl(ak, bk) {
                    Some(true) => {
                        outer_not_false = true;
                        matching_b_vals.push(bv);
                    }
                    None => {
                        outer_not_false = true;
                    }
                    Some(false) => {}
                }
            }
        }

        let family = case_idx % 4;
        // Compute oracle result: Ok(sorted output Option<i32>) or Err(()).
        let (sql, expected): (String, Result<Vec<Option<i32>>, ()>) = match family {
            0 => {
                // DS54: SELECT DISTINCT s + CAST(1 AS INT) FROM s (stays Int32 so i32::MAX
                // overflows)
                let sql = "SELECT b.v FROM a, b WHERE a.k = b.k AND b.v = (SELECT DISTINCT s + CAST(1 AS INT) FROM s) ORDER BY b.v NULLS LAST".to_owned();
                let eval: Result<Vec<Option<i32>>, ()> = if !outer_not_false {
                    Ok(Vec::new())
                } else {
                    let mut vals: Vec<Option<i32>> = Vec::new();
                    let mut err = false;
                    for &sv in &s_rows {
                        match sv {
                            None => {
                                if !vals.contains(&None) {
                                    vals.push(None);
                                }
                            }
                            Some(x) => match x.checked_add(1) {
                                Some(y) => {
                                    if !vals.contains(&Some(y)) {
                                        vals.push(Some(y));
                                    }
                                }
                                None => {
                                    err = true;
                                    break;
                                }
                            },
                        }
                    }
                    if err || vals.len() > 1 {
                        Err(())
                    } else {
                        let scalar = vals.first().copied().flatten();
                        let mut out: Vec<Option<i32>> = matching_b_vals
                            .iter()
                            .copied()
                            .filter(|&bv| opt_eq_3vl(bv, scalar) == Some(true))
                            .collect();
                        out.sort();
                        Ok(out)
                    }
                };
                (sql, eval)
            }
            1 => {
                // DS54: SELECT s * CAST(2 AS INT) FROM s (no DISTINCT, stays Int32 so i32::MAX
                // overflows)
                let sql = "SELECT b.v FROM a, b WHERE a.k = b.k AND b.v = (SELECT s * CAST(2 AS INT) FROM s) ORDER BY b.v NULLS LAST".to_owned();
                let eval: Result<Vec<Option<i32>>, ()> = if !outer_not_false {
                    Ok(Vec::new())
                } else {
                    let mut vals: Vec<Option<i32>> = Vec::new();
                    let mut err = false;
                    for &sv in &s_rows {
                        match sv {
                            None => vals.push(None),
                            Some(x) => match x.checked_mul(2) {
                                Some(y) => vals.push(Some(y)),
                                None => {
                                    err = true;
                                    break;
                                }
                            },
                        }
                    }
                    if err || vals.len() > 1 {
                        Err(())
                    } else {
                        let scalar = vals.first().copied().flatten();
                        let mut out: Vec<Option<i32>> = matching_b_vals
                            .iter()
                            .copied()
                            .filter(|&bv| opt_eq_3vl(bv, scalar) == Some(true))
                            .collect();
                        out.sort();
                        Ok(out)
                    }
                };
                (sql, eval)
            }
            2 => {
                // DS58: IN subquery with nested uncorrelated scalar subquery
                let sql = "SELECT b.v FROM a, b WHERE a.k = b.k AND b.v IN (SELECT s FROM d WHERE s = (SELECT s FROM s)) ORDER BY b.v NULLS LAST".to_owned();
                let eval: Result<Vec<Option<i32>>, ()> = if !outer_not_false {
                    Ok(Vec::new())
                } else if s_rows.len() > 1 {
                    Err(())
                } else {
                    let scalar = s_rows.first().copied().flatten();
                    // d has rows [Some(1), Some(2), Some(10), None].
                    let d_vals = [Some(1), Some(2), Some(10), None];
                    let in_set: Vec<Option<i32>> = d_vals
                        .iter()
                        .copied()
                        .filter(|&dv| opt_eq_3vl(dv, scalar) == Some(true))
                        .collect();
                    let mut out: Vec<Option<i32>> = matching_b_vals
                        .iter()
                        .copied()
                        .filter(|&bv| in_set.iter().any(|&iv| opt_eq_3vl(bv, iv) == Some(true)))
                        .collect();
                    out.sort();
                    Ok(out)
                };
                (sql, eval)
            }
            _ => {
                // NOT EXISTS with nested uncorrelated scalar subquery
                let sql = "SELECT b.v FROM a, b WHERE a.k = b.k AND NOT EXISTS (SELECT 1 FROM d WHERE s = (SELECT s FROM s)) ORDER BY b.v NULLS LAST".to_owned();
                let eval: Result<Vec<Option<i32>>, ()> = if !outer_not_false {
                    Ok(Vec::new())
                } else if s_rows.len() > 1 {
                    Err(())
                } else {
                    let scalar = s_rows.first().copied().flatten();
                    let d_vals = [Some(1), Some(2), Some(10), None];
                    let any_match = d_vals
                        .iter()
                        .any(|&dv| opt_eq_3vl(dv, scalar) == Some(true));
                    if any_match {
                        Ok(Vec::new())
                    } else {
                        let mut out = matching_b_vals.clone();
                        out.sort();
                        Ok(out)
                    }
                };
                (sql, eval)
            }
        };

        for workers in [1usize, 4usize] {
            // Run workers=4 on every 4th case to keep test runtime fast while covering all 4
            // families.
            if workers == 4 && case_idx % 4 != (case_idx / 4) % 4 {
                continue;
            }
            let cfg = if workers == 1 {
                ExecutionConfig::default()
            } else {
                ExecutionConfig::default().with_execution_mode(
                    ExecutionMode::DistributedInProcess {
                        num_workers: workers,
                    },
                )
            };
            let mut ctx = SessionContext::with_config(cfg);
            ctx.execute_etl_sql("CREATE TEMP TABLE a (k INT)").unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE b (k INT, v INT)")
                .unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE s (s INT)").unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE d (s INT)").unwrap();
            ctx.execute_etl_sql("INSERT INTO d VALUES (1), (2), (10), (NULL)")
                .unwrap();
            if !a_rows.is_empty() {
                let vals = a_rows
                    .iter()
                    .map(|&k| format!("({})", sql_opt_i32(k)))
                    .collect::<Vec<_>>()
                    .join(", ");
                ctx.execute_etl_sql(&format!("INSERT INTO a VALUES {vals}"))
                    .unwrap();
            }
            if !b_rows.is_empty() {
                let vals = b_rows
                    .iter()
                    .map(|&(k, v)| format!("({}, {})", sql_opt_i32(k), sql_opt_i32(v)))
                    .collect::<Vec<_>>()
                    .join(", ");
                ctx.execute_etl_sql(&format!("INSERT INTO b VALUES {vals}"))
                    .unwrap();
            }
            if !s_rows.is_empty() {
                let vals = s_rows
                    .iter()
                    .map(|&s| format!("({})", sql_opt_i32(s)))
                    .collect::<Vec<_>>()
                    .join(", ");
                ctx.execute_etl_sql(&format!("INSERT INTO s VALUES {vals}"))
                    .unwrap();
            }

            let actual = ctx.execute_etl_sql(&sql);
            match (&expected, actual) {
                (Err(()), Err(_)) => {}
                (Ok(exp_vals), Ok(SqlOutput::Rows { batches, .. })) => {
                    let mut got: Vec<Option<i32>> = batches
                        .iter()
                        .flat_map(|b| {
                            let c = b.compact();
                            (0..c.num_rows).map(move |r| match c.get_row(r).remove(0) {
                                ScalarValue::Int32(n) => Some(n),
                                ScalarValue::Null(_) => None,
                                other => panic!("unexpected scalar: {other:?}"),
                            })
                        })
                        .collect();
                    got.sort();
                    assert_eq!(
                        got, *exp_vals,
                        "case={case_idx} workers={workers} a={a_rows:?} b={b_rows:?} s={s_rows:?} sql={sql}"
                    );
                }
                (exp, act) => {
                    panic!(
                        "Fast != Slow mismatch! case={case_idx} workers={workers} a={a_rows:?} b={b_rows:?} s={s_rows:?} sql={sql}\nexpected={exp:?}\nactual={act:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn nested_lazy_scalar_rejects_fallible_wrappers_when_outer_is_empty() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionMode;

    // All 6 queries have a 2-table outer join (`a, b WHERE a.k = b.k`) so
    // `try_lift_with_non_cross_guard` invokes `collect_nested_lazy_scalars`. Each subquery
    // wraps a nested uncorrelated scalar subquery in an expression that would falsely fold to a
    // harmless constant if scrubbed with `NULL` instead of an opaque `OuterColumn`.
    let cases: [(&str, &str); 6] = [
        (
            "IN div-by-zero wrapper",
            "SELECT a.k FROM a, b WHERE a.k = b.k AND a.k IN (SELECT d.k FROM d WHERE d.v = 1 / (SELECT x FROM s_zero))",
        ),
        (
            "EXISTS bad-cast wrapper",
            "SELECT a.k FROM a, b WHERE a.k = b.k AND EXISTS (SELECT 1 FROM d WHERE d.v = CAST((SELECT txt FROM s_bad) AS INT))",
        ),
        (
            "IN checked-add overflow wrapper",
            "SELECT a.k FROM a, b WHERE a.k = b.k AND a.k IN (SELECT d.k FROM d WHERE d.v = (SELECT x FROM s_max) + CAST(1 AS INT))",
        ),
        (
            "EXISTS IS-NOT-NULL short-circuit wrapper",
            "SELECT a.k FROM a, b WHERE a.k = b.k AND EXISTS (SELECT 1 FROM d WHERE ((SELECT x FROM s_one) IS NOT NULL) AND (1 / 0 = 1))",
        ),
        (
            "IN CASE-IS-NULL short-circuit wrapper",
            "SELECT a.k FROM a, b WHERE a.k = b.k AND a.k IN (SELECT d.k FROM d WHERE d.v = CASE WHEN (SELECT x FROM s_one) IS NULL THEN 1 ELSE 1 / 0 END)",
        ),
        (
            "NOT EXISTS div-by-zero wrapper",
            "SELECT a.k FROM a, b WHERE a.k = b.k AND NOT EXISTS (SELECT 1 FROM d WHERE d.v = 1 / (SELECT x FROM s_zero))",
        ),
    ];

    // Test three outer states:
    // - `0`: empty table `a`, non-empty `b` -> 0 rows, 0 error
    // - `1`: non-empty `a=(1)`, `b=(2)` (disjoint join -> all-FALSE) -> 0 rows, 0 error
    // - `2`: matching `a=(1)`, `b=(1)` -> MUST raise runtime error
    for workers in [1usize, 4usize] {
        for mode in [0u8, 1u8, 2u8] {
            let cfg = if workers == 1 {
                ExecutionConfig::default()
            } else {
                ExecutionConfig::default().with_execution_mode(
                    ExecutionMode::DistributedInProcess {
                        num_workers: workers,
                    },
                )
            };
            let mut ctx = SessionContext::with_config(cfg);
            ctx.execute_etl_sql("CREATE TEMP TABLE a (k INT)").unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE b (k INT)").unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE d (k INT, v INT)")
                .unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE s_zero (x INT)")
                .unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE s_bad (txt VARCHAR)")
                .unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE s_max (x INT)")
                .unwrap();
            ctx.execute_etl_sql("CREATE TEMP TABLE s_one (x INT)")
                .unwrap();
            ctx.execute_etl_sql("INSERT INTO d VALUES (1, 1), (2, 2)")
                .unwrap();
            ctx.execute_etl_sql("INSERT INTO s_zero VALUES (0)")
                .unwrap();
            ctx.execute_etl_sql("INSERT INTO s_bad VALUES ('not-an-int')")
                .unwrap();
            ctx.execute_etl_sql("INSERT INTO s_max VALUES (2147483647)")
                .unwrap();
            ctx.execute_etl_sql("INSERT INTO s_one VALUES (1)").unwrap();
            match mode {
                0 => {
                    ctx.execute_etl_sql("INSERT INTO b VALUES (1)").unwrap();
                }
                1 => {
                    ctx.execute_etl_sql("INSERT INTO a VALUES (1)").unwrap();
                    ctx.execute_etl_sql("INSERT INTO b VALUES (2)").unwrap();
                }
                _ => {
                    ctx.execute_etl_sql("INSERT INTO a VALUES (1)").unwrap();
                    ctx.execute_etl_sql("INSERT INTO b VALUES (1)").unwrap();
                }
            }

            for (name, sql) in cases {
                let res = ctx.execute_etl_sql(sql);
                if mode < 2 {
                    let SqlOutput::Rows { batches, .. } = res.unwrap_or_else(|e| {
                        let explain = ctx.execute_etl_sql(&format!("EXPLAIN {sql}")).ok();
                        panic!(
                            "empty/disjoint outer (mode={mode}) must NOT error for {name} (workers={workers}): {e}\nEXPLAIN={explain:?}"
                        )
                    }) else {
                        panic!("expected rows for {name}");
                    };
                    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
                    assert_eq!(total_rows, 0, "{name} mode={mode} workers={workers}");
                } else {
                    assert!(
                        res.is_err(),
                        "matching outer MUST error for {name} (workers={workers}), got {res:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn distributed_shared_cte_reused_across_empty_gate_and_ungated_branch_preserves_rows() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionMode;
    use goose_ir::ScalarValue;

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let mut ctx = SessionContext::with_config(cfg);
    ctx.execute_etl_sql("CREATE TEMP TABLE fact (k INT, v INT)")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE gate_dim (k INT)")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE dim_sel (m INT)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO fact VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO gate_dim VALUES (99)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO dim_sel VALUES (1)")
        .unwrap();

    // Shared CTE `c` is consumed both behind an empty uncorrelated scalar gate AND in an
    // un-gated sibling branch, plus a global scalar aggregate over an empty-gated query.
    let sql_union = "\
        WITH c AS (SELECT k, SUM(v) AS sv FROM fact GROUP BY k) \
        SELECT k, sv FROM c WHERE k = (SELECT m FROM dim_sel WHERE m = 999) \
        UNION ALL \
        SELECT k, sv FROM c \
        ORDER BY k";
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql_union).unwrap() else {
        panic!("expected rows");
    };
    let rows: Vec<(i32, i64)> = batches
        .iter()
        .flat_map(|b| {
            let c = b.compact();
            (0..c.num_rows).map(move |r| {
                let row = c.get_row(r);
                let ScalarValue::Int32(k) = row[0] else {
                    panic!("expected Int32");
                };
                let ScalarValue::Int64(sv) = row[1] else {
                    panic!("expected Int64");
                };
                (k, sv)
            })
        })
        .collect();
    assert_eq!(rows, vec![(1, 10), (2, 20), (3, 30), (4, 40)]);

    // Global scalar aggregate over an empty-gated query must produce exactly 1 row `(0)` on
    // workers=4 (never 4 duplicated rows).
    let sql_count = "SELECT COUNT(*) FROM fact WHERE k = (SELECT m FROM dim_sel WHERE m = 999)";
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql_count).unwrap() else {
        panic!("expected rows");
    };
    let counts: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let c = b.compact();
            (0..c.num_rows).map(move |r| match c.get_row(r).remove(0) {
                ScalarValue::Int64(n) => n,
                other => panic!("unexpected scalar: {other:?}"),
            })
        })
        .collect();
    assert_eq!(counts, vec![0]);
}
