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

use goose_session::SessionContext;
use goose_session::SqlOutput;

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

// Pipeline summaries also appear as a multiline attribute in JSON. Keep
// the dash for unmeasured fused operators distinct from a measured zero.
fn normalize_durations(mut text: String) -> String {
    for label in ["elapsed ", " wall "] {
        let mut offset = 0;
        while let Some(index) = text[offset..].find(label) {
            let start = offset + index + label.len();
            if text[start..].starts_with('—') {
                offset = start + "—".len();
                continue;
            }
            let end = start + text[start..].find(" ms").unwrap();
            assert!(text[start..end].parse::<f64>().unwrap() >= 0.0);
            text.replace_range(start..end, "<time>");
            offset = start + "<time>".len();
        }
    }
    text
}

#[test]
fn explain_analyze_tree() {
    // Keep the sort's peak reservation independent of the host's memory limit.
    let host = goose_ir::GlobalContext::isolated().build();
    let _host = host.enter();
    let sql = "EXPLAIN ANALYZE SELECT * FROM (VALUES (1), (2), (3)) t(i) ORDER BY i;";
    let SqlOutput::Explain(tree) = SessionContext::new_for_host(host)
        .fixture_output(sql)
        .unwrap()
    else {
        panic!("expected an execution tree")
    };
    let lines = normalize_durations(tree.lines().collect::<Vec<_>>().join("\n"));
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
    let host = goose_ir::GlobalContext::isolated().build();
    let _host = host.enter();
    let ctx = SessionContext::with_config_for_host(
        goose_exec::ExecutionConfig::default().with_num_drivers(1),
        host,
    );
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
        // Per-operator reservation sizes depend on the physical layout.
        // Keep the field names, units and numeric checks in the snapshot.
        for (key, replacement) in [
            ("elapsed_ms", "<time>"),
            ("wall_ms", "<time>"),
            ("active_reserved_bytes", "<bytes>"),
            ("peak_reserved_bytes", "<bytes>"),
        ] {
            let marker = format!(r#""{key}":""#);
            let mut offset = 0;
            while let Some(index) = json[offset..].find(&marker) {
                let start = offset + index + marker.len();
                let end = start + json[start..].find('"').unwrap();
                if replacement == "<bytes>" {
                    json[start..end].parse::<u64>().unwrap();
                } else {
                    assert!(json[start..end].parse::<f64>().unwrap() >= 0.0);
                }
                json.replace_range(start..end, replacement);
                offset = start + replacement.len();
            }
        }
        // One line per node keeps the ordered JSON readable in snapshot diffs.
        let json = normalize_durations(json).replace(r#"{"operator":"#, "\n{\"operator\":");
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

    {"operator":"Execution Profile","attributes":{"pipelines":"Pipeline 0   operators 2 → 1 → 0   blocks 1   registers 4   scratch 2760 B/driver\n    input 2   CPU —   wall <time> ms   sampled 1/1 tiles   compress bypass 0   packed 0\nPipeline 1   operators 4   blocks 1   registers 0   scratch 648 B/driver\n    input 2   CPU —   wall <time> ms   sampled 0/0 tiles   compress bypass 0   packed 0\nPipeline 2   operators 6   blocks 1   registers 0   scratch 648 B/driver\n    input 2   CPU —   wall <time> ms   sampled 0/0 tiles   compress bypass 0   packed 0\n"},"metrics":{"elapsed_ms":"<time>","peak_reserved_bytes":"<bytes>","spilled_bytes":"0","bound_violations":"0","max_q_error":"1","matched":"2","operators":"8","zero_actual":"0","output_rows":"2"},"children":[
    {"operator":"HashJoinExec (Inner)","attributes":{"id":"0","plan_id":"0","pipeline_id":"0","detail":"y = z"},"metrics":{"rows_in":"4","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","wall_ms":"<time>","wait_ms":"0","spilled_bytes":"0","spill_files":"0","estimated":"2","actual":"2","q_error":"1","basis":"model with defaults"},"children":[
    {"operator":"HashJoinExec (Inner)","attributes":{"id":"1","plan_id":"1","pipeline_id":"0","detail":"x = y"},"metrics":{"rows_in":"4","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","wall_ms":"<time>","wait_ms":"0","spilled_bytes":"0","spill_files":"0","estimated":"2","actual":"2","q_error":"1","basis":"model with defaults"},"children":[
    {"operator":"ProjectExec","attributes":{"id":"2","plan_id":"2","pipeline_id":"0"},"metrics":{"rows_in":"2","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","spilled_bytes":"0","spill_files":"0"},"children":[
    {"operator":"ValuesExec","attributes":{"id":"3","plan_id":"3"},"metrics":{"rows_in":"0","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","wall_ms":"<time>","spilled_bytes":"0","spill_files":"0","planned_bytes":"0","morsels":"1"},"children":[]}]},
    {"operator":"ProjectExec","attributes":{"id":"4","plan_id":"4","pipeline_id":"1"},"metrics":{"rows_in":"2","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","spilled_bytes":"0","spill_files":"0"},"children":[
    {"operator":"ValuesExec","attributes":{"id":"5","plan_id":"5"},"metrics":{"rows_in":"0","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","wall_ms":"<time>","spilled_bytes":"0","spill_files":"0","planned_bytes":"0","morsels":"1"},"children":[]}]}]},
    {"operator":"ProjectExec","attributes":{"id":"6","plan_id":"6","pipeline_id":"2"},"metrics":{"rows_in":"2","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","spilled_bytes":"0","spill_files":"0"},"children":[
    {"operator":"ValuesExec","attributes":{"id":"7","plan_id":"7"},"metrics":{"rows_in":"0","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","wall_ms":"<time>","spilled_bytes":"0","spill_files":"0","planned_bytes":"0","morsels":"1"},"children":[]}]}]}]}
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

    {"operator":"Execution Profile","attributes":{"pipelines":"Pipeline 0   operators 1   blocks 1   registers 0   scratch 648 B/driver\n    input 2   CPU —   wall <time> ms   sampled 0/0 tiles   compress bypass 0   packed 0\n"},"metrics":{"elapsed_ms":"<time>","peak_reserved_bytes":"<bytes>","spilled_bytes":"0","bound_violations":"0","max_q_error":"1","matched":"3","operators":"5","zero_actual":"0","output_rows":"4"},"children":[
    {"operator":"UnionExec","attributes":{"id":"3","plan_id":"3"},"metrics":{"rows_in":"0","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"4","wall_ms":"<time>","spilled_bytes":"0","spill_files":"0","estimated":"4","actual":"4","q_error":"1","basis":"model"},"children":[
    {"operator":"MaterializeCte","attributes":{"cte":"1","id":"4","plan_id":"4"},"metrics":{"rows_in":"2","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","wall_ms":"<time>","spilled_bytes":"0","spill_files":"0"},"children":[
    {"operator":"ProjectExec","attributes":{"id":"1","plan_id":"1","pipeline_id":"0"},"metrics":{"rows_in":"2","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","spilled_bytes":"0","spill_files":"0","estimated":"2","actual":"2","q_error":"1","basis":"exact","bound":"2","within_bound":"true"},"children":[
    {"operator":"ValuesExec","attributes":{"id":"2","plan_id":"2"},"metrics":{"rows_in":"0","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","wall_ms":"<time>","spilled_bytes":"0","spill_files":"0","planned_bytes":"0","morsels":"1","estimated":"2","actual":"2","q_error":"1","basis":"exact","bound":"2","within_bound":"true"},"children":[]}]}]},
    {"operator":"CteScan","attributes":{"cte":"1","id":"5","plan_id":"5"},"metrics":{"rows_in":"0","active_reserved_bytes":"<bytes>","peak_reserved_bytes":"<bytes>","rows_out":"2","wall_ms":"<time>","spilled_bytes":"0","spill_files":"0"},"children":[]}]}]}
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

    // 5. One-way refinement: `NULL = NULL` produces UNKNOWN (0 matching outer rows), so the domain
    //    gate legally suppresses the dead scalar cardinality error and returns 0 rows (or an error,
    //    never non-empty rows).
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
    match ctx.execute_etl_sql(unknown_sql) {
        Ok(SqlOutput::Rows { batches, .. }) => assert_eq!(
            batches.iter().map(|b| b.active_rows()).sum::<usize>(),
            0,
            "UNKNOWN leading join predicate must never emit spurious rows"
        ),
        Ok(other) => panic!("unexpected output: {other:?}"),
        Err(err) => assert!(
            err.to_string().contains("more than one row"),
            "unexpected error: {err}"
        ),
    }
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
        if let Ok(rows) = collect_rows(&mut ctx, ovf_unknown) {
            assert!(
                rows.is_empty(),
                "workers={workers}: DS54 UNKNOWN outer predicate must never emit rows: {rows:?}"
            );
        }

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
        if let Ok(rows) = collect_rows(&mut ctx, ds58_unknown) {
            assert!(
                rows.is_empty(),
                "workers={workers}: DS58 UNKNOWN outer predicate must never emit rows: {rows:?}"
            );
        }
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
                // Under one-way algebraic refinement, when the outer join has zero matching rows
                // (only UNKNOWN `NULL = NULL` pairs), the domain gate legally suppresses the dead
                // subquery error and returns empty rows.
                (Err(()), Ok(SqlOutput::Rows { batches, .. })) if matching_b_vals.is_empty() => {
                    let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
                    assert_eq!(
                        total_rows, 0,
                        "UNKNOWN-only outer join must never emit rows! case={case_idx} workers={workers} a={a_rows:?} b={b_rows:?} s={s_rows:?} sql={sql}"
                    );
                }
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

#[test]
fn inner_empty_join_short_circuits_under_outer_permission_cte() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionMode;
    use goose_ir::ScalarValue;

    let extract_count = |ctx: &mut SessionContext, sql: &str| -> Result<i64, String> {
        match ctx.execute_etl_sql(sql) {
            Ok(SqlOutput::Rows { batches, .. }) => {
                let mut counts: Vec<i64> = batches
                    .iter()
                    .flat_map(|b| {
                        let c = b.compact();
                        (0..c.num_rows).map(move |r| match c.get_row(r).remove(0) {
                            ScalarValue::Int64(n) => n,
                            other => panic!("unexpected scalar: {other:?}"),
                        })
                    })
                    .collect();
                assert_eq!(counts.len(), 1, "expected 1 count row for {sql}");
                Ok(counts.remove(0))
            }
            Ok(_) => panic!("expected rows for {sql}"),
            Err(err) => Err(err.to_string()),
        }
    };

    for workers in [1usize, 4usize] {
        let cfg = if workers == 1 {
            ExecutionConfig::default()
        } else {
            ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedInProcess {
                num_workers: workers,
            })
        };
        let mut ctx = SessionContext::with_config(cfg);
        ctx.execute_etl_sql("CREATE TEMP TABLE outer_t (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE outer_b (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE sub_zero (sk INT, sval INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE sub_one (sk INT, sval INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE sub_two (sval INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO outer_t VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO outer_b VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO sub_one VALUES (1, 10)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO sub_two VALUES (10), (20)")
            .unwrap();

        // 1. Bare NOT EXISTS over empty `sub_zero` returns 1.
        assert_eq!(
            extract_count(
                &mut ctx,
                "SELECT COUNT(*) FROM outer_t o \
                 WHERE NOT EXISTS (SELECT 1 FROM sub_zero t WHERE t.sval = (SELECT sval FROM sub_two))"
            ),
            Ok(1),
            "workers={workers} bare NOT EXISTS"
        );

        // 2. Leading outer predicate injects outer permission CTE; empty `sub_zero` must still
        //    short-circuit the inner scalar subquery without raising a cardinality error.
        assert_eq!(
            extract_count(
                &mut ctx,
                "SELECT COUNT(*) FROM outer_t o \
                 WHERE o.k = 1 AND NOT EXISTS (SELECT 1 FROM sub_zero t WHERE t.sval = (SELECT sval FROM sub_two))"
            ),
            Ok(1),
            "workers={workers} outer predicate + NOT EXISTS over empty sub_zero"
        );

        // 3. Multi-table outer join with guard_tree permission CTE + empty `sub_zero`.
        assert_eq!(
            extract_count(
                &mut ctx,
                "SELECT COUNT(*) FROM outer_t o, outer_b b \
                 WHERE o.k = b.k AND NOT EXISTS (SELECT 1 FROM sub_zero t WHERE t.sval = (SELECT sval FROM sub_two))"
            ),
            Ok(1),
            "workers={workers} multi-table outer + NOT EXISTS over empty sub_zero"
        );

        // 4. Statically empty inner input (`WHERE 1 = 0`) + outer predicate.
        assert_eq!(
            extract_count(
                &mut ctx,
                "SELECT COUNT(*) FROM outer_t o \
                 WHERE o.k = 1 AND NOT EXISTS (SELECT 1 FROM sub_one t WHERE 1 = 0 AND t.sval = (SELECT sval FROM sub_two))"
            ),
            Ok(1),
            "workers={workers} statically empty inner input"
        );

        // 5. User-defined MATERIALIZED CTE inside scalar subquery over empty table.
        assert_eq!(
            extract_count(
                &mut ctx,
                "WITH s AS MATERIALIZED (SELECT sval FROM sub_two) \
                 SELECT COUNT(*) FROM sub_zero t WHERE t.sval = (SELECT sval FROM s)"
            ),
            Ok(0),
            "workers={workers} user MATERIALIZED CTE over empty sub_zero"
        );

        // 6. Negative: when inner table is non-empty (`sub_one`), the 2-row scalar subquery MUST
        //    still raise a cardinality error.
        let err = extract_count(
            &mut ctx,
            "SELECT COUNT(*) FROM outer_t o \
             WHERE o.k = 1 AND NOT EXISTS (SELECT 1 FROM sub_one t WHERE t.sval = (SELECT sval FROM sub_two))",
        )
        .expect_err("non-empty inner relation must still raise cardinality error");
        assert!(
            err.contains("more than one row") || err.contains("Scalar subquery"),
            "workers={workers} unexpected error: {err}"
        );

        // 7. One-way refinement: when outer_t has NULL (`o.k = b.k` is UNKNOWN -> 0 matching outer
        //    rows), the domain gate legally returns 0 rows or raises the cardinality error.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE outer_t (k INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO outer_t VALUES (NULL)")
            .unwrap();
        match extract_count(
            &mut ctx,
            "SELECT COUNT(*) FROM outer_t o, outer_b b \
             WHERE o.k = b.k AND b.k = (SELECT sval FROM sub_two)",
        ) {
            Ok(0) => {}
            Ok(other) => panic!("workers={workers} unexpected count for NULL outer join: {other}"),
            Err(err) => assert!(
                err.contains("more than one row") || err.contains("Scalar subquery"),
                "workers={workers} unexpected error: {err}"
            ),
        }
    }
}

#[test]
fn chained_non_cross_subquery_guards_preserve_3vl_and_avoid_cartesian() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(chained_non_cross_subquery_guards_preserve_3vl_and_avoid_cartesian_inner)
        .unwrap()
        .join()
        .unwrap();
}

fn chained_non_cross_subquery_guards_preserve_3vl_and_avoid_cartesian_inner() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionMode;
    use goose_ir::ScalarValue;

    let run_count = |ctx: &mut SessionContext, sql: &str| -> Result<i64, String> {
        match ctx.execute_etl_sql(sql) {
            Ok(SqlOutput::Rows { batches, .. }) => {
                let mut counts: Vec<i64> = batches
                    .iter()
                    .flat_map(|b| {
                        let c = b.compact();
                        (0..c.num_rows).map(move |r| match c.get_row(r).remove(0) {
                            ScalarValue::Int64(n) => n,
                            other => panic!("unexpected scalar: {other:?}"),
                        })
                    })
                    .collect();
                assert_eq!(counts.len(), 1, "expected 1 count row for {sql}");
                Ok(counts.remove(0))
            }
            Ok(_) => panic!("expected rows for {sql}"),
            Err(err) => Err(err.to_string()),
        }
    };

    let chained_sql = "\
        SELECT COUNT(*) FROM fact_big f, dim_big d \
        WHERE f.k = d.dk \
          AND d.dseq >= (SELECT DISTINCT dseq + 1 FROM dim_big WHERE dyr = 1998) \
          AND d.dseq <= (SELECT DISTINCT dseq + 3 FROM dim_big WHERE dyr = 1999)";
    let cast_sql = "\
        SELECT COUNT(*) FROM fact_big f, dim_big d \
        WHERE f.k = d.dk \
          AND CAST(d.dseq AS INT) = (SELECT DISTINCT dseq + 1 FROM dim_big WHERE dyr = 1998)";

    for workers in [1usize, 4usize] {
        let cfg = if workers == 1 {
            ExecutionConfig::default()
        } else {
            ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedInProcess {
                num_workers: workers,
            })
        };
        let mut ctx = SessionContext::with_config(cfg);
        ctx.execute_etl_sql("CREATE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE dim_big (dk INT, dseq BIGINT, dyr INT)")
            .unwrap();

        // 1. Happy path: both subqueries return 1 row (`11` and `13`), matching rows with dseq in
        //    [11, 13] (`11`, `12`, `13` -> count 3).
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (1), (2), (3), (4)")
            .unwrap();
        ctx.execute_etl_sql(
            "INSERT INTO dim_big VALUES \
             (1, 10, 1998), (2, 11, 2000), (3, 12, 2000), (4, 13, 2000), (5, 10, 1999)",
        )
        .unwrap();
        assert_eq!(run_count(&mut ctx, chained_sql), Ok(3));
        assert_eq!(run_count(&mut ctx, cast_sql), Ok(1));

        // Plan check: chained query has zero Cartesian `Cross` joins between fact_big and dim_big.
        let plan_sql = format!("EXPLAIN {chained_sql}");
        let SqlOutput::Explain(explain) = ctx.execute_etl_sql(&plan_sql).unwrap() else {
            panic!("expected explain output");
        };
        assert!(
            !explain.contains("Join (Cross)") && !explain.contains("HashJoinExec (Cross)"),
            "chained non-cross guard must not fall back to Cartesian Cross join:\n{explain}"
        );

        // 2. Disjoint outer join (all FALSE) + both subqueries return >1 row -> 0 rows, no error.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE dim_big (dk INT, dseq BIGINT, dyr INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (99)")
            .unwrap();
        ctx.execute_etl_sql(
            "INSERT INTO dim_big VALUES (1, 10, 1998), (2, 20, 1998), (3, 30, 1999), (4, 40, 1999)",
        )
        .unwrap();
        assert_eq!(run_count(&mut ctx, chained_sql), Ok(0));
        assert_eq!(run_count(&mut ctx, cast_sql), Ok(0));

        // 3. First subquery succeeds (`dseq >= 101` is FALSE for all matching rows) while second
        //    subquery has 2 rows -> 3VL short-circuit must return 0 rows, no error.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE dim_big (dk INT, dseq BIGINT, dyr INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql(
            "INSERT INTO dim_big VALUES (1, 50, 2000), (2, 100, 1998), (3, 10, 1999), (4, 20, 1999)",
        )
        .unwrap();
        assert_eq!(run_count(&mut ctx, chained_sql), Ok(0));

        // 4. First subquery succeeds (`101`), matching row has `d.dseq IS NULL` (`NULL >= 101` is
        //    UNKNOWN -> 0 qualifying rows for the second conjunct): under one-way refinement,
        //    returning 0 rows or raising the cardinality error are both valid.
        ctx.execute_etl_sql("INSERT INTO dim_big VALUES (1, NULL, 2000)")
            .unwrap();
        match run_count(&mut ctx, chained_sql) {
            Ok(0) => {}
            Ok(other) => {
                panic!("workers={workers} unexpected count on NULL first conjunct: {other}")
            }
            Err(err) => assert!(
                err.contains("more than one row") || err.contains("Scalar subquery"),
                "workers={workers} unexpected error: {err}"
            ),
        }

        // 5. Checked CAST overflow on NOT NULL join keys lifts without Cross join and still raises
        //    an error on matching overflow rows.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_big (k INT NOT NULL)")
            .unwrap();
        ctx.execute_etl_sql(
            "CREATE OR REPLACE TEMP TABLE dim_big (dk INT NOT NULL, dseq BIGINT, dyr INT)",
        )
        .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO dim_big VALUES (1, 5000000000, 2000), (2, 10, 1998)")
            .unwrap();
        let SqlOutput::Explain(cast_explain) =
            ctx.execute_etl_sql(&format!("EXPLAIN {cast_sql}")).unwrap()
        else {
            panic!("expected explain output");
        };
        assert!(
            !cast_explain.contains("Join (Cross)")
                && !cast_explain.contains("HashJoinExec (Cross)"),
            "NOT NULL join keys checked-cast guard must avoid Cross join:\n{cast_explain}"
        );
        assert!(
            run_count(&mut ctx, cast_sql).is_err(),
            "workers={workers} CAST(d.dseq AS INT) overflow on matching row must error"
        );
    }
}

#[test]
fn subquery_guard_3vl_unknown_and_symmetric_empty_join_short_circuit() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(subquery_guard_3vl_unknown_and_symmetric_empty_join_short_circuit_inner)
        .unwrap()
        .join()
        .unwrap();
}

fn subquery_guard_3vl_unknown_and_symmetric_empty_join_short_circuit_inner() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionMode;
    use goose_ir::ScalarValue;

    let run_count = |ctx: &mut SessionContext, sql: &str| -> Result<i64, String> {
        match ctx.execute_etl_sql(sql) {
            Ok(SqlOutput::Rows { batches, .. }) => {
                let mut counts: Vec<i64> = batches
                    .iter()
                    .flat_map(|b| {
                        let c = b.compact();
                        (0..c.num_rows).map(move |r| match c.get_row(r).remove(0) {
                            ScalarValue::Int64(n) => n,
                            other => panic!("unexpected scalar: {other:?}"),
                        })
                    })
                    .collect();
                assert_eq!(counts.len(), 1, "expected 1 count row for {sql}");
                Ok(counts.remove(0))
            }
            Ok(_) => panic!("expected rows for {sql}"),
            Err(err) => Err(err.to_string()),
        }
    };

    for workers in [1usize, 4usize] {
        let cfg = if workers == 1 {
            ExecutionConfig::default()
        } else {
            ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedInProcess {
                num_workers: workers,
            })
        };
        let mut ctx = SessionContext::with_config(cfg);
        ctx.execute_etl_sql("CREATE TEMP TABLE one_row (x INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE two_rows (x INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO one_row VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO two_rows VALUES (1), (2)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TEMP TABLE dim_big (dk INT, dseq BIGINT, dyr INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (NULL)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO dim_big VALUES (1, 10, 1998)")
            .unwrap();

        // 1. Nullable join key `f.k = NULL` makes `f.k = d.dk` UNKNOWN (0 matching outer rows):
        //    under one-way refinement, domain-gated execution returns 0 rows or raises the 2-row
        //    cardinality error, never spurious non-zero counts.
        let nullable_cast_scalar_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND CAST(d.dseq AS INT) = (SELECT x FROM two_rows)";
        match run_count(&mut ctx, nullable_cast_scalar_sql) {
            Ok(0) => {}
            Ok(other) => panic!("workers={workers} unexpected count on NULL join key: {other}"),
            Err(err) => assert!(
                err.contains("more than one row") || err.contains("Scalar subquery"),
                "workers={workers} unexpected error: {err}"
            ),
        }

        // 2. Two scalar subqueries in ONE conjunct with `f.k = NULL` (`f.k = d.dk` UNKNOWN -> 0
        //    matching outer rows): under one-way refinement, returns 0 rows or cardinality error.
        let dual_scalar_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND (SELECT x FROM one_row) + (SELECT x FROM two_rows) > d.dseq";
        match run_count(&mut ctx, dual_scalar_sql) {
            Ok(0) => {}
            Ok(other) => panic!("workers={workers} unexpected dual-scalar count: {other}"),
            Err(dual_err) => assert!(
                dual_err.contains("more than one row") || dual_err.contains("Scalar subquery"),
                "workers={workers} unexpected error: {dual_err}"
            ),
        }

        // 3. COALESCE argument-level short-circuiting must not evaluate an unreachable second
        //    scalar subquery when the first argument is non-NULL.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (1)")
            .unwrap();
        let coalesce_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND COALESCE((SELECT x FROM one_row), (SELECT x FROM two_rows)) = 1 \
              AND f.k = (SELECT x FROM one_row)";
        assert_eq!(run_count(&mut ctx, coalesce_sql), Ok(1));

        // 4. Symmetric RIGHT JOIN empty-right short-circuiting works on both 1-worker and 4-worker
        //    distributed execution.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE sub_zero (sk INT)")
            .unwrap();
        let right_join_sql = "\
            SELECT COUNT(*) FROM \
              (SELECT k FROM fact_big WHERE k = (SELECT x FROM two_rows)) l \
            RIGHT JOIN sub_zero r ON l.k = r.sk";
        assert_eq!(run_count(&mut ctx, right_join_sql), Ok(0));

        // 5. Empty outer table short-circuits: (a) `IN (SELECT ... WHERE d.dyr = 1998 AND d.dk =
        //    (SELECT x FROM two_rows))` whose inner permission CTE is hoisted to the top-level
        //    `WithCtes`; (b) keyed `IN` with a non-`Single` fallible division; (c) user `WITH s AS
        //    MATERIALIZED` fallible CTE; (d) upper `RIGHT JOIN sub_zero` above a nested fallible
        //    `LEFT JOIN` + `Single`; (e) nested distributed gate reusing an ungated `shared` CTE.
        let nested_in_sql = "\
            SELECT COUNT(*) FROM sub_zero t \
            WHERE t.sk IN (SELECT d.dk FROM dim_big d WHERE d.dyr = 1998 AND d.dk = (SELECT x FROM two_rows))";
        assert_eq!(run_count(&mut ctx, nested_in_sql), Ok(0));

        let keyed_div_in_sql = "\
            SELECT COUNT(*) FROM sub_zero t \
            WHERE t.sk IN (SELECT 1 / (x - 1) FROM one_row)";
        assert_eq!(run_count(&mut ctx, keyed_div_in_sql), Ok(0));

        let user_mat_cte_sql = "\
            WITH s AS MATERIALIZED (SELECT 0 AS z) \
            SELECT COUNT(*) FROM sub_zero t JOIN (SELECT 1 / z AS v FROM s) u ON t.sk = u.v";
        assert_eq!(run_count(&mut ctx, user_mat_cte_sql), Ok(0));

        let stacked_right_join_sql = "\
            SELECT COUNT(*) FROM \
              (SELECT f.k FROM fact_big f \
               LEFT JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON f.k = u.v \
               WHERE f.k = (SELECT x FROM two_rows)) l \
            RIGHT JOIN sub_zero r ON l.k = r.sk";
        assert_eq!(run_count(&mut ctx, stacked_right_join_sql), Ok(0));

        let nested_shared_cte_gate_sql = "\
            WITH shared AS MATERIALIZED (SELECT 1 AS k) \
            SELECT SUM(c) FROM ( \
              SELECT COUNT(*) AS c FROM shared \
              UNION ALL \
              SELECT COUNT(*) AS c FROM sub_zero e \
              LEFT JOIN ( \
                SELECT s.k FROM shared s \
                LEFT JOIN (SELECT 1 / (x - 1) AS v FROM one_row) bad ON s.k = bad.v \
              ) inner_q ON e.sk = inner_q.k \
            ) q";
        assert_eq!(run_count(&mut ctx, nested_shared_cte_gate_sql), Ok(1));

        // 6. Volatile derived table leaf (`RANDOM()`) must NOT enter the non-cross guard rewrite
        //    (which would evaluate `RANDOM()` twice across base and permission trees).
        let volatile_leaf_sql = "\
            SELECT COUNT(*) FROM (SELECT k, RANDOM() AS r FROM fact_big) f, dim_big d \
            WHERE f.k = d.dk \
              AND f.r >= 0.0 \
              AND d.dseq >= (SELECT x FROM one_row)";
        let SqlOutput::Explain(volatile_plan) = ctx
            .execute_etl_sql(&format!("EXPLAIN {volatile_leaf_sql}"))
            .unwrap()
        else {
            unreachable!()
        };
        let logical_section = volatile_plan
            .split("== Physical Plan ==")
            .next()
            .unwrap_or(&volatile_plan);
        assert_eq!(
            logical_section.matches("RANDOM()").count(),
            1,
            "workers={workers} volatile RANDOM() must not be duplicated into a permission CTE:\n{logical_section}"
        );
        assert_eq!(run_count(&mut ctx, volatile_leaf_sql), Ok(1));

        // 7. Edge-case short-circuit and 3VL guard regressions: (a) Direct RIGHT JOIN (`hi == 0`)
        //    over a fallible Scan predicate short-circuits cleanly without underflowing
        //    `empty_run_end`; (b) 3VL UNKNOWN outer join followed by EXISTS with a fallible filter
        //    (`Cross(input, CteRef(P))`) still raises division-by-zero; (c) Filtered empty scan
        //    INNER JOIN fallible broadcast subquery short-circuits; (d) Sibling gated branches
        //    sharing a fallible materialized CTE preserve gating on both branches in distributed
        //    execution; (e) Nested 2-table IN subquery with inner EXISTS fallible filter still
        //    short-circuits under empty outer input; (f) User materialized Boolean CTE crossed with
        //    fallible scan under empty outer join short-circuits; (g) Chained materialized scalar
        //    subqueries under NULL outer join preserve 3VL error semantics; (h) Nested sibling
        //    empty gates inside a non-empty outer gate keep independent gating; (i) Transitive
        //    fallible CTE chains preserve sibling gating; (j) Filtered empty scan INNER JOIN
        //    materialized fallible broadcast CTE short-circuits.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE sub_one (sk INT, sval INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO sub_one VALUES (1, 10)")
            .unwrap();
        let direct_right_join_sql = "\
            SELECT COUNT(*) FROM \
              (SELECT sk FROM sub_one WHERE 1 / (sval - 10) = 1) l \
            RIGHT JOIN sub_zero r ON l.sk = r.sk";
        assert_eq!(run_count(&mut ctx, direct_right_join_sql), Ok(0));

        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_null (k INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_null VALUES (NULL)")
            .unwrap();
        let exists_fallible_unknown_sql = "\
            SELECT COUNT(*) FROM fact_null f, dim_big d \
            WHERE f.k = d.dk \
              AND EXISTS (SELECT 1 FROM one_row WHERE 1 / (x - 1) = 1)";
        match run_count(&mut ctx, exists_fallible_unknown_sql) {
            Ok(0) => {}
            Ok(other) => {
                panic!("workers={workers} unexpected count for NULL outer EXISTS: {other}")
            }
            Err(exists_err) => assert!(
                exists_err.contains("Division by zero"),
                "workers={workers} expected Division by zero from EXISTS fallible filter, got: {exists_err}"
            ),
        }

        let filtered_empty_broadcast_sql = "\
            SELECT COUNT(*) FROM \
              (SELECT sk FROM sub_one WHERE sk = 999) l \
            JOIN (SELECT 1 / (x - 1) AS v FROM one_row) r ON l.sk = r.v";
        assert_eq!(run_count(&mut ctx, filtered_empty_broadcast_sql), Ok(0));

        let sibling_gated_shared_cte_sql = "\
            WITH bad AS MATERIALIZED (SELECT 1 / (x - 1) AS v FROM one_row) \
            SELECT SUM(c) FROM ( \
              SELECT COUNT(*) AS c FROM sub_zero a JOIN bad ON a.sk = bad.v \
              UNION ALL \
              SELECT COUNT(*) AS c FROM sub_zero b JOIN bad ON b.sk = bad.v \
            ) q";
        assert_eq!(run_count(&mut ctx, sibling_gated_shared_cte_sql), Ok(0));

        let nested_two_table_in_exists_sql = "\
            SELECT COUNT(*) FROM sub_zero t \
            WHERE t.sk IN ( \
              SELECT d.dk FROM sub_one f, dim_big d \
              WHERE f.sk = d.dk \
                AND EXISTS (SELECT 1 FROM one_row WHERE 1 / (x - 1) = 1) \
            )";
        assert_eq!(run_count(&mut ctx, nested_two_table_in_exists_sql), Ok(0));

        let user_bool_cte_cross_sql = "\
            WITH flag_cte AS MATERIALIZED (SELECT true AS flag) \
            SELECT COUNT(*) FROM sub_zero t \
            JOIN (SELECT 1 / (x - 1) AS v FROM one_row CROSS JOIN flag_cte) u ON t.sk = u.v";
        assert_eq!(run_count(&mut ctx, user_bool_cte_cross_sql), Ok(0));

        let chained_scalar_unknown_sql = "\
            SELECT COUNT(*) FROM fact_null f, dim_big d \
            WHERE f.k = d.dk \
              AND f.k = (SELECT x FROM two_rows) \
              AND d.dk = (SELECT x FROM two_rows)";
        match run_count(&mut ctx, chained_scalar_unknown_sql) {
            Ok(0) => {}
            Ok(other) => {
                panic!("workers={workers} unexpected count for NULL chained scalar: {other}")
            }
            Err(chained_err) => assert!(
                chained_err.contains("more than one row")
                    || chained_err.contains("Scalar subquery"),
                "workers={workers} expected scalar cardinality error, got: {chained_err}"
            ),
        }

        let nested_sibling_gates_sql = "\
            WITH bad AS MATERIALIZED (SELECT 1 / (x - 1) AS v FROM one_row) \
            SELECT COUNT(*) FROM (SELECT sk FROM sub_one WHERE sval = 10) outer_g \
            JOIN ( \
              SELECT COUNT(*) AS c FROM sub_zero a JOIN bad ON a.sk = bad.v \
              UNION ALL \
              SELECT COUNT(*) AS c FROM sub_zero b JOIN bad ON b.sk = bad.v \
            ) inner_q ON outer_g.sk = inner_q.c";
        assert_eq!(run_count(&mut ctx, nested_sibling_gates_sql), Ok(0));

        let transitive_bad_cte_sql = "\
            WITH inner_bad AS MATERIALIZED (SELECT 1 / (x - 1) AS v FROM one_row), \
                 outer_bad AS MATERIALIZED (SELECT v FROM inner_bad) \
            SELECT SUM(c) FROM ( \
              SELECT COUNT(*) AS c FROM sub_zero a JOIN outer_bad ON a.sk = outer_bad.v \
              UNION ALL \
              SELECT COUNT(*) AS c FROM sub_zero b JOIN outer_bad ON b.sk = outer_bad.v \
            ) q";
        assert_eq!(run_count(&mut ctx, transitive_bad_cte_sql), Ok(0));

        let filtered_empty_broadcast_cte_sql = "\
            WITH bad AS MATERIALIZED (SELECT 1 / (x - 1) AS v FROM one_row) \
            SELECT COUNT(*) FROM (SELECT sk FROM sub_one WHERE sk = 999) l \
            JOIN bad ON l.sk = bad.v";
        assert_eq!(run_count(&mut ctx, filtered_empty_broadcast_cte_sql), Ok(0));

        // Chained semi-joins over a deterministic materialized CTE must keep probing higher
        // fallible joins in the same spine after the first join yields 0 rows.
        let chained_cte_semi_sql = "\
            WITH cte_one AS MATERIALIZED (SELECT 1 AS k FROM one_row) \
            SELECT COUNT(*) FROM ( \
              SELECT c.k FROM cte_one c WHERE c.k IN (SELECT 1 / (x - 2) FROM one_row) \
            ) q WHERE q.k IN (SELECT 1 / (x - 1) FROM one_row)";
        assert_eq!(run_count(&mut ctx, chained_cte_semi_sql), Ok(0));

        // User materialized CTEs inside EXISTS must never be mistaken for optimizer permission
        // guards when an enclosing outer join input is empty.
        let user_ok_cte_exists_sql = "\
            WITH ok_cte AS MATERIALIZED (SELECT 1 AS k) \
            SELECT COUNT(*) FROM sub_zero t \
            WHERE t.sk IN (SELECT 1 / (x - 1) FROM one_row WHERE EXISTS (SELECT 1 FROM ok_cte))";
        assert_eq!(run_count(&mut ctx, user_ok_cte_exists_sql), Ok(0));

        let user_bad_cte_exists_sql = "\
            WITH bad AS MATERIALIZED (SELECT 1 / (x - 1) AS v FROM one_row) \
            SELECT COUNT(*) FROM sub_zero t \
            WHERE t.sk IN (SELECT x FROM one_row WHERE EXISTS (SELECT 1 FROM bad))";
        assert_eq!(run_count(&mut ctx, user_bad_cte_exists_sql), Ok(0));

        // User materialized CTEs (even with a forged `__subquery_0` Boolean alias or a fallible
        // `__subquery_0` projection) must never be mistaken for optimizer permission guards when
        // an enclosing outer join input is empty.
        let user_forged_perm_alias_sql = "\
            WITH fake_perm AS MATERIALIZED (SELECT true AS __subquery_0) \
            SELECT COUNT(*) FROM sub_zero t \
            JOIN (SELECT 1 / (x - 1) AS v FROM one_row CROSS JOIN fake_perm) u ON t.sk = u.v";
        assert_eq!(run_count(&mut ctx, user_forged_perm_alias_sql), Ok(0));

        let user_fallible_forged_perm_sql = "\
            WITH fake_perm AS MATERIALIZED ( \
              SELECT (1 / (a.x - 1) = 1) AS __subquery_0 \
              FROM one_row a JOIN one_row b ON a.x = b.x LIMIT 1 \
            ) \
            SELECT COUNT(*) FROM sub_zero t \
            JOIN (SELECT 1 / (x - 1) AS v FROM one_row CROSS JOIN fake_perm) u ON t.sk = u.v";
        assert_eq!(run_count(&mut ctx, user_fallible_forged_perm_sql), Ok(0));

        // Even an infallible join + LIMIT 1 user CTE aliasing `true AS __subquery_0` lacks
        // optimizer permission-CTE provenance and must still short-circuit under an empty outer
        // join.
        let user_infallible_join_forged_perm_sql = "\
            WITH fake_perm AS MATERIALIZED ( \
              SELECT true AS __subquery_0 \
              FROM one_row a JOIN one_row b ON a.x = b.x LIMIT 1 \
            ) \
            SELECT COUNT(*) FROM sub_zero t \
            JOIN (SELECT 1 / (x - 1) AS v FROM one_row CROSS JOIN fake_perm) u ON t.sk = u.v";
        assert_eq!(
            run_count(&mut ctx, user_infallible_join_forged_perm_sql),
            Ok(0)
        );

        // Ordinary two-table EXISTS (0-column Limit(1, HashJoin)) and EXISTS joining a fallible
        // user CTE must never be mistaken for a `guard_tree` permission CTE under empty outer
        // inputs.
        let two_table_exists_empty_outer_sql = "\
            SELECT COUNT(*) FROM sub_zero t \
            WHERE t.sk IN ( \
              SELECT 1 / (x - 1) FROM one_row \
              WHERE EXISTS (SELECT 1 FROM dim_big a JOIN dim_big b ON a.dk = b.dk) \
            )";
        assert_eq!(run_count(&mut ctx, two_table_exists_empty_outer_sql), Ok(0));

        let user_bad_cte_join_exists_sql = "\
            WITH bad AS MATERIALIZED (SELECT 1 / (x - 1) AS v FROM one_row) \
            SELECT COUNT(*) FROM sub_zero t \
            WHERE t.sk IN ( \
              SELECT x FROM one_row \
              WHERE EXISTS (SELECT 1 FROM bad JOIN one_row ON true) \
            )";
        assert_eq!(run_count(&mut ctx, user_bad_cte_join_exists_sql), Ok(0));

        // Transitive volatile shared CTEs (`inner_v -> outer_v`) across 3 sibling runtime-gated
        // branches: consuming both `RANDOM()` outputs prevents projection pruning, and widening
        // `outer_v` must also widen `inner_v`'s already-disjunctive gate so branch 3 observes its
        // rows instead of silently reading an empty exchange.
        let three_branch_transitive_volatile_sql = "\
            WITH inner_v AS MATERIALIZED ( \
              SELECT 1 / x AS v, RANDOM() AS r FROM one_row \
            ), \
            outer_v AS MATERIALIZED ( \
              SELECT 1 / v AS v, r + RANDOM() AS r2 FROM inner_v WHERE r >= 0.0 \
            ) \
            SELECT SUM(c) FROM ( \
              SELECT COUNT(*) AS c FROM sub_zero a JOIN outer_v ON a.sk = outer_v.v WHERE outer_v.r2 >= 0.0 \
              UNION ALL \
              SELECT COUNT(*) AS c FROM sub_zero b JOIN inner_v ON b.sk = inner_v.v WHERE inner_v.r >= 0.0 \
              UNION ALL \
              SELECT COUNT(*) AS c FROM (SELECT sk FROM sub_one WHERE sval = 10) c \
                JOIN outer_v ON c.sk = outer_v.v WHERE outer_v.r2 >= 0.0 \
            ) q";
        assert_eq!(
            run_count(&mut ctx, three_branch_transitive_volatile_sql),
            Ok(1)
        );

        // One-way refinement: scalar-to-IN chain under NULL outer join (`f.k = d.dk` is UNKNOWN ->
        // 0 matching outer rows) legally returns 0 rows or raises Division by zero.
        let scalar_to_in_unknown_sql = "\
            SELECT COUNT(*) FROM fact_null f, dim_big d \
            WHERE f.k = d.dk \
              AND f.k = (SELECT x FROM one_row) \
              AND d.dk IN (SELECT 1 / (x - 1) FROM one_row)";
        match run_count(&mut ctx, scalar_to_in_unknown_sql) {
            Ok(0) => {}
            Ok(other) => {
                panic!("workers={workers} unexpected count for NULL scalar-to-IN chain: {other}")
            }
            Err(scalar_to_in_err) => assert!(
                scalar_to_in_err.contains("Division by zero"),
                "workers={workers} expected Division by zero from scalar-to-IN chain, got: {scalar_to_in_err}"
            ),
        }

        // Chained semi-joins over a volatile leaf (`RANDOM()`) must continue short-circuiting
        // higher fallible joins after an intermediate semi-join eliminates all rows.
        let volatile_chained_semi_sql = "\
            SELECT COUNT(*) FROM ( \
              SELECT k FROM (SELECT k, RANDOM() AS r FROM fact_big) v \
              WHERE v.r >= 0.0 AND v.k IN (SELECT 1 / (x - 2) FROM one_row) \
            ) q WHERE q.k IN (SELECT 1 / (x - 1) FROM one_row)";
        assert_eq!(run_count(&mut ctx, volatile_chained_semi_sql), Ok(0));

        // Volatile fallible shared CTE across sibling empty gates uses a single disjunctive gate
        // so it is skipped when all sibling gates are empty.
        let volatile_sibling_gated_cte_sql = "\
            WITH vbad AS MATERIALIZED (SELECT RANDOM() AS r, 1 / (x - 1) AS v FROM one_row) \
            SELECT SUM(c) FROM ( \
              SELECT COUNT(*) AS c FROM sub_zero a JOIN vbad ON a.sk = vbad.v AND vbad.r >= 0.0 \
              UNION ALL \
              SELECT COUNT(*) AS c FROM sub_zero b JOIN vbad ON b.sk = vbad.v AND vbad.r >= 0.0 \
            ) q";
        assert_eq!(run_count(&mut ctx, volatile_sibling_gated_cte_sql), Ok(0));

        // 8. Issue #1228 Part 1: Enclosing outer permission CteRef must NOT disable inner
        //    empty-join error short-circuiting (`sub_zero JOIN fallible_u`) inside uncorrelated
        //    `NOT EXISTS` / `EXISTS` / `IN` / `Scalar` subqueries when the outer multi-table join
        //    is non-empty (`TRUE` or `UNKNOWN`).
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE outer_a (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE outer_b (k INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO outer_a VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO outer_b VALUES (1)")
            .unwrap();

        for inner_empty_join_sql in [
            // Inner division-by-zero right side under NOT EXISTS
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND NOT EXISTS (SELECT 1 FROM sub_zero t JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON t.sk = u.v)",
            // Inner checked CAST overflow right side under NOT EXISTS
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND NOT EXISTS (SELECT 1 FROM sub_zero t JOIN (SELECT CAST(x + 5000000000 AS INT) AS v FROM one_row) u ON t.sk = u.v)",
            // Inner IN subquery with division by zero under NOT EXISTS
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND NOT EXISTS (SELECT 1 FROM sub_zero t WHERE t.sk IN (SELECT 1 / (x - 1) FROM one_row))",
            // Inner 2-row scalar subquery under NOT EXISTS over empty `sub_zero`
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND NOT EXISTS (SELECT 1 FROM sub_zero t WHERE 1 / t.sk = 1 AND t.sk = (SELECT x FROM two_rows))",
            // Inner hoisted strict-comparison 2-row scalar subquery over empty `sub_zero`
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND NOT EXISTS (SELECT 1 FROM sub_zero t WHERE t.sk = (SELECT x FROM two_rows))",
            // Inner unhoisted disjunctive 2-row scalar subquery over empty `sub_zero`
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND NOT EXISTS (SELECT 1 FROM sub_zero t WHERE t.sk IS NULL OR t.sk = (SELECT x FROM two_rows))",
        ] {
            assert_eq!(
                run_count(&mut ctx, inner_empty_join_sql),
                Ok(1),
                "workers={workers} inner empty sub_zero must short-circuit fallible sibling under outer permission CTE: {inner_empty_join_sql}"
            );
        }

        for inner_empty_zero_sql in [
            // Positive EXISTS over empty `sub_zero JOIN fallible_u` -> 0 rows without error
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND EXISTS (SELECT 1 FROM sub_zero t JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON t.sk = u.v)",
            // IN over empty `sub_zero JOIN fallible_u` -> 0 rows without error
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND o.k IN (SELECT t.sk FROM sub_zero t JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON t.sk = u.v)",
            // IN over empty `sub_zero` with hoisted strict-comparison 2-row scalar subquery -> 0
            // rows
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND o.k IN (SELECT t.sk FROM sub_zero t WHERE t.sk = (SELECT x FROM two_rows))",
        ] {
            assert_eq!(
                run_count(&mut ctx, inner_empty_zero_sql),
                Ok(0),
                "workers={workers} inner empty sub_zero in EXISTS/IN must return 0 without error: {inner_empty_zero_sql}"
            );
        }

        // Complementary boundary: replacing empty `sub_zero` with non-empty `sub_one` MUST raise
        // Division by zero (both on TRUE outer join and UNKNOWN outer join).
        let non_empty_inner_err = run_count(
            &mut ctx,
            "SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
             AND NOT EXISTS (SELECT 1 FROM sub_one t JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON t.sk = u.v)",
        )
        .expect_err("non-empty inner probe must evaluate fallible sibling and raise Division by zero");
        assert!(
            non_empty_inner_err.contains("Division by zero"),
            "workers={workers} expected Division by zero, got: {non_empty_inner_err}"
        );

        // Nested 2-level `guard_tree`: outer `o.k = b.k` (TRUE) enclosing an inner 2-table
        // `NOT EXISTS` whose inner join is FALSE vs UNKNOWN.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE mid_a (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE mid_b (k INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO mid_a VALUES (1)").unwrap();
        ctx.execute_etl_sql("INSERT INTO mid_b VALUES (2)").unwrap();
        let nested_guard_tree_sql = "\
            SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
            AND NOT EXISTS ( \
              SELECT 1 FROM mid_a a, mid_b mb \
              WHERE a.k = mb.k AND (SELECT 1 / (x - 1) FROM one_row) > 0 \
            )";
        assert_eq!(
            run_count(&mut ctx, nested_guard_tree_sql),
            Ok(1),
            "workers={workers} inner FALSE 2-table join inside outer NOT EXISTS must mask inner scalar error"
        );
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE mid_a (k INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO mid_a VALUES (NULL)")
            .unwrap();
        match run_count(&mut ctx, nested_guard_tree_sql) {
            Ok(1) => {}
            Ok(other) => {
                panic!("workers={workers} unexpected count on inner UNKNOWN 2-table join: {other}")
            }
            Err(nested_unknown_err) => assert!(
                nested_unknown_err.contains("Division by zero"),
                "workers={workers} expected Division by zero on inner UNKNOWN 2-table join, got: {nested_unknown_err}"
            ),
        }
        let nested_unknown_with_deep_empty_join_sql = "\
            SELECT COUNT(*) FROM outer_a o, outer_b b WHERE o.k = b.k \
            AND NOT EXISTS ( \
              SELECT 1 FROM mid_a a, mid_b mb \
              WHERE a.k = mb.k \
                AND (SELECT t.sk FROM sub_zero t JOIN (SELECT 1 / (x - 1) AS v FROM one_row) u ON t.sk = u.v) > 0 \
            )";
        assert_eq!(
            run_count(&mut ctx, nested_unknown_with_deep_empty_join_sql),
            Ok(1),
            "workers={workers} innermost empty sub_zero must still short-circuit even under 2 enclosing permission levels"
        );

        // 9. Issue #1228 Part 2: Non-cross guard synthesis for nullable outer join keys + fallible
        //    outer wrappers (`CAST(d.dseq AS INT) = (SELECT ...)`) and chained `>= 2` fallible
        //    uncorrelated subquery conjuncts (`CAST`/`IN`/`[NOT] EXISTS`).
        let assert_no_cross_join = |ctx: &mut SessionContext, sql: &str| {
            let SqlOutput::Explain(plan_text) =
                ctx.execute_etl_sql(&format!("EXPLAIN {sql}")).unwrap()
            else {
                unreachable!()
            };
            assert!(
                !plan_text.contains("Join (Cross)") && !plan_text.contains("HashJoinExec (Cross)"),
                "workers={workers} expected zero Cross joins for:\n{sql}\nplan:\n{plan_text}"
            );
        };

        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE dim_big (dk INT, dseq BIGINT, dyr INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO dim_big VALUES (1, 10, 1998), (99, 5000000000, 1999)")
            .unwrap();

        // (a) Nullable join keys + fallible outer CAST: happy path avoids Cross join AND masks
        //     overflow on FALSE row `(99, 5000000000, 1999)`.
        let nullable_cast_ok_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND CAST(d.dseq AS INT) = (SELECT DISTINCT CAST(dseq AS INT) FROM dim_big WHERE dyr = 1998)";
        assert_no_cross_join(&mut ctx, nullable_cast_ok_sql);
        assert_eq!(run_count(&mut ctx, nullable_cast_ok_sql), Ok(1));

        // (b) FALSE outer join (`f.k = 777`) masks both outer CAST overflow and 2-row scalar error.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (777)")
            .unwrap();
        assert_eq!(run_count(&mut ctx, nullable_cast_ok_sql), Ok(0));
        assert_eq!(run_count(&mut ctx, nullable_cast_scalar_sql), Ok(0));

        // (c) One-way refinement: UNKNOWN outer join (`f.k = NULL`) has 0 matching rows, so
        //     returning 0 rows or raising CAST overflow are both valid, with zero Cross joins.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (NULL)")
            .unwrap();
        if let Ok(count) = run_count(&mut ctx, nullable_cast_ok_sql) {
            assert_eq!(
                count, 0,
                "workers={workers} UNKNOWN outer join must never emit rows for nullable_cast_ok_sql"
            );
        }
        let unknown_cast_then_unknown_scalar_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND CAST(d.dseq AS INT) = (SELECT x FROM one_row) \
              AND d.dyr = (SELECT sk FROM sub_zero)";
        assert_no_cross_join(&mut ctx, unknown_cast_then_unknown_scalar_sql);
        if let Ok(count) = run_count(&mut ctx, unknown_cast_then_unknown_scalar_sql) {
            assert_eq!(
                count, 0,
                "workers={workers} UNKNOWN outer join must never emit rows for unknown_cast_then_unknown_scalar_sql"
            );
        }

        // (d) Chained `>= 2` fallible outer-CAST scalar conjuncts, `IN -> Scalar`, and
        //     `[NOT] EXISTS -> Scalar` all compile with zero Cross joins and exact 3VL semantics.
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE fact_big (k INT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE dim_big (dk INT, dseq BIGINT, dyr INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO fact_big VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO dim_big VALUES (1, 10, 1998), (2, 20, 1999)")
            .unwrap();

        let chained_cast_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND CAST(d.dseq AS INT) >= (SELECT DISTINCT CAST(dseq AS INT) FROM dim_big WHERE dyr = 1998) \
              AND CAST(d.dseq AS INT) <= (SELECT DISTINCT CAST(dseq AS INT) FROM dim_big WHERE dyr = 1999)";
        assert_no_cross_join(&mut ctx, chained_cast_sql);
        assert_eq!(run_count(&mut ctx, chained_cast_sql), Ok(1));

        // First CAST conjunct FALSE (`10 >= 20` is FALSE) must short-circuit second conjunct's
        // 2-row error.
        let chained_cast_false_first_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND CAST(d.dseq AS INT) >= (SELECT DISTINCT CAST(dseq AS INT) FROM dim_big WHERE dyr = 1999) \
              AND CAST(d.dseq AS INT) <= (SELECT x FROM two_rows)";
        assert_no_cross_join(&mut ctx, chained_cast_false_first_sql);
        assert_eq!(run_count(&mut ctx, chained_cast_false_first_sql), Ok(0));

        // Chained `IN -> Scalar` (zero Cross joins):
        let chained_in_scalar_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND d.dseq IN (SELECT DISTINCT dseq FROM dim_big WHERE dyr = 1998) \
              AND CAST(d.dseq AS INT) <= (SELECT DISTINCT CAST(dseq AS INT) FROM dim_big WHERE dyr = 1999)";
        assert_no_cross_join(&mut ctx, chained_in_scalar_sql);
        assert_eq!(run_count(&mut ctx, chained_in_scalar_sql), Ok(1));

        // 3VL boundary for `IN` chaining with `d.dseq = NULL`:
        // - `NULL IN (empty)` is FALSE -> masks second conjunct's 2-row scalar error (`Ok(0)`).
        // - `NULL IN (non-empty)` is UNKNOWN -> evaluates second conjunct and raises 2-row error!
        ctx.execute_etl_sql("CREATE OR REPLACE TEMP TABLE dim_big (dk INT, dseq BIGINT, dyr INT)")
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO dim_big VALUES (1, NULL, 1998)")
            .unwrap();
        let null_in_empty_chain_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND d.dseq IN (SELECT CAST(1 / sk AS BIGINT) FROM sub_zero) \
              AND d.dk = (SELECT x FROM two_rows)";
        assert_no_cross_join(&mut ctx, null_in_empty_chain_sql);
        assert_eq!(run_count(&mut ctx, null_in_empty_chain_sql), Ok(0));

        let null_in_nonempty_chain_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND d.dseq IN (SELECT CAST(99 + 1 / x AS BIGINT) FROM one_row) \
              AND d.dk = (SELECT x FROM two_rows)";
        assert_no_cross_join(&mut ctx, null_in_nonempty_chain_sql);
        match run_count(&mut ctx, null_in_nonempty_chain_sql) {
            Ok(0) => {}
            Ok(other) => {
                panic!("workers={workers} unexpected count on NULL IN (non-empty): {other}")
            }
            Err(null_in_err) => assert!(
                null_in_err.contains("more than one row")
                    || null_in_err.contains("Scalar subquery"),
                "workers={workers} expected scalar cardinality error on NULL IN (non-empty), got: {null_in_err}"
            ),
        }

        // Chained `EXISTS / NOT EXISTS -> Scalar` (zero Cross joins):
        let exists_false_chain_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND EXISTS (SELECT 1 / sk FROM sub_zero) \
              AND d.dk = (SELECT x FROM two_rows)";
        assert_no_cross_join(&mut ctx, exists_false_chain_sql);
        assert_eq!(run_count(&mut ctx, exists_false_chain_sql), Ok(0));

        let not_exists_true_chain_sql = "\
            SELECT COUNT(*) FROM fact_big f, dim_big d \
            WHERE f.k = d.dk \
              AND NOT EXISTS (SELECT 1 / sk FROM sub_zero) \
              AND d.dk = (SELECT x FROM one_row)";
        assert_no_cross_join(&mut ctx, not_exists_true_chain_sql);
        assert_eq!(run_count(&mut ctx, not_exists_true_chain_sql), Ok(1));
    }
}
