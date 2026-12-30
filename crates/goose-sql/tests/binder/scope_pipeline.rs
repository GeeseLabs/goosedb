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

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_ir::LogicalPlan;
use goose_sql::RemoteRewriteContext;
use goose_sql::SqlBinder;
use goose_sql::StatementSource;
use goose_sql::StatementSources;
use goose_sql::prepare_remote_sql;
use goose_sql::statement_sources;
use goose_sql::validate_read_only_sql;

use super::support;

fn bind_plan(sql: &str) -> LogicalPlan {
    support::bind(sql)
}

fn bind_err(sql: &str) -> String {
    let cat = support::catalog();
    let mut binder = SqlBinder::new(&cat);
    binder
        .sql_to_statement(sql)
        .expect_err(&format!("expected bind error for `{sql}`"))
        .message
        .clone()
}

fn names(plan: &LogicalPlan) -> Vec<String> {
    plan.schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect()
}

#[test]
fn from_first_group_by_projects_keys_and_preserves_group_by_all() {
    assert_eq!(names(&bind_plan("FROM t GROUP BY a")), ["a"]);
    assert_eq!(names(&bind_plan("FROM t GROUP BY a, b")), ["a", "b"]);
    assert_eq!(names(&bind_plan("FROM t GROUP BY ALL")), ["a", "b", "c"]);
    assert_eq!(
        names(&bind_plan(
            "FROM t WHERE a > 0 GROUP BY b HAVING COUNT(*) > 1"
        )),
        ["b"]
    );
    assert_eq!(
        names(&bind_plan("FROM t GROUP BY a UNION FROM w GROUP BY a")),
        ["a"]
    );
    let err = bind_err("FROM t GROUP BY ()");
    assert!(
        err.contains("GROUP BY without grouping keys"),
        "unexpected error: {err}"
    );
}

#[test]
fn scope_pipeline_top_to_bottom_scoping_and_qualifier_preservation() {
    // Top-to-bottom scope: WHERE sees aliases introduced by preceding SELECT.
    let p = bind_plan("FROM t SELECT a + 1 AS x WHERE x > 10");
    assert_eq!(names(&p), ["x"]);

    // Columns dropped by preceding SELECT give an actionable error hint.
    let err_where = bind_err("FROM t SELECT a WHERE b = 'hi'");
    assert!(
        err_where.contains("dropped by the preceding SELECT"),
        "expected dropped-column hint, got: {err_where}"
    );
    let err_order = bind_err("FROM t SELECT a ORDER BY c");
    assert!(
        err_order.contains("dropped by the preceding SELECT"),
        "expected dropped-column hint on ORDER BY, got: {err_order}"
    );

    // Row-preserving stages (WHERE, ORDER BY, LIMIT, SAMPLE, DISTINCT ON, WINDOW) keep qualifiers.
    let qualified = bind_plan(
        "FROM t AS x
         WHERE x.a > 1
         SAMPLE 50 PERCENT SEED (7)
         DISTINCT ON x.a BY x.c DESC
         GROUP BY x.b WITHIN GROUP ORDER BY x.a WINDOW row_number() AS rn
         WHERE rn = 1
         ORDER BY x.a
         LIMIT 5
         LEFT JOIN u AS y ON x.a = y.k
         SELECT x.a, y.d, rn",
    );
    assert_eq!(names(&qualified), ["a", "d", "rn"]);

    // Mid-pipeline USING join strips qualified_only duplicates at pipeline exit and schema stages,
    // while ORDER BY resolves ordinals against visible columns and still allows qualified names.
    let using_join = bind_plan("FROM t JOIN w USING (a)");
    assert_eq!(names(&using_join), ["a", "b", "c", "b", "e"]);
    let using_where = bind_plan("FROM t JOIN w USING (a) WHERE t.a > 1");
    assert_eq!(names(&using_where), ["a", "b", "c", "b", "e"]);
    let using_ord = bind_plan("FROM t JOIN w USING (a) ORDER BY 2");
    assert_eq!(names(&using_ord), ["a", "b", "c", "b", "e"]);
    let visible_second_id = using_ord.schema().fields[1].id;
    let LogicalPlan::Project { input, .. } = &using_ord else {
        panic!("expected Project materializing visible USING columns: {using_ord:?}");
    };
    let LogicalPlan::Sort { exprs, .. } = input.as_ref() else {
        panic!("expected Sort below Project: {input:?}");
    };
    assert!(
        matches!(exprs[0].expr, goose_ir::Expr::Column { id, .. } if id == visible_second_id),
        "ORDER BY 2 must reference visible column #2 (b), got: {:?}",
        exprs[0].expr
    );
    let using_qual_order = bind_plan("FROM t JOIN w USING (a) ORDER BY t.a");
    assert_eq!(names(&using_qual_order), ["a", "b", "c", "b", "e"]);
    let using_order_all_where = bind_plan("FROM t JOIN w USING (a) ORDER BY ALL WHERE t.a > 1");
    assert_eq!(names(&using_order_all_where), ["a", "b", "c", "b", "e"]);
    let using_ord_oob = bind_err("FROM t JOIN w USING (a) ORDER BY 6");
    assert!(
        using_ord_oob.contains("outside the SELECT list"),
        "expected out-of-range error for ORDER BY 6 on 5 visible columns, got: {using_ord_oob}"
    );
}

#[test]
fn scope_aggregate_window_positional_and_negative_checks() {
    // GROUP BY alias + 0-arg COUNT() + COUNT_DISTINCT + post-agg WHERE.
    let agg = bind_plan(
        "FROM t
         GROUP BY a + 1 AS bucket, b
         WITHIN GROUP ORDER BY c DESC
         AGGREGATE count() AS n, count_distinct(c) AS uniq, array_agg(c) AS vals
         WHERE n >= 2",
    );
    assert_eq!(names(&agg), ["bucket", "b", "n", "uniq", "vals"]);

    // Ungrouped AGGREGATE and SUMMARIZE chaining.
    assert_eq!(
        names(&bind_plan("FROM t AGGREGATE count() AS n, sum(c) AS total")),
        ["n", "total"]
    );
    assert_eq!(
        names(&bind_plan(
            "FROM t WHERE a > 1 SUMMARIZE WHERE null_percentage > 0 SELECT column_name, count"
        )),
        ["column_name", "count"]
    );

    // Positional $0/$1 inside pipeline without bound params; standard SQL $0 still rejected.
    assert_eq!(
        names(&bind_plan(
            "VALUES (1, 'a'), (2, 'b') SELECT $0 AS id, $1 AS label WHERE id > 1 ORDER BY $0"
        )),
        ["id", "label"]
    );
    assert!(bind_err("VALUES (1, 'a') SELECT $2").contains("out of range"));
    assert!(bind_err("SELECT $0").contains("Unsupported SQL literal"));
    assert!(
        bind_err("FROM t WHERE a IN (SELECT $0)").contains("Unsupported SQL literal"),
        "standard SQL subquery inside pipeline must not treat $0 as positional column"
    );
    // Bound query parameters still win over positional columns when supplied.
    let cat = support::catalog();
    let p1 = goose_ir::ScalarValue::Int64(42);
    let params = std::collections::HashMap::from([("1", &p1)]);
    let mut param_binder = SqlBinder::new(&cat).with_params(&params);
    assert!(
        param_binder
            .sql_to_statement("FROM t WHERE a = $1 SELECT a")
            .is_ok()
    );
    // Post-SELECT qualifier erasure matches ScopeQL spec.
    assert!(bind_err("FROM t AS x SELECT x.a ORDER BY x.a").contains("Column 'x.a' not found"));

    // Negative semantic checks.
    for (sql, needle) in [
        (
            "FROM t SELECT count()",
            "Aggregate functions are not allowed in pipeline SELECT",
        ),
        (
            "FROM t WINDOW *",
            "Wildcards are not allowed in pipeline WINDOW",
        ),
        (
            "FROM t GROUP BY b WITHIN GROUP ORDER BY missing_col AGGREGATE count() AS n",
            "Column 'missing_col' not found",
        ),
        (
            "FROM t AGGREGATE count_distinct(*)",
            "COUNT_DISTINCT expects one argument",
        ),
        (
            "FROM t AGGREGATE count_distinct()",
            "COUNT_DISTINCT expects one argument",
        ),
        (
            "FROM t AGGREGATE count(DISTINCT)",
            "COUNT(DISTINCT ...) expects one argument",
        ),
        (
            "FROM t AGGREGATE a",
            "must appear in GROUP BY or be used in an aggregate function",
        ),
    ] {
        let err = bind_err(sql);
        assert!(
            err.contains(needle),
            "`{sql}`: expected `{needle}`, got `{err}`"
        );
    }
}

#[test]
fn dependencies_remote_rewrite_and_read_only_guardrails_cover_scope_pipelines() {
    let sql = "WITH c AS (FROM t WHERE a > 1)
               FROM c
               LEFT JOIN u ON c.a = u.a
               UNION ALL (FROM v WHERE x > 0)";
    let deps = statement_sources(sql).unwrap();
    assert!(deps.read_only);
    let tables: Vec<&str> = deps
        .sources
        .iter()
        .filter_map(|s| match s {
            StatementSource::Table(parts) => Some(parts.last().unwrap().as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(tables, ["t", "u", "v"]);

    // Postfix INSERT INTO is detected as non-read-only and records both target and source.
    let ins_sql = "FROM t WHERE a > 1 INSERT INTO dst";
    let ins_deps = statement_sources(ins_sql).unwrap();
    assert!(!ins_deps.read_only);
    assert!(validate_read_only_sql(ins_sql).is_err());

    // prepare_remote_sql qualifies unqualified tables and expands remote views in pipelines.
    let known = BTreeSet::from(["lake".to_owned()]);
    let session = BTreeSet::new();
    let views = BTreeMap::from([(
        "v_t".to_owned(),
        "FROM lake.sales.raw WHERE a > 0".to_owned(),
    )]);
    let ctx = RemoteRewriteContext {
        default_db: Some("lake.sales"),
        known_catalogs: &known,
        session_tables: &session,
        remote_views: &views,
    };
    let prepared = prepare_remote_sql("FROM v_t LEFT JOIN u ON v_t.a = u.a", &ctx).unwrap();
    assert!(prepared.default_db_applied);
    assert!(
        prepared
            .sql
            .contains("(FROM lake.sales.raw WHERE a > 0) AS \"v_t\""),
        "{}",
        prepared.sql
    );
    assert!(
        prepared.sql.contains("\"lake\".\"sales\".u"),
        "{}",
        prepared.sql
    );

    // Workspace view check accepts read-only pipelines and rejects local paths inside pipelines.
    assert!(StatementSources::for_view("FROM t WHERE a > 1 SELECT a", |_| true).is_ok());
    let local_err = bind_err("CREATE VIEW v AS FROM 'local.parquet' WHERE a > 1");
    assert!(
        local_err.contains("CREATE VIEW cannot access local paths"),
        "{local_err}"
    );
}

#[test]
fn deep_pipeline_pivot_unpivot_lateral_unnest_and_correlation_composition() {
    // 1. PIVOT -> UNPIVOT nested inside composable FROM pipelines + LATERAL UNNEST + correlated
    //    EXISTS and correlated scalar FROM-pipeline subquery.
    let composed_sql = "FROM (
            FROM (FROM t WHERE a > 0 SELECT a, b, CAST(c AS BIGINT) AS c64)
            PIVOT (SUM(c64) FOR b IN ('x' AS px, 'y' AS py))
        )
        UNPIVOT INCLUDE NULLS (metric_val FOR metric_name IN (px, py)) AS up
        LEFT JOIN LATERAL UNNEST(ARRAY[up.metric_val, up.a]) WITH ORDINALITY AS u(elem, ord) ON TRUE
        WHERE EXISTS (
            FROM w
            WHERE w.a = up.a AND w.e = TRUE
        )
        SELECT
            up.a,
            up.metric_name,
            CAST(u.elem AS BIGINT) AS elem,
            u.ord,
            (FROM v WHERE v.x = CAST(u.ord AS INT) AGGREGATE count() AS cnt) AS match_cnt
        WHERE elem IS NOT NULL
        GROUP BY a, metric_name
        AGGREGATE sum(elem) AS total_elem, max(match_cnt) AS max_matches
        ORDER BY a, metric_name";
    let composed = bind_plan(composed_sql);
    assert_eq!(
        names(&composed),
        ["a", "metric_name", "total_elem", "max_matches"]
    );

    // 2. LATERAL derived pipeline wrapped by postfix PIVOT and UNPIVOT binds outer columns cleanly.
    let lateral_pivot = bind_plan(
        "FROM t
         LEFT JOIN LATERAL (FROM u WHERE u.k = t.a SELECT b, d)
             PIVOT (SUM(d) FOR b IN ('north' AS n, 'south' AS s)) AS lp
         ON TRUE
         SELECT t.a, lp.n, lp.s
         ORDER BY a",
    );
    assert_eq!(names(&lateral_pivot), ["a", "n", "s"]);

    let lateral_unpivot = bind_plan(
        "SELECT t.a, lu.slot, lu.val
         FROM t,
              LATERAL (FROM u WHERE u.k = t.a SELECT d, d * 2.0 AS d2)
                  UNPIVOT (val FOR slot IN (d, d2)) AS lu
         ORDER BY t.a, lu.slot",
    );
    assert_eq!(names(&lateral_unpivot), ["a", "slot", "val"]);

    // 3. Negative guards: RIGHT JOIN LATERAL + PIVOT and dynamic PIVOT IN (ANY) with outer ref.
    let right_lat_err = bind_err(
        "FROM t
         RIGHT JOIN LATERAL (FROM u WHERE u.k = t.a SELECT b, d)
             PIVOT (SUM(d) FOR b IN ('north' AS n)) AS lp
         ON TRUE",
    );
    assert!(
        right_lat_err.contains("LATERAL requires a CROSS, INNER, or LEFT join"),
        "unexpected error: {right_lat_err}"
    );

    let dyn_corr_err = bind_err(
        "FROM t
         LEFT JOIN LATERAL (FROM u WHERE u.k = t.a SELECT b, d)
             PIVOT (SUM(d) FOR b IN (ANY)) AS lp
         ON TRUE",
    );
    assert!(
        dyn_corr_err.contains("Dynamic PIVOT cannot reference outer correlated columns"),
        "unexpected error: {dyn_corr_err}"
    );

    // 4. Dependency extraction and remote table qualification across nested pipeline PIVOT/UNPIVOT.
    let deps = statement_sources(composed_sql).unwrap();
    assert!(deps.read_only);
    assert!(StatementSources::for_view(composed_sql, |_| true).is_ok());
    let dep_tables: BTreeSet<&str> = deps
        .sources
        .iter()
        .filter_map(|s| match s {
            StatementSource::Table(parts) => Some(parts.last().unwrap().as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(dep_tables, BTreeSet::from(["t", "v", "w"]));

    let known = BTreeSet::from(["lake".to_owned()]);
    let session = BTreeSet::new();
    let views = BTreeMap::new();
    let ctx = RemoteRewriteContext {
        default_db: Some("lake.analytics"),
        known_catalogs: &known,
        session_tables: &session,
        remote_views: &views,
    };
    let rewritten = prepare_remote_sql(composed_sql, &ctx).unwrap();
    assert!(rewritten.default_db_applied);
    for tbl in ["t", "w", "v"] {
        assert!(
            rewritten
                .sql
                .contains(&format!("\"lake\".\"analytics\".{tbl}")),
            "missing qualified `{tbl}` in:\n{}",
            rewritten.sql
        );
    }
}

#[test]
fn using_natural_join_and_unpivot_use_exact_common_type() {
    // Int64 + Float64 in USING / NATURAL JOIN preserves exact ON comparison while projecting
    // a merged Float64 display column; SEMI / ANTI joins keep the left BIGINT column unchanged.
    let using_float = bind_plan(
        "SELECT k FROM (VALUES (9007199254740993::BIGINT)) l(k)
         JOIN (VALUES (9007199254740993.0::DOUBLE)) r(k) USING (k)",
    );
    assert_eq!(
        using_float.schema().field(0).data_type,
        goose_ir::DataType::Float64
    );

    let semi_float = bind_plan(
        "SELECT k FROM (VALUES (9007199254740993::BIGINT)) l(k)
         SEMI JOIN (VALUES (9007199254740993.0::DOUBLE)) r(k) USING (k)",
    );
    assert_eq!(
        semi_float.schema().field(0).data_type,
        goose_ir::DataType::Int64
    );

    // Incompatible USING types still fail with canonical common_type error.
    let using_str_err = bind_err(
        "SELECT k FROM (VALUES (1::BIGINT)) l(k)
         JOIN (VALUES ('x'::VARCHAR)) r(k) USING (k)",
    );
    assert!(
        using_str_err.contains("Incompatible types in USING column 'k'"),
        "expected common_type rejection for USING(Int64, Utf8), got: {using_str_err}"
    );

    // Int64 + Decimal(10, 2) widens losslessly to Decimal(21, 2) in USING.
    let using_dec = bind_plan(
        "SELECT k FROM (VALUES (9007199254740993::BIGINT)) l(k)
         JOIN (VALUES (1.25::DECIMAL(10, 2))) r(k) USING (k)",
    );
    assert_eq!(
        using_dec.schema().field(0).data_type,
        goose_ir::DataType::Decimal(21, 2)
    );

    // UNPIVOT also uses common_type: rejects lossy Int64+Float64 and incompatible Int64+Utf8,
    // while widening Int64+Decimal(10, 2) losslessly to Decimal(21, 2).
    let unpivot_float_err = bind_err(
        "SELECT * FROM (SELECT 9007199254740993::BIGINT AS a, 1.5::DOUBLE AS b) s
         UNPIVOT (val FOR col IN (a, b))",
    );
    assert!(
        unpivot_float_err.contains("Incompatible types in UNPIVOT"),
        "expected common_type rejection for UNPIVOT(Int64, Float64), got: {unpivot_float_err}"
    );

    let unpivot_str_err = bind_err(
        "SELECT * FROM (SELECT 1::BIGINT AS a, 'x'::VARCHAR AS b) s
         UNPIVOT (val FOR col IN (a, b))",
    );
    assert!(
        unpivot_str_err.contains("Incompatible types in UNPIVOT"),
        "expected common_type rejection for UNPIVOT(Int64, Utf8), got: {unpivot_str_err}"
    );

    let unpivot_dec = bind_plan(
        "SELECT * FROM (SELECT 9007199254740993::BIGINT AS a, 1.25::DECIMAL(10, 2) AS b) s
         UNPIVOT (val FOR col IN (a, b))",
    );
    assert_eq!(
        unpivot_dec.schema().field(1).data_type,
        goose_ir::DataType::Decimal(21, 2)
    );

    // Explicit cast literal (`1::BIGINT`) preserves BIGINT in UNPIVOT instead of narrowing to INT.
    let unpivot_explicit_bigint = bind_plan(
        "SELECT * FROM (SELECT 1::INT AS a) s
         UNPIVOT (val FOR col IN (a, 1::BIGINT AS b))",
    );
    assert_eq!(
        unpivot_explicit_bigint.schema().field(1).data_type,
        goose_ir::DataType::Int64
    );
}
