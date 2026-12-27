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

use goose_parser::ast::JoinOperator;
use goose_parser::ast::Query;
use goose_parser::ast::QueryModifiers;
use goose_parser::ast::ScopeClause;
use goose_parser::ast::ScopeGroupBy;
use goose_parser::ast::SetExpr;
use goose_parser::ast::Statement;
use goose_parser::parse;

fn parse_query(sql: &str) -> Query {
    match parse(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e:?}")) {
        Statement::Query(q) => *q,
        other => panic!("expected Query for `{sql}`, got {other:?}"),
    }
}

#[test]
fn from_first_insert_and_postfix_insert_parse_cleanly() {
    let stmt = parse("INSERT INTO dst (FROM src WHERE a > 1 SELECT a, b)").unwrap();
    let Statement::Insert {
        table,
        columns,
        source,
        ..
    } = stmt
    else {
        panic!("expected Insert");
    };
    assert_eq!(table.0[0].value, "dst");
    assert!(columns.is_empty());
    assert!(matches!(source.body.as_ref(), SetExpr::Query(_)));

    // Quoted "from" remains a valid column name in an INSERT column list.
    let quoted_col = parse("INSERT INTO dst (\"from\") VALUES (1)").unwrap();
    let Statement::Insert { columns, .. } = quoted_col else {
        panic!("expected Insert");
    };
    assert_eq!(columns.len(), 1);
    assert_eq!(columns[0].0[0].value, "from");

    // Trailing ScopeQL INSERT INTO works from FROM, VALUES, and SELECT.
    for sql in [
        "FROM src WHERE a > 1 INSERT INTO dst",
        "FROM src SELECT a, b INSERT INTO dst (x, y)",
        "VALUES (1, 'a'), (2, 'b') INSERT INTO dst",
        "SELECT 1, 'a' INSERT INTO dst",
    ] {
        let stmt = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert!(matches!(stmt, Statement::Insert { .. }), "{sql}");
    }

    let explain = parse("EXPLAIN FROM src WHERE a > 1 INSERT INTO dst").unwrap();
    assert!(matches!(
        explain,
        Statement::Explain { statement, .. } if matches!(statement.as_ref(), Statement::Insert { .. })
    ));
}

#[test]
fn scope_clauses_compose_freely_in_any_order() {
    let q = parse_query(
        "FROM app_events
         WHERE time >= '2026-10-01'::timestamp
         GROUP BY service
         AGGREGATE count() AS events, count_distinct(user_id) AS users
         WHERE events >= 10
         ORDER BY events DESC
         LIMIT 20",
    );
    let SetExpr::ScopePipeline { clauses, .. } = q.body.as_ref() else {
        panic!("expected ScopePipeline, got {:?}", q.body);
    };
    assert_eq!(clauses.len(), 5);
    assert!(matches!(clauses[0], ScopeClause::Where { .. }));
    assert!(matches!(clauses[1], ScopeClause::Aggregate { .. }));
    assert!(matches!(clauses[2], ScopeClause::Where { .. }));
    assert!(matches!(clauses[3], ScopeClause::OrderBy { .. }));
    assert!(matches!(clauses[4], ScopeClause::Limit { .. }));

    // Repeatable clauses in arbitrary order (LIMIT -> WHERE -> SELECT -> LIMIT -> SELECT).
    let repeated = parse_query(
        "FROM t WHERE a > 0 ORDER BY a LIMIT 10 WHERE b > 1 SELECT a, b LIMIT 5 SELECT a",
    );
    let SetExpr::ScopePipeline { clauses, .. } = repeated.body.as_ref() else {
        panic!("expected ScopePipeline");
    };
    assert_eq!(clauses.len(), 7);

    // Every pipeline operator parses cleanly in isolation and composition.
    for sql in [
        "FROM t GROUP BY a + 1 AS bucket AGGREGATE count() AS n",
        "FROM t GROUP BY k WITHIN GROUP ORDER BY ts AGGREGATE array_agg(v) AS vals",
        "FROM t WITHIN GROUP ORDER BY ts AGGREGATE array_agg(v) AS vals",
        "FROM t AGGREGATE count() AS n",
        "FROM t GROUP BY k WITHIN GROUP ORDER BY ts DESC WINDOW row_number() AS rn, lag(v) AS prev WHERE rn = 1",
        "FROM t WITHIN GROUP ORDER BY ts WINDOW row_number() AS rn",
        "FROM t WINDOW count() AS total",
        "FROM t GROUP BY a, b",
        "FROM t GROUP BY ALL",
        "FROM t GROUP BY ROLLUP(a, b) AGGREGATE sum(v) AS total",
        "FROM t DISTINCT",
        "FROM t DISTINCT ORDER BY a",
        "FROM t ALL",
        "FROM t ALL ORDER BY a",
        "FROM t ALL WHERE a > 1 ORDER BY a",
        "FROM t DISTINCT ON user_id BY event_time DESC ORDER BY user_id",
        "FROM t DISTINCT ON a, b BY c DESC, d ASC",
        "FROM t DISTINCT ON (a, b) BY c DESC",
        "FROM t SAMPLE 10 PERCENT AGGREGATE count() AS approx_n",
        "FROM t SAMPLE 25 ROWS SEED (42)",
        "FROM t TABLESAMPLE SYSTEM (10 PERCENT) WHERE a > 0",
        "FROM t WHERE a > 0 LEFT JOIN (FROM u WHERE active = true) AS u ON t.id = u.id",
        "FROM t JOIN u SELECT t.a, u.b",
        "FROM t WHERE a > 1 UNION ALL (FROM u WHERE b > 2) ORDER BY a LIMIT 5",
        "FROM t WHERE a > 1 INTERSECT BY NAME (FROM u)",
        "FROM t WHERE a > 1 EXCEPT ALL (FROM u)",
        "FROM t WHERE a > 1 SUMMARIZE WHERE null_percentage > 0 ORDER BY column_name",
        "VALUES (1, 'a'), (2, 'b') SELECT $0 AS id, $1 AS label WHERE id > 1 ORDER BY $0 DESC",
        "(FROM t WHERE a > 1) SELECT a ORDER BY a",
        "WITH c AS (FROM t WHERE a > 1) FROM c GROUP BY b AGGREGATE count() AS n",
    ] {
        parse(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e:?}"));
    }

    // Bare `JOIN` inside a ScopeQL pipeline lowers to Cross join.
    let cross_q = parse_query("FROM t WHERE a > 1 JOIN u");
    let SetExpr::ScopePipeline { clauses, .. } = cross_q.body.as_ref() else {
        panic!("expected ScopePipeline");
    };
    assert!(matches!(
        &clauses[1],
        ScopeClause::Join { join, .. } if matches!(join.join_operator, JoinOperator::Cross)
    ));

    // Bare `GROUP BY` produces an Aggregate clause with empty aggregates.
    let bare_gb = parse_query("FROM t GROUP BY a, b");
    let SetExpr::ScopePipeline { clauses, .. } = bare_gb.body.as_ref() else {
        panic!("expected ScopePipeline");
    };
    assert!(matches!(
        &clauses[0],
        ScopeClause::Aggregate {
            group_by: ScopeGroupBy::Items(items),
            aggregates,
            ..
        } if items.len() == 2 && aggregates.is_empty()
    ));
}

#[test]
fn contextual_keywords_stay_identifiers_and_sql_contracts_hold() {
    // Non-reserved ScopeQL verbs remain valid unquoted column names and explicit aliases.
    for sql in [
        "SELECT aggregate, summarize, sample, insert, rename, within FROM t",
        "SELECT 1 AS aggregate, 2 AS summarize, 3 AS sample, 4 AS insert",
        "FROM t sample WHERE sample.a = 1",
        "SELECT x sample FROM t",
    ] {
        parse(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e:?}"));
    }

    // Legacy SQL FROM-first with SQL-only clauses stays SetExpr::Select.
    for sql in [
        "FROM t",
        "FROM orders SELECT * EXCLUDE (raw) QUALIFY row_number() OVER (ORDER BY a) = 1",
        "FROM t SELECT a, count(*) GROUP BY a HAVING count(*) > 1",
        "FROM t SELECT a, count(*) GROUP BY a",
    ] {
        let q = parse_query(sql);
        assert!(
            matches!(q.body.as_ref(), SetExpr::Select(_)),
            "expected legacy SetExpr::Select for `{sql}`, got {:?}",
            q.body
        );
    }

    // Standard leading-SELECT SQL negative contracts stay unchanged.
    for (sql, needle) in [
        ("SELECT 1 select", "end of statement"),
        (
            "SELECT a FROM t ORDER BY a UNION SELECT a FROM u",
            "end of statement",
        ),
        ("SELECT a FROM t LIMIT 1 LIMIT 2", "end of statement"),
        ("SELECT 1 insert", "end of statement"),
        ("SELECT * FROM a JOIN b", "JOIN requires ON or USING"),
        ("FROM a LEFT JOIN b", "JOIN requires ON or USING"),
        (
            "FROM t GROUP BY a AS x WINDOW row_number() AS rn",
            "GROUP BY alias is not allowed before WINDOW",
        ),
        (
            "FROM t WITHIN GROUP ORDER BY a WHERE x > 1",
            "WITHIN GROUP ORDER BY must be followed by AGGREGATE or WINDOW",
        ),
        (
            "FROM t GROUP BY ALL WINDOW row_number() AS rn",
            "GROUP BY ALL cannot be combined with WINDOW",
        ),
        (
            "FROM t GROUP BY ROLLUP(a) WINDOW row_number() AS rn",
            "ROLLUP, CUBE, and GROUPING SETS cannot be combined with WINDOW",
        ),
        (
            "FROM t GROUP BY ROLLUP(a) AS r AGGREGATE count()",
            "GROUP BY alias is not supported with ROLLUP",
        ),
        (
            "FROM t |> WHERE a > 1",
            "Unexpected '|>'; chain pipeline clauses directly without '|>'",
        ),
        (
            "SELECT * FROM t |> ORDER BY a",
            "Unexpected '|>'; chain pipeline clauses directly without '|>'",
        ),
    ] {
        let err = parse(sql).expect_err(&format!("expected error for `{sql}`"));
        assert!(
            err.message.contains(needle),
            "`{sql}`: expected `{needle}`, got `{}`",
            err.message
        );
    }
}

#[test]
fn deeply_nested_scope_pipeline_drops_iteratively_without_stack_overflow() {
    let mut expr = SetExpr::Values(Vec::new());
    for _ in 0..5_000 {
        expr = SetExpr::ScopePipeline {
            source: Box::new(expr),
            clauses: vec![ScopeClause::SetOp {
                op: goose_parser::ast::SetOperator::Union,
                quantifier: Default::default(),
                right: Box::new(Query {
                    with: None,
                    body: Box::new(SetExpr::Values(Vec::new())),
                    modifiers: QueryModifiers::default(),
                }),
                span: goose_parser::SourceSpan { start: 0, end: 0 },
            }],
        };
    }
    drop(expr);

    // Long flat pipeline parses and drops without recursion limits.
    let sql = format!("FROM t{}", " WHERE a > 0".repeat(500));
    let q = parse_query(&sql);
    let SetExpr::ScopePipeline { clauses, .. } = q.body.as_ref() else {
        panic!("expected ScopePipeline");
    };
    assert_eq!(clauses.len(), 500);
}
