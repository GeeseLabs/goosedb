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

use goose_parser::ast::*;
use goose_parser::*;

fn assert_parser_snapshot(name: &str, value: impl AsRef<str>) {
    insta::assert_snapshot!(name, value.as_ref());
}

#[test]
fn json_arrows_suggest_the_matching_extraction_function() {
    for (op, function) in [
        ("->>", "CAST(JSON_EXTRACT(col, '$.key') AS VARCHAR)"),
        ("->", "json_extract("),
        (
            "//",
            "Unsupported operator '//'. Use a DIV b for integer division",
        ),
    ] {
        let sql = format!("SELECT (col{op}'key')");
        let error = parse(&sql).unwrap_err();
        assert!(error.to_string().contains(function), "{error}");
        let span = error.span.unwrap();
        assert_eq!(&sql[span.start..span.end], op);
    }
    parse("SELECT f(x => '->>'), 1 - -2, 's3://bucket/file.parquet', 10 / 2 /* // */").unwrap();
}

#[test]
fn join_conditions_follow_the_operator() {
    for kind in [
        "",
        "INNER",
        "LEFT",
        "RIGHT OUTER",
        "FULL",
        "SEMI",
        "LEFT ANTI",
    ] {
        let sql = format!("SELECT * FROM a {kind} JOIN b");
        for suffix in ["", " WHERE true", " JOIN c ON true"] {
            let error = parse(&format!("{sql}{suffix}")).unwrap_err();
            assert!(error.to_string().contains("ON or USING"), "{error}");
        }
        parse(&format!("{sql} USING (id)")).unwrap();
        parse(&format!("{sql} ON a.id = b.id")).unwrap();
    }
    for kind in ["CROSS", "NATURAL", "NATURAL LEFT"] {
        let sql = format!("SELECT * FROM a {kind} JOIN b");
        parse(&sql).unwrap();
        for suffix in [" ON true", " USING (id)"] {
            assert!(parse(&format!("{sql}{suffix}")).is_err());
        }
    }
}

#[test]
fn parses_nested_queries_and_quoted_unicode_names() {
    let sql = r#"WITH t AS (SELECT 2 AS "列") SELECT sum("列") OVER () FROM t"#;
    let statement = parse(sql).unwrap();
    let Statement::Query(query) = statement else {
        panic!("expected query")
    };
    assert!(query.with.is_some());
}

#[test]
fn explain_copy_keeps_projection_precedence_and_original_spans() {
    use std::fmt::Write;

    fn tree(out: &mut String, sql: &str, expr: &Expr, depth: usize) {
        let span = expr.span.unwrap();
        let text = &sql[span.start..span.end];
        let indent = "  ".repeat(depth);
        match &expr.kind {
            ExprKind::BinaryOp { left, op, right } => {
                writeln!(out, "{indent}{op:?} [{}..{}]", span.start, span.end).unwrap();
                tree(out, sql, left, depth + 1);
                tree(out, sql, right, depth + 1);
            }
            _ => writeln!(out, "{indent}{text} [{}..{}]", span.start, span.end).unwrap(),
        }
    }

    let sql = r#"EXPLAIN VERBOSE COPY (SELECT "列" + 2 * 3 = 9 OR FALSE) TO 'out.parquet'"#;
    let Statement::Explain {
        options, statement, ..
    } = parse(sql).unwrap()
    else {
        panic!("expected EXPLAIN")
    };
    let Statement::Copy(copy) = *statement else {
        panic!("expected COPY")
    };
    let CopySource::Query(query) = copy.source else {
        panic!("expected COPY query")
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected SELECT")
    };
    let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
        panic!("expected projection")
    };
    let mut out = format!(
        "EXPLAIN analyze={} verbose={}\n  COPY TO {}\n    SELECT\n",
        options.analyze, options.verbose, copy.target_path.0
    );
    tree(&mut out, sql, expr, 3);
    assert_parser_snapshot("explain_copy_precedence", out);
}

#[test]
fn syntax_errors_point_into_the_original_statement() {
    use std::fmt::Write;
    let mut out = String::new();
    for sql in [
        "WITH t AS (SELECT '大阪' +\n  ) SELECT * FROM t",
        "COPY (SELECT 'é' +\n ) TO 'result.parquet'",
        "SUMMARIZE (SELECT 'é' AS x) AS t ORDER BY 1 +",
    ] {
        let error = parse(sql).unwrap_err();
        let span = error.span.expect("positioned syntax error");
        writeln!(
            out,
            "{sql}\n{}\nbytes {}..{} {:?}\n",
            *error,
            span.start,
            span.end,
            &sql[span.start..span.end]
        )
        .unwrap();
    }
    assert_parser_snapshot("nested_errors", out);
}

#[test]
fn escape_literals_preserve_parameters_and_statement_boundaries() {
    let script = r"SELECT E'it\'s ?; 中', E'line\nnext'; SELECT ?";
    let statements = split_sql_statements(script);
    assert_eq!(statements.len(), 2);
    let Statement::Query(query) = parse(&statements[0]).unwrap() else {
        panic!()
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!()
    };
    let values = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(Expr {
                kind: ExprKind::Value(v),
                ..
            }) => v.clone().into_string().unwrap(),
            _ => panic!(),
        })
        .collect::<Vec<_>>();
    assert_eq!(values, ["it's ?; 中", "line\nnext"]);
}

#[test]
fn placeholders_keep_their_spelling_and_source_span() {
    let sql = "SELECT $Name, $1, ?";
    let Statement::Query(query) = parse(sql).unwrap() else {
        panic!()
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!()
    };
    assert_eq!(select.projection.len(), 3);
    for (item, expected) in select.projection.iter().zip(["$Name", "$1", "?"]) {
        let SelectItem::UnnamedExpr(Expr {
            kind: ExprKind::Value(v),
            ..
        }) = item
        else {
            panic!()
        };
        let span = v.span.unwrap();
        assert_eq!(v.value, Value::Placeholder(expected.into()));
        assert_eq!(&sql[span.start..span.end], expected);
    }
}

#[test]
fn octal_escapes_reject_values_beyond_one_byte() {
    assert!(parse(r"SELECT E'\501'").is_err());
    let Statement::Query(query) = parse(r"SELECT E'\101\177'").unwrap() else {
        panic!()
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!()
    };
    let [
        SelectItem::UnnamedExpr(Expr {
            kind: ExprKind::Value(v),
            ..
        }),
    ] = select.projection.as_slice()
    else {
        panic!()
    };
    assert_eq!(v.clone().into_string().unwrap(), "A\x7f");
}

#[test]
fn reports_byte_ranges_on_multiline_input() {
    let sql = "SELECT '城市',\n  )";
    let error = parse(sql).unwrap_err();
    let span = error.span.unwrap();
    assert_eq!(&sql[span.start..span.end], ")");
    assert_eq!(span.line_column(sql), Some((2, 3)));
}

/// Independent grammar specification, ordered from weakest to strongest.
/// Every spelling is checked on both sides of every other operator, including
/// equal-precedence pairs where a noncommutative operation exposes grouping.
#[test]
fn binary_operator_pairs_build_the_expected_tree() {
    use BinaryOperator::*;
    let levels: &[&[(&str, BinaryOperator)]] = &[
        &[("OR", Or)],
        &[("AND", And)],
        &[("=", Eq), ("<>", NotEq), ("!=", NotEq)],
        &[("<", Lt), ("<=", LtEq), (">", Gt), (">=", GtEq)],
        &[
            ("||", StringConcat),
            ("~", PGRegexMatch),
            ("~*", PGRegexIMatch),
            ("!~", PGRegexNotMatch),
            ("!~*", PGRegexNotIMatch),
        ],
        &[("|", BitwiseOr)],
        &[
            ("^", BitwiseXor),
            ("#", BitwiseXor),
            ("<<", PGBitwiseShiftLeft),
            (">>", PGBitwiseShiftRight),
        ],
        &[("&", BitwiseAnd)],
        &[("+", Plus), ("-", Minus)],
        &[
            ("*", Multiply),
            ("/", Divide),
            ("div", IntegerDivide),
            ("%", Modulo),
        ],
    ];
    fn operator(expr: &Expr) -> (BinaryOperator, &Expr, &Expr) {
        let ExprKind::BinaryOp { op, left, right } = &expr.kind else {
            panic!("expected a binary node: {expr:?}")
        };
        (*op, left, right)
    }
    for (first_rank, first) in levels.iter().enumerate() {
        for (second_rank, second) in levels.iter().enumerate() {
            for &(a, op_a) in *first {
                for &(b, op_b) in *second {
                    let sql = format!("SELECT x {a} y {b} z");
                    let Statement::Query(q) = parse(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
                    else {
                        panic!()
                    };
                    let SetExpr::Select(s) = q.body.as_ref() else {
                        panic!()
                    };
                    let [SelectItem::UnnamedExpr(e)] = s.projection.as_slice() else {
                        panic!()
                    };
                    let (root, left, right) = operator(e);
                    let (x, y, z) = if first_rank < second_rank {
                        let (child, y, z) = operator(right);
                        assert_eq!((root, child), (op_a, op_b), "{sql}");
                        (left, y, z)
                    } else {
                        let (child, x, y) = operator(left);
                        assert_eq!((root, child), (op_b, op_a), "{sql}");
                        (x, y, right)
                    };
                    for (node, expected) in [(x, "x"), (y, "y"), (z, "z")] {
                        let ExprKind::Identifier(id) = &node.kind else {
                            panic!("{sql}: {node:?}")
                        };
                        let span = node.span.unwrap();
                        assert_eq!(
                            (&*id.value, &sql[span.start..span.end]),
                            (expected, expected),
                            "{sql}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn malformed_statements_stop_at_the_original_token() {
    // The marker is removed before parsing. Its original byte offset is the
    // independent expectation; EOF has an empty span.
    for (marked, token) in [
        ("SELECT 1 §SELECT 2", "SELECT"),
        ("COPY t TO 'x' WITH §", ""),
        ("COPY t TO 'x' WITH (format = §)", ")"),
        ("COPY t TO 'x' §(format = parquet)", "("),
        (
            "UNPIVOT t ON a,b INCLUDE NULLS INTO NAME k VALUE v §EXCLUDE NULLS",
            "EXCLUDE",
        ),
        (
            "UNPIVOT t ON a,b EXCLUDE NULLS INTO NAME k VALUE v §EXCLUDE NULLS",
            "EXCLUDE",
        ),
        ("CALL load_sample('tpch', tables = ['a', '雪'§))", ")"),
        ("CREATE TABLE t (a INT NOT NULL §NULL)", "NULL"),
        ("CREATE TABLE t (a INT NULL §NOT NULL)", "NOT NULL"),
        ("CREATE SCHEMA §", ""),
        ("CREATE SCHEMA IF §EXISTS app", "EXISTS"),
        ("DROP SCHEMA app CASCADE §RESTRICT", "RESTRICT"),
        ("ALTER §VIEW v RENAME TO w", "VIEW"),
        ("ALTER TABLE t §TRUNCATE", "TRUNCATE"),
        ("ALTER TABLE t ADD COLUMN §", ""),
        ("ALTER TABLE t ADD COLUMN IF NOT §x INT", "x"),
        ("ALTER TABLE t RENAME §a b", "a"),
        ("ALTER TABLE t ALTER COLUMN a §RESET", "RESET"),
        (
            "ALTER TABLE t SET §TBLPROPERTIES ('a' = '1')",
            "TBLPROPERTIES",
        ),
        ("ALTER TABLE t UNSET §TBLPROPERTIES ('a')", "TBLPROPERTIES"),
        ("ALTER TABLE t UNSET PROPERTIES (§a)", "a"),
        ("ALTER TABLE t DROP COLUMN a§, b", ","),
        ("CREATE §EXTERNAL TABLE t", "EXTERNAL"),
        ("CREATE §ICEBERG TABLE t (a INT)", "ICEBERG"),
        (
            "SELECT * FROM UNNEST(ARRAY[1]) §TABLESAMPLE(100 PERCENT)",
            "TABLESAMPLE",
        ),
        ("SELECT CASE WHEN TRUE THEN end §", ""),
        ("SELECT '列' §)", ")"),
        ("EXPLAIN ANALYZE §ANALYZE SELECT 1", "ANALYZE"),
        ("EXPLAIN VERBOSE §VERBOSE SELECT (", "VERBOSE"),
        (
            "EXPLAIN VERBOSE §VERBOSE CALL sample_query('tpch', 1)",
            "VERBOSE",
        ),
        (
            "EXPLAIN ANALYZE COPY (SELECT '北',\r\n (1 + §)) TO 'out.parquet'",
            ")",
        ),
        ("CREATE TEMP TABLE t AS SELECT 'é',\n  (1 + §)", ")"),
        ("INSERT INTO t SELECT '東京',\n  (1 + §)", ")"),
        ("CREATE TABLE t (\"列\" BIGINT ENCODING §, x INT)", ","),
        (
            "CREATE TABLE t (\"列\" BIGINT COMPRESSION 'zstd', other §)",
            ")",
        ),
        ("COPY (SELECT 1) TO 'x' WITH (format parquet) §junk", "junk"),
        ("CREATE TABLE t (\"列\" INT) §junk", "junk"),
        ("CREATE TABLE t AS SELECT 1; §VALUES(2)", "VALUES"),
        ("WITH t AS (SELECT 'é') SELECT (1 + §", ""),
    ] {
        let (prefix, suffix) = marked.split_once('§').unwrap();
        let sql = format!("{prefix}{suffix}");
        let err = parse(&sql).unwrap_err();
        let span = err.span.unwrap_or_else(|| panic!("{sql}: {err}"));
        assert_eq!(
            (span.start, span.end),
            (prefix.len(), prefix.len() + token.len()),
            "{sql}: {err}"
        );
        let line = prefix.lines().count().max(1);
        let column = prefix.rsplit('\n').next().unwrap().chars().count() + 1;
        assert_eq!(span.line_column(&sql), Some((line, column)), "{sql}");
    }
}

#[test]
fn explicit_aliases_disambiguate_clause_keywords() {
    let words = "AS FROM WHERE GROUP HAVING QUALIFY WINDOW ORDER LIMIT OFFSET FETCH UNION INTERSECT EXCEPT JOIN INNER LEFT RIGHT FULL CROSS SEMI ANTI ASOF ON USING TABLESAMPLE FOR WITH INTO FILTER OVER ASC DESC NULLS PARTITION SETTINGS FORMAT MATCH_CONDITION PIVOT UNPIVOT PREWHERE LATERAL NATURAL CLUSTER DISTRIBUTE SORT CONNECT RETURNING EXCLUDE REPLACE RENAME SELECT INCLUDE REPEATABLE WITHIN END WHEN ELSE THEN";
    for word in words.split_whitespace() {
        let explicit = format!("SELECT 1 AS {word}");
        let Statement::Query(q) = parse(&explicit).unwrap() else {
            panic!()
        };
        let SetExpr::Select(s) = q.body.as_ref() else {
            panic!()
        };
        assert!(
            matches!(s.projection.as_slice(),[SelectItem::ExprWithAlias { alias,.. }] if alias.value == word),
            "{word}"
        );
        assert!(parse(&format!("SELECT 1 {word}")).is_err(), "{word}");
    }
    for word in ["format", "sort", "replace", "exclude", "end", "filter"] {
        assert!(parse(&format!("SELECT {word} FROM t")).is_ok(), "{word}");
        assert!(parse(&format!("SELECT 1 \"{word}\"")).is_ok(), "{word}");
    }
}

#[test]
fn cte_materialization_hint_is_preserved_in_the_ast() {
    for (sql, expected) in [
        ("AS", None),
        ("AS MATERIALIZED", Some(true)),
        ("AS NOT MATERIALIZED", Some(false)),
    ] {
        let Statement::Query(q) =
            parse(&format!("WITH a {sql} (VALUES (1)) SELECT * FROM a")).unwrap()
        else {
            panic!()
        };
        assert_eq!(q.with.unwrap().cte_tables[0].materialized, expected);
    }
}

#[test]
fn predicate_prefix_and_postfix_operators_keep_their_operands() {
    // The operand's original text checks the binding on both sides of the operator.
    for (input, root_kind, operand) in [
        ("NOT x IS NULL", "unary", "x IS NULL"),
        (
            "NOT EXISTS (SELECT 1) IS NULL",
            "unary",
            "EXISTS (SELECT 1) IS NULL",
        ),
        (
            "NOT EXISTS (SELECT 1)::BOOL",
            "unary",
            "EXISTS (SELECT 1)::BOOL",
        ),
        ("NOT x AND y", "binary", "NOT x"),
        ("x = y IS NULL", "is-null", "x = y"),
        ("x IS NULL OR y", "binary", "x IS NULL"),
        ("x = y LIKE z", "rhs", "y LIKE z"),
        (
            "x NOT ILIKE y ESCAPE z = b",
            "binary",
            "x NOT ILIKE y ESCAPE z",
        ),
        ("'abc' LIKE 'a%' = TRUE", "binary", "'abc' LIKE 'a%'"),
        (
            "FALSE = TRUE IN (TRUE, FALSE)",
            "rhs",
            "TRUE IN (TRUE, FALSE)",
        ),
        ("x < y NOT BETWEEN a AND b", "rhs", "y NOT BETWEEN a AND b"),
        ("x LIKE y IS NULL", "is-null", "x LIKE y"),
        ("x LIKE y + z", "like-pattern", "y + z"),
        ("x NOT ILIKE y ESCAPE z", "escape", "z"),
        ("x + y BETWEEN lo AND hi", "between", "x + y"),
        (
            "x NOT BETWEEN lo AND hi AND y",
            "binary",
            "x NOT BETWEEN lo AND hi",
        ),
        ("x IN (y,z) = b", "binary", "x IN (y,z)"),
        ("x + y NOT IN (z)", "in", "x + y"),
        ("2 IN ((SELECT 1) UNION ALL SELECT 2)", "subquery", "2"),
        ("2 NOT IN ((SELECT 1) INTERSECT SELECT 2)", "subquery", "2"),
        ("2 IN ((SELECT 1) EXCEPT SELECT 2)", "subquery", "2"),
        ("2 IN ((SELECT 1), 2)", "list", "2"),
        ("x IS NOT DISTINCT FROM y + z", "distinct-rhs", "y + z"),
        ("-x::INT", "unary", "x::INT"),
        ("(-x)::INT", "cast", "(-x)"),
        ("-x[1]", "unary", "x[1]"),
        ("x[1]::INT + y", "binary", "x[1]::INT"),
        ("x::INT::BIGINT", "cast", "x::INT"),
    ] {
        let sql = format!("SELECT {input}");
        let Statement::Query(query) = parse(&sql).unwrap_or_else(|e| panic!("{sql}: {e}")) else {
            panic!("{sql}")
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("{sql}")
        };
        let [SelectItem::UnnamedExpr(root)] = select.projection.as_slice() else {
            panic!("{sql}")
        };
        let child = match (root_kind, &root.kind) {
            ("unary", ExprKind::UnaryOp { expr, .. })
            | ("binary", ExprKind::BinaryOp { left: expr, .. })
            | ("is-null", ExprKind::IsNull(expr))
            | ("rhs", ExprKind::BinaryOp { right: expr, .. })
            | (
                "subquery",
                ExprKind::In {
                    expr,
                    target: InTarget::Subquery(_),
                    ..
                },
            )
            | (
                "list",
                ExprKind::In {
                    expr,
                    target: InTarget::List(_),
                    ..
                },
            )
            | ("like-pattern", ExprKind::Like { pattern: expr, .. })
            | (
                "escape",
                ExprKind::ILike {
                    escape_char: Some(expr),
                    negated: true,
                    ..
                },
            )
            | ("between", ExprKind::Between { expr, .. })
            | (
                "in",
                ExprKind::In {
                    expr,
                    negated: true,
                    ..
                },
            )
            | ("distinct-rhs", ExprKind::IsNotDistinctFrom(_, expr))
            | ("cast", ExprKind::Cast { expr, .. }) => expr,
            _ => panic!("{sql}: expected {root_kind}, got {:?}", root.kind),
        };
        let span = child.span.unwrap();
        assert_eq!(&sql[span.start..span.end], operand, "{sql}");
    }
}

#[test]
fn temporal_types_round_trip_explicit_zone_qualifiers() {
    for ty in ["TIME", "TIMESTAMP(6)"] {
        for suffix in ["", " WITH TIME ZONE", " WITHOUT TIME ZONE"] {
            let original = parse_data_type(&format!("{ty}{suffix}")).unwrap();
            assert_eq!(parse_data_type(&original.to_string()).unwrap(), original);
        }
    }
}

#[test]
fn temporal_literals_and_function_calls_have_distinct_trees() {
    for (sql_expression, expected) in [
        ("DATE('2024-01-01')", "function"),
        ("TIMESTAMP(x + 1)", "function"),
        ("TIME(x)", "function"),
        ("TIMESTAMPTZ(x)", "function"),
        ("DATE '2024-01-01'", "literal"),
        ("TIMESTAMP(3) WITH TIME ZONE '2024-01-01'", "literal"),
        ("TIMESTAMP WITH TIME ZONE '2024-01-01'", "literal"),
        ("TIME '12:00'", "literal"),
        ("TIMESTAMPTZ '2001-02-03 04:05:06+00'", "literal"),
        ("date", "identifier"),
        ("time", "identifier"),
        ("timestamptz", "identifier"),
    ] {
        let sql = format!("SELECT {sql_expression} FROM t");
        let Statement::Query(q) = parse(&sql).unwrap() else {
            panic!("expected a query");
        };
        let SetExpr::Select(s) = q.body.as_ref() else {
            panic!("expected SELECT");
        };
        let [SelectItem::UnnamedExpr(e)] = s.projection.as_slice() else {
            panic!(
                "unexpected projection for {sql_expression}: {:?}",
                s.projection
            );
        };
        let actual = match e.kind {
            ExprKind::Function(_) => "function",
            ExprKind::TypedString(_) => "literal",
            ExprKind::Identifier(_) => "identifier",
            _ => panic!("unexpected expression for {sql_expression}: {e:?}"),
        };
        assert_eq!(actual, expected, "{sql_expression}");
    }
}

#[test]
fn all_keys_group_and_order_by_every_output() {
    fn select(sql: &str) -> (Select, Option<OrderBy>) {
        let Statement::Query(q) = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) else {
            panic!("{sql}: expected a query")
        };
        let SetExpr::Select(s) = q.body.as_ref() else {
            panic!("{sql}: expected SELECT")
        };
        (s.as_ref().clone(), q.modifiers.order_by.clone())
    }
    let options = |sort, nulls_first| OrderBy::All(OrderByOptions { sort, nulls_first });
    for (sql, order) in [
        ("SELECT a, COUNT(*) FROM t GROUP BY ALL", None),
        (
            "select a, count(*) from t group by all order by all",
            Some(options(None, None)),
        ),
        (
            "SELECT a FROM t GROUP BY All ORDER BY ALL DESC NULLS FIRST",
            Some(options(Some(OrderBySort::Desc), Some(true))),
        ),
        (
            "SELECT a FROM t GROUP BY ALL ORDER BY all ASC NULLS LAST LIMIT 1",
            Some(options(Some(OrderBySort::Asc), Some(false))),
        ),
    ] {
        let (s, order_by) = select(sql);
        assert_eq!(s.group_by, GroupByExpr::All, "{sql}");
        assert_eq!(order_by, order, "{sql}");
    }
    // A quoted "all" names a column.
    let (s, order_by) = select(r#"SELECT "all" FROM t GROUP BY "all", b ORDER BY "all""#);
    assert!(
        matches!(&s.group_by, GroupByExpr::Expressions(keys) if keys.len() == 2),
        "{s:?}"
    );
    assert!(matches!(
        order_by,
        Some(OrderBy::Expressions(keys)) if keys.len() == 1
    ));
    // The other ALL keywords keep their meaning.
    let (s, _) = select("SELECT ALL a FROM t WHERE a = ALL (SELECT 1) LIMIT ALL");
    assert_eq!(s.distinct, Some(Distinct::All));
    for sql in [
        "SELECT 1 UNION ALL SELECT 2 ORDER BY ALL",
        "SELECT COUNT(ALL a) FROM t",
        "SELECT a AS \"all\" FROM t ORDER BY \"all\"",
        "SELECT COUNT_IF(a > 0) FILTER (WHERE b) FROM t GROUP BY ALL",
    ] {
        parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[test]
fn all_keys_cannot_be_mixed_with_other_keys() {
    // The marker is removed before parsing and precedes the offending ALL.
    for (marked, message) in [
        ("SELECT a FROM t GROUP BY §ALL, a", "GROUP BY ALL"),
        ("SELECT a FROM t GROUP BY a, §all", "GROUP BY ALL"),
        ("SELECT a FROM t GROUP BY §ALL, ROLLUP(a)", "GROUP BY ALL"),
        (
            "SELECT a FROM t GROUP BY GROUPING SETS ((a)), §ALL",
            "GROUP BY ALL",
        ),
        ("SELECT a FROM t ORDER BY §ALL, a", "ORDER BY ALL"),
        ("SELECT a FROM t ORDER BY a DESC, §ALL DESC", "ORDER BY ALL"),
        (
            "SELECT 1 UNION ALL SELECT 2 ORDER BY §ALL DESC, 1",
            "ORDER BY ALL",
        ),
    ] {
        let (prefix, suffix) = marked.split_once('§').unwrap();
        let sql = format!("{prefix}{suffix}");
        let err = parse(&sql).unwrap_err();
        assert!(
            err.message
                .contains(&format!("{message} cannot be combined with other")),
            "{sql}: {err}"
        );
        let span = err.span.unwrap_or_else(|| panic!("{sql}: {err}"));
        assert_eq!(&sql[span.start..span.end].to_uppercase(), "ALL", "{sql}");
    }
}

#[test]
fn edit_distance_and_suggestions_handle_typos_and_boundaries() {
    assert_eq!(edit_distance("", ""), 0);
    assert_eq!(edit_distance("select", "select"), 0);
    assert_eq!(edit_distance("selec", "select"), 1);
    assert_eq!(edit_distance("form", "from"), 1);
    assert_eq!(edit_distance("ordr", "order"), 1);
    assert_eq!(edit_distance("wree", "where"), 2);

    let columns = ["customer_id", "order_date", "total_amount", "status"];
    assert_eq!(suggest_similar("custmer_id", columns), Some("customer_id"));
    assert_eq!(suggest_similar("STATUS", columns), None);
    assert_eq!(suggest_similar("sttaus", columns), Some("status"));
    assert_eq!(suggest_similar("completely_unrelated", columns), None);
    assert_eq!(suggest_similar("", columns), None);
    assert_eq!(
        did_you_mean("ordr_date", columns),
        Some("did you mean 'order_date'?".to_string())
    );
}

#[test]
fn parser_diagnostics_render_snippets_and_keyword_suggestions() {
    use std::fmt::Write;

    let mut out = String::new();
    for sql in [
        "SELEC 1",
        "CREATE TABL t (a INT)",
        "EXPLAIN ANALYZ SELECT 1",
        "SELECT a FROM t\nGROUP BYY a",
        "SELECT '大阪',\n  )",
        "SELECT 1 +",
    ] {
        let error = parse(sql).unwrap_err();
        writeln!(out, "=== {sql} ===\n{}\n", error.format_with_source(sql)).unwrap();
    }

    let sql = "SELECT a + 'bad'\nFROM t";
    let related = ParseError::invalid_sql("Mismatched operand types")
        .at(sql, SourceSpan { start: 11, end: 16 })
        .with_related_span(sql, SourceSpan { start: 7, end: 8 });
    writeln!(
        out,
        "=== related ===\n{}\n",
        related.format_with_source(sql)
    )
    .unwrap();

    assert_parser_snapshot("diagnostic_snippets", out);

    // Non-alphabetic tokens must keep the exact statement-expected headline without a keyword hint.
    let dot_err = parse(".unknown").unwrap_err();
    assert_eq!(dot_err.message, "SQL parse error: Expected a SQL statement");
}

#[test]
fn standalone_span_and_partition_transform_syntax_types() {
    let sql = "SELECT '大阪'\nFROM t";
    let start = sql.find("FROM").unwrap();
    let span = SourceSpan {
        start,
        end: start + 4,
    };
    assert_eq!(
        span.offset(2),
        SourceSpan {
            start: start + 2,
            end: start + 6,
        }
    );
    assert_eq!(span.line_column(sql), Some((2, 1)));
    assert_eq!(SourceSpan { start: 0, end: 999 }.line_column(sql), None);

    for (raw, expected) in [
        ("identity", PartitionTransform::Identity),
        ("YEAR", PartitionTransform::Year),
        ("month", PartitionTransform::Month),
        ("day", PartitionTransform::Day),
        ("hour", PartitionTransform::Hour),
        ("bucket[16]", PartitionTransform::Bucket(16)),
        ("truncate[8]", PartitionTransform::Truncate(8)),
    ] {
        let parsed = PartitionTransform::parse(raw).unwrap();
        assert_eq!(parsed, expected);
        assert_eq!(parsed.to_string(), raw.to_ascii_lowercase());
    }
    assert_eq!(PartitionTransform::parse("bucket[0]"), None);
    assert_eq!(PartitionTransform::parse("truncate[0]"), None);
    assert_eq!(PartitionTransform::parse("unknown"), None);
}

#[test]
fn parses_canonical_at_time_travel_and_rejects_as_of() {
    use goose_parser::ast::SetExpr;
    use goose_parser::ast::Statement;
    use goose_parser::ast::TableFactor;
    use goose_parser::ast::TableVersion;

    let first_factor = |sql: &str| -> TableFactor {
        let stmt = parse(sql).unwrap_or_else(|e| panic!("failed on {sql}: {e}"));
        let Statement::Query(q) = stmt else {
            panic!("expected query for {sql}");
        };
        let SetExpr::Select(ref sel) = *q.body else {
            panic!("expected select for {sql}");
        };
        sel.from[0].relation.clone()
    };

    for (sql, expected_kind, expect_alias) in [
        ("SELECT * FROM t AT (VERSION => 42)", "version", None),
        ("SELECT * FROM t AT (VERSION = 42)", "version", None),
        (
            "SELECT * FROM t AT (VERSION => (40 + 2)) AS hist",
            "version",
            Some("hist"),
        ),
        (
            "SELECT * FROM t AT (VERSION => 42) hist",
            "version",
            Some("hist"),
        ),
        (
            "SELECT * FROM t AT (TIMESTAMP => '2026-01-01T00:00:00Z')",
            "timestamp",
            None,
        ),
        (
            "SELECT * FROM t AT (TIMESTAMP = TIMESTAMP '2026-01-01 00:00:00' + INTERVAL 5 SECOND) AS snap",
            "timestamp",
            Some("snap"),
        ),
        ("SELECT * FROM t AT (BRANCH => 'audit')", "branch", None),
        (
            "SELECT * FROM t AT (TAG = 'v1') AS tagged",
            "tag",
            Some("tagged"),
        ),
        (
            "SELECT * FROM 'path/to/tbl' AT (TIMESTAMP => '2026-01-01')",
            "timestamp",
            None,
        ),
        (
            "SELECT * FROM read_iceberg('s3://b/t') AT (VERSION => 7) AS r",
            "version",
            Some("r"),
        ),
    ] {
        let TableFactor::Table { version, alias, .. } = first_factor(sql) else {
            panic!("expected table factor for {sql}");
        };
        let actual_kind = match version.unwrap_or_else(|| panic!("expected TableVersion for {sql}"))
        {
            TableVersion::Version(_) => "version",
            TableVersion::Timestamp(_) => "timestamp",
            TableVersion::Branch(_) => "branch",
            TableVersion::Tag(_) => "tag",
        };
        assert_eq!(actual_kind, expected_kind, "unexpected kind for {sql}");
        assert_eq!(
            alias.map(|a| a.name.value),
            expect_alias.map(str::to_owned),
            "unexpected alias for {sql}"
        );
    }

    assert!(matches!(
        parse("CREATE TABLE c CLONE src AT (VERSION => 42)").unwrap(),
        Statement::Create(c)
            if matches!(c.source, CreateSource::Clone { version: Some(TableVersion::Version(_)), .. })
    ));

    for retired in [
        "SELECT * FROM t VERSION AS OF 42",
        "SELECT * FROM t FOR VERSION AS OF 42",
        "SELECT * FROM t FOR SYSTEM_VERSION AS OF 42",
        "SELECT * FROM t SYSTEM_VERSION AS OF 42",
        "SELECT * FROM t TIMESTAMP AS OF '2026-01-01T00:00:00Z'",
        "SELECT * FROM t FOR TIMESTAMP AS OF '2026-01-01T00:00:00Z'",
        "SELECT * FROM t FOR SYSTEM_TIME AS OF '2026-01-01T00:00:00Z'",
        "SELECT * FROM t BRANCH AS OF 'main'",
        "SELECT * FROM t FOR TAG AS OF 'v1'",
    ] {
        let err = parse(retired).unwrap_err();
        assert_eq!(
            err.message,
            "SQL parse error: Use AT (VERSION => ...) or AT (TIMESTAMP => ...) while parsing query",
            "`{retired}` -> {err}"
        );
    }
    let clone_retired = parse("CREATE TABLE c CLONE src VERSION AS OF 42").unwrap_err();
    assert!(
        clone_retired
            .message
            .contains("Use AT (VERSION => ...) or AT (TIMESTAMP => ...)")
            && !clone_retired.message.contains("did you mean"),
        "{clone_retired}"
    );
    for directive_sql in [
        "ALTER TABLE t SET TBLPROPERTIES ('a' = 'b')",
        "CREATE TABLE t (a INT) TBLPROPERTIES ('a' = 'b')",
    ] {
        let err = parse(directive_sql).unwrap_err();
        assert!(
            !err.message.contains("did you mean"),
            "`{directive_sql}` appended bogus suggestion: {err}"
        );
    }
    let from_typo = parse("SELECT * FRO t").unwrap_err();
    assert!(
        from_typo.message.contains("did you mean 'FROM'?"),
        "{from_typo}"
    );

    // Bare `version` and `timestamp` remain valid implicit table aliases when not followed by `AS
    // OF`.
    for (sql, expected_alias) in [
        ("SELECT * FROM t version WHERE version.id = 1", "version"),
        (
            "SELECT * FROM t timestamp WHERE timestamp.id = 1",
            "timestamp",
        ),
    ] {
        let TableFactor::Table { version, alias, .. } = first_factor(sql) else {
            panic!("expected table factor for {sql}");
        };
        assert!(version.is_none(), "unexpected time travel for {sql}");
        assert_eq!(
            alias.map(|a| a.name.value).as_deref(),
            Some(expected_alias),
            "expected implicit alias for {sql}"
        );
    }
}

#[test]
fn view_ddl_and_storage_order() {
    let sql = "CREATE OR REPLACE TEMP VIEW db.v (a,b) AS SELECT 1, 2";
    let Statement::CreateView(v) = parse(sql).unwrap() else {
        panic!()
    };
    assert!(v.temporary && v.conflict == CreateConflict::Replace);
    assert_eq!(v.columns.unwrap().len(), 2);
    assert!(
        parse("CREATE OR REPLACE TABLE IF NOT EXISTS t (a INT)")
            .unwrap_err()
            .message
            .contains("OR REPLACE and IF NOT EXISTS")
    );
    assert!(
        parse("CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 1")
            .unwrap_err()
            .message
            .contains("OR REPLACE and IF NOT EXISTS")
    );
    assert!(parse("SELECT TRIM('a' FROM x, 'b')").is_err());
    assert!(parse("SELECT TRIM(LEADING x, 'b')").is_err());
    assert!(parse("SELECT TRIM(LEADING FROM x, 'b')").is_err());
    assert_eq!(
        &sql[v.query_sql_span.start..v.query_sql_span.end],
        "SELECT 1, 2"
    );
    assert!(matches!(
        parse("DROP TEMPORARY VIEW IF EXISTS v").unwrap(),
        Statement::DropView {
            temporary: true,
            if_exists: true,
            ..
        }
    ));
    for sql in [
        "SHOW CATALOGS",
        "SHOW SCHEMAS",
        "SHOW SCHEMAS IN db",
        "SHOW TABLES",
        "SHOW TABLES FROM db",
        "SHOW TABLES IN db.ns",
        "SHOW VIEWS",
        "SHOW VIEWS FROM db",
        "SHOW VIEWS IN db.ns",
        "SHOW PROPERTIES FROM db.ns.t",
        "SHOW SETTINGS",
    ] {
        assert!(matches!(parse(sql).unwrap(), Statement::Show(_)), "{sql}");
    }
    let Statement::Create(c) =
        parse("CREATE TABLE t ORDER BY a DESC AS SELECT 1 AS a ORDER BY a ASC").unwrap()
    else {
        panic!()
    };
    assert_eq!(c.order_by.len(), 1);
    for sql in [
        "CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 1",
        "CREATE VIEW v () AS SELECT 1",
        "CREATE VIEW v AS DROP TABLE t",
        "DROP VIEW",
        "SHOW VIEWS FROM",
        "SHOW PROPERTIES FROM",
        "CREATE TABLE t ORDER BY a ORDER BY a AS SELECT 1 AS a",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
    for (retired, expected_hint) in [
        (
            "CREATE ICEBERG TABLE t (id BIGINT)",
            "CREATE ICEBERG TABLE is not supported; use CREATE TABLE ... USING iceberg",
        ),
        (
            "CREATE OR REPLACE ICEBERG TABLE t AS SELECT 1 AS id",
            "CREATE ICEBERG TABLE is not supported; use CREATE TABLE ... USING iceberg",
        ),
        ("SHOW DATABASES", "SHOW CATALOGS"),
        ("SHOW COLUMNS FROM t", "DESCRIBE <relation>"),
        ("SHOW FIELDS IN t", "DESCRIBE <relation>"),
        ("SHOW SANDBOX", "SHOW SETTINGS"),
        ("SHOW MAX_RECURSION_DEPTH", "SHOW SETTINGS"),
        (
            "COPY (SELECT 1) TO 'out.parquet' (FORMAT PARQUET)",
            "Specify options with WITH (...)",
        ),
        (
            "COPY t FROM 'in.parquet' (FORMAT PARQUET)",
            "Specify options with WITH (...)",
        ),
        (
            "OPTIMIZE TABLE cat.ns.t (ALL)",
            "Specify options with WITH (...)",
        ),
    ] {
        let err = parse(retired).unwrap_err().to_string();
        assert!(err.contains(expected_hint), "`{retired}` -> {err}");
    }
    let ext_err = parse("CREATE EXTERNAL TABLE ext (id BIGINT) LOCATION 'data.parquet'")
        .unwrap_err()
        .to_string();
    assert!(!ext_err.contains("ATTACH"), "{ext_err}");
    assert!(
        ext_err.contains("Goosefile.toml [tables]")
            && ext_err.contains("REGISTER TABLE ... USING iceberg LOCATION")
            && ext_err.contains("CREATE VIEW")
            && ext_err.contains("read_<format>(...)"),
        "{ext_err}"
    );
}

#[test]
fn flatten_table_factor_and_non_reserved_name() {
    let Statement::Query(q) = parse("SELECT * FROM FLATTEN(doc, '$.items') AS f(k, i, v)").unwrap()
    else {
        panic!("expected query")
    };
    let SetExpr::Select(sel) = &*q.body else {
        panic!("expected select")
    };
    let TableFactor::Flatten {
        lateral,
        args,
        alias,
    } = &sel.from[0].relation
    else {
        panic!("expected TableFactor::Flatten")
    };
    assert!(!lateral);
    assert_eq!(args.len(), 2);
    let alias = alias.as_ref().unwrap();
    assert_eq!(alias.name.value, "f");
    assert_eq!(alias.columns.len(), 3);

    let Statement::Query(q) = parse("SELECT * FROM t, LATERAL FLATTEN(t.v) AS f").unwrap() else {
        panic!("expected query")
    };
    let SetExpr::Select(sel) = &*q.body else {
        panic!("expected select")
    };
    assert!(matches!(
        &sel.from[1].relation,
        TableFactor::Flatten {
            lateral: true,
            args,
            ..
        } if args.len() == 1
    ));

    // Bare `flatten` remains a regular table or column identifier when not followed by `(`.
    let Statement::Query(q) = parse("SELECT flatten FROM flatten AS f").unwrap() else {
        panic!("expected query")
    };
    let SetExpr::Select(sel) = &*q.body else {
        panic!("expected select")
    };
    assert!(matches!(
        &sel.from[0].relation,
        TableFactor::Table {
            lateral: false,
            args: None,
            with_ordinality: false,
            alias: Some(_),
            ..
        }
    ));
}

#[test]
fn lateral_table_functions_parse_with_aliases_ordinality_and_joins() {
    let parse_select = |sql: &str| {
        let Statement::Query(q) = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) else {
            panic!("{sql}: expected query")
        };
        let SetExpr::Select(sel) = &*q.body else {
            panic!("{sql}: expected select")
        };
        sel.clone()
    };

    // Comma-joined LATERAL table function followed by a third relation.
    let sel = parse_select(
        "SELECT * FROM widths w, LATERAL generate_series(0, w.x + 1) e(e), input i \
         WHERE w.y = i.y AND i.x != e",
    );
    assert_eq!(sel.from.len(), 3);
    let TableFactor::Table {
        lateral,
        name,
        args,
        with_ordinality,
        alias,
        ..
    } = &sel.from[1].relation
    else {
        panic!("expected lateral TableFactor::Table");
    };
    assert!(*lateral);
    assert_eq!(name.to_string(), "generate_series");
    assert_eq!(args.as_ref().map(Vec::len), Some(2));
    assert!(!with_ordinality);
    let alias = alias.as_ref().unwrap();
    assert_eq!(alias.name.value, "e");
    assert_eq!(alias.columns.len(), 1);
    assert_eq!(alias.columns[0].value, "e");

    // Explicit CROSS, INNER, and LEFT joins with LATERAL table functions and WITH ORDINALITY.
    for (sql, fn_name, expected_args, expected_ord, expected_alias, expected_cols) in [
        (
            "SELECT * FROM t CROSS JOIN LATERAL generate_series(1, t.n) AS g(v)",
            "generate_series",
            2,
            false,
            "g",
            1,
        ),
        (
            "SELECT * FROM t JOIN LATERAL range(0, t.n) AS r(v) ON v > 0",
            "range",
            2,
            false,
            "r",
            1,
        ),
        (
            "SELECT * FROM t LEFT JOIN LATERAL generate_series(1, t.n) AS g(v) ON TRUE",
            "generate_series",
            2,
            false,
            "g",
            1,
        ),
        (
            "SELECT * FROM t LEFT JOIN LATERAL range(0, t.n, 2) WITH ORDINALITY g(v, ord) ON g.v < t.limit_val",
            "range",
            3,
            true,
            "g",
            2,
        ),
    ] {
        let sel = parse_select(sql);
        assert_eq!(sel.from[0].joins.len(), 1, "{sql}");
        let TableFactor::Table {
            lateral,
            name,
            args,
            with_ordinality,
            alias,
            ..
        } = &sel.from[0].joins[0].relation
        else {
            panic!("{sql}: expected lateral TableFactor::Table");
        };
        assert!(*lateral, "{sql}");
        assert_eq!(name.to_string(), fn_name, "{sql}");
        assert_eq!(args.as_ref().map(Vec::len), Some(expected_args), "{sql}");
        assert_eq!(*with_ordinality, expected_ord, "{sql}");
        let alias = alias.as_ref().unwrap();
        assert_eq!(alias.name.value, expected_alias, "{sql}");
        assert_eq!(alias.columns.len(), expected_cols, "{sql}");
    }

    // Non-lateral table function with WITH ORDINALITY.
    let sel = parse_select("SELECT * FROM generate_series(1, 3) WITH ORDINALITY AS g(v, ord)");
    assert!(matches!(
        &sel.from[0].relation,
        TableFactor::Table {
            lateral: false,
            args: Some(args),
            with_ordinality: true,
            alias: Some(alias),
            ..
        } if args.len() == 2 && alias.columns.len() == 2
    ));

    // Existing LATERAL derived, UNNEST, and FLATTEN forms remain intact.
    let sel = parse_select(
        "SELECT * FROM t, LATERAL (SELECT t.a) s, LATERAL UNNEST([1]) WITH ORDINALITY u(v, o), LATERAL FLATTEN(t.v) f",
    );
    assert!(matches!(
        &sel.from[1].relation,
        TableFactor::Derived { lateral: true, .. }
    ));
    assert!(matches!(
        &sel.from[2].relation,
        TableFactor::Unnest {
            with_ordinality: true,
            ..
        }
    ));
    assert!(matches!(
        &sel.from[3].relation,
        TableFactor::Flatten { lateral: true, .. }
    ));

    // Bare table names after LATERAL are rejected.
    assert!(parse("SELECT * FROM t, LATERAL u").is_err());
}

#[test]
fn alter_and_schema_statements_parse_into_one_action() {
    let action = |sql: &str| match parse(&format!("ALTER TABLE c.s.t {sql}")).unwrap() {
        Statement::AlterTable(alter) => {
            assert_eq!(alter.table.0.len(), 3);
            alter.action
        }
        other => panic!("{other:?}"),
    };
    // Words of the grammar remain usable as column names.
    for (sql, expected, optional) in [
        ("ADD COLUMN a INT", "a", false),
        ("ADD a INT NULL", "a", false),
        (
            "ADD COLUMN IF NOT EXISTS \"A b\" INT COMMENT 'note'",
            "A b",
            true,
        ),
        ("ADD comment VARCHAR", "comment", false),
        ("ADD COLUMN type DECIMAL(9, 2)", "type", false),
    ] {
        let AlterAction::AddColumn {
            column,
            comment,
            if_not_exists,
        } = action(sql)
        else {
            panic!("{sql}");
        };
        assert_eq!(
            (column.name.value.as_str(), if_not_exists),
            (expected, optional)
        );
        assert!(column.nullable);
        assert_eq!(comment.as_deref(), optional.then_some("note"));
    }
    assert!(matches!(
        action("ADD COLUMN a INT NOT NULL"),
        AlterAction::AddColumn { column, .. } if !column.nullable
    ));
    for (sql, optional) in [("DROP COLUMN a", false), ("DROP COLUMN IF EXISTS a", true)] {
        assert!(matches!(
            action(sql),
            AlterAction::DropColumn { name, if_exists } if name.value == "a" && if_exists == optional
        ));
    }
    assert!(matches!(
        action("RENAME COLUMN a TO b"),
        AlterAction::RenameColumn { name, new_name } if name.value == "a" && new_name.value == "b"
    ));
    assert!(matches!(
        action("RENAME TO s.u"),
        AlterAction::RenameTable(name) if name.0.len() == 2
    ));
    let change = |sql: &str| match action(&format!("ALTER COLUMN a {sql}")) {
        AlterAction::AlterColumn { change, .. } => change,
        other => panic!("{other:?}"),
    };
    for sql in ["TYPE BIGINT", "SET DATA TYPE BIGINT"] {
        assert!(matches!(change(sql), ColumnAction::Type(_)), "{sql}");
    }
    for sql in ["COMMENT ''", "SET COMMENT ''"] {
        assert!(matches!(change(sql), ColumnAction::Comment(text) if text.is_empty()));
    }
    assert!(matches!(change("DROP NOT NULL"), ColumnAction::DropNotNull));
    assert!(matches!(
        change("SET NOT NULL"),
        ColumnAction::SetNotNull(_)
    ));
    assert!(matches!(
        action("SET PROPERTIES ('a.b'='1', c=2)"),
        AlterAction::SetProperties(options) if options.len() == 2
    ));
    assert!(matches!(
        action("UNSET PROPERTIES IF EXISTS ('a', 'b')"),
        AlterAction::UnsetProperties { keys, if_exists: true } if keys.len() == 2
    ));
    for retired in [
        "ALTER TABLE c.s.t SET TBLPROPERTIES ('a'='1')",
        "ALTER TABLE c.s.t UNSET TBLPROPERTIES ('a')",
    ] {
        let err = parse(retired).unwrap_err().to_string();
        assert!(
            err.contains("Use SET PROPERTIES (...) or UNSET PROPERTIES (...)"),
            "`{retired}` -> {err}"
        );
    }
    for (sql, column, alias) in [
        ("ADD PARTITION FIELD day(ts) AS d", "ts", true),
        ("ADD PARTITION FIELD bucket(16, id)", "id", false),
        ("ADD PARTITION FIELD region", "region", false),
    ] {
        assert!(matches!(
            action(sql),
            AlterAction::AddPartitionField { field, name }
                if field.column.value == column && name.is_some() == alias
        ));
    }
    assert!(matches!(
        action("DROP PARTITION FIELD ts_day"),
        AlterAction::DropPartitionField(name) if name.value == "ts_day"
    ));

    for (sql, absent) in [
        ("CREATE SCHEMA c.s", false),
        ("CREATE SCHEMA IF NOT EXISTS c.s", true),
    ] {
        assert!(matches!(
            parse(sql).unwrap(),
            Statement::CreateSchema { name, if_not_exists }
                if name.0.len() == 2 && if_not_exists == absent
        ));
    }
    for (sql, exists, all) in [
        ("DROP SCHEMA s", false, false),
        ("DROP SCHEMA IF EXISTS s RESTRICT", true, false),
        ("DROP SCHEMA s CASCADE", false, true),
    ] {
        assert!(matches!(
            parse(sql).unwrap(),
            Statement::DropSchema { name, if_exists, cascade }
                if name.0.len() == 1 && if_exists == exists && cascade == all
        ));
    }
}

#[test]
fn catalog_sandbox_optimize_and_parse_error_diagnostic_branches() {
    use goose_parser::CatalogCommand;
    use goose_parser::ContextTarget;
    use goose_parser::OptimizeKind;
    use goose_parser::ParseError;
    use goose_parser::SourceSpan;
    use goose_parser::ast::Ident;
    use goose_parser::ast::ObjectName;
    use goose_parser::ast::Value;
    use goose_parser::ast::ValueWithSpan;
    use goose_parser::catalog_command;

    // 1. Unified SET / RESET value forms (DEFAULT, quoted, negative, unit, word),
    //    `allowed_read_only()`, and redacted `CatalogCommand` Debug output.
    let set_cases = [
        (
            "SET sandbox_read_only = true",
            "sandbox_read_only",
            Some("true"),
        ),
        (
            "SET LOCAL sandbox_deny_local TO false",
            "sandbox_deny_local",
            Some("false"),
        ),
        (
            "SET SESSION sandbox_max_scan_bytes = 64 MB",
            "sandbox_max_scan_bytes",
            Some("64MB"),
        ),
        (
            "SET sandbox_max_memory = '256MiB'",
            "sandbox_max_memory",
            Some("256MiB"),
        ),
        (
            "SET sandbox_timeout_ms = -1",
            "sandbox_timeout_ms",
            Some("-1"),
        ),
        (
            "SET sandbox_max_recursion_depth = DEFAULT",
            "sandbox_max_recursion_depth",
            None,
        ),
        ("RESET sandbox_lock", "sandbox_lock", None),
        (
            "SET LOCAL MAX_RECURSION_DEPTH = -5",
            "MAX_RECURSION_DEPTH",
            Some("-5"),
        ),
        ("RESET MAX_RECURSION_DEPTH", "MAX_RECURSION_DEPTH", None),
    ];
    for (sql, expected_name, expected_val) in set_cases {
        let stmt = parse(sql).unwrap();
        let Statement::Catalog(cmd) = stmt else {
            panic!("expected Catalog for `{sql}`, got {stmt:?}");
        };
        assert!(cmd.allowed_read_only());
        assert!(
            matches!(
                *cmd,
                CatalogCommand::Set { ref name, ref value }
                    if name.value == expected_name && value.as_deref() == expected_val
            ),
            "`{sql}` -> {cmd:?}"
        );
    }
    let redacted_dbg = format!(
        "{:?}",
        catalog_command("RESET max_recursion_depth")
            .unwrap()
            .unwrap()
    );
    assert_eq!(redacted_dbg, "CatalogCommand([redacted])");

    // 2. Generalized REGISTER TABLE [USING <format>] and OPTIMIZE ... [WITH (...)].
    assert!(matches!(
        catalog_command("REGISTER TABLE cat.ns.tbl LOCATION 's3://b/t'")
            .unwrap()
            .unwrap(),
        CatalogCommand::RegisterTable { ref name, format: None, ref location }
            if name.len() == 3 && location == "s3://b/t"
    ));
    assert!(matches!(
        catalog_command("REGISTER TABLE cat.ns.tbl USING custom_fmt LOCATION 's3://b/t'")
            .unwrap()
            .unwrap(),
        CatalogCommand::RegisterTable { format: Some(ref f), .. } if f.value == "custom_fmt"
    ));
    assert!(matches!(
        parse("OPTIMIZE 's3://bucket/tbl' WITH (all, target_file_size = '128MiB')").unwrap(),
        Statement::Catalog(cmd)
            if matches!(
                *cmd,
                CatalogCommand::Optimize {
                    kind: OptimizeKind::Auto,
                    target: Some(ContextTarget::Location(_)),
                    ref options,
                } if options.len() == 2
            )
    ));
    assert!(matches!(
        parse("OPTIMIZE WITH (dry_run = true)").unwrap(),
        Statement::Catalog(cmd)
            if matches!(
                *cmd,
                CatalogCommand::Optimize {
                    kind: OptimizeKind::Auto,
                    target: None,
                    ref options,
                } if options.len() == 1
            )
    ));
    assert!(matches!(
        parse("OPTIMIZE TABLE cat.ns.tbl").unwrap(),
        Statement::Catalog(cmd)
            if matches!(
                *cmd,
                CatalogCommand::Optimize {
                    kind: OptimizeKind::Table,
                    target: Some(ContextTarget::Name(ref parts)),
                    ..
                } if parts.len() == 3
            )
    ));
    for (bad_sql, expected_msg) in [
        (
            "OPTIMIZE DATABASE analytics",
            "OPTIMIZE DATABASE is not supported",
        ),
        (
            "CREATE OR REPLACE TEMP SECRET s1 (TYPE S3)",
            "Declare secrets in a workspace",
        ),
        ("SHOW SECRETS", "Inspect redacted secrets in the workspace"),
        (
            "ATTACH 'db.goose' AS db",
            "Configure mounts, settings and defaults in a workspace",
        ),
        (
            "DETACH db",
            "Configure mounts, settings and defaults in a workspace",
        ),
        (
            "SET ROLE admin",
            "Configure mounts, settings and defaults in a workspace",
        ),
    ] {
        let err = parse(bad_sql).unwrap_err();
        assert!(
            err.message.contains(expected_msg),
            "`{bad_sql}`: expected `{expected_msg}`, got `{}`",
            err.message
        );
    }

    // 3. SourceSpan & ParseError offset/at/related/remap/did-you-mean/format_with_source branches.
    let sub_sql = "SELECT selct\nFROM tbl";
    let script = format!("SELECT 1;\n{sub_sql}");
    let base = "SELECT 1;\n".len();

    let plain_err = ParseError::invalid_sql("bare error without span");
    assert_eq!(plain_err.line_column(sub_sql), None);
    assert_eq!(plain_err.display_location(), "");
    assert_eq!(
        plain_err.format_with_source(sub_sql),
        "bare error without span"
    );

    // Out-of-bounds and mid-UTF8-codepoint spans are safely ignored by `line_column` / `at`.
    let utf8_sql = "SELECT '雪'";
    let mid_utf8 = SourceSpan { start: 9, end: 10 };
    assert_eq!(mid_utf8.line_column(utf8_sql), None);
    let oob_span = SourceSpan {
        start: 999,
        end: 1005,
    };
    assert_eq!(ParseError::new("err").at(sub_sql, oob_span).span, None);

    // Valid primary + related span, idempotent `.at(...)`, `.remap(...)`, and
    // `.with_did_you_mean(...)`.
    let primary = SourceSpan { start: 7, end: 12 };
    let related = SourceSpan { start: 18, end: 21 };
    let ignore_second = SourceSpan { start: 0, end: 6 };
    let rich_err = ParseError::new("Unexpected identifier")
        .at(sub_sql, primary)
        .at(sub_sql, ignore_second)
        .with_related_span(sub_sql, oob_span)
        .with_related_span(sub_sql, related)
        .with_did_you_mean("zzz_no_match", ["SELECT", "FROM"])
        .with_did_you_mean("selct", ["SELECT", "FROM"]);
    assert_eq!(rich_err.span, Some(primary));
    assert_eq!(rich_err.related_span, Some(related));
    assert_eq!(rich_err.line_column(sub_sql), Some((1, 8)));
    assert!(rich_err.message.contains("did you mean 'SELECT'?"));
    assert!(
        rich_err
            .display_location()
            .contains("related expression at line 2, column 6"),
        "{}",
        rich_err.display_location()
    );

    let remapped = rich_err.remap(&script, |s| s.offset(base));
    assert_eq!(remapped.line_column(&script), Some((2, 8)));
    let formatted = remapped.format_with_source(&script);
    assert!(formatted.contains("at line 2, column 8"), "{formatted}");
    assert!(formatted.contains("^^^^^"), "{formatted}");

    // 4. AST Display & literal helpers (`Ident` quote escaping, multi-part `ObjectName`, `X'...'`).
    let quoted = Ident::with_quote('"', "a\"b");
    let obj = ObjectName::from(vec![Ident::new("cat"), quoted]);
    assert_eq!(obj.to_string(), "cat.\"a\"\"b\"");
    let hex_val = ValueWithSpan::from(Value::HexStringLiteral("CAFE".to_owned()));
    assert_eq!(hex_val.value.to_string(), "X'CAFE'");
    assert_eq!(hex_val.into_string(), None);
    assert_eq!(Value::Boolean(true).to_string(), "true");
    assert_eq!(Value::Boolean(false).to_string(), "false");
    let str_val = ValueWithSpan::from(Value::String("o'k".to_owned()));
    assert_eq!(str_val.value.to_string(), "'o''k'");
    assert_eq!(str_val.into_string().as_deref(), Some("o'k"));
}

#[test]
fn numeric_literals_support_sql2023_single_underscore_separators() {
    let parse_first_value = |sql: &str| {
        let stmt = parse(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
        let Statement::Query(q) = stmt else {
            panic!("expected query for `{sql}`");
        };
        let SetExpr::Select(sel) = q.body.as_ref() else {
            panic!("expected select for `{sql}`");
        };
        let SelectItem::UnnamedExpr(expr) = &sel.projection[0] else {
            panic!("expected unnamed expr for `{sql}`");
        };
        match &expr.kind {
            ExprKind::Value(v) => v.value.clone(),
            other => panic!("expected value for `{sql}`, got {other:?}"),
        }
    };

    assert_eq!(
        parse_first_value("SELECT 1_000_000"),
        Value::Number("1000000".to_owned())
    );
    assert_eq!(
        parse_first_value("SELECT 3.141_592"),
        Value::Number("3.141592".to_owned())
    );
    assert_eq!(
        parse_first_value("SELECT .5_0"),
        Value::Number(".50".to_owned())
    );
    assert_eq!(
        parse_first_value("SELECT 5_0."),
        Value::Number("50.".to_owned())
    );
    assert_eq!(
        parse_first_value("SELECT 1_000.2_5e-1_0"),
        Value::Number("1000.25e-10".to_owned())
    );
    assert_eq!(
        parse_first_value("SELECT 0xff_00"),
        Value::HexStringLiteral("ff00".to_owned())
    );
    assert_eq!(
        parse_first_value("SELECT 0XAB_CD"),
        Value::HexStringLiteral("ABCD".to_owned())
    );
    assert_eq!(
        parse_first_value("SELECT 0b1010_0101"),
        Value::Number("165".to_owned())
    );
    assert_eq!(
        parse_first_value("SELECT 0B1111_0000_1111"),
        Value::Number("3855".to_owned())
    );

    // Leading underscore is an identifier, not a numeric literal.
    let ident_stmt = parse("SELECT _100").unwrap();
    let Statement::Query(q) = ident_stmt else {
        panic!("expected query");
    };
    let SetExpr::Select(sel) = q.body.as_ref() else {
        panic!("expected select");
    };
    let SelectItem::UnnamedExpr(expr) = &sel.projection[0] else {
        panic!("expected unnamed expr");
    };
    assert!(
        matches!(&expr.kind, ExprKind::Identifier(id) if id.value == "_100"),
        "expected identifier `_100`, got {:?}",
        expr.kind
    );

    // Trailing, consecutive, boundary, or malformed underscores must be rejected.
    for bad in [
        "SELECT 100_",
        "SELECT 1__000",
        "SELECT 1_.0",
        "SELECT 1._0",
        "SELECT 1.5_",
        "SELECT 1.5__0",
        "SELECT 1e_5",
        "SELECT 1e+_5",
        "SELECT 1e5_",
        "SELECT 1e1__0",
        "SELECT 0x_ff",
        "SELECT 0xff_",
        "SELECT 0xff__00",
        "SELECT 0b",
        "SELECT 0b_101",
        "SELECT 0b101_",
        "SELECT 0b10__01",
        "SELECT 0b102",
        "SELECT ._5",
    ] {
        assert!(
            parse(bad).is_err(),
            "expected invalid numeric literal `{bad}` to be rejected"
        );
    }
}

#[test]
fn describe_query_and_truncate_table_syntax() {
    for sql in [
        "DESCRIBE SELECT 1 AS x",
        "DESC SELECT 1 + 2 AS s",
        "DESCRIBE (SELECT a, b FROM t)",
        "DESCRIBE (SELECT 1) UNION ALL SELECT 2",
        "DESCRIBE WITH c AS (SELECT 1 AS a) SELECT a FROM c",
        "DESCRIBE WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3) SELECT n FROM c",
        "DESCRIBE FROM t SELECT a",
        "DESCRIBE FROM t",
        "DESCRIBE VALUES (1, 'x')",
    ] {
        assert!(
            matches!(parse(sql).unwrap(), Statement::DescribeQuery(_)),
            "{sql}"
        );
    }

    assert!(matches!(
        parse(r#"DESCRIBE "select""#).unwrap(),
        Statement::Describe(name) if name.0.len() == 1 && name.0[0].value == "select"
    ));
    assert!(matches!(
        parse("DESCRIBE TABLE t").unwrap(),
        Statement::Describe(name) if name.0.len() == 1 && name.0[0].value == "t"
    ));
    assert!(parse("DESCRIBE TABLE SELECT 1").is_err());

    assert!(matches!(
        parse("TRUNCATE t").unwrap(),
        Statement::Truncate { name, if_exists: false } if name.0.len() == 1 && name.0[0].value == "t"
    ));
    assert!(matches!(
        parse("TRUNCATE TABLE t").unwrap(),
        Statement::Truncate { name, if_exists: false } if name.0.len() == 1 && name.0[0].value == "t"
    ));
    assert!(matches!(
        parse("TRUNCATE IF EXISTS t").unwrap(),
        Statement::Truncate { name, if_exists: true } if name.0.len() == 1 && name.0[0].value == "t"
    ));
    assert!(matches!(
        parse(r#"TRUNCATE TABLE IF EXISTS lake.sales."Orders""#).unwrap(),
        Statement::Truncate { name, if_exists: true }
            if name.0.iter().map(|p| p.value.as_str()).collect::<Vec<_>>() == ["lake", "sales", "Orders"]
    ));
    assert!(parse("TRUNCATE TABLE").is_err());
    assert!(parse("TRUNCATE IF EXISTS").is_err());
}
