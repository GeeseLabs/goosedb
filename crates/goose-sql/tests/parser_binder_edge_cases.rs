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

//! Adversarial parser and binder inputs. Every statement either binds or
//! returns a structured `SqlError` with an in-bounds span; none may panic or
//! exhaust a worker-sized stack.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;
use goose_sql::*;

/// Default stack of a spawned thread; binding must not rely on a larger main stack.
const WORKER_STACK: usize = 2 << 20;

struct Catalog(HashMap<String, Schema>);

impl SchemaProvider for Catalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.0.get(name).cloned()
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        Some(format!("/tmp/warehouse/{name}"))
    }
}

fn catalog() -> Catalog {
    let table = |fields: Vec<Field>| Schema::new(fields);
    Catalog(HashMap::from([
        (
            "t".to_owned(),
            table(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Float64, true),
            ]),
        ),
        (
            "u".to_owned(),
            table(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("d", DataType::Date32, true),
            ]),
        ),
        ("empty".to_owned(), Schema::empty()),
        (
            "v".to_owned(),
            table(vec![
                Field::new("A", DataType::Int32, false),
                Field::new("a b", DataType::Utf8, true),
            ]),
        ),
    ]))
}

fn bind(sql: &str) -> Result<SqlStatement, SqlError> {
    sql_to_plan(sql, &catalog()).map_err(|error| (*error).clone())
}

/// Output columns of a query.
fn columns(sql: &str) -> Vec<(String, DataType)> {
    match bind(sql) {
        Ok(SqlStatement::Query(plan)) => plan
            .schema()
            .fields
            .into_iter()
            .map(|f| (f.name, f.data_type))
            .collect(),
        other => panic!("{sql}: expected a query, got {other:?}"),
    }
}

fn names(sql: &str) -> Vec<String> {
    columns(sql).into_iter().map(|(name, _)| name).collect()
}

fn assert_spans_in_bounds(sql: &str, error: &SqlError) {
    for span in [error.span, error.related_span].into_iter().flatten() {
        assert!(
            sql.get(span.start..span.end).is_some(),
            "{sql}: span {span:?} is not a character range of the input ({error})"
        );
    }
}

fn rejected(sql: &str) -> SqlError {
    let error = match bind(sql) {
        Ok(statement) => panic!("{sql}: expected an error, got {statement:?}"),
        Err(error) => error,
    };
    assert_spans_in_bounds(sql, &error);
    error
}

fn assert_rejected(sql: &str, needle: &str) -> SqlError {
    let error = rejected(sql);
    assert!(
        error
            .message
            .to_lowercase()
            .contains(&needle.to_lowercase()),
        "{sql}: expected `{needle}` in `{}`",
        error.message
    );
    error
}

fn spanned_text<'a>(sql: &'a str, error: &SqlError) -> &'a str {
    let span = error
        .span
        .unwrap_or_else(|| panic!("{sql}: missing span ({error})"));
    &sql[span.start..span.end]
}

fn on_worker_stack(run: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(run)
        .expect("spawn worker")
        .join()
        .expect("worker completed without panicking");
}

#[test]
fn nesting_within_the_limit_binds_on_a_worker_stack() {
    on_worker_stack(|| {
        let n = 100;
        for sql in [
            format!("SELECT {}1{}", "(".repeat(n), ")".repeat(n)),
            format!("SELECT {}1", "- ".repeat(n)),
            format!("SELECT {}TRUE", "NOT ".repeat(n)),
            format!("SELECT {}1{}", "abs(".repeat(n), ")".repeat(n)),
            format!(
                "SELECT {}1{}",
                "CASE WHEN TRUE THEN ".repeat(n),
                " END".repeat(n)
            ),
            format!("SELECT {}1{}", "CAST(".repeat(n), " AS BIGINT)".repeat(n)),
            format!("SELECT {}1{}", "[".repeat(n), "][1]".repeat(n)),
        ] {
            assert_eq!(columns(&sql).len(), 1, "{}", &sql[..40]);
        }
        // Each derived table is bound through its own scope.
        let derived = format!(
            "SELECT * FROM {}t{}",
            "(SELECT * FROM ".repeat(n),
            ") x".repeat(n)
        );
        assert_eq!(names(&derived), ["a", "b", "c"]);
        let joined = format!(
            "SELECT * FROM {}t{}",
            "(SELECT * FROM ".repeat(60),
            ") x JOIN u USING (a)".repeat(60)
        );
        assert_eq!(names(&joined).len(), 3 + 60);
    });
}

#[test]
fn nesting_beyond_the_limit_reports_the_limit() {
    on_worker_stack(|| {
        for n in [129, 1_000, 50_000] {
            for sql in [
                format!("SELECT {}1{}", "(".repeat(n), ")".repeat(n)),
                format!("SELECT {}1", "- ".repeat(n)),
                format!("SELECT {}TRUE", "NOT ".repeat(n)),
                format!("SELECT {}1{}", "coalesce(".repeat(n), ")".repeat(n)),
                format!("SELECT {}1{}", "abs(".repeat(n), ")".repeat(n)),
                format!("SELECT {}1{}", "[".repeat(n), "]".repeat(n)),
                format!(
                    "SELECT {}1{}",
                    "CASE WHEN TRUE THEN ".repeat(n),
                    " END".repeat(n)
                ),
                format!("SELECT {}1{}", "(SELECT ".repeat(n), ")".repeat(n)),
                format!(
                    "SELECT * FROM {}t{}",
                    "(SELECT * FROM ".repeat(n),
                    ") x".repeat(n)
                ),
                format!(
                    "{}SELECT 1{}",
                    "WITH c AS (".repeat(n),
                    ") SELECT * FROM c".repeat(n)
                ),
                format!(
                    "SELECT 1 WHERE {}TRUE{}",
                    "EXISTS (SELECT 1 WHERE ".repeat(n),
                    ")".repeat(n)
                ),
            ] {
                let error = assert_rejected(&sql, "nesting limit exceeded");
                assert_eq!(error.code, ErrorCode::InvalidSql);
                // Recursive productions report each parsing context once.
                assert!(error.message.len() < 200, "{}", error.message);
                assert!(validate_sql_syntax(&sql).is_err());
            }
        }
    });
}

#[test]
fn long_flat_chains_bind_without_recursion_limits() {
    on_worker_stack(|| {
        let n = 5_000;
        let chain = |item: &str, sep: &str| vec![item; n].join(sep);
        for sql in [
            format!("SELECT {}", chain("1", " + ")),
            format!("SELECT {}", chain("TRUE", " AND ")),
            format!("SELECT 1 FROM t WHERE {}", chain("a = 1", " OR ")),
            format!("SELECT {}", chain("'x'", " || ")),
            format!("SELECT 1{}", "::BIGINT".repeat(n)),
            format!("SELECT a FROM t GROUP BY {}", chain("a", ", ")),
            format!("SELECT 1 {}", "/* comment */ ".repeat(n)),
        ] {
            assert_eq!(columns(&sql).len(), 1, "{}", &sql[..40]);
        }
        let wide = (0..n)
            .map(|i| format!("a AS c{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(columns(&format!("SELECT {wide} FROM t")).len(), n);
    });
}

fn assert_set_operator_chain_binds(op: &'static str, n: usize) {
    on_worker_stack(move || {
        let sql = format!(
            "SELECT a FROM t{}",
            format!(" {op} SELECT a FROM t").repeat(n)
        );
        assert_eq!(names(&sql), ["a"], "{op}");
    });
}

// Set operators build a left-deep syntax tree that is released iteratively.
#[test]
fn long_set_operator_chains_bind_without_recursion_limits() {
    for op in ["UNION", "EXCEPT", "INTERSECT"] {
        assert_set_operator_chain_binds(op, 5_000);
    }
}

// Each operator appends to one flat union. Moving the earlier inputs at every operator would
// make this length take minutes in a debug build.
#[test]
fn a_hundred_thousand_union_all_branches_bind_without_recursion_limits() {
    assert_set_operator_chain_binds("UNION ALL", 100_000);
}

#[test]
fn clause_errors_keep_the_offending_expression_span() {
    for (sql, expected) in [
        ("SELECT count(*), b AS label FROM t GROUP BY a", "b"),
        ("SELECT count(*) FROM t HAVING a > 0", "a > 0"),
        ("SELECT count(*) FROM t ORDER BY b", "b"),
        ("SELECT a FROM t WHERE sum(a) > 0", "sum(a) > 0"),
        ("SELECT a FROM t GROUP BY sum(a)", "sum(a)"),
        ("SELECT sum(max(a)) FROM t", "sum(max(a))"),
        ("SELECT a FROM t GROUP BY 2", "2"),
        ("SELECT a FROM t ORDER BY 2", "2"),
        ("SELECT * FROM missing", "missing"),
        ("SELECT * FROM t JOIN u USING (b)", "b"),
        ("SELECT a FROM t WHERE missing > 1", "missing"),
    ] {
        assert_eq!(spanned_text(sql, &rejected(sql)), expected, "{sql}");
    }
}

#[test]
fn malformed_tokens_are_rejected_at_their_position() {
    for (sql, needle, token) in [
        ("SELECT X'1'", "even number of digits", "X'1'"),
        ("SELECT x'zz'", "Invalid hex digit", "x'zz'"),
    ] {
        let error = assert_rejected(sql, needle);
        assert_eq!(spanned_text(sql, &error), token, "{sql}");
    }
    for (sql, needle, token) in [
        ("SELECT 'open", "Unterminated quoted token", "'open"),
        ("SELECT \"open", "Unterminated quoted token", "\"open"),
        ("SELECT `open", "Unterminated quoted token", "`open"),
        ("SELECT 'a''", "Unterminated quoted token", "'a''"),
        ("SELECT 1 /* open", "Unterminated block comment", "/* open"),
        (
            "/* /* nested */ SELECT 1",
            "Unterminated block comment",
            "/* /* nested */ SELECT 1",
        ),
        ("SELECT E'\\'", "escape string", "E'\\'"),
        ("SELECT E'\\u0000'", "escape string", "E'\\u0000'"),
        ("SELECT E'\\uD800'", "escape string", "E'\\uD800'"),
        ("SELECT E'\\777'", "escape string", "E'\\777'"),
        ("SELECT N'open", "Unterminated national string", "N'open"),
        (
            "SELECT $tag$open",
            "Unterminated dollar-quoted",
            "$tag$open",
        ),
        ("SELECT 0x", "Expected hexadecimal digits", "0x"),
    ] {
        let error = assert_rejected(sql, needle);
        assert_eq!(spanned_text(sql, &error), token, "{sql}");
        assert!(validate_sql_syntax(sql).is_err(), "{sql}");
    }
}

#[test]
fn numbers_glued_to_names_are_not_split_into_an_alias() {
    // Each would otherwise bind as a number followed by an implicit alias or malformed separator.
    for (sql, literal) in [
        ("SELECT 100_", "100_"),
        ("SELECT 1__0 FROM t", "1__0"),
        ("SELECT 1__000", "1__000"),
        ("SELECT 1_.0", "1_"),
        ("SELECT 1._0", "1._0"),
        ("SELECT 1e_5", "1e_5"),
        ("SELECT 1e5_", "1e5_"),
        ("SELECT 0x_ff", "0x_ff"),
        ("SELECT 0xff_", "0xff_"),
        ("SELECT 0xff__00", "0xff__00"),
        ("SELECT 0b", "0b"),
        ("SELECT 0b_101", "0b_101"),
        ("SELECT 0b101_", "0b101_"),
        ("SELECT 0b10__01", "0b10__01"),
        ("SELECT 0b102", "0b102"),
        ("SELECT 0o17", "0o17"),
        ("SELECT 123abc, 2", "123abc"),
        ("SELECT 1e", "1e"),
        ("SELECT 1ea", "1ea"),
        ("SELECT 1.a", "1.a"),
        ("SELECT 5.e1x", "5.e1x"),
        ("SELECT 0x1Fg", "0x1Fg"),
        ("SELECT 2day", "2day"),
        ("SELECT 1$", "1$"),
        ("SELECT 1é", "1é"),
    ] {
        let error = assert_rejected(sql, "Invalid numeric literal");
        assert_eq!(spanned_text(sql, &error), literal);
    }
    for (sql, expected) in [
        ("SELECT 1 e", "e"),
        ("SELECT 1e0 AS e", "e"),
        ("SELECT 1_000_000", "1000000"),
        ("SELECT 3.141_592", "3.141592"),
        ("SELECT 0b1010_0101", "165"),
        ("SELECT 1.5e3", "1500"),
        ("SELECT .5e1", "5"),
        ("SELECT 5.e1", "50"),
        ("SELECT 1E+5", "100000"),
        ("SELECT (1)x", "x"),
    ] {
        assert_eq!(names(sql), [expected], "{sql}");
    }
}

#[test]
fn numeric_literals_choose_exact_types_and_reject_overflow() {
    for (sql, expected) in [
        ("SELECT 0", DataType::Int64),
        ("SELECT -0", DataType::Int64),
        ("SELECT 00", DataType::Int64),
        ("SELECT 9223372036854775807", DataType::Int64),
        ("SELECT -9223372036854775808", DataType::Int64),
        ("SELECT - 9223372036854775808", DataType::Int64),
        ("SELECT 9223372036854775808", DataType::Decimal(19, 0)),
        ("SELECT -9223372036854775809", DataType::Decimal(19, 0)),
        ("SELECT -(9223372036854775808)", DataType::Decimal(19, 0)),
        ("SELECT 18446744073709551616", DataType::Decimal(20, 0)),
        (
            "SELECT 99999999999999999999999999999999999999",
            DataType::Decimal(38, 0),
        ),
        ("SELECT .5", DataType::Decimal(1, 1)),
        ("SELECT 5.", DataType::Decimal(1, 0)),
        ("SELECT 0.0", DataType::Decimal(1, 1)),
        ("SELECT 000.000", DataType::Decimal(3, 3)),
        (
            "SELECT 12345678901234567890.123456789012345678",
            DataType::Decimal(38, 18),
        ),
        ("SELECT 1e308", DataType::Float64),
        ("SELECT 1e-99999", DataType::Float64),
        ("SELECT -0.0e0", DataType::Float64),
        ("SELECT 0x1F", DataType::Binary),
        ("SELECT 0xff_00", DataType::Binary),
        ("SELECT 1_000_000", DataType::Int64),
        ("SELECT 3.141_592", DataType::Decimal(7, 6)),
        ("SELECT 0b1010_0101", DataType::Int64),
        ("SELECT -0b1010_0101", DataType::Int64),
        ("SELECT 1_000e1_0", DataType::Float64),
        ("SELECT 1 UNION ALL SELECT 2.5", DataType::Decimal(20, 1)),
        (
            "SELECT 2147483647 UNION ALL SELECT 9223372036854775807",
            DataType::Int64,
        ),
    ] {
        assert_eq!(columns(sql)[0].1, expected, "{sql}");
    }
    // Parsing saturates a huge exponent to infinity; a literal must not.
    for (sql, literal) in [
        ("SELECT 1e309", "1e309"),
        ("SELECT 1e99999", "1e99999"),
        ("SELECT -1e99999", "1e99999"),
        ("SELECT CAST(1e400 AS INT)", "1e400"),
        ("SELECT a FROM t WHERE c < 1E400", "1E400"),
    ] {
        let error = assert_rejected(sql, "out of range");
        assert_eq!(error.code, ErrorCode::Overflow, "{sql}");
        assert_eq!(spanned_text(sql, &error), literal);
    }
    for (sql, needle) in [
        ("SELECT - -9223372036854775808", "overflow on negation"),
        ("SELECT -(-9223372036854775808)", "overflow on negation"),
        (
            "SELECT 999999999999999999999999999999999999999",
            "Invalid DECIMAL(39,0)",
        ),
        (
            "SELECT 0.00000000000000000000000000000000000000001",
            "Invalid DECIMAL(41,41)",
        ),
        ("SELECT CAST(1 AS DECIMAL(0,0))", "Invalid DECIMAL(0,0)"),
        ("SELECT CAST(1 AS DECIMAL(5,6))", "Invalid DECIMAL(5,6)"),
        ("SELECT CAST(1 AS DECIMAL(5,-1))", "Invalid DECIMAL(5,-1)"),
        ("SELECT CAST(1 AS DECIMAL(39,0))", "Invalid DECIMAL(39,0)"),
        (
            "SELECT CAST(1 AS DECIMAL(4294967296,0))",
            "Invalid decimal precision",
        ),
        (
            "SELECT CAST(1 AS DECIMAL(99999999999999999999))",
            "unsigned integer",
        ),
        ("SELECT CAST(1 AS FLOAT(0))", "between 1 and 53"),
        ("SELECT CAST(1 AS XML)", "Unsupported SQL type: XML"),
        (
            "SELECT CAST(1 AS DATE UNSIGNED)",
            "UNSIGNED requires an integer",
        ),
        (
            "SELECT 1 LIMIT 18446744073709551616",
            "Invalid LIMIT/OFFSET",
        ),
        ("SELECT 1 LIMIT 1.5", "Invalid LIMIT/OFFSET"),
        ("SELECT 1 LIMIT -1", "integer literal for LIMIT/OFFSET"),
        ("SELECT [1][99999999999999999999]", "requires an integer"),
    ] {
        assert_rejected(sql, needle);
    }
}

#[test]
fn quoted_identifiers_keywords_and_case_folding() {
    assert_eq!(
        names("SELECT \"a\"\"b\" FROM (SELECT 1 AS \"a\"\"b\") s"),
        ["a\"b"]
    );
    assert_eq!(names("SELECT 1 AS \"\"\"\""), ["\""]);
    assert_eq!(names("SELECT `a``b` FROM (SELECT 1 AS `a``b`) s"), ["a`b"]);
    assert_eq!(
        names("SELECT 1 AS \"select\", 2 AS from, 3 AS limit"),
        ["select", "from", "limit"]
    );
    assert_eq!(names("SELECT \"limit\".a FROM t \"limit\""), ["a"]);
    assert_eq!(names("SELECT 名字 FROM (SELECT 1 AS 名字) s"), ["名字"]);
    assert_eq!(names("SELECT 1 AS \"😀\""), ["😀"]);
    // Unquoted names match case-insensitively; quoted names match exactly.
    assert_eq!(names("SELECT A FROM v"), ["A"]);
    assert_eq!(names("SELECT \"A\" FROM v"), ["A"]);
    assert_eq!(names("SELECT T.a FROM t"), ["a"]);
    assert_eq!(
        names("SELECT \"a\" FROM (SELECT 1 AS \"A\", 2 AS \"a\") s"),
        ["a"]
    );
    assert_eq!(names("SELECT a AS x FROM t ORDER BY X"), ["x"]);
    for (sql, needle) in [
        ("SELECT \"a\" FROM v", "Column 'a' not found"),
        ("SELECT \"T\".a FROM t", "Column 'T.a' not found"),
        (
            "SELECT a FROM t AS T WHERE \"T\".a = 1",
            "Column 'T.a' not found",
        ),
        ("SELECT \"\" FROM t", "Column '' not found"),
        (
            "SELECT a FROM (SELECT 1 AS \"A\", 2 AS \"a\") s",
            "Ambiguous",
        ),
        (
            "SELECT a AS \"X\" FROM t ORDER BY \"x\"",
            "Column 'x' not found",
        ),
        ("SELECT 1 select", "end of statement"),
        ("SELECT 1 AS 😀", "quoted alias"),
        ("SELECT a FROM t AS 1", "Expected identifier"),
        ("SELECT $", "Expected identifier"),
        ("CREATE TEMP TABLE \"\" (x INT)", "non-empty table name"),
        ("DROP TABLE \"\"", "non-empty table name"),
        ("DESCRIBE \"\"", "requires a table name"),
        ("SHOW TABLES FROM \"\"", "cannot be empty"),
    ] {
        assert_rejected(sql, needle);
    }
}

#[test]
fn dollar_quoted_strings_bind_like_string_literals() {
    assert_eq!(
        columns("SELECT $$a$$, $tag$b$$c$tag$"),
        [
            ("a".to_owned(), DataType::Utf8),
            ("b$$c".to_owned(), DataType::Utf8)
        ]
    );
    assert_eq!(columns("SELECT $$a$$ || 'b'")[0].1, DataType::Utf8);
    assert_eq!(columns("SELECT DATE $$2020-01-01$$")[0].1, DataType::Date32);
    assert_eq!(columns("SELECT $é$;$é$")[0].1, DataType::Utf8);
}

#[test]
fn comments_terminators_and_script_framing() {
    for sql in [
        "/* /* nested */ */ SELECT 1",
        "SELECT 1 -- trailing",
        "SELECT 1;",
        "SELECT 1 ; ;",
        "SELECT 1 /* ; */ ;",
        "SELECT x.a /* a */ FROM /* b */ t x",
        "SELECT ';'",
    ] {
        assert_eq!(columns(sql).len(), 1, "{sql}");
    }
    for (sql, needle) in [
        (";", "Expected a SQL statement"),
        (";;", "Expected a SQL statement"),
        ("-- only a comment", "Expected a SQL statement"),
        ("/* only */", "Expected a SQL statement"),
        ("", "Expected a SQL statement"),
        ("SELECT 1; SELECT 2", "end of statement"),
        ("SELECT", "Expected identifier"),
    ] {
        assert_rejected(sql, needle);
    }
    validate_sql_syntax("-- only a comment").unwrap();
    validate_sql_syntax("/* a */ /* b /* c */ */").unwrap();
    assert_eq!(
        strip_leading_sql_comments("/* a /* b */ */ -- c\n SELECT 1"),
        "SELECT 1"
    );
    for (script, expected) in [
        (
            "SELECT ';'; SELECT \"a;b\" FROM t; SELECT 2",
            vec!["SELECT ';'", "SELECT \"a;b\" FROM t", "SELECT 2"],
        ),
        (
            "SELECT $tag$a;b$tag$; SELECT 1",
            vec!["SELECT $tag$a;b$tag$", "SELECT 1"],
        ),
        // Dollar-quote tags follow the lexer's Unicode word rules.
        (
            "SELECT $é$a;b$é$; SELECT $_x1é$;$_x1é$; SELECT 2",
            vec!["SELECT $é$a;b$é$", "SELECT $_x1é$;$_x1é$", "SELECT 2"],
        ),
        ("SELECT $1; SELECT 2", vec!["SELECT $1", "SELECT 2"]),
        (
            "SELECT E'\\';'; SELECT 1",
            vec!["SELECT E'\\';'", "SELECT 1"],
        ),
        (
            "SELECT 1 /* ; /* ; */ ; */; -- ;\nSELECT 2",
            vec!["SELECT 1 /* ; /* ; */ ; */", "-- ;\nSELECT 2"],
        ),
        (";;; ; ", vec![]),
    ] {
        assert_eq!(split_sql_statements(script), expected, "{script}");
        for statement in split_sql_statements(script) {
            // Each framed statement lexes on its own: no quote spans a boundary.
            if let Err(error) = validate_sql_syntax(&statement) {
                assert!(
                    !error.message.contains("Unterminated"),
                    "{statement}: {error}"
                );
            }
        }
    }
}

#[test]
fn using_and_natural_joins_merge_each_column_once() {
    assert_eq!(
        names("SELECT * FROM t JOIN u USING (a)"),
        ["a", "b", "c", "d"]
    );
    assert_eq!(names("SELECT t.a, u.a FROM t JOIN u USING (a)"), ["a", "a"]);
    assert_eq!(names("SELECT * FROM t NATURAL JOIN t"), ["a", "b", "c"]);
    assert_eq!(
        names("SELECT * FROM t JOIN u USING (a) JOIN t t3 USING (a)"),
        ["a", "b", "c", "d", "b", "c"]
    );
    assert_eq!(
        columns(
            "SELECT a FROM (SELECT CAST(1 AS INT) AS a) s1 FULL JOIN (SELECT 1 AS a) s2 USING (a)"
        ),
        [("a".to_owned(), DataType::Int64)]
    );
    assert_eq!(
        names(
            "SELECT a FROM (SELECT 1 AS a) s1 FULL JOIN (SELECT 2 AS a) s2 USING (a) FULL JOIN (SELECT 3 AS a) s3 USING (a)"
        ),
        ["a"]
    );
    for (sql, needle, token) in [
        (
            "SELECT * FROM t JOIN u USING (a, a)",
            "appears more than once in USING",
            Some("a"),
        ),
        (
            "SELECT * FROM t JOIN u USING (a, A)",
            "appears more than once in USING",
            Some("A"),
        ),
        (
            "SELECT * FROM t JOIN u USING (b)",
            "Column 'b' not found",
            None,
        ),
        (
            "SELECT * FROM t JOIN u USING (zz)",
            "Column 'zz' not found",
            None,
        ),
        (
            "SELECT * FROM (SELECT 1 AS a) s1 JOIN (SELECT 'x' AS a) s2 USING (a)",
            "Incompatible types in USING column 'a'",
            None,
        ),
        (
            "SELECT * FROM (SELECT 1 AS a, 2 AS a) s JOIN t USING (a)",
            "Ambiguous",
            None,
        ),
        ("SELECT * FROM t JOIN u ON a = a", "Ambiguous", Some("a")),
        ("SELECT a FROM t, t", "Ambiguous", Some("a")),
        (
            "SELECT * FROM t JOIN u USING (a) JOIN u u2 ON u2.a = a",
            "Ambiguous",
            Some("a"),
        ),
        (
            "SELECT u.d FROM t SEMI JOIN u ON t.a = u.a",
            "Column 'u.d' not found",
            Some("u.d"),
        ),
    ] {
        let error = assert_rejected(sql, needle);
        if let Some(token) = token {
            assert_eq!(spanned_text(sql, &error), token, "{sql}");
        }
    }
}

#[test]
fn column_alias_lists_are_distinct_and_fit_the_relation() {
    assert_eq!(
        names("SELECT * FROM (VALUES (1, 2)) s(x)"),
        ["x", "column2"]
    );
    assert_eq!(
        names("SELECT * FROM (VALUES (1, 2)) s(\"x\", \"X\")"),
        ["x", "X"]
    );
    assert_eq!(names("SELECT * FROM t s(x) WHERE x = 1"), ["x", "b", "c"]);
    assert_eq!(
        names("WITH c(x) AS (SELECT 1, 2) SELECT * FROM c"),
        ["x", "2"]
    );
    for (sql, needle, token) in [
        (
            "SELECT * FROM (VALUES (1, 2)) s(x, x)",
            "Duplicate column alias 'x'",
            "x",
        ),
        (
            "SELECT * FROM (VALUES (1, 2)) s(x, X)",
            "Duplicate column alias 'x'",
            "X",
        ),
        ("SELECT * FROM t s(x, x)", "Duplicate column alias 'x'", "x"),
        (
            "WITH c(x, x) AS (SELECT 1, 2) SELECT * FROM c",
            "Duplicate column alias 'x'",
            "x",
        ),
        (
            "SELECT * FROM t s(a, b, c, d)",
            "names 4 columns, but the relation has 3",
            "d",
        ),
        (
            "SELECT * FROM (SELECT 1) s(a, b)",
            "names 2 columns, but the relation has 1",
            "b",
        ),
        (
            "WITH c(x, y) AS (SELECT 1) SELECT * FROM c",
            "names 2 columns, but the relation has 1",
            "y",
        ),
        (
            "SELECT * FROM UNNEST([1], [2]) s(x, x)",
            "Duplicate column alias 'x'",
            "x",
        ),
        (
            "SELECT * FROM UNNEST([1]) WITH ORDINALITY s(x, n, extra)",
            "names 3 columns, but the relation has 2",
            "extra",
        ),
        (
            "SELECT * FROM t, UNNEST([1]) s(x, y)",
            "names 2 columns, but the relation has 1",
            "y",
        ),
    ] {
        let error = assert_rejected(sql, needle);
        assert_eq!(spanned_text(sql, &error), token, "{sql}");
    }
    assert_rejected(
        "SELECT * FROM t AS s(x) WHERE s.a = 1",
        "Column 's.a' not found",
    );
    assert_rejected(
        "SELECT * FROM (SELECT 1 AS x) AS s(y) WHERE x = 1",
        "Column 'x' not found",
    );
}

#[test]
fn aggregates_reject_ungrouped_columns_by_clause() {
    for (sql, column, clause) in [
        ("SELECT b FROM t GROUP BY a", "b", "SELECT"),
        ("SELECT * FROM t GROUP BY a", "b", "SELECT"),
        ("SELECT count(*), a FROM t", "a", "SELECT"),
        ("SELECT a FROM t GROUP BY ()", "a", "SELECT"),
        ("SELECT a FROM t GROUP BY -1", "a", "SELECT"),
        ("SELECT a FROM t GROUP BY a + 1", "a", "SELECT"),
        ("SELECT a + 1 FROM t GROUP BY 1 + a", "a", "SELECT"),
        ("SELECT a FROM t QUALIFY count(*) > 1", "a", "SELECT"),
        ("SELECT b AS a FROM t GROUP BY a", "b", "SELECT"),
        (
            "SELECT t1.b FROM t t1 JOIN t t2 USING (a) GROUP BY t2.b",
            "b",
            "SELECT",
        ),
        (
            "SELECT a, sum(c) OVER (PARTITION BY b) FROM t GROUP BY a",
            "c",
            "SELECT",
        ),
        (
            "SELECT a, sum(a) OVER (PARTITION BY b) FROM t GROUP BY a",
            "b",
            "SELECT",
        ),
        (
            "SELECT sum(sum(a)) OVER (ORDER BY a) FROM t GROUP BY b",
            "a",
            "SELECT",
        ),
        ("SELECT a FROM t GROUP BY a ORDER BY b", "b", "ORDER BY"),
        ("SELECT sum(a) FROM t ORDER BY a", "a", "ORDER BY"),
        (
            "SELECT a + 1 AS k FROM t GROUP BY a + 1 ORDER BY a",
            "a",
            "ORDER BY",
        ),
        (
            "SELECT a, count(*) FROM t GROUP BY 1 ORDER BY 2, b",
            "b",
            "ORDER BY",
        ),
        ("SELECT a FROM t GROUP BY a HAVING b IS NULL", "b", "HAVING"),
        (
            "SELECT a FROM t GROUP BY a QUALIFY row_number() OVER (ORDER BY b) = 1",
            "b",
            "QUALIFY",
        ),
        // A correlated subquery reads the aggregate's output, not its input rows,
        // including under extended grouping, which drops unread input columns.
        (
            "SELECT a, (SELECT max(d) FROM u WHERE u.a = t.c) FROM t GROUP BY ROLLUP (a)",
            "c",
            "SELECT",
        ),
        (
            "SELECT a, (SELECT max(d) FROM u WHERE u.a = t.c) FROM t GROUP BY CUBE (a)",
            "c",
            "SELECT",
        ),
        (
            "SELECT a, (SELECT max(d) FROM u WHERE u.a = t.c) FROM t GROUP BY GROUPING SETS ((a), ())",
            "c",
            "SELECT",
        ),
        (
            "SELECT (SELECT max(d) FROM u WHERE u.a = t.c) FROM t GROUP BY ()",
            "c",
            "SELECT",
        ),
        (
            "SELECT a FROM t GROUP BY ROLLUP (a) HAVING (SELECT b) IS NULL",
            "b",
            "HAVING",
        ),
        // Later operator expressions are checked after earlier ones are skipped.
        (
            "SELECT a, (SELECT max(u.d) FROM u JOIN u u2 ON u.a = u2.a AND u2.d IS NULL AND u2.a = t.c) FROM t GROUP BY a",
            "c",
            "SELECT",
        ),
        (
            "SELECT a, (SELECT count(*) FROM u WHERE u.a > 0 GROUP BY u.d HAVING max(u.a) > t.c) FROM t GROUP BY a",
            "c",
            "SELECT",
        ),
        // Only the subquery aggregate's own argument reads the outer group.
        (
            "SELECT a, (SELECT sum(t.c) FROM u WHERE u.a = t.c) FROM t GROUP BY a",
            "c",
            "SELECT",
        ),
        (
            "SELECT a, (SELECT sum(t.c) + t.c FROM u) FROM t GROUP BY a",
            "c",
            "SELECT",
        ),
        (
            "SELECT a, (SELECT max(d) FROM u WHERE u.a = t.c) FROM t GROUP BY a",
            "c",
            "SELECT",
        ),
        (
            "SELECT a FROM t GROUP BY a HAVING (SELECT b) IS NULL",
            "b",
            "HAVING",
        ),
        (
            "SELECT a FROM t GROUP BY a HAVING EXISTS (SELECT 1 FROM u WHERE u.a = t.c)",
            "c",
            "HAVING",
        ),
        (
            "SELECT a FROM t GROUP BY a ORDER BY (SELECT max(d) FROM u WHERE u.a = t.c)",
            "c",
            "ORDER BY",
        ),
        (
            "SELECT a, (SELECT (SELECT max(d) FROM u WHERE u.a = t.c)) FROM t GROUP BY a",
            "c",
            "SELECT",
        ),
        (
            "SELECT a, (SELECT max(x) FROM u, LATERAL (SELECT t.c AS x) s) FROM t GROUP BY a",
            "c",
            "SELECT",
        ),
        (
            "SELECT a, 1 IN (SELECT u.a FROM u WHERE u.d IS NULL OR t.b = 'x') FROM t GROUP BY a",
            "b",
            "SELECT",
        ),
    ] {
        let error = assert_rejected(
            sql,
            &format!("Column \"{column}\" in {clause} must appear in GROUP BY"),
        );
        assert!(!error.message.contains("__"), "{sql}: {error}");
        assert!(!spanned_text(sql, &error).is_empty(), "{sql}");
    }
    for sql in [
        "SELECT a FROM t GROUP BY 1",
        "SELECT a AS z, count(*) AS n FROM t GROUP BY z HAVING n > 1 AND z > 0",
        "SELECT a + 1 AS a FROM t GROUP BY a",
        "SELECT a + 1 AS k FROM t GROUP BY a + 1 ORDER BY k",
        "SELECT (a + 1) * 2 FROM t GROUP BY a + 1",
        "SELECT a FROM t GROUP BY a ORDER BY sum(c), count(*) OVER ()",
        "SELECT a, GROUPING(a) FROM t GROUP BY ROLLUP (a) ORDER BY GROUPING(a)",
        "SELECT sum(sum(a)) OVER (ORDER BY b) FROM t GROUP BY b",
        "SELECT a, (SELECT max(d) FROM u WHERE u.a = t.a) FROM t GROUP BY a",
        "SELECT a, (SELECT max(d) FROM u WHERE u.a = t.a) FROM t GROUP BY ROLLUP (a)",
        "SELECT a, (SELECT max(x) FROM u, LATERAL (SELECT t.a + u.a AS x) s) FROM t GROUP BY a",
        "SELECT a, count(*) FROM t GROUP BY a HAVING EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
        "SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > (SELECT count(*) FROM u WHERE u.a = t.a)",
        "SELECT (SELECT count(*) FROM u WHERE u.a > 0 GROUP BY u.d HAVING max(u.a) > 1) FROM t",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a HAVING count(*) > 0)",
        "SELECT DISTINCT a, count(*) FROM t GROUP BY a ORDER BY a",
        "SELECT a FROM t GROUP BY a QUALIFY row_number() OVER (ORDER BY sum(c)) = 1",
    ] {
        bind(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    // A relation may legitimately expose no columns.
    assert!(names("SELECT * FROM empty").is_empty());
    // An outer column aggregated inside a subquery is left to dependent-join planning.
    for sql in [
        "SELECT a, (SELECT sum(t.c)) FROM t GROUP BY a",
        "SELECT a, (SELECT sum(t.c) FROM u WHERE u.a = t.a) FROM t GROUP BY ROLLUP (a)",
    ] {
        bind(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[test]
fn ordinals_aliases_and_set_operation_ordering() {
    assert_eq!(
        names("SELECT a, count(*) FROM t GROUP BY 1 ORDER BY 2 DESC NULLS LAST, 1"),
        ["a", "COUNT(*)"]
    );
    assert_eq!(
        columns("SELECT b AS a FROM t ORDER BY a")[0].1,
        DataType::Utf8
    );
    assert_eq!(
        columns("SELECT b AS a FROM t WHERE a = 1")[0].1,
        DataType::Utf8
    );
    assert_eq!(
        names("SELECT a AS x FROM t WHERE x > 0 GROUP BY x HAVING x > 0 ORDER BY x"),
        ["x"]
    );
    assert_eq!(
        names("SELECT b AS a, a AS b FROM t ORDER BY a, b"),
        ["a", "b"]
    );
    for sql in [
        "SELECT a FROM t UNION SELECT a FROM u ORDER BY a NULLS FIRST",
        "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1 DESC NULLS LAST",
        "SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY 1 NULLS LAST, a DESC",
        "SELECT a FROM t INTERSECT SELECT a FROM u ORDER BY 1 NULLS FIRST LIMIT 1",
        "SELECT a FROM t EXCEPT ALL SELECT a FROM u ORDER BY a DESC NULLS FIRST",
        "SELECT a FROM t UNION SELECT a FROM u ORDER BY A",
        "SELECT a FROM t UNION SELECT a FROM u ORDER BY a + 1",
        "(SELECT a FROM t ORDER BY a LIMIT 1) UNION ALL (SELECT a FROM u ORDER BY a LIMIT 1) ORDER BY 1",
        "SELECT * FROM ((SELECT a FROM t) UNION (SELECT a FROM u)) s ORDER BY 1",
        "VALUES (1), (2) ORDER BY 1 DESC NULLS FIRST",
    ] {
        assert_eq!(names(sql).len(), 1, "{sql}");
    }
    assert_eq!(
        names("SELECT a AS x FROM t UNION SELECT a AS y FROM u ORDER BY x"),
        ["x"]
    );
    for (sql, needle) in [
        ("SELECT a FROM t GROUP BY 0", "GROUP BY ordinal is outside"),
        ("SELECT a FROM t GROUP BY 2", "GROUP BY ordinal is outside"),
        (
            "SELECT a FROM t GROUP BY 18446744073709551617",
            "GROUP BY ordinal is outside",
        ),
        (
            "SELECT a, count(*) FROM t GROUP BY 1, 2",
            "not allowed in GROUP BY",
        ),
        ("SELECT a FROM t ORDER BY 0", "ORDER BY ordinal is outside"),
        (
            "SELECT a FROM t ORDER BY 18446744073709551617",
            "ORDER BY ordinal is outside",
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY 2",
            "ORDER BY ordinal is outside",
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY t.a",
            "Column 't.a' not found",
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY b",
            "Column 'b' not found",
        ),
        (
            "SELECT a AS x FROM t UNION SELECT a AS y FROM u ORDER BY y",
            "Column 'y' not found",
        ),
        (
            "SELECT a FROM t ORDER BY a UNION SELECT a FROM u",
            "end of statement",
        ),
        ("SELECT a AS x, b AS x FROM t ORDER BY x", "Ambiguous"),
        ("SELECT x FROM (SELECT 1 AS x, 2 AS x) s", "Ambiguous"),
        (
            "SELECT a, sum(c) AS a FROM t GROUP BY a ORDER BY a",
            "Ambiguous",
        ),
        (
            "SELECT DISTINCT a FROM t ORDER BY b",
            "Column 'b' not found",
        ),
        (
            "SELECT a FROM t UNION SELECT a, b FROM t",
            "column count mismatch",
        ),
        (
            "SELECT a FROM t UNION SELECT b FROM t",
            "Incompatible types in set operation",
        ),
        (
            "SELECT 1 UNION SELECT 'x'",
            "Incompatible types in set operation",
        ),
        (
            "SELECT CAST(1 AS DECIMAL(38,2)) UNION ALL SELECT CAST(1 AS DECIMAL(38,0))",
            "maximum is 38",
        ),
        ("SELECT a FROM t ORDER BY a NULLS MIDDLE", "FIRST or LAST"),
        ("SELECT a FROM t LIMIT 1 LIMIT 2", "end of statement"),
    ] {
        assert_rejected(sql, needle);
    }
}

#[test]
fn numeric_range_requires_one_numeric_key_and_valid_constants() {
    for frame in [
        "RANGE 1 PRECEDING",
        "ORDER BY a, c RANGE 1 PRECEDING",
        "ORDER BY b RANGE 1 PRECEDING",
        "ORDER BY a RANGE -1 PRECEDING",
        "ORDER BY a RANGE NULL PRECEDING",
        "ORDER BY a RANGE '2' PRECEDING",
        "ORDER BY a RANGE CAST('NaN' AS DOUBLE) PRECEDING",
        "ORDER BY a RANGE a PRECEDING",
        "ORDER BY a RANGE BETWEEN 1 FOLLOWING AND 1 PRECEDING",
        "ORDER BY a RANGE BETWEEN CURRENT ROW AND 1 PRECEDING",
        "ORDER BY a RANGE 1 FOLLOWING",
        "ORDER BY a ROWS 1.5 PRECEDING",
    ] {
        let sql = format!("SELECT COUNT(*) OVER ({frame}) FROM t");
        assert_eq!(rejected(&sql).code, ErrorCode::InvalidSql, "{sql}");
    }
    bind("SELECT COUNT(*) OVER (ORDER BY c RANGE BETWEEN (1 + 2) PRECEDING AND 1e-1 FOLLOWING) FROM t").unwrap();
}

#[test]
fn wildcard_modifiers_named_windows_and_qualify() {
    for sql in ["SELECT 1, *", "SELECT 1, * EXCLUDE (a)"] {
        let error = assert_rejected(sql, "SELECT * requires a FROM clause");
        assert!(spanned_text(sql, &error).starts_with('*'), "{sql}");
    }
    assert_eq!(names("SELECT * EXCLUDE (a) FROM t"), ["b", "c"]);
    assert_eq!(names("SELECT * EXCLUDE (A) FROM t"), ["b", "c"]);
    assert_eq!(
        names("SELECT * EXCLUDE (b) REPLACE (1 AS a) FROM t"),
        ["a", "c"]
    );
    assert_eq!(
        columns("SELECT * REPLACE (CAST(a AS VARCHAR) AS a) FROM t")[0].1,
        DataType::Utf8
    );
    assert_eq!(
        names("SELECT * EXCLUDE (a) FROM t JOIN u USING (a)"),
        ["b", "c", "d"]
    );
    assert_eq!(
        names("SELECT * EXCLUDE (t.a) FROM t JOIN u ON t.a = u.a"),
        ["b", "c", "a", "d"]
    );
    assert_eq!(names("SELECT * RENAME (a AS z) FROM t"), ["z", "b", "c"]);
    assert_eq!(
        names(
            "SELECT a, row_number() OVER w AS rn FROM t WINDOW w AS (PARTITION BY b ORDER BY a NULLS FIRST) QUALIFY rn <= 2 ORDER BY a"
        ),
        ["a", "rn"]
    );
    assert_eq!(
        names(
            "SELECT a, sum(a) OVER w2 AS s FROM t WINDOW w1 AS (PARTITION BY b), w2 AS (w1 ORDER BY a)"
        ),
        ["a", "s"]
    );
    for (sql, needle) in [
        ("SELECT *", "SELECT * requires a FROM clause"),
        (
            "SELECT a FROM t WHERE EXISTS (SELECT *)",
            "SELECT * requires a FROM clause",
        ),
        ("SELECT *, 1", "SELECT * requires a FROM clause"),
        ("SELECT * EXCLUDE (a)", "SELECT * requires a FROM clause"),
        ("SELECT t.*", "Unknown wildcard qualifier"),
        ("SELECT t.* FROM t t1", "Unknown wildcard qualifier"),
        (
            "SELECT * EXCLUDE (zz) FROM t",
            "Unknown wildcard column 'zz'",
        ),
        ("SELECT * EXCLUDE (a, b, c) FROM t", "excluded every column"),
        (
            "SELECT * REPLACE (1 AS zz) FROM t",
            "Unknown wildcard column 'zz'",
        ),
        (
            "SELECT * REPLACE (1 AS a, 2 AS a) FROM t",
            "Conflicting wildcard replacement",
        ),
        (
            "SELECT * EXCLUDE (a) REPLACE (1 AS a) FROM t",
            "Conflicting wildcard replacement",
        ),
        ("SELECT * + 1 FROM t", "end of statement"),
        (
            "SELECT COLUMNS('a')",
            "SELECT COLUMNS requires a FROM clause",
        ),
        ("SELECT COLUMNS('[') FROM t", "Invalid regular expression"),
        (
            "SELECT COLUMNS('zz') FROM t",
            "No columns matched COLUMNS('zz')",
        ),
        ("SELECT COLUMNS('a') + 1 FROM t", "end of statement"),
        ("SELECT COLUMNS('a') AS x FROM t", "end of statement"),
        (
            "SELECT COLUMNS('a') EXCLUDE (b) FROM t",
            "Unknown wildcard column 'b'",
        ),
        ("SELECT sum(COLUMNS('a')) FROM t", "whole SELECT item"),
        (
            "SELECT a FROM t WHERE COLUMNS('a') = 1",
            "whole SELECT item",
        ),
        (
            "SELECT a, row_number() OVER w FROM t WINDOW w AS (ORDER BY a), w AS (ORDER BY b)",
            "Duplicate window 'w'",
        ),
        (
            "SELECT a, row_number() OVER zz FROM t",
            "Unknown window 'zz'",
        ),
        (
            "SELECT sum(a) OVER w1 FROM t WINDOW w1 AS (w2), w2 AS (w1)",
            "Cyclic window reference",
        ),
        (
            "SELECT sum(a) OVER w1 FROM t WINDOW w1 AS (w1)",
            "Cyclic window reference",
        ),
        (
            "SELECT sum(a) OVER (w ORDER BY c) FROM t WINDOW w AS (PARTITION BY b ORDER BY a)",
            "Cannot override clauses of window 'w'",
        ),
        // A WINDOW clause is local to its query block.
        (
            "SELECT (SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY a) LIMIT 1), sum(a) OVER w FROM t",
            "Unknown window 'w'",
        ),
        (
            "SELECT a FROM t WHERE row_number() OVER () = 1",
            "not allowed in WHERE",
        ),
        (
            "SELECT a FROM t GROUP BY row_number() OVER ()",
            "not allowed in GROUP BY",
        ),
        (
            "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM t",
            "Invalid window frame endpoints",
        ),
        (
            "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 99999999999999999999 PRECEDING AND CURRENT ROW) FROM t",
            "unsigned integer",
        ),
        ("SELECT lag(a, -1) OVER (ORDER BY a) FROM t", "non-negative"),
    ] {
        assert_rejected(sql, needle);
    }
}

#[test]
fn lateral_and_correlated_references_respect_scope() {
    for sql in [
        "SELECT * FROM t, LATERAL (SELECT t.a + 1 AS z) s",
        "SELECT * FROM t, LATERAL (SELECT a + 1 AS z) s",
        "SELECT * FROM t LEFT JOIN LATERAL (SELECT u.d FROM u WHERE u.a = t.a) s ON TRUE",
        "SELECT * FROM t, LATERAL (SELECT * FROM u WHERE u.a = t.a) s, LATERAL (SELECT s.d) z",
        "SELECT * FROM t, LATERAL (SELECT count(*) AS n FROM u WHERE u.a = t.a) s",
        "SELECT a, (SELECT max(d) FROM u WHERE u.a = t.a) FROM t",
        "SELECT a FROM t WHERE a > (SELECT avg(a) FROM t t2 WHERE t2.b = t.b)",
        "SELECT a FROM t ORDER BY (SELECT count(*) FROM u WHERE u.a = t.a) DESC NULLS FIRST",
        "SELECT (SELECT x FROM LATERAL (SELECT t.a AS x) s) FROM t",
    ] {
        bind(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    // The innermost scope wins over a correlated name.
    assert_eq!(
        columns("SELECT (SELECT a FROM u LIMIT 1) AS a FROM t ORDER BY a")[0].1,
        DataType::Int64
    );
    bind("SELECT a FROM t WHERE (SELECT b FROM u) = 'x'").unwrap();
    for (sql, needle) in [
        (
            "SELECT * FROM t, (SELECT t.a + 1 AS z) s",
            "Column 't.a' not found",
        ),
        (
            "SELECT * FROM LATERAL (SELECT t.a) s, t",
            "Column 't.a' not found",
        ),
        (
            "SELECT * FROM t FULL JOIN LATERAL (SELECT u.d FROM u WHERE u.a = t.a) s ON TRUE",
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t RIGHT JOIN LATERAL (SELECT 1 AS x) s ON TRUE",
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        ("SELECT (SELECT a, b FROM t)", "exactly one output column"),
        (
            "SELECT a FROM t WHERE a IN (SELECT a, b FROM t)",
            "exactly one output column",
        ),
        (
            "SELECT a FROM t WHERE a = ALL (SELECT b FROM t)",
            "Cannot compare Int64 and Utf8",
        ),
        (
            "SELECT a FROM t WHERE (a, b) IN ((1, 'x'), (2))",
            "Expected a row in tuple IN",
        ),
        (
            "SELECT a FROM t WHERE UNNEST([1]) = 1",
            "UNNEST is not allowed in WHERE",
        ),
    ] {
        assert_rejected(sql, needle);
    }
}

#[test]
fn common_table_expressions_scope_and_recurse() {
    assert_eq!(
        columns("WITH t AS (SELECT 'shadow' AS a) SELECT a FROM t")[0].1,
        DataType::Utf8
    );
    // The body of a non-recursive CTE sees the base table it shadows.
    assert_eq!(names("WITH t AS (SELECT a FROM t) SELECT * FROM t"), ["a"]);
    assert_eq!(
        names(
            "WITH c AS (SELECT 1 AS x) SELECT * FROM (WITH c AS (SELECT 2 AS y) SELECT * FROM c) s"
        ),
        ["y"]
    );
    assert_eq!(
        names("WITH c AS MATERIALIZED (SELECT 1 AS x) SELECT * FROM c"),
        ["x"]
    );
    for (sql, needle) in [
        (
            "WITH c AS (SELECT 1 AS x), c AS (SELECT 2 AS y) SELECT * FROM c",
            "Duplicate CTE name 'c'",
        ),
        (
            "WITH c AS (SELECT * FROM c) SELECT * FROM c",
            "Table 'c' not found",
        ),
        (
            "WITH c AS (SELECT * FROM d), d AS (SELECT 1 AS x) SELECT * FROM c",
            "Table 'd' not found",
        ),
        ("WITH c AS () SELECT 1", "Expected SELECT"),
        ("WITH c AS (SELECT 1)", "Expected SELECT"),
        (
            "WITH c AS (SELECT 1 AS x) INSERT INTO t SELECT * FROM c",
            "Expected SELECT",
        ),
    ] {
        assert_rejected(sql, needle);
    }
    assert_eq!(
        names(
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10) SELECT * FROM r"
        ),
        ["n"]
    );
    assert_rejected(
        "WITH RECURSIVE r(n, m) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r",
        "Column alias list names 2 columns",
    );
}

#[test]
fn statements_with_invalid_targets_or_options_return_structured_errors() {
    for (sql, needle) in [
        (
            "COPY t TO 'out.csv' WITH (FORMAT CSV, FORMAT PARQUET)",
            "Duplicate COPY option 'format'",
        ),
        (
            "COPY t TO 'out.parquet' WITH (COMPRESSION 'zstd', compression 'snappy')",
            "Duplicate COPY option 'compression'",
        ),
        (
            "COPY t TO 'out.parquet' WITH (PATH 'a', LOCATION 'b')",
            "Duplicate COPY option 'location'",
        ),
        (
            "COPY t TO 'out.parquet' WITH (OVERWRITE TRUE, OVERWRITE FALSE)",
            "Duplicate COPY option 'overwrite'",
        ),
        (
            "COPY t TO 'out.parquet' WITH (MODE 'overwrite')",
            "Unsupported COPY option 'mode'; use 'overwrite'",
        ),
        (
            "COPY t TO 'out.parquet' WITH (PARTITION_BY (a), PARTITION_BY (b))",
            "Duplicate COPY option 'partition_by'",
        ),
        (
            "COPY t TO 'out.parquet' WITH (FOO 1, foo 2)",
            "Duplicate COPY option 'foo'",
        ),
        (
            "COPY t TO 'out.parquet' WITH (PARTITION_BY (zz))",
            "PARTITION_BY column 'zz' not found",
        ),
        (
            "COPY t TO 'out.csv' WITH (FOO 1)",
            "Unsupported COPY option 'foo'",
        ),
        (
            "COPY t TO 'out.csv' WITH (FORMAT 'nonexistent')",
            "Unregistered format driver",
        ),
        ("COPY t TO ''", "COPY path cannot be empty"),
        ("COPY t FROM ''", "COPY path cannot be empty"),
        ("COPY t FROM 'in.unknown'", "could not infer file format"),
        (
            "COPY t FROM 'in.csv' WITH (delim ',')",
            "Unsupported COPY FROM option 'delim'; use 'delimiter'",
        ),
        (
            "COPY t FROM 'in.csv' WITH (sep ',')",
            "Unsupported COPY FROM option 'sep'; use 'delimiter'",
        ),
        (
            "COPY t FROM 'in.parquet' WITH (mode 'overwrite')",
            "Unsupported COPY FROM option 'mode'; use 'overwrite'",
        ),
        (
            "COPY nonexistent TO 'out.parquet'",
            "Table 'nonexistent' not found",
        ),
        (
            "COPY (SELECT zz FROM t) TO 'out.parquet'",
            "Column 'zz' not found",
        ),
        ("COPY t TO STDOUT", "quoted string"),
        (
            "CREATE TABLE x (a INT) LOCATION ''",
            "location cannot be empty",
        ),
        (
            "CREATE TABLE x (a INT) LOCATION '  '",
            "location cannot be empty",
        ),
        (
            "CREATE TABLE x (a INT) LOCATION '/tmp/x' WITH (location = '/tmp/y')",
            "Duplicate CREATE TABLE option 'location'",
        ),
        (
            "CREATE TABLE x (a INT) WITH (format_version = 2, format_version = 3)",
            "Duplicate CREATE TABLE option",
        ),
        (
            "CREATE TABLE x (a INT) WITH (format_version = 2, iceberg_version = 3)",
            "Unsupported CREATE TABLE option 'iceberg_version'; use 'format_version'",
        ),
        (
            "CREATE TABLE x (a INT) WITH (format = 'parquet') USING parquet",
            "Duplicate CREATE TABLE option 'format'",
        ),
        (
            "CREATE ICEBERG TABLE x (a INT)",
            "CREATE ICEBERG TABLE is not supported; use CREATE TABLE ... USING iceberg",
        ),
        (
            "CREATE TABLE x (a INT) WITH (a = 1, a = 2)",
            "Duplicate table property 'a'",
        ),
        (
            "CREATE TABLE x (a INT) WITH (format_version = 99999)",
            "Unsupported Iceberg format_version",
        ),
        (
            "CREATE TABLE x (a INT) PARTITION BY (zz)",
            "PARTITION_BY column 'zz' not found",
        ),
        (
            "CREATE TEMP TABLE x (a INT, A INT)",
            "Duplicate column name 'a'",
        ),
        (
            "CREATE TEMP TABLE x (a DECIMAL(99, 2))",
            "Invalid DECIMAL(99,2)",
        ),
        ("CREATE TEMP TABLE x (a FOO)", "Unsupported SQL type: FOO"),
        ("CREATE TEMP TABLE x ()", "Expected identifier"),
        (
            "CREATE TEMP TABLE x (a INT, b INT) AS SELECT 1",
            "CTAS declares 2 columns",
        ),
        (
            "CREATE TEMP TABLE x AS SELECT zz FROM t",
            "Column 'zz' not found",
        ),
        ("CREATE TEMP TABLE t (a INT)", "Table 't' already exists"),
        ("CREATE TEMP TABLE x", "expects columns or AS query"),
        (
            "CREATE TEMP VIEW x AS SELECT * FROM nonexistent",
            "Table 'nonexistent' not found",
        ),
        (
            "INSERT INTO nonexistent VALUES (1)",
            "Table 'nonexistent' not found",
        ),
        (
            "INSERT INTO t VALUES (1, 'x', 1.5)",
            "does not have a writable sink target",
        ),
        ("INSERT INTO t", "Expected SELECT"),
        ("INSERT INTO t () VALUES ()", "Expected SELECT"),
        ("UPDATE t SET a = 1", "does not have a writable sink target"),
        (
            "UPDATE t AS alias SET a = 1",
            "does not have a writable sink target",
        ),
        (
            "DELETE FROM nonexistent WHERE a = 1",
            "Table 'nonexistent' not found",
        ),
        (
            "DELETE FROM t WHERE zz = 1",
            "does not have a writable sink target",
        ),
        (
            "MERGE INTO t AS dst USING (SELECT 1 AS a) AS src ON dst.a = src.a WHEN MATCHED THEN UPDATE SET a = src.a",
            "does not have a writable sink target",
        ),
        ("EXPLAIN TRUNCATE TABLE t", "EXPLAIN is only supported"),
        ("DROP TABLE t, u", "exactly one table name"),
        ("DESCRIBE", "quoted path"),
        ("EXPLAIN", "Expected"),
        ("EXPLAIN EXPLAIN SELECT 1", "Unexpected token"),
        ("EXPLAIN SELECT zz FROM t", "Column 'zz' not found"),
        ("EXPLAIN DROP TABLE t", "EXPLAIN is only supported"),
        ("EXPLAIN DESCRIBE t", "EXPLAIN is only supported"),
        ("EXPLAIN CREATE TABLE x (a INT)", "empty CREATE TABLE"),
        ("BEGIN", "Multi-statement transactions are not supported"),
        ("SET x = 1", "Configure mounts, settings"),
        (
            "SELECT a FROM t WHERE a = ?",
            "Unsupported SQL literal value",
        ),
        (
            "SELECT a FROM t WHERE a = $1",
            "Unsupported SQL literal value",
        ),
        ("SELECT * FROM ''", "non-empty quoted path"),
        (
            "SELECT * FROM generate_series(1, 10, 0)",
            "step must be nonzero",
        ),
        ("SELECT * FROM t TABLESAMPLE (101)", "between 0 and 100"),
        (
            "SELECT * FROM t TABLESAMPLE BERNOULLI (1e400)",
            "between 0 and 100",
        ),
    ] {
        let error = assert_rejected(sql, needle);
        assert_ne!(error.code, ErrorCode::Internal, "{sql}");
    }
    for sql in [
        "COPY t TO 'out.parquet' WITH (PARTITION_BY (a))",
        "COPY t TO 'out.csv' WITH (FORMAT CSV)",
        "CREATE TABLE x (a INT) LOCATION '/tmp/x'",
        "CREATE TEMP TABLE IF NOT EXISTS t (a INT)",
        "CREATE OR REPLACE TEMP TABLE t (a INT)",
        "CREATE TEMP TABLE x (a INT, \"A\" INT)",
        "DESCRIBE t",
        "EXPLAIN ANALYZE VERBOSE SELECT 1",
        "EXPLAIN WITH c AS (SELECT 1) SELECT * FROM c",
        "EXPLAIN COPY t TO 'x.parquet'",
        "DROP TABLE IF EXISTS nonexistent",
    ] {
        bind(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// Representative statements for the prefix and token-deletion sweep.
const CORPUS: &[&str] = &[
    "SELECT a, b AS \"x\"\"y\", c * 2.5e-3 FROM t WHERE a BETWEEN -1 AND 9223372036854775807",
    "SELECT * EXCLUDE (a) REPLACE (b || 'x' AS b) FROM t ORDER BY 1 DESC NULLS FIRST LIMIT 1 OFFSET 2",
    "SELECT a, count(*) FILTER (WHERE c > 0) FROM t GROUP BY ROLLUP (a) HAVING count(*) > 1",
    "SELECT a, row_number() OVER w FROM t WINDOW w AS (PARTITION BY b ORDER BY a) QUALIFY row_number() OVER w = 1",
    "WITH c(x, y) AS MATERIALIZED (SELECT a, b FROM t) SELECT * FROM c NATURAL JOIN c c2",
    "SELECT * FROM t JOIN u USING (a) LEFT JOIN LATERAL (SELECT u.d) s ON TRUE",
    "SELECT a FROM t UNION ALL (SELECT a FROM u EXCEPT SELECT a FROM t) INTERSECT SELECT 1 ORDER BY a",
    "SELECT CASE a WHEN 1 THEN 'x' ELSE $$y$$ END, CAST(c AS DECIMAL(10, 2)), E'\\u00e9\\n', N'n''s'",
    "SELECT [1, 2][1], parse_json('{}')['k']['v'], TRIM(LEADING 'x' FROM b), EXTRACT(YEAR FROM d) FROM t, u",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a) AND a IN (SELECT a FROM u) AND b LIKE 'x%' ESCAPE '!'",
    "SELECT DATE '2024-02-29' + INTERVAL '1' DAY, TIMESTAMP '2024-01-01 00:00:00' - INTERVAL '1 hour'",
    "SELECT * FROM t TABLESAMPLE BERNOULLI (10) REPEATABLE (7) PIVOT (sum(c) FOR b IN ('x', 'y'))",
    "SELECT * FROM t UNPIVOT (val FOR col IN (a, c))",
    "FROM t SELECT a /* nested /* comment */ */ -- tail",
    "VALUES (1, 'a'), (2, NULL), (3, $t$c$t$)",
    "CREATE OR REPLACE TABLE x (a INT, b VARCHAR, c DECIMAL(9, 3)) PARTITION BY (a) WITH (format_version = 2)",
    "CREATE TEMP TABLE x AS SELECT a, b FROM t WHERE a > 0",
    "COPY (SELECT a, b FROM t) TO 'out.parquet' WITH (FORMAT PARQUET, PARTITION_BY (a), COMPRESSION 'zstd')",
    "INSERT INTO t (a, b) SELECT a, 'x' FROM u",
    "EXPLAIN ANALYZE SELECT a FROM t ORDER BY a",
    "DESCRIBE TABLE t",
    "DROP TABLE IF EXISTS x PURGE",
    "SHOW TABLES FROM \"db\"",
    "SELECT $1, :name, ? FROM t",
];

#[test]
fn truncated_and_token_deleted_statements_never_panic() {
    let catalog = catalog();
    let mut failures = Vec::new();
    let mut check = |sql: &str| {
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            if let Err(error) = sql_to_plan(sql, &catalog) {
                assert_spans_in_bounds(sql, &error);
            }
            if let Err(error) = validate_sql_syntax(sql) {
                assert_spans_in_bounds(sql, &error);
            }
            let _ = validate_read_only_sql(sql);
            let _ = mutates_temp_tables(sql);
            let _ = parse_context_sql(sql);
            let _ = split_sql_statements(sql);
            let _ = split_sql_prefix(sql, false);
            let _ = strip_leading_sql_comments(sql);
            let _ = max_positional_parameter(sql);
            let _ = bind_positional_literals(sql, |i| Ok(i.to_string()));
            let _ = bind_named_literals_mapped(sql, |name| Ok(format!("'{name}'")));
        }));
        if outcome.is_err() {
            failures.push(sql.to_owned());
        }
    };
    for statement in CORPUS {
        for (end, _) in statement.char_indices().skip(1) {
            check(&statement[..end]);
        }
        check(statement);
        let words: Vec<&str> = statement.split(' ').collect();
        for skip in 0..words.len() {
            let mutated: Vec<&str> = words
                .iter()
                .enumerate()
                .filter_map(|(i, w)| (i != skip).then_some(*w))
                .collect();
            check(&mutated.join(" "));
        }
    }
    assert!(failures.is_empty(), "panicked on: {failures:#?}");
}

#[test]
fn explain_formats_and_option_spans() {
    for (options, expected) in [
        ("", ExplainFormat::Text),
        ("FORMAT TEXT", ExplainFormat::Text),
        ("format json", ExplainFormat::Json),
        ("ANALYZE VERBOSE FORMAT JSON", ExplainFormat::Json),
    ] {
        let SqlStatement::Explain { options, .. } =
            bind(&format!("EXPLAIN {options} SELECT 1")).unwrap()
        else {
            panic!("expected an explanation");
        };
        assert_eq!(options.format, expected);
    }
    for (sql, token) in [
        ("EXPLAIN FORMAT XML SELECT 1", "XML"),
        ("EXPLAIN FORMAT TEXT FORMAT JSON SELECT 1", "FORMAT"),
    ] {
        let error = rejected(sql);
        let span = error.span.unwrap();
        assert_eq!(span.start, sql.rfind(token).unwrap());
        assert_eq!(&sql[span.start..span.end], token);
    }
}

#[test]
fn nearest_relation_alias_owns_correlated_names() {
    assert_eq!(
        columns(
            "SELECT s.k, (SELECT x.k FROM u x(a, k)) AS inner_key
                 FROM t x(k, b, c), LATERAL (SELECT x.k) s"
        ),
        [
            ("k".into(), DataType::Int64),
            ("inner_key".into(), DataType::Date32)
        ]
    );
    assert_rejected(
        "SELECT (SELECT x.b FROM u x WHERE x.a = t.a) FROM t, t x",
        "Column 'x.b' not found",
    );
    for path in ["b.field", "x.b.field"] {
        assert_rejected(&format!("SELECT {path} FROM t x"), "Dot field access");
    }
}

#[test]
fn grouped_window_aliases_resolve_to_the_same_plan() {
    let plan = |sql| {
        let SqlStatement::Query(query) = bind(sql).unwrap() else {
            panic!("expected query")
        };
        query.display_tree()
    };
    assert_eq!(
        plan(
            "SELECT a AS k, count(*) AS n, row_number() OVER w AS rn FROM t
              GROUP BY k HAVING n > 1 WINDOW w AS (ORDER BY a) QUALIFY rn = 1"
        ),
        plan(
            "SELECT a AS k, count(*) AS n, row_number() OVER (ORDER BY a) AS rn FROM t
              GROUP BY a HAVING count(*) > 1 QUALIFY row_number() OVER (ORDER BY a) = 1"
        )
    );
}
