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

use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;

use super::support::bind;
use super::support::bind_error;
use super::support::find_plan;

fn definitions(plan: &LogicalPlan) -> &[CteDef] {
    match find_plan(plan, &|p| matches!(p, LogicalPlan::WithCtes { .. })) {
        Some(LogicalPlan::WithCtes { ctes, .. }) => ctes,
        _ => &[],
    }
}

fn output_names(plan: &LogicalPlan) -> Vec<String> {
    plan.schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect()
}

#[test]
fn scalar_subquery_headers_use_the_inner_field_unless_aliased() {
    let plan = bind(
        "SELECT (SELECT 1 a), (SELECT 2 b) AS c, \
         (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<3) \
          SELECT SUM(n) FROM r)",
    );
    assert_eq!(output_names(&plan), ["a", "c", "SUM(n)"]);

    let rollup = bind(
        "SELECT a, (SELECT a), GROUPING(a) FROM (VALUES (1), (2)) t(a) \
         GROUP BY ROLLUP(a) ORDER BY GROUPING(a), a NULLS FIRST",
    );
    assert_eq!(output_names(&rollup), ["a", "a", "GROUPING(a)"]);

    let outer_order = bind("SELECT (SELECT 1 AS a) FROM (VALUES (2), (1)) t(a) ORDER BY a");
    assert_eq!(output_names(&outer_order), ["a"]);

    let dup_alias = bind_error("SELECT a, (SELECT 1) AS a FROM (VALUES (1)) t(a) ORDER BY a");
    assert_eq!(dup_alias.code, ErrorCode::AmbiguousColumn);
}

#[test]
fn only_referenced_definitions_are_bound() {
    let plan = bind(
        "WITH unused AS (SELECT x FROM v), y AS (SELECT 1 AS n), \
         z AS (SELECT n + 1 AS m FROM y) SELECT m FROM z",
    );
    let defs = definitions(&plan);
    assert_eq!(defs.len(), 2);
    let mut names: Vec<_> = defs
        .iter()
        .map(|d| d.plan.schema().field(0).name.clone())
        .collect();
    names.sort();
    assert_eq!(names, ["m", "n"]);
    assert_ne!(defs[0].id, defs[1].id);
    assert!(plan.referenced_tables().is_empty());
    // A WITH clause without references leaves the body unwrapped.
    let plan = bind("WITH unused AS (SELECT x FROM v) SELECT a FROM t");
    assert!(definitions(&plan).is_empty());
    assert_eq!(plan.referenced_tables(), ["t"]);
}

#[test]
fn a_definition_sees_earlier_siblings_but_not_itself_or_later_ones() {
    // Inside its own definition, `t` still names the base table.
    let plan = bind("WITH t AS (SELECT a + 1 AS a FROM t) SELECT a FROM t");
    assert_eq!(plan.referenced_tables(), ["t"]);
    assert_eq!(definitions(&plan).len(), 1);
    for sql in [
        "WITH early AS (SELECT * FROM late), late AS (SELECT 1 AS n) SELECT * FROM early",
        "WITH selfref AS (SELECT * FROM selfref) SELECT * FROM selfref",
    ] {
        assert_eq!(bind_error(sql).code, ErrorCode::TableNotFound, "{sql}");
    }
}

#[test]
fn names_fold_unless_quoted_and_inner_scopes_shadow_outer_ones() {
    let error = bind_error("WITH x AS (SELECT 1 AS n), X AS (SELECT 2 AS n) SELECT n FROM x");
    assert_eq!(
        (error.code, error.message.as_str()),
        (ErrorCode::InvalidSql, "Duplicate CTE name 'x'")
    );
    // A quoted name keeps its case, so it is distinct from the folded one.
    let both = r#"WITH "X" AS (SELECT 1 AS n), x AS (SELECT 'two' AS n)"#;
    let plan = bind(&format!(r#"{both} SELECT n FROM "X""#));
    assert_eq!(plan.schema().field(0).data_type, DataType::Int64);
    // An unquoted reference matches both and is ambiguous.
    let error = bind_error(&format!("{both} SELECT n FROM x"));
    assert_eq!(
        (error.code, error.message.as_str()),
        (ErrorCode::InvalidSql, "Ambiguous CTE name 'x'")
    );
    let plan = bind(
        "WITH x AS (SELECT 1 AS n) \
         SELECT * FROM (WITH x AS (SELECT 'inner' AS s) SELECT s FROM x) q",
    );
    assert_eq!(output_names(&plan), ["s"]);
    let plan = bind("WITH x AS (SELECT 1 AS n) SELECT * FROM (SELECT n FROM x) q");
    assert_eq!(output_names(&plan), ["n"]);
}

#[test]
fn column_alias_lists_rename_a_prefix_of_the_output() {
    let plan = bind(r#"WITH x(p, "Q") AS (SELECT a, b, c FROM t) SELECT * FROM x"#);
    assert_eq!(output_names(&plan), ["p", "Q", "c"]);
    let error = bind_error("WITH x(p, q, r, s) AS (SELECT a, b, c FROM t) SELECT * FROM x");
    assert_eq!(
        (error.code, error.message.as_str()),
        (
            ErrorCode::InvalidSql,
            "Column alias list names 4 columns, but the relation has 3"
        )
    );
}

#[test]
fn materialization_hints_are_recorded() {
    for (hint, materialized) in [
        ("MATERIALIZED", true),
        ("NOT MATERIALIZED", false),
        ("", false),
    ] {
        let plan = bind(&format!(
            "WITH x AS {hint} (SELECT a FROM t) SELECT a FROM x"
        ));
        let defs = definitions(&plan);
        assert_eq!(defs.len(), 1, "{hint}");
        assert_eq!(defs[0].materialized, materialized, "{hint}");
    }
}

#[test]
fn recursive_definitions_union_a_base_with_a_self_reading_step() {
    for (operator, distinct) in [("UNION ALL", false), ("UNION", true)] {
        let plan = bind(&format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 {operator} SELECT i + 1 FROM n WHERE i < 5) \
             SELECT i FROM n"
        ));
        let defs = definitions(&plan);
        assert_eq!(defs.len(), 1);
        assert!(defs[0].is_recursive());
        assert_eq!(defs[0].plan.is_distinct_aggregate(), distinct);
        assert_eq!(defs[0].plan.schema().field(0).name, "i");
        plan.verify(goose_ir::verify::Phase::Bound).unwrap();
    }
    // RECURSIVE only permits self-references. Other definitions stay ordinary.
    for sql in [
        "WITH RECURSIVE n AS (SELECT 1 AS i) SELECT i FROM n",
        "WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT 2) SELECT i FROM n",
    ] {
        assert!(!definitions(&bind(sql))[0].is_recursive(), "{sql}");
    }
}

#[test]
fn recursive_decimal_columns_converge_independently() {
    let plan = bind(
        "WITH RECURSIVE r(x, y) AS (SELECT 1.0, CAST(1 AS DECIMAL(2,0)) UNION ALL \
         SELECT x + 0.1, CAST(2 AS DECIMAL(2,0)) FROM r WHERE x < 2) SELECT * FROM r",
    );
    assert_eq!(plan.schema().field(0).data_type, DataType::Decimal(38, 1));
    assert_eq!(plan.schema().field(1).data_type, DataType::Decimal(2, 0));
    plan.verify(goose_ir::verify::Phase::Bound).unwrap();
}

#[test]
fn nested_recursive_and_multi_ref_definitions_bind_cleanly() {
    for sql in [
        "WITH RECURSIVE t AS ( \
             SELECT 1 lv, 1 jc UNION ALL ( \
                 WITH RECURSIVE t2 AS ( \
                     SELECT 1 lv2, lv, 1 jc FROM t UNION ALL \
                     SELECT lv2 + 1, lv, jc * (lv2 + 1) FROM t2 WHERE lv2 < lv \
                 ) \
                 SELECT t.lv + 1, MAX(t2.jc) FROM t2, t WHERE t.jc < 120 GROUP BY t.lv \
             ) \
         ) SELECT * FROM t",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT a.n + b.n FROM r a JOIN r b ON a.n = b.n WHERE a.n < 8) SELECT * FROM r",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5 GROUP BY n) SELECT * FROM r",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT DISTINCT n + 1 FROM r WHERE n < 5) SELECT * FROM r",
    ] {
        let plan = bind(sql);
        assert!(goose_ir::recursion::has_recursive_cte(&plan), "{sql}");
        plan.verify(goose_ir::verify::Phase::Bound).unwrap();
    }
}

#[test]
fn invalid_recursive_definitions_are_rejected() {
    let form = "may only reference itself in the recursive term";
    let nullable = "on the nullable side of an outer join";
    let ungrouped = "under an aggregate function without GROUP BY";
    for (body, message) in [
        ("SELECT n FROM r", form),
        ("SELECT n FROM r UNION ALL SELECT 1", form),
        ("SELECT 1 EXCEPT SELECT n FROM r", form),
        (
            "SELECT 1 UNION ALL SELECT n FROM r UNION ALL SELECT n FROM r",
            form,
        ),
        ("SELECT 1 UNION ALL SELECT COUNT(*) FROM r", ungrouped),
        ("SELECT 1 UNION ALL SELECT MAX(n) FROM r", ungrouped),
        (
            "SELECT 1 UNION ALL SELECT n FROM r GROUP BY ROLLUP(n)",
            ungrouped,
        ),
        (
            "SELECT 1 UNION ALL (WITH c AS (SELECT n FROM r) SELECT MAX(n) FROM c)",
            ungrouped,
        ),
        (
            "SELECT 1 UNION ALL SELECT ROW_NUMBER() OVER () FROM r",
            "under a window function",
        ),
        (
            "SELECT 1 UNION ALL (SELECT n FROM r LIMIT 1)",
            "under ORDER BY or LIMIT",
        ),
        (
            "SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 3",
            "ORDER BY, LIMIT, OFFSET and FETCH",
        ),
        (
            "SELECT 1 UNION ALL SELECT r.n FROM t LEFT JOIN r ON r.n = t.a",
            nullable,
        ),
        (
            "SELECT 1 UNION ALL SELECT a.n FROM r a LEFT JOIN r b ON a.n = b.n",
            nullable,
        ),
        (
            "SELECT 1 UNION ALL SELECT r.n FROM r RIGHT JOIN t ON r.n = t.a",
            nullable,
        ),
        (
            "SELECT 1 UNION ALL SELECT r.n FROM r FULL JOIN t ON r.n = t.a",
            nullable,
        ),
        (
            "SELECT 1 UNION ALL SELECT r.n FROM t ASOF JOIN r ON t.a >= r.n",
            "on the right side of an ASOF join",
        ),
        (
            "SELECT 1 UNION ALL SELECT 2 WHERE EXISTS (SELECT 1 FROM r)",
            "in a subquery expression",
        ),
        (
            "SELECT 1 UNION ALL SELECT n, 2 FROM r",
            "column count mismatch",
        ),
    ] {
        let error = bind_error(&format!("WITH RECURSIVE r(n) AS ({body}) SELECT * FROM r"));
        assert_eq!(error.code, ErrorCode::InvalidSql, "{body}: {error:?}");
        assert!(error.message.contains(message), "{body}: {error:?}");
    }
    let error = bind_error(
        "WITH RECURSIVE r(n) AS (SELECT 1.5 UNION ALL SELECT n * 1.5 FROM r) SELECT * FROM r",
    );
    assert_eq!(error.code, ErrorCode::TypeMismatch, "{error:?}");
    let error = bind_error(
        "WITH RECURSIVE a(n) AS (SELECT 1 UNION ALL SELECT n FROM b), \
         b(n) AS (SELECT n FROM a) SELECT * FROM a",
    );
    assert!(error.message.contains("mutual recursion"), "{error:?}");
    let error = bind_error(
        "SELECT t.a, (SELECT (WITH RECURSIVE r(n) AS (SELECT t.a UNION ALL SELECT n + 1 FROM r \
         WHERE n < 3) SELECT SUM(n) FROM r)) FROM t",
    );
    assert!(
        error
            .message
            .contains("cannot reference columns of an outer query"),
        "{error:?}"
    );
}
