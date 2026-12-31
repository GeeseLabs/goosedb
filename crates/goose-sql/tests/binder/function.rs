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

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::LogicalPlan;

use super::support::bind;
use super::support::bind_error;
use super::support::find_plan;

/// Aggregate and window expressions of the first plan node that has any, as text.
fn calls(sql: &str) -> Vec<String> {
    let plan = bind(sql);
    let node = find_plan(&plan, &|p| {
        matches!(
            p,
            LogicalPlan::Aggregate { .. } | LogicalPlan::Window { .. }
        )
    })
    .unwrap_or_else(|| panic!("{sql}: no aggregate or window in {plan:?}"));
    match node {
        LogicalPlan::Aggregate { aggr_exprs, .. } => {
            aggr_exprs.iter().map(Expr::to_string).collect()
        }
        LogicalPlan::Window { window_exprs, .. } => {
            window_exprs.iter().map(ToString::to_string).collect()
        }
        _ => unreachable!(),
    }
}

#[test]
fn count_if_binds_as_a_filtered_count_star() {
    for (count_if, filtered) in [
        (
            "SELECT COUNT_IF(e) FROM w",
            "SELECT COUNT(*) FILTER (WHERE e) FROM w",
        ),
        (
            "SELECT b, count_if(a > 1) FROM w GROUP BY b",
            "SELECT b, COUNT(*) FILTER (WHERE a > 1) FROM w GROUP BY b",
        ),
        // A FILTER clause narrows the counted rows to both predicates.
        (
            "SELECT Count_If(a > 1) FILTER (WHERE e) FROM w",
            "SELECT COUNT(*) FILTER (WHERE e AND a > 1) FROM w",
        ),
        (
            "SELECT COUNT_IF(NULL) FROM w",
            "SELECT COUNT(*) FILTER (WHERE NULL) FROM w",
        ),
        (
            "SELECT COUNT_IF(e) OVER (PARTITION BY b ORDER BY a) FROM w",
            "SELECT COUNT(*) FILTER (WHERE e) OVER (PARTITION BY b ORDER BY a) FROM w",
        ),
        (
            "SELECT COUNT_IF(a > 1) FILTER (WHERE e) OVER () FROM w",
            "SELECT COUNT(*) FILTER (WHERE e AND a > 1) OVER () FROM w",
        ),
    ] {
        assert_eq!(calls(count_if), calls(filtered), "{count_if}");
    }
    // The same call in SELECT and HAVING is one aggregate, which returns BIGINT.
    let sql = "SELECT b, COUNT_IF(e) AS n FROM w GROUP BY b HAVING COUNT_IF(e) > 0";
    assert_eq!(calls(sql).len(), 1, "{sql}");
    assert_eq!(bind(sql).schema().field(1).data_type, DataType::Int64);
}

#[test]
fn count_if_rejects_invalid_calls() {
    for (sql, code, message) in [
        (
            "SELECT COUNT_IF(a) FROM w",
            ErrorCode::TypeMismatch,
            "COUNT_IF expects a Boolean argument, got Int32",
        ),
        (
            "SELECT COUNT_IF() FROM w",
            ErrorCode::InvalidSql,
            "COUNT_IF expects one Boolean argument",
        ),
        (
            "SELECT COUNT_IF(e, e) FROM w",
            ErrorCode::InvalidSql,
            "COUNT_IF expects one Boolean argument",
        ),
        (
            "SELECT COUNT_IF(*) FROM w",
            ErrorCode::InvalidSql,
            "COUNT_IF expects one Boolean argument",
        ),
        (
            "SELECT COUNT_IF(DISTINCT e) FROM w",
            ErrorCode::InvalidSql,
            "COUNT_IF does not accept DISTINCT",
        ),
        (
            "SELECT COUNT_IF(e ORDER BY a) FROM w",
            ErrorCode::InvalidSql,
            "Unsupported argument clause on COUNT_IF",
        ),
        (
            "SELECT COUNT_IF(e) FILTER (WHERE a) FROM w",
            ErrorCode::TypeMismatch,
            "AND expects Boolean, got Int32",
        ),
    ] {
        let error = bind_error(sql);
        assert_eq!(
            (error.code, error.message.as_str()),
            (code, message),
            "{sql}"
        );
    }
    // The diagnostic points at the argument.
    let sql = "SELECT COUNT_IF(a + 1) FROM w";
    let span = bind_error(sql).span.expect("located");
    assert_eq!(&sql[span.start..span.end], "a + 1");
    for sql in [
        "SELECT COUNT_IF(COUNT(*) > 0) FROM w",
        "SELECT COUNT_IF(ROW_NUMBER() OVER () > 1) FROM w",
    ] {
        let error = bind_error(sql);
        assert!(
            error.message.contains("FILTER expects a Boolean predicate"),
            "{sql}: {error}"
        );
    }
}

#[test]
fn unknown_sql_functions_suggest_close_matches_with_source_spans() {
    for (sql, expected_hint) in [
        ("SELECT lowr(b) FROM t", "Did you mean 'LOWER'?"),
        (
            "SELECT substrng(b, 1, 2) FROM t",
            "Did you mean 'SUBSTRING'?",
        ),
        ("SELECT countt(a) FROM t", "Did you mean 'COUNT'?"),
    ] {
        let error = bind_error(sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}: {error}");
        assert!(error.message.contains(expected_hint), "{sql}: {error}");
        let formatted = error.format_with_source(sql);
        assert!(formatted.contains('^'), "{sql}:\n{formatted}");
    }
    let unrelated = bind_error("SELECT xyzzy_nonexistent(a) FROM t");
    assert_eq!(unrelated.code, ErrorCode::InvalidSql);
    assert!(!unrelated.message.contains("Did you mean"), "{unrelated}");

    for (sql, fname, expected_hint) in [
        (
            "SELECT list_contains([1, 2], 1)",
            "LIST_CONTAINS",
            "Use ARRAY_CONTAINS(array, element) instead",
        ),
        (
            "SELECT epoch(DATE '2024-01-01')",
            "EPOCH",
            "Use EXTRACT(EPOCH FROM value) or EPOCH_MS(value) instead",
        ),
        (
            "SELECT quantile_cont(a, 0.5) FROM t",
            "QUANTILE_CONT",
            "Use PERCENTILE_CONT(fraction) WITHIN GROUP (ORDER BY expr) instead",
        ),
        (
            "SELECT json_extract_string('{\"a\":\"b\"}', '$.a')",
            "JSON_EXTRACT_STRING",
            "Use CAST(JSON_EXTRACT(variant, path) AS TEXT) instead",
        ),
        (
            "SELECT json_extract_scalar('{\"a\":\"b\"}', '$.a')",
            "JSON_EXTRACT_SCALAR",
            "Use CAST(JSON_EXTRACT(variant, path) AS TEXT) instead",
        ),
        (
            "SELECT bit_and(a) FROM t",
            "BIT_AND",
            "Use BIT_AND_AGG(expr) for bitwise aggregation",
        ),
        (
            "SELECT bit_or(a) FROM t",
            "BIT_OR",
            "Use BIT_OR_AGG(expr) for bitwise aggregation",
        ),
        (
            "SELECT bit_xor(a) FROM t",
            "BIT_XOR",
            "Use BIT_XOR_AGG(expr) for bitwise aggregation",
        ),
    ] {
        let error = bind_error(sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}: {error}");
        let expected = format!("Unsupported SQL function: {fname}. {expected_hint}");
        assert_eq!(error.message, expected, "{sql}");
        let formatted = error.format_with_source(sql);
        assert!(formatted.contains('^'), "{sql}:\n{formatted}");
    }
}

#[test]
fn unaliased_window_expressions_format_display_names_from_ast() {
    let plan = bind(
        "SELECT SUM(a) OVER (PARTITION BY b ORDER BY a DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w",
    );
    assert_eq!(
        plan.schema().field(0).name,
        "SUM(a) OVER (PARTITION BY b ORDER BY a DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
    );
    let named = bind("SELECT ROW_NUMBER() OVER win FROM w WINDOW win AS (ORDER BY a)");
    assert_eq!(named.schema().field(0).name, "ROW_NUMBER() OVER win");
}

#[test]
fn translate_binds_with_utf8_coercion_and_arity_checks() {
    let plan = bind("SELECT TRANSLATE(b, 'a4', 'A'), translate(a, '1', '9') FROM t");
    assert_eq!(plan.schema().field(0).data_type, DataType::Utf8);
    assert_eq!(plan.schema().field(1).data_type, DataType::Utf8);
    let LogicalPlan::Project { exprs, .. } = &plan else {
        panic!("expected projection");
    };
    assert!(matches!(
        &exprs[0],
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Translate,
            args,
            data_type: DataType::Utf8,
        } if args.len() == 3
    ));
    assert!(matches!(
        &exprs[1],
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Translate,
            args,
            data_type: DataType::Utf8,
        } if args.len() == 3 && matches!(args[0], Expr::Cast { data_type: DataType::Utf8, .. })
    ));

    for bad_sql in [
        "SELECT translate()",
        "SELECT translate('abc')",
        "SELECT translate('abc', 'a')",
        "SELECT translate('abc', 'a', 'b', 'c')",
    ] {
        let error = bind_error(bad_sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{bad_sql}: {error}");
    }
}

#[test]
fn version_binds_to_non_empty_utf8_literal_and_rejects_arguments() {
    for sql in [
        "SELECT version()",
        "SELECT VERSION()",
        "SELECT pg_catalog.version()",
        "SELECT version() AS v",
    ] {
        let plan = bind(sql);
        assert_eq!(plan.schema().field(0).data_type, DataType::Utf8, "{sql}");
        let LogicalPlan::Project { exprs, .. } = &plan else {
            panic!("expected projection for {sql}");
        };
        let Expr::Literal(goose_ir::ScalarValue::Utf8(ver)) = &exprs[0] else {
            panic!("expected Utf8 literal for {sql}, got {:?}", exprs[0]);
        };
        assert!(!ver.is_empty(), "{sql}");
        assert!(
            ver.contains(goose_function::PG_COMPAT_SERVER_VERSION),
            "{sql}: version literal {ver:?} missing server version constant"
        );
        assert!(
            ver.contains("GooseDB"),
            "{sql}: version literal {ver:?} missing engine name"
        );
    }

    let expr_plan = bind("SELECT LENGTH(version()) > 0, version() IS NOT NULL, version() AS v");
    assert_eq!(expr_plan.schema().field(0).data_type, DataType::Boolean);
    assert_eq!(expr_plan.schema().field(1).data_type, DataType::Boolean);
    assert_eq!(expr_plan.schema().field(2).data_type, DataType::Utf8);
    assert_eq!(expr_plan.schema().field(2).name, "v");

    let err = bind_error("SELECT version(1)");
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
}
