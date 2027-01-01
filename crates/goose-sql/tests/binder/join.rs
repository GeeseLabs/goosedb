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

use std::collections::HashSet;

use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::split_conjunction_ref;

use super::support::bind;
use super::support::bind_error;
use super::support::columns;
use super::support::find_plan;

fn names(expr: &Expr) -> String {
    columns(expr)
        .into_iter()
        .map(|(name, _)| name)
        .collect::<Vec<_>>()
        .join(",")
}

fn first_join(sql: &str) -> LogicalPlan {
    let plan = bind(sql);
    find_plan(&plan, &|p| matches!(p, LogicalPlan::Join { .. }))
        .cloned()
        .unwrap_or_else(|| panic!("{sql}: no join in {plan:?}"))
}

fn keys(on: &[(Expr, Expr)]) -> Vec<String> {
    on.iter()
        .map(|(l, r)| format!("{}={}", names(l), names(r)))
        .collect()
}

#[test]
fn on_equalities_become_left_oriented_keys_and_the_rest_stays_residual() {
    let joined = first_join(
        "SELECT * FROM t JOIN u ON u.k = t.a AND t.c > 1 AND t.b = u.b \
         AND t.a + 1 = u.k AND t.a = 5 AND t.a = u.k + t.a",
    );

    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        ..
    } = &joined
    else {
        unreachable!()
    };
    let (on, filter) =
        goose_ir::split_join_condition(condition.as_ref(), &left.schema_ref(), &right.schema_ref());
    assert_eq!(*join_type, JoinType::Inner);
    assert_eq!(keys(&on), ["a=k", "b=b"]);
    // The addition can overflow and must stay behind the guard.
    let residual: Vec<_> = split_conjunction_ref(filter.as_ref().unwrap())
        .into_iter()
        .map(names)
        .collect();
    assert_eq!(residual, ["c", "a,k", "a", "a,k,a"]);
}

#[test]
fn join_types_set_output_columns_and_nullability() {
    for (kind, join_type, width, left_nullable, right_nullable) in [
        ("JOIN", JoinType::Inner, 6, false, false),
        ("LEFT JOIN", JoinType::Left, 6, false, true),
        ("RIGHT OUTER JOIN", JoinType::Right, 6, true, false),
        ("FULL OUTER JOIN", JoinType::Full, 6, true, true),
        ("SEMI JOIN", JoinType::LeftSemi, 3, false, false),
        ("LEFT ANTI JOIN", JoinType::LeftAnti, 3, false, false),
    ] {
        let sql = format!("SELECT * FROM t {kind} u ON t.a = u.k");
        let joined = first_join(&sql);

        let LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(actual),
            schema,
            condition,
        } = &joined
        else {
            unreachable!()
        };
        let (on, _) = goose_ir::split_join_condition(
            condition.as_ref(),
            &left.schema_ref(),
            &right.schema_ref(),
        );
        assert_eq!(*actual, join_type, "{sql}");
        assert_eq!(keys(&on), ["a=k"], "{sql}");
        assert_eq!(schema.len(), width, "{sql}");
        assert_eq!(schema.field(0).nullable, left_nullable, "{sql}");
        if width > 3 {
            assert_eq!(schema.field(3).name, "k");
            assert_eq!(schema.field(3).nullable, right_nullable, "{sql}");
        }
    }
    let joined = first_join("SELECT * FROM t CROSS JOIN u");

    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        ..
    } = &joined
    else {
        unreachable!()
    };
    assert_eq!((*join_type, condition.is_some()), (JoinType::Cross, false));
}

#[test]
fn using_coerces_key_types_and_merges_the_output_column() {
    // t.a is a non-null BIGINT and w.a a nullable INT.
    let joined = first_join("SELECT * FROM t JOIN w USING (a)");

    let LogicalPlan::Join {
        left,
        right,
        condition,
        ..
    } = &joined
    else {
        unreachable!()
    };
    let (on, _) =
        goose_ir::split_join_condition(condition.as_ref(), &left.schema_ref(), &right.schema_ref());
    assert_eq!(keys(&on), ["a=a"]);
    assert_eq!(columns(&on[0].0), [("a".to_owned(), DataType::Int64)]);
    assert_eq!(columns(&on[0].1), [("a".to_owned(), DataType::Int32)]);
    assert_eq!(on[0].1.get_type(), DataType::Int64);

    for (sql, data_type, nullable) in [
        ("SELECT a FROM t JOIN w USING (a)", DataType::Int64, false),
        (
            "SELECT a FROM t LEFT JOIN w USING (a)",
            DataType::Int64,
            false,
        ),
        (
            "SELECT a FROM t RIGHT JOIN w USING (a)",
            DataType::Int64,
            true,
        ),
        (
            "SELECT a FROM t FULL JOIN w USING (a)",
            DataType::Int64,
            true,
        ),
    ] {
        let schema = bind(sql).schema();
        assert_eq!(schema.len(), 1, "{sql}");
        assert_eq!(schema.field(0).name, "a", "{sql}");
        assert_eq!(schema.field(0).data_type, data_type, "{sql}");
        assert_eq!(schema.field(0).nullable, nullable, "{sql}");
    }
    // The merged FULL JOIN column takes whichever side is present.
    let plan = bind("SELECT * FROM t FULL JOIN w USING (a)");
    let Some(LogicalPlan::Project { exprs, .. }) = find_plan(
        &plan,
        &|p| matches!(p, LogicalPlan::Project { input, .. } if matches!(**input, LogicalPlan::Join { .. })),
    ) else {
        panic!("{plan:?}");
    };
    let merged = &exprs[0];
    assert!(
        matches!(
            merged,
            Expr::ScalarFunction {
                func: ScalarFunc::Coalesce,
                ..
            }
        ),
        "{merged:?}"
    );
    // The joined columns remain reachable through their qualifiers.
    let schema = bind("SELECT t.a, w.a FROM t JOIN w USING (a)").schema();
    assert_eq!(schema.field(0).data_type, DataType::Int64);
    assert_eq!(schema.field(1).data_type, DataType::Int32);
}

#[test]
fn natural_joins_use_every_shared_visible_name() {
    let joined = first_join("SELECT * FROM t NATURAL JOIN w");

    let LogicalPlan::Join {
        left,
        right,
        condition,
        ..
    } = &joined
    else {
        unreachable!()
    };
    let (on, _) =
        goose_ir::split_join_condition(condition.as_ref(), &left.schema_ref(), &right.schema_ref());
    assert_eq!(keys(&on), ["a=a", "b=b"]);
    let joined = first_join("SELECT * FROM t NATURAL LEFT JOIN u");

    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        ..
    } = &joined
    else {
        unreachable!()
    };
    let (on, _) =
        goose_ir::split_join_condition(condition.as_ref(), &left.schema_ref(), &right.schema_ref());
    assert_eq!(
        (*join_type, keys(&on)),
        (JoinType::Left, vec!["b=b".into()])
    );
    // No shared names turns an inner NATURAL join into a cross join.
    let joined = first_join("SELECT * FROM t NATURAL JOIN v");

    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        ..
    } = &joined
    else {
        unreachable!()
    };
    assert_eq!((*join_type, condition.is_some()), (JoinType::Cross, false));
}

#[test]
fn self_joining_a_cte_restamps_the_right_side_column_ids() {
    let joined = first_join("WITH s AS (SELECT a FROM t) SELECT * FROM s x JOIN s y ON x.a = y.a");

    let LogicalPlan::Join {
        left,
        right,
        schema,
        condition,
        ..
    } = &joined
    else {
        unreachable!()
    };
    let (on, _) =
        goose_ir::split_join_condition(condition.as_ref(), &left.schema_ref(), &right.schema_ref());
    assert!(matches!(**right, LogicalPlan::CteRef { .. }), "{right:?}");
    let ids: HashSet<_> = schema.fields.iter().map(Field::column_id).collect();
    assert_eq!(ids.len(), 2);
    assert_ne!(on[0].0, on[0].1);
}

#[test]
fn asof_joins_orient_the_time_inequality_from_left_to_right() {
    for (sql, join_type, match_op, equalities) in [
        (
            "SELECT * FROM t ASOF INNER JOIN u ON t.a = u.k AND u.d <= t.c",
            AsofJoinType::Inner,
            AsofMatchOp::GtEq,
            1,
        ),
        (
            "SELECT * FROM t LEFT ASOF JOIN u ON t.c < u.d AND t.a = u.k",
            AsofJoinType::Left,
            AsofMatchOp::Lt,
            1,
        ),
        (
            "SELECT * FROM t ASOF JOIN u MATCH_CONDITION(u.d > t.c)",
            AsofJoinType::Left,
            AsofMatchOp::Lt,
            0,
        ),
    ] {
        let joined = first_join(sql);

        let LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Asof(asof),
            condition,
            ..
        } = &joined
        else {
            panic!("{sql}: expected an ASOF join");
        };
        let (on, _) = goose_ir::split_join_condition(
            condition.as_ref(),
            &left.schema_ref(),
            &right.schema_ref(),
        );
        assert_eq!(
            (asof.join_type, asof.match_op, on.len()),
            (join_type, match_op, equalities),
            "{sql}"
        );
        assert_eq!(names(&asof.left_time), "c", "{sql}");
        assert_eq!(names(&asof.right_time), "d", "{sql}");
    }
    for (sql, message) in [
        (
            "SELECT * FROM t ASOF INNER JOIN u ON t.a = u.k",
            "ASOF requires one inequality comparing the left and right inputs",
        ),
        (
            "SELECT * FROM t ASOF INNER JOIN u ON t.a = u.k AND t.c <> u.d",
            "ASOF requires one inequality comparing the left and right inputs",
        ),
        (
            "SELECT * FROM t ASOF INNER JOIN u ON t.c >= u.d AND t.a > u.k",
            "ASOF requires one inequality comparing the left and right inputs",
        ),
        (
            "SELECT * FROM t ASOF INNER JOIN u ON t.a = u.k AND t.c >= t.a",
            "ASOF inequality must compare expressions from opposite inputs",
        ),
    ] {
        let error = bind_error(sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert_eq!(error.message, message, "{sql}");
    }
}

#[test]
fn invalid_join_constraints_report_stable_errors() {
    for (sql, code, message) in [
        (
            "SELECT * FROM t JOIN w USING (t.a)",
            ErrorCode::InvalidSql,
            "USING requires unqualified column names",
        ),
        (
            "SELECT * FROM t JOIN u USING (k)",
            ErrorCode::InvalidSql,
            "Column 'k' not found",
        ),
        (
            "SELECT * FROM t JOIN (SELECT TRUE AS a) s USING (a)",
            ErrorCode::TypeMismatch,
            "Incompatible types in USING column 'a'",
        ),
        (
            "SELECT * FROM t JOIN u ON MAX(t.a) = u.k",
            ErrorCode::InvalidSql,
            "Aggregate functions are not allowed in JOIN ON",
        ),
        (
            "SELECT * FROM t RIGHT JOIN LATERAL (SELECT t.a AS z) s ON TRUE",
            ErrorCode::InvalidSql,
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t FULL JOIN LATERAL (SELECT t.a AS z) s ON TRUE",
            ErrorCode::InvalidSql,
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t JOIN u ON t.a",
            ErrorCode::TypeMismatch,
            "JOIN ON condition must be BOOLEAN",
        ),
    ] {
        let error = bind_error(sql);
        assert_eq!(error.code, code, "{sql}: {error:?}");
        assert!(error.message.starts_with(message), "{sql}: {error:?}");
    }
}

#[test]
fn lateral_and_correlated_series_table_functions_lower_via_unnest_with_bigint_outputs() {
    for (sql, expected_cols, expect_outer_on, expect_filter_above) in [
        (
            "SELECT t.a, e FROM t, LATERAL generate_series(0, t.a + 1) e(e)",
            vec![("a", DataType::Int64), ("e", DataType::Int64)],
            false,
            false,
        ),
        (
            "SELECT t.a, e FROM t, generate_series(0, t.c + 1) e(e)",
            vec![("a", DataType::Int64), ("e", DataType::Int64)],
            false,
            false,
        ),
        (
            "SELECT t.a, g.v FROM t CROSS JOIN LATERAL generate_series(1, t.a) AS g(v)",
            vec![("a", DataType::Int64), ("v", DataType::Int64)],
            false,
            false,
        ),
        (
            "SELECT t.a, r.v FROM t JOIN LATERAL range(0, t.a) AS r(v) ON v > 0",
            vec![("a", DataType::Int64), ("v", DataType::Int64)],
            false,
            true,
        ),
        (
            "SELECT t.a, g.v FROM t LEFT JOIN LATERAL generate_series(1, t.a) AS g(v) ON TRUE",
            vec![("a", DataType::Int64), ("v", DataType::Int64)],
            true,
            false,
        ),
        (
            "SELECT t.a, g.v FROM t LEFT JOIN LATERAL range(0, t.a, 2) g(v) ON g.v < t.c",
            vec![("a", DataType::Int64), ("v", DataType::Int64)],
            true,
            false,
        ),
        (
            "SELECT t.a, g.v, g.ord FROM t LEFT JOIN LATERAL range(0, t.a, 2) WITH ORDINALITY g(v, ord) ON g.v < t.c",
            vec![
                ("a", DataType::Int64),
                ("v", DataType::Int64),
                ("ord", DataType::Int64),
            ],
            true,
            false,
        ),
        (
            "SELECT t.a, generate_series FROM t, LATERAL generate_series(t.a)",
            vec![("a", DataType::Int64), ("generate_series", DataType::Int64)],
            false,
            false,
        ),
        (
            "SELECT t.a, range FROM t, LATERAL range(t.a)",
            vec![("a", DataType::Int64), ("range", DataType::Int64)],
            false,
            false,
        ),
        (
            "SELECT t.a, g.v FROM t, LATERAL generate_series(1, 3) AS g(v)",
            vec![("a", DataType::Int64), ("v", DataType::Int64)],
            false,
            false,
        ),
        (
            "SELECT t.a, g.v FROM t LEFT JOIN LATERAL generate_series(1, NULL) AS g(v) ON TRUE",
            vec![("a", DataType::Int64), ("v", DataType::Int64)],
            true,
            false,
        ),
        (
            "SELECT t.a, e, u.k FROM t, LATERAL generate_series(0, t.a + 1) e(e), u WHERE t.a = u.k AND u.k != e",
            vec![
                ("a", DataType::Int64),
                ("e", DataType::Int64),
                ("k", DataType::Int64),
            ],
            false,
            true,
        ),
        (
            "SELECT w.a, e.e, u.k FROM w, LATERAL generate_series(0, w.a + 1) e(e), u WHERE w.a = u.k AND u.k != e.e",
            vec![
                ("a", DataType::Int32),
                ("e", DataType::Int64),
                ("k", DataType::Int64),
            ],
            false,
            true,
        ),
        (
            "SELECT * FROM LATERAL generate_series(1, 3) g(v)",
            vec![("v", DataType::Int64)],
            false,
            false,
        ),
        (
            "SELECT * FROM generate_series(1, 3) WITH ORDINALITY g(v, ord)",
            vec![("v", DataType::Int64), ("ord", DataType::Int64)],
            false,
            false,
        ),
    ] {
        let plan = bind(sql);
        plan.verify(goose_ir::verify::Phase::Bound)
            .unwrap_or_else(|e| panic!("{sql}: plan verify failed: {e:?}"));
        let schema = plan.schema();
        let actual: Vec<(&str, DataType)> = schema
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.data_type.clone()))
            .collect();
        assert_eq!(actual, expected_cols, "{sql}");

        let unnest = find_plan(&plan, &|p| matches!(p, LogicalPlan::Unnest { .. }))
            .unwrap_or_else(|| panic!("{sql}: expected LogicalPlan::Unnest in {plan:?}"));
        let LogicalPlan::Unnest { outer_on, .. } = unnest else {
            unreachable!()
        };
        assert_eq!(outer_on.is_some(), expect_outer_on, "{sql}");
        if expect_filter_above {
            assert!(
                find_plan(&plan, &|p| matches!(p, LogicalPlan::Filter { .. })).is_some(),
                "{sql}: expected LogicalPlan::Filter"
            );
        }
    }

    // Correlated series table function inside a scalar subquery lowers to Unnest over outer column.
    let sub_plan = bind("SELECT (SELECT COUNT(*) FROM generate_series(1, t.a) g(v)) AS cnt FROM t");
    sub_plan
        .verify(goose_ir::verify::Phase::Bound)
        .unwrap_or_else(|e| panic!("scalar subquery plan verify failed: {e:?}"));
    let LogicalPlan::Project { exprs, .. } = &sub_plan else {
        panic!("expected root Project");
    };
    let Expr::ScalarSubquery(inner) = &exprs[0] else {
        panic!("expected ScalarSubquery");
    };
    assert!(
        find_plan(inner, &|p| matches!(p, LogicalPlan::Unnest { .. })).is_some(),
        "expected Unnest inside scalar subquery"
    );
}

#[test]
fn lateral_table_function_negative_guards_report_structured_errors() {
    for (sql, code, needle) in [
        (
            "SELECT * FROM t RIGHT JOIN LATERAL generate_series(0, t.a) g(v) ON TRUE",
            ErrorCode::InvalidSql,
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t FULL JOIN LATERAL generate_series(0, t.a) g(v) ON TRUE",
            ErrorCode::InvalidSql,
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t RIGHT JOIN LATERAL range(1, 3) g(v) ON TRUE",
            ErrorCode::InvalidSql,
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t RIGHT JOIN generate_series(0, t.a) g(v) ON TRUE",
            ErrorCode::InvalidSql,
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t FULL JOIN range(0, t.a) g(v) ON TRUE",
            ErrorCode::InvalidSql,
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t JOIN LATERAL generate_series(0, t.a) g(a) USING (a)",
            ErrorCode::InvalidSql,
            "LATERAL table functions require ON rather than USING or NATURAL",
        ),
        (
            "SELECT * FROM t NATURAL JOIN LATERAL generate_series(0, t.a) g(a)",
            ErrorCode::InvalidSql,
            "LATERAL table functions require ON rather than USING or NATURAL",
        ),
        (
            "SELECT * FROM t ASOF JOIN LATERAL generate_series(0, t.a) g(v) ON t.a >= g.v",
            ErrorCode::InvalidSql,
            "LATERAL requires a CROSS, INNER, or LEFT join",
        ),
        (
            "SELECT * FROM t, LATERAL read_parquet('a.parquet') p",
            ErrorCode::InvalidSql,
            "LATERAL is not supported for table function 'read_parquet'",
        ),
        (
            "SELECT * FROM t, LATERAL unknown_fn(t.a) u",
            ErrorCode::InvalidSql,
            "LATERAL is not supported for table function 'unknown_fn'",
        ),
        (
            "SELECT * FROM read_parquet('a.parquet') WITH ORDINALITY p",
            ErrorCode::InvalidSql,
            "WITH ORDINALITY is not supported for table function 'read_parquet'",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, t.a, 0) g(v)",
            ErrorCode::InvalidSql,
            "Range step must be nonzero",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, t.b) g(v)",
            ErrorCode::TypeMismatch,
            "GENERATE_SERIES expects integer arguments",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, t.a) AT (VERSION => 1) g(v)",
            ErrorCode::InvalidSql,
            "does not support time travel (AT)",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, t.a) g(v) TABLESAMPLE (50 PERCENT)",
            ErrorCode::InvalidSql,
            "TABLESAMPLE is not supported on LATERAL table functions",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, t.a) g(a, b)",
            ErrorCode::InvalidSql,
            "but the relation has 1",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, MAX(t.a)) g(v)",
            ErrorCode::InvalidSql,
            "Aggregate functions are not allowed in generate_series arguments",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, 0) g(v) RIGHT JOIN u ON TRUE",
            ErrorCode::InvalidSql,
            "does not support RIGHT or FULL OUTER JOIN",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, 0) g(v) FULL JOIN u ON TRUE",
            ErrorCode::InvalidSql,
            "does not support RIGHT or FULL OUTER JOIN",
        ),
        (
            "SELECT * FROM t, generate_series(1, t.a) g(v) RIGHT JOIN u ON TRUE",
            ErrorCode::InvalidSql,
            "does not support RIGHT or FULL OUTER JOIN",
        ),
        (
            "SELECT * FROM t, range(0, t.a) g(v) FULL JOIN u ON TRUE",
            ErrorCode::InvalidSql,
            "does not support RIGHT or FULL OUTER JOIN",
        ),
        (
            "SELECT * FROM t, LATERAL generate_series(1, 0) g(v) JOIN u u1 ON TRUE RIGHT JOIN u u2 ON TRUE",
            ErrorCode::InvalidSql,
            "does not support RIGHT or FULL OUTER JOIN",
        ),
    ] {
        let error = bind_error(sql);
        assert_eq!(error.code, code, "{sql}: {error:?}");
        assert!(
            error.message.contains(needle),
            "{sql}: expected `{needle}`, got `{}`",
            error.message
        );
    }
}

#[test]
fn join_on_null_coerces_to_boolean() {
    let plan = bind("SELECT t.a FROM t JOIN u ON NULL");
    plan.verify(goose_ir::verify::Phase::Bound).unwrap();
    let Some(LogicalPlan::Join {
        condition: Some(cond),
        ..
    }) = find_plan(&plan, &|p| matches!(p, LogicalPlan::Join { .. }))
    else {
        panic!("expected Join with ON condition, got {plan:?}");
    };
    assert_eq!(cond.get_type(), DataType::Boolean);
}
