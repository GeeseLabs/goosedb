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
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;

use super::support::bind;
use super::support::bind_error;
use super::support::columns;
use super::support::find_plan;

fn split_conjunction(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            let mut out = split_conjunction(left);
            out.extend(split_conjunction(right));
            out
        }
        other => vec![other],
    }
}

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
    let residual: Vec<_> = split_conjunction(filter.as_ref().unwrap())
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
