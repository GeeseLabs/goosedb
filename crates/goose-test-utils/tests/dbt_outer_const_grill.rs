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

//! Compare typed, ordered rows before and after logical rewrites on the same physical engine.
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_dataframe::context::StatementPlan;
use goose_exec::PhysicalPlanner;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::JoinReductions;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::row_batch;
use goose_test_utils::sql_fixture::SqlFixture;

fn fixture() -> SessionContext {
    use ScalarValue::*;
    let mut ctx = SessionContext::new();
    for (name, first) in [("web", 1), ("ios", 2)] {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("created_at", DataType::Int64, false),
            Field::new("status", DataType::Utf8, true),
            Field::new("x", DataType::Float64, true),
        ]);
        let batch = row_batch(
            &schema,
            &[
                (first..first + 4).map(Int64).collect(),
                vec![Int64(1), Int64(3), Int64(5), Int64(7)],
                vec![
                    Utf8("active".into()),
                    Null(DataType::Utf8),
                    Utf8("42".into()),
                    Utf8("closed".into()),
                ],
                vec![
                    Float64(f64::NAN),
                    Null(DataType::Float64),
                    Float64(5.),
                    Float64(-0.),
                ],
            ],
        );
        ctx.register_memory(name, schema, vec![batch]);
    }
    ctx
}

fn execute(ctx: &SessionContext, plan: &StatementPlan<LogicalPlan>) -> Vec<Vec<ScalarValue>> {
    let catalog = ctx.effective_catalog();
    let physical = plan
        .clone()
        .try_map_plan(|logical| PhysicalPlanner::new(ctx.config(), &catalog).plan(&logical))
        .unwrap();
    let (batches, _) = ctx.execute_physical(&physical).unwrap();
    concat_batches_to_rows(Arc::new(plan.schema()), &batches).unwrap()
}

fn check(ctx: &SessionContext, sql: &str) -> (StatementPlan<LogicalPlan>, Vec<Vec<ScalarValue>>) {
    let bound = ctx.query_logical_plan(sql).unwrap();
    let optimized = ctx.optimize_logical(&bound).unwrap();
    let rows = execute(ctx, &optimized);
    assert_eq!(
        rows,
        execute(ctx, &bound),
        "{sql}\n{}",
        optimized.display_tree()
    );
    (optimized, rows)
}

fn joins(plan: &LogicalPlan) -> Vec<JoinType> {
    let mut types = Vec::new();
    plan.try_visit(&mut |node| {
        if let LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } = node
        {
            types.push(*join_type);
        }
        Ok::<_, ()>(())
    })
    .unwrap();
    types
}

#[test]
fn unmatched_row_still_evaluates_fallible_case_condition() {
    use ScalarValue::*;
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("txt", DataType::Utf8, false),
    ]);
    for (name, id, txt) in [("l", 1, "bad"), ("r", 2, "42")] {
        let batch = row_batch(&schema, &[vec![Int64(id)], vec![Utf8(txt.into())]]);
        ctx.register_memory(name, schema.clone(), vec![batch]);
    }
    let sql = "SELECT l.id FROM l LEFT JOIN r ON l.id = r.id
        WHERE CASE WHEN CAST(l.txt AS INTEGER) > 0 THEN r.id > 0 ELSE FALSE END";
    assert_bad_cast(&ctx, sql);
}

#[test]
fn boolean_rewrites_preserve_scalar_cast_errors() {
    use ScalarValue::*;
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("flag", DataType::Boolean, true),
        Field::new("txt", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
    ]);
    let batch = row_batch(
        &schema,
        &[
            vec![Null(DataType::Boolean)],
            vec![Utf8("bad".into())],
            vec![Int64(3)],
        ],
    );
    ctx.register_memory("t", schema, vec![batch]);
    for predicate in [
        "NOT (flag OR CAST(txt AS INTEGER) = 0)",
        "CASE WHEN TRUE THEN flag AND CAST(txt AS INTEGER) = 0 ELSE FALSE END",
        "COALESCE(NULL, flag AND CAST(txt AS INTEGER) = 0)",
        "x = 1 OR (x = 2 OR (CAST(txt AS INTEGER) > 0 AND x IN (1, 2)))",
    ] {
        assert_bad_cast(&ctx, &format!("SELECT x FROM t WHERE {predicate}"));
    }
}

fn assert_bad_cast(ctx: &SessionContext, sql: &str) {
    let query = ctx.fixture_query(sql).unwrap();
    let error = query.collect().expect_err(sql);
    let message = format!("{error:?}");
    assert!(
        message.contains("cast") && message.contains("bad"),
        "{sql}: {message}"
    );
}

#[test]
fn decimal_comparisons_need_no_shared_in_list_precision() {
    use ScalarValue::*;
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("x", DataType::Decimal(38, 0), false),
        Field::new("flag", DataType::Boolean, false),
    ]);
    let decimal = |n| Decimal128(n, 38, 0);
    let batch = row_batch(
        &schema,
        &[
            vec![decimal(0), decimal(1), decimal(2)],
            vec![Boolean(false), Boolean(false), Boolean(true)],
        ],
    );
    ctx.register_memory("t", schema, vec![batch]);
    let (_, rows) = check(
        &ctx,
        "SELECT x FROM t WHERE x = 0.1 OR flag OR x = 1 ORDER BY x",
    );
    assert_eq!(rows, [[decimal(1)], [decimal(2)]]);
}

#[test]
fn shared_names_and_renamed_outputs_reject_only_null_extended_rows() {
    let ctx = fixture();
    for condition in [
        "s LIKE 'act%'",
        "LOWER(s) = 'active'",
        "NOT (s IS NULL)",
        "COALESCE(s, NULL) = 'active'",
        "TRY_CAST(s AS BIGINT) = 42",
        "s || '!' = 'active!'",
        "'prefix' || s = 'prefixactive'",
        "NOT (s = 'active')",
        "CASE WHEN s = 'active' THEN TRUE ELSE FALSE END",
    ] {
        let sql = format!(
            "SELECT k, s FROM (SELECT i.status AS s, w.id AS k FROM web w
            LEFT JOIN ios i ON w.id = i.id) q WHERE {condition} ORDER BY k"
        );
        let (plan, rows) = check(&ctx, &sql);
        assert_eq!(
            joins(&plan),
            [JoinType::Inner],
            "{sql}\n{}",
            plan.display_tree()
        );
        assert!(!rows.is_empty());
    }
    for condition in [
        "COALESCE(i.status, 'active') = 'active'",
        "NOT (i.status IS NOT NULL)",
        "i.status IS DISTINCT FROM 'active'",
        "i.status IS NOT DISTINCT FROM NULL",
        "i.status = 'active' OR w.id = 1",
    ] {
        let (plan, rows) = check(
            &ctx,
            &format!(
                "SELECT w.id FROM web w LEFT JOIN ios i ON w.id=i.id WHERE {condition} ORDER BY w.id"
            ),
        );
        assert_eq!(
            joins(&plan),
            [JoinType::Left],
            "{condition}\n{}",
            plan.display_tree()
        );
        assert_eq!(rows[0], [ScalarValue::Int64(1)]);
    }
}

#[test]
fn ten_left_joins_strengthen_in_one_pass() {
    let ctx = fixture();
    let mut sql = "SELECT t0.id FROM web t0".to_string();
    for i in 1..=10 {
        sql.push_str(&format!(" LEFT JOIN ios t{i} ON t{}.id=t{i}.id", i - 1));
    }
    sql.push_str(" WHERE t10.status='active' ORDER BY t0.id");
    let bound = ctx.query_logical_plan(&sql).unwrap();
    assert_eq!(joins(&bound), [JoinType::Left; 10]);
    let once = bound
        .try_map_plan(|plan| JoinReductions.optimize(plan).map(|(plan, _)| plan))
        .unwrap();
    assert_eq!(
        joins(&once),
        [JoinType::Inner; 10],
        "{}",
        once.display_tree()
    );
    let (_, rows) = check(&ctx, &sql);
    assert_eq!(rows, [[ScalarValue::Int64(2)]]);
}

#[test]
fn anti_join_uses_non_nullable_payload_and_restores_nulls() {
    let ctx = fixture();
    for column in ["id", "created_at"] {
        let (plan, rows) = check(
            &ctx,
            &format!(
                "SELECT k, marker FROM
            (SELECT i.{column} AS marker, w.id AS k FROM web w LEFT JOIN ios i ON w.id=i.id) q
            WHERE marker IS NULL ORDER BY k"
            ),
        );
        assert_eq!(
            joins(&plan),
            [JoinType::LeftAnti],
            "{}",
            plan.display_tree()
        );
        assert_eq!(
            rows,
            [[ScalarValue::Int64(1), ScalarValue::Null(DataType::Int64)]]
        );
    }
    let (_, rows) = check(
        &ctx,
        "SELECT w.id FROM web w LEFT JOIN ios i ON w.id=i.id WHERE i.status IS NULL ORDER BY w.id",
    );
    assert_eq!(rows, [[ScalarValue::Int64(1)], [ScalarValue::Int64(3)]]);
}

#[test]
fn negation_preserves_unknown_and_nan_ordering() {
    let ctx = fixture();
    let (_, rows) = check(
        &ctx,
        "SELECT id, NOT (x > 5), NOT (x <= 5), NOT (x < 5), NOT (x >= 5),
        NOT (x = x), NOT (x <> 5), NOT (x BETWEEN 0 AND 5), NOT (id IN (1, NULL, 3)),
        NOT (x IS DISTINCT FROM x), NOT (id >= 2 AND (x < 0 OR status = '42'))
        FROM web ORDER BY id",
    );
    // NaN sorts above finite values and compares equal to itself.
    assert_eq!(
        rows[0][1..=5],
        [false, true, true, false, false].map(ScalarValue::Boolean)
    );
    assert!(rows[1][1..=7].iter().all(ScalarValue::is_null));
}

#[test]
fn guarded_branches_do_not_evaluate_invalid_expressions() {
    let ctx = fixture();
    let (plan, rows) = check(
        &ctx,
        "SELECT id, CASE WHEN FALSE THEN CAST(1 / (id-id) AS BIGINT)
        WHEN NULL THEN 8 WHEN TRUE THEN id ELSE CAST(status AS BIGINT) END AS k,
        COALESCE(NULL, 7, CAST(status AS BIGINT)) AS c FROM web ORDER BY id",
    );
    assert!(!plan.any_expr(&mut |e| matches!(
        e,
        Expr::Case { .. }
            | Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::Coalesce,
                ..
            }
    )));
    assert_eq!(rows.len(), 4);
}

#[test]
fn non_adjacent_equalities_form_one_list() {
    let (plan, rows) = check(
        &fixture(),
        "SELECT id FROM web WHERE id=1 OR created_at=3 OR id=4 ORDER BY id",
    );
    assert!(
        plan.any_expr(&mut |e| matches!(e, Expr::InList { list, .. } if list.len()==2)),
        "{}",
        plan.display_tree()
    );
    assert_eq!(
        rows,
        [
            [ScalarValue::Int64(1)],
            [ScalarValue::Int64(2)],
            [ScalarValue::Int64(4)]
        ]
    );
}

#[test]
fn discriminator_removes_unreachable_scan() {
    let (plan, rows) = check(
        &fixture(),
        "SELECT src, id FROM
        (SELECT 'web' AS src, id FROM web UNION ALL SELECT 'ios' AS src, id FROM ios) events
        WHERE src='web' ORDER BY id",
    );
    let mut scans = Vec::new();
    plan.try_visit(&mut |node| {
        if let LogicalPlan::TableScan(scan) = node {
            scans.push(scan.table_name.as_str());
        }
        Ok::<_, ()>(())
    })
    .unwrap();
    assert_eq!(scans, ["web"], "{}", plan.display_tree());
    assert_eq!(
        rows,
        (1..=4)
            .map(|i| vec![ScalarValue::Utf8("web".into()), ScalarValue::Int64(i)])
            .collect::<Vec<_>>()
    );
}

#[test]
fn filters_strengthen_left_right_and_full_joins() {
    let ctx = fixture();
    for (kind, predicate, expected) in [
        ("LEFT", "i.status = 'active'", JoinType::Inner),
        ("RIGHT", "w.status = 'active'", JoinType::Inner),
        ("FULL", "i.status = 'active'", JoinType::Right),
        ("FULL", "w.status = 'active'", JoinType::Left),
        ("FULL", "w.id > 0 AND i.id > 0", JoinType::Inner),
    ] {
        let sql = format!(
            "SELECT w.id AS k, i.id AS j FROM web w {kind} JOIN ios i ON w.id=i.id WHERE {predicate} ORDER BY k, j"
        );
        let bound = ctx.query_logical_plan(&sql).unwrap();
        let once = bound
            .try_map_plan(|plan| JoinReductions.optimize(plan).map(|(plan, _)| plan))
            .unwrap();
        assert_eq!(joins(&once), [expected], "{}", once.display_tree());
        check(&ctx, &sql);
    }
}

#[test]
fn nullable_payload_from_nested_left_join_is_not_an_anti_marker() {
    let ctx = fixture();
    let (_, rows) = check(
        &ctx,
        "SELECT w.id, q.k FROM web w LEFT JOIN
        (SELECT a.id AS k, b.created_at AS marker FROM web a LEFT JOIN ios b ON a.id=b.id) q
        ON w.id=q.k WHERE q.marker IS NULL ORDER BY w.id",
    );
    assert_eq!(rows, [[ScalarValue::Int64(1), ScalarValue::Int64(1)]]);
}

#[test]
fn inner_join_moves_below_aliased_left_join_without_losing_bindings() {
    let ctx = fixture();
    let sql = "SELECT q.k, q.s, d.created_at FROM
        (SELECT i.status AS s, w.id AS k FROM web w LEFT JOIN ios i ON w.id=i.id) q
        JOIN web d ON d.id=q.k ORDER BY q.k";
    let (plan, rows) = check(&ctx, sql);
    assert_eq!(
        joins(&plan),
        [JoinType::Left, JoinType::Inner],
        "{}",
        plan.display_tree()
    );
    assert_eq!(rows.len(), 4);
    assert_eq!(
        rows[0],
        [
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Int64(1)
        ]
    );
}
