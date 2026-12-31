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

use std::sync::Arc;

use goose_distributed::verify_plan_layouts;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_optimizer::Optimizer;
use goose_session::SessionContext;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::row_batch;
use goose_vector::AlignedBuffer;
use goose_vector::ConstantVector;
use goose_vector::RowVector;
use goose_vector::Vector;

fn fixture(workers: usize) -> SessionContext {
    let mut config = ExecutionConfig::default().with_num_drivers(if workers == 1 { 1 } else { 4 });
    if workers > 1 {
        config = config.with_execution_mode(ExecutionMode::DistributedInProcess {
            num_workers: workers,
        });
    }
    let mut ctx = SessionContext::with_config(config);
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int32, false),
        Field::new("ts", DataType::TimestampMicros, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("amount", DataType::Int64, false),
    ];
    fields.extend((0..95).map(|i| Field::new(format!("payload{i}"), DataType::Int64, false)));
    let schema = Schema::new(fields);
    for (table, base) in [("wide", 0), ("wide_b", 1)] {
        let columns = (0..schema.len())
            .map(|c| {
                (0_i64..40)
                    .map(|row| {
                        let id = row * 2 + base;
                        match c {
                            0 => ScalarValue::Int64(id),
                            1 => ScalarValue::Int32((row % 4) as i32),
                            2 => ScalarValue::TimestampMicros((id - 20) * 86_400_000_000),
                            3 => match row % 3 {
                                0 => ScalarValue::Null(DataType::Utf8),
                                1 => ScalarValue::Utf8("click".into()),
                                _ => ScalarValue::Utf8("view".into()),
                            },
                            _ => ScalarValue::Int64(id + c as i64),
                        }
                    })
                    .collect()
            })
            .collect::<Vec<_>>();
        ctx.register_memory(table, schema.clone(), vec![row_batch(&schema, &columns)]);
    }
    ctx
}

fn check(ctx: &SessionContext, sql: &str) -> LogicalPlan {
    let bound = ctx
        .query_logical_plan(sql)
        .unwrap_or_else(|e| panic!("{sql} {e:?}"));
    let expected = eval_oracle(&bound, ctx).unwrap_or_else(|e| panic!("{sql} {e:?}"));
    let optimized = ctx.optimize_logical(&bound).unwrap();
    let physical = ctx.physical_query_plan(&bound).unwrap();
    let workers = ctx.config().planning_workers(1);
    if workers > 1 {
        verify_plan_layouts(&physical, workers, ctx.catalog()).unwrap();
    }
    let (batches, _) = ctx
        .execute_physical(&physical)
        .unwrap_or_else(|e| panic!("{sql} {e:?}\n{}", physical.display_tree()));
    let rows = concat_batches_to_rows(Arc::new(physical.schema()), &batches).unwrap();
    assert_eq!(rows, expected, "{sql}\n{}", physical.display_tree());
    (*optimized).clone()
}

fn nodes(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
    let mut nodes = Vec::new();
    plan.try_visit(&mut |p| {
        nodes.push(p);
        Ok::<_, ()>(())
    })
    .unwrap();
    nodes
}

#[test]
fn aliases_and_total_projections_preserve_scan_and_sort_bounds() {
    let ctx = fixture(1);
    let plan = check(&ctx, "SELECT id AS order_id, amount FROM wide LIMIT 10");
    assert!(
        nodes(&plan)
            .iter()
            .any(|p| matches!(p, LogicalPlan::TableScan(s) if s.limit == Some(10)))
    );
    for sql in [
        "SELECT * FROM (SELECT * FROM wide ORDER BY id DESC) sub LIMIT 10",
        "SELECT id, COALESCE(region, 'x') FROM wide ORDER BY id DESC LIMIT 10",
        "SELECT CAST(ts AS DATE) AS ds FROM (SELECT * FROM wide ORDER BY id DESC) sub LIMIT 10",
    ] {
        let plan = check(&ctx, sql);
        assert!(
            nodes(&plan).iter().any(|p| matches!(
                p,
                LogicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch: Some(10),
                } if matches!(input.as_ref(), LogicalPlan::Sort { .. })
            )),
            "{sql} {plan:?}"
        );
        let physical = ctx
            .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
            .unwrap();
        let mut heap = false;
        physical.visit(&mut |p| heap |= matches!(p, PhysicalPlan::TopN { fetch: 10, .. }));
        assert!(heap);
    }
}

#[test]
fn union_pages_have_branch_and_global_bounds() {
    let ctx = fixture(1);
    let plan = check(
        &ctx,
        "SELECT id AS order_id FROM (SELECT id FROM wide UNION ALL SELECT id AS other_id FROM wide_b) u LIMIT 10 OFFSET 5",
    );
    let all = nodes(&plan);
    assert_eq!(
        all.iter()
            .filter(|p| matches!(
                p,
                LogicalPlan::Limit {
                    skip: 0,
                    fetch: Some(15),
                    ..
                }
            ))
            .count(),
        2
    );
    assert!(all.iter().any(|p| matches!(
        p,
        LogicalPlan::Limit {
            skip: 5,
            fetch: Some(10),
            ..
        }
    )));
    for workers in [1, 3] {
        let ctx = fixture(workers);
        let plan = check(
            &ctx,
            "SELECT id, ts FROM wide UNION ALL SELECT id AS other_id, ts AS other_ts FROM wide_b ORDER BY ts DESC LIMIT 10",
        );
        assert_eq!(
            nodes(&plan)
                .iter()
                .filter(|p| matches!(
                    p,
                    LogicalPlan::Limit {
                        input,
                        skip: 0,
                        fetch: Some(10),
                    } if matches!(input.as_ref(), LogicalPlan::Sort { .. })
                ))
                .count(),
            3,
            "{plan:?}"
        );
    }
}

fn prefix(plan: &LogicalPlan) -> Vec<usize> {
    nodes(plan)
        .into_iter()
        .filter_map(|p| {
            if let LogicalPlan::Window {
                partition_limit, ..
            } = p
            {
                *partition_limit
            } else {
                None
            }
        })
        .collect()
}

#[test]
fn qualify_keeps_backward_values_and_combines_rank_bounds() {
    let over = "OVER (PARTITION BY k ORDER BY ts DESC)";
    for workers in [1, 3] {
        let ctx = fixture(workers);
        for (predicate, bound) in [
            ("rn = 1", 1),
            (
                "(region = 'click' AND rn = 1) OR (region = 'view' AND rn <= 3)",
                3,
            ),
            ("NOT (rn > 2)", 2),
            ("CAST(rn AS BIGINT) = 1", 1),
        ] {
            let sql = format!(
                "SELECT id, LAG(region) {over} AS prev, FIRST_VALUE(region) {over} AS first_region,
                ROW_NUMBER() {over} AS rn FROM wide QUALIFY {predicate} ORDER BY id"
            );
            let plan = check(&ctx, &sql);
            assert_eq!(prefix(&plan), vec![bound], "{sql} {plan:?}");
        }
    }
}

#[test]
fn qualify_never_crosses_a_dependent_window_or_uses_a_value_as_rank() {
    let ctx = fixture(1);
    let over = "OVER (PARTITION BY k ORDER BY ts DESC)";
    for (value, predicate) in [
        (format!("LEAD(amount) {over}"), "rn = 1"),
        (
            "SUM(amount) OVER (PARTITION BY region)".to_owned(),
            "rn = 1",
        ),
        (format!("LAG(amount) {over}"), "v <= 10"),
        (
            format!("FIRST_VALUE(amount) {over}"),
            "rn = 1 OR amount > 20",
        ),
    ] {
        let sql = format!(
            "SELECT id, ROW_NUMBER() {over} AS rn, {value} AS v FROM wide QUALIFY {predicate} ORDER BY id"
        );
        let plan = check(&ctx, &sql);
        assert!(prefix(&plan).is_empty(), "{sql} {plan:?}");
    }
}

#[test]
fn counts_and_unused_total_expressions_drop_wide_payloads() {
    let ctx = fixture(1);
    for sql in [
        "SELECT COUNT(*) FROM (SELECT * FROM wide UNION ALL SELECT * FROM wide_b) u",
        "WITH stg AS MATERIALIZED (SELECT * FROM wide) SELECT COUNT(*) FROM stg UNION ALL SELECT COUNT(*) FROM stg",
        "WITH stg AS (SELECT *, CAST(ts AS DATE) AS ds, CAST(id AS VARCHAR) AS id_s FROM wide) SELECT k FROM stg ORDER BY k",
        "WITH stg AS (SELECT k, id IN (1, 2, NULL) AS hit, DATE_PART('year', CAST(ts AS DATE)) AS yr, DATE_TRUNC('month', CAST(ts AS DATE)) AS m FROM wide) SELECT k FROM stg ORDER BY k",
    ] {
        let plan = check(&ctx, sql);
        let scans = nodes(&plan)
            .into_iter()
            .filter_map(|p| match p {
                LogicalPlan::TableScan(s) => Some(s),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(scans.len(), if sql.contains("wide_b") { 2 } else { 1 });
        for s in scans {
            assert!(s.projected_schema().len() <= 1, "{sql} {:?}", s.projection);
        }
    }
}

#[test]
fn right_join_prunes_only_the_unique_unused_side() {
    let ctx = fixture(1);
    for (left, keep) in [
        ("SELECT DISTINCT k FROM wide_b", false),
        ("SELECT k FROM wide_b", true),
    ] {
        let sql =
            format!("SELECT w.id FROM ({left}) l RIGHT JOIN wide w ON l.k = w.k ORDER BY w.id");
        let plan = check(&ctx, &sql);
        assert_eq!(
            nodes(&plan)
                .iter()
                .any(|p| matches!(p, LogicalPlan::Join { .. })),
            keep
        );
    }
}

#[test]
fn rank_peers_and_explicit_backward_frames_survive_the_cutoff() {
    let ctx = fixture(1);
    for rank in ["RANK", "DENSE_RANK"] {
        let sql = format!(
            "SELECT id, {rank}() OVER (PARTITION BY k ORDER BY region) AS rn,
                FIRST_VALUE(region) OVER (PARTITION BY k ORDER BY region
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS v
             FROM wide QUALIFY rn <= 2 ORDER BY id"
        );
        let plan = check(&ctx, &sql);
        assert_eq!(prefix(&plan), vec![2]);
    }
}

#[test]
fn total_casts_membership_and_variant_paths_can_be_discarded() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("n", DataType::Int32, false),
        Field::new("flag", DataType::Boolean, false),
        Field::new("doc", DataType::Variant, false),
    ]);
    let batch = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(i64::MIN), ScalarValue::Int64(i64::MAX)],
            vec![ScalarValue::Int32(1), ScalarValue::Int32(3)],
            vec![ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
            vec![ScalarValue::Variant(goose_ir::VariantValue::int(7)); 2],
        ],
    );
    ctx.register_memory("typed", schema, vec![batch]);
    let sql = "SELECT id FROM (
        SELECT id, CAST(CAST(n AS DATE) AS INT) AS d,
               CAST(CAST(id AS TIMESTAMP) AS BIGINT) AS t,
               CAST(flag AS DOUBLE) AS f, CAST(flag AS VARCHAR) AS txt,
               JSON_EXTRACT(doc, '$') AS scalar_value,
               n IN (CAST(1 AS BIGINT), CAST(2 AS BIGINT), NULL) AS hit
        FROM typed
    ) s ORDER BY id";
    let plan = check(&ctx, sql);
    assert!(
        nodes(&plan)
            .iter()
            .any(|p| matches!(p, LogicalPlan::TableScan(s)
        if s.projection.as_deref() == Some(&[0])))
    );

    // Under one-way refinement, an unreferenced non-volatile malformed JSON_EXTRACT path prunes,
    // while referencing it still fails.
    let invalid = sql.replace("'$'", "'$.'");
    let bound = ctx.query_logical_plan(&invalid).unwrap();
    assert!(eval_oracle(&bound, &ctx).is_err());
    let plan = ctx.optimize_logical(&bound).unwrap();
    assert!(
        nodes(&plan)
            .iter()
            .any(|p| matches!(p, LogicalPlan::TableScan(s)
        if s.projection.as_deref() == Some(&[0])))
    );
    let live_invalid = invalid.replace("SELECT id FROM (", "SELECT id, scalar_value FROM (");
    let live_bound = ctx.query_logical_plan(&live_invalid).unwrap();
    assert!(eval_oracle(&live_bound, &ctx).is_err());
    assert!(ctx.execute_logical_plan(live_bound).is_err());
}

#[test]
fn shared_consumers_keep_disjoint_columns_and_row_counts() {
    for workers in [1, 3] {
        let ctx = fixture(workers);
        check(
            &ctx,
            "WITH stg AS MATERIALIZED (SELECT * FROM wide)
            SELECT id AS v FROM stg UNION ALL SELECT amount FROM stg
            UNION ALL SELECT COUNT(*) FROM stg ORDER BY v",
        );
    }
}

// Plan the bound tree directly so both runs use the same runtime error semantics.
fn compare_execution(ctx: &SessionContext, sql: &str, error: Option<ErrorCode>) -> LogicalPlan {
    let bound = ctx
        .query_logical_plan(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let raw = PhysicalPlanner::new(ctx.config(), ctx.catalog())
        .plan(&bound)
        .unwrap();
    let optimized = ctx.physical_query_plan(&bound).unwrap();
    let run = |plan: &PhysicalPlan| {
        ctx.execute_physical(goose_session::context::StatementPlan::standalone(plan))
            .map(|(batches, _)| concat_batches_to_rows(Arc::new(plan.schema()), &batches).unwrap())
            .map_err(|e| e.code)
    };
    let expected = run(&raw);
    assert_eq!(
        expected.as_ref().err().copied(),
        error,
        "{sql}: {expected:?}"
    );
    assert_eq!(
        run(&optimized),
        expected,
        "{sql}\n{}",
        optimized.display_tree()
    );
    (*ctx.optimize_logical(&bound).unwrap()).clone()
}

#[test]
fn truncated_windows_preserve_runtime_errors() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("txt", DataType::Utf8, false),
    ]);
    let rows = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(i64::MAX), ScalarValue::Int64(1)],
            vec![
                ScalarValue::Utf8("1".into()),
                ScalarValue::Utf8("bad".into()),
            ],
        ],
    );
    ctx.register_memory("t", schema, vec![rows]);
    let plan = compare_execution(
        &ctx,
        "SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn,
        SUM(v) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) AS s
        FROM t QUALIFY NOT (rn > 1)",
        Some(ErrorCode::Overflow),
    );
    assert!(prefix(&plan).is_empty());
    let safe = compare_execution(
        &ctx,
        "SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn,
            SUM(CAST(v AS DOUBLE)) OVER (ORDER BY id) AS s,
            AVG(CAST(v AS DECIMAL(38, 2))) OVER (ORDER BY id) AS a
         FROM t QUALIFY NOT (rn > 1)",
        None,
    );
    assert_eq!(prefix(&safe), vec![1]);
    for predicate in ["rn <= 0", "rn <= -1", "NOT (rn >= 1)"] {
        for (key, error) in [
            ("id", None),
            ("CAST(txt AS BIGINT)", Some(ErrorCode::TypeMismatch)),
        ] {
            let sql = format!(
                "SELECT ROW_NUMBER() OVER (ORDER BY {key}) AS rn FROM t QUALIFY {predicate}"
            );
            let plan = compare_execution(&ctx, &sql, error);
            if error.is_some() {
                assert!(prefix(&plan).is_empty());
            } else if predicate.starts_with("NOT") {
                assert!(plan.is_empty_values(), "{sql}\n{plan}");
            }
        }
    }
    // Unreferenced non-volatile narrowing casts prune under one-way refinement; referencing the
    // column still raises Overflow.
    let dead_cast = ctx
        .query_logical_plan(
            "SELECT id FROM (SELECT id, CAST(v AS INT) AS narrowed FROM t) s LIMIT 1",
        )
        .unwrap();
    assert!(eval_oracle(&dead_cast, &ctx).is_err());
    assert!(ctx.execute_logical_plan(dead_cast).is_ok());
    compare_execution(
        &ctx,
        "SELECT id, narrowed FROM (SELECT id, CAST(v AS INT) AS narrowed FROM t) s LIMIT 1",
        Some(ErrorCode::Overflow),
    );
}

#[test]
fn narrowing_rank_cast_still_checks_rows_beyond_the_prefix() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let rows = row_batch(&schema, &[(1..=128).map(ScalarValue::Int64).collect()]);
    ctx.register_memory("t", schema, vec![rows]);
    let plan = compare_execution(
        &ctx,
        "SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn
        FROM t QUALIFY CAST(rn AS TINYINT) <= 1",
        Some(ErrorCode::Overflow),
    );
    assert!(prefix(&plan).is_empty());
}

#[test]
fn peer_ranges_preserve_backward_values() {
    let ctx = fixture(1);
    for rank in ["RANK", "DENSE_RANK"] {
        let sql = format!(
            "SELECT id, {rank}() OVER (ORDER BY k) AS rn,
            LAG(k) OVER (ORDER BY k) AS prev,
            FIRST_VALUE(k) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS first_k
            FROM wide QUALIFY rn <= 2 ORDER BY id"
        );
        let plan = compare_execution(&ctx, &sql, None);
        assert_eq!(prefix(&plan), vec![2]);
    }
}

#[test]
fn empty_and_shared_union_inputs_preserve_counts_and_pages() {
    let ctx = fixture(1);
    for (with, source) in [
        (
            "",
            "SELECT id FROM wide WHERE id < 0 UNION ALL SELECT id FROM wide_b",
        ),
        (
            "WITH c AS MATERIALIZED (SELECT * FROM wide)",
            "SELECT id FROM c UNION ALL SELECT id FROM c",
        ),
    ] {
        for page in ["", "LIMIT 5", "ORDER BY id DESC LIMIT 5"] {
            let sql = format!("{with} SELECT COUNT(*) FROM ({source} {page}) u");
            compare_execution(&ctx, &sql, None);
        }
        let sql = format!("{with} {source} ORDER BY id DESC LIMIT 5");
        compare_execution(&ctx, &sql, None);
    }
}

#[test]
fn bounded_cte_consumers_converge_without_reinserting_limits() {
    let ctx = fixture(1);
    let bound = ctx
        .query_logical_plan(
            "WITH c AS MATERIALIZED (SELECT id FROM wide LIMIT 1)
        SELECT id FROM c UNION ALL SELECT id FROM c LIMIT 10",
        )
        .unwrap();
    let result = Optimizer::new()
        .optimize_with_trace_and_stats((*bound).clone(), None)
        .unwrap();
    let passes = result
        .trace
        .iter()
        .filter(|e| e.rule_name == "LimitPushdown")
        .collect::<Vec<_>>();
    assert!(
        !passes.is_empty() && passes.len() < 8,
        "{}",
        result.format_trace()
    );
    // Only the producer can acquire a scan limit.
    assert!(
        passes.iter().all(|e| (!e.changed || e.iteration == 0)
            && e.plan_tree.matches("Limit: skip=0, fetch=Some(10)").count() <= 1),
        "{}",
        result.format_trace()
    );
}

#[test]
fn retained_total_expressions_agree_across_vector_encodings() {
    use ScalarValue::*;
    let schema = Schema::new(vec![
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("d", DataType::Date32, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("f", DataType::Float64, true),
        Field::new("decval", DataType::Decimal(38, 5), true),
        Field::new("u", DataType::UInt64, true),
    ]);
    let max = 10_i128.pow(38) - 1;
    let flat = row_batch(
        &schema,
        &[
            vec![
                TimestampMicros(i64::MIN),
                TimestampMicros(i64::MAX),
                TimestampMicros(-1),
                Null(DataType::TimestampMicros),
            ],
            vec![
                Date32(i32::MIN),
                Date32(i32::MAX),
                Date32(1),
                Null(DataType::Date32),
            ],
            vec![
                Boolean(false),
                Boolean(true),
                Boolean(true),
                Null(DataType::Boolean),
            ],
            vec![
                Float64(f64::NAN),
                Float64(f64::INFINITY),
                Float64(f64::NEG_INFINITY),
                Null(DataType::Float64),
            ],
            vec![
                Decimal128(-max, 38, 5),
                Decimal128(max, 38, 5),
                Decimal128(0, 38, 5),
                Null(DataType::Decimal(38, 5)),
            ],
            vec![
                UInt64(0),
                UInt64(u64::MAX),
                UInt64(1),
                Null(DataType::UInt64),
            ],
        ],
    );
    let mut outputs = vec![
        "CAST(ts AS DATE)",
        "CAST(CAST(d AS INT) AS DATE)",
        "CAST(CAST(ts AS BIGINT) AS TIMESTAMP)",
        "CAST(d AS INT) IN (CAST(1 AS BIGINT), CAST(2 AS SMALLINT), NULL)",
        "DATE_PART('year', d)",
        "DATE_TRUNC('day', d)",
        "DATE_TRUNC('month', CAST(ts AS DATE))",
        "CAST(ts AS VARCHAR)",
        "CAST(d AS VARCHAR)",
        "CAST(flag AS VARCHAR)",
        "CAST(f AS VARCHAR)",
        "CAST(decval AS VARCHAR)",
        "CAST(u AS VARCHAR)",
        "CAST(CAST(ts AS BIGINT) AS VARCHAR)",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect::<Vec<_>>();
    for ty in [
        "TINYINT", "SMALLINT", "INT", "BIGINT", "UINT8", "UINT16", "UINT32", "UINT64", "REAL",
        "DOUBLE",
    ] {
        outputs.push(format!("CAST(flag AS {ty})"));
        outputs.push(format!("CAST(CAST(flag AS {ty}) AS VARCHAR)"));
    }
    let sql = format!(
        "SELECT {} FROM extremes",
        outputs
            .iter()
            .enumerate()
            .map(|(i, e)| format!("{e} AS v{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let run = |batch| {
        let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        ctx.register_memory("extremes", schema.clone(), vec![batch]);
        let bound = ctx.query_logical_plan(&sql).unwrap();
        let plan = ctx.physical_query_plan(&bound).unwrap();
        let (batches, _) = ctx.execute_physical(&plan).unwrap();
        concat_batches_to_rows(Arc::new(plan.schema()), &batches).unwrap()
    };
    let expected = run(flat.clone());
    assert_eq!(expected.len(), 4);
    for (i, row) in expected.iter().enumerate() {
        assert_eq!(row.len(), outputs.len());
        assert_eq!(row[1], flat.columns[1].get_scalar(i));
        assert_eq!(row[2], flat.columns[0].get_scalar(i));
        assert_eq!(
            row[3],
            if i == 2 {
                Boolean(true)
            } else {
                Null(DataType::Boolean)
            }
        );
        assert_eq!(row[5], row[1]);
        for (j, value) in row.iter().enumerate() {
            assert_eq!(
                value.is_null(),
                i == 3 || (j == 3 && i != 2),
                "{}",
                outputs[j]
            );
        }
        let constants = flat
            .columns
            .iter()
            .map(|v| Vector::Constant(ConstantVector::new(v.get_scalar(i), 2)))
            .collect();
        assert_eq!(
            run(RowVector::new(flat.schema.clone(), constants).unwrap()),
            vec![row.clone(); 2]
        );
    }
    let codes = [3, 1, 2, 0, 1];
    let dict = flat
        .columns
        .iter()
        .map(|v| {
            Vector::from_dictionary(AlignedBuffer::from_slice(&codes), v.clone(), None).unwrap()
        })
        .collect();
    assert_eq!(
        run(RowVector::new(flat.schema.clone(), dict).unwrap()),
        codes.map(|i| expected[i as usize].clone())
    );
}

#[test]
fn zero_limit_preserves_sort_key_errors() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![Field::new("txt", DataType::Utf8, false)]);
    let rows = row_batch(
        &schema,
        &[vec![
            ScalarValue::Utf8("1".into()),
            ScalarValue::Utf8("bad".into()),
        ]],
    );
    ctx.register_memory("t", schema, vec![rows]);
    let fallible_sql = "SELECT txt FROM t ORDER BY CAST(txt AS BIGINT) LIMIT 0";
    let plan = compare_execution(&ctx, fallible_sql, Some(ErrorCode::TypeMismatch));
    assert!(
        nodes(&plan)
            .iter()
            .any(|p| matches!(p, LogicalPlan::Sort { .. }))
    );
    let fallible_phys = ctx
        .physical_query_plan(&ctx.query_logical_plan(fallible_sql).unwrap())
        .unwrap();
    let mut fallible_has_sort = false;
    fallible_phys.visit(&mut |p| fallible_has_sort |= matches!(p, PhysicalPlan::Sort { .. }));
    assert!(fallible_has_sort);

    let safe_sql = "SELECT txt FROM t ORDER BY txt LIMIT 0";
    let safe = compare_execution(&ctx, safe_sql, None);
    assert!(nodes(&safe).iter().any(|p| matches!(
        p,
        LogicalPlan::Limit {
            input,
            skip: 0,
            fetch: Some(0),
        } if matches!(input.as_ref(), LogicalPlan::Sort { .. })
    )));
    let safe_phys = ctx
        .physical_query_plan(&ctx.query_logical_plan(safe_sql).unwrap())
        .unwrap();
    let mut safe_has_topn = false;
    safe_phys.visit(&mut |p| safe_has_topn |= matches!(p, PhysicalPlan::TopN { fetch: 0, .. }));
    assert!(safe_has_topn);
}

#[test]
fn shared_cte_mark_joins_append_markers_after_the_probe() {
    use ScalarValue::*;
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("unused", DataType::Int64, false),
        Field::new("probe", DataType::Int64, true),
        Field::new("member_key", DataType::Int64, true),
    ]);
    let null = Null(DataType::Int64);
    let rows = row_batch(
        &schema,
        &[
            (1..=5).map(Int64).collect(),
            [1, 2, 3, 4, 4].map(Int64).to_vec(),
            vec![Int64(99); 5],
            vec![Int64(7), Int64(8), Int64(5), null.clone(), null.clone()],
            vec![Int64(7), null, Int64(4), Int64(9), Int64(10)],
        ],
    );
    let sql = "WITH c AS MATERIALIZED (SELECT * FROM keys_table)
        SELECT p.id, EXISTS (SELECT 1 FROM c e WHERE e.grp = p.id) AS present,
            p.probe IN (SELECT m.member_key FROM c m WHERE m.grp = p.id) AS hit
        FROM c p ORDER BY p.id";
    for workers in [1, 3] {
        let mut ctx = fixture(workers);
        ctx.register_memory("keys_table", schema.clone(), vec![rows.clone()]);
        let bound = ctx.query_logical_plan(sql).unwrap();
        let plan = ctx.physical_query_plan(&bound).unwrap();
        if workers > 1 {
            verify_plan_layouts(&plan, workers, ctx.catalog()).unwrap();
        }
        let mut marks = Vec::new();
        let mut refs = Vec::new();
        plan.visit(&mut |node| match node {
            PhysicalPlan::CteRef { id, .. } => refs.push(*id),
            PhysicalPlan::HashJoin {
                left,
                join_type,
                schema,
                output_projection,
                ..
            } if matches!(join_type, JoinType::LeftMark | JoinType::LeftMarkIn) => {
                let probe = left.schema_ref();
                assert!(output_projection.is_none());
                assert_eq!(schema.len(), probe.len() + 1);
                assert_eq!(&schema.fields[..probe.len()], probe.fields.as_slice());
                let marker = schema.field(probe.len());
                assert_eq!(marker.data_type, DataType::Boolean);
                assert_eq!(marker.nullable, *join_type == JoinType::LeftMarkIn);
                marks.push(*join_type);
            }
            _ => {}
        });
        assert_eq!(refs.len(), 3, "{}", plan.display_tree());
        assert!(refs.iter().all(|id| *id == refs[0]));
        assert!(marks.contains(&JoinType::LeftMark) && marks.contains(&JoinType::LeftMarkIn));
        let (batches, _) = ctx.execute_physical(&plan).unwrap();
        let actual = concat_batches_to_rows(Arc::new(plan.schema()), &batches).unwrap();
        assert_eq!(
            actual,
            vec![
                vec![Int64(1), Boolean(true), Boolean(true)],
                vec![Int64(2), Boolean(true), Null(DataType::Boolean)],
                vec![Int64(3), Boolean(true), Boolean(false)],
                vec![Int64(4), Boolean(true), Null(DataType::Boolean)],
                vec![Int64(5), Boolean(false), Boolean(false)],
            ]
        );
    }
}
