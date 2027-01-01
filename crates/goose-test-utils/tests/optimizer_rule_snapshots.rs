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

//! Per-rule optimizer shape snapshots with inline SQL, positive/negative fire
//! assertions, idempotence checks, IR plan verification, and exact three-way
//! semantic parity (`eval_oracle`, rule ON, and `Optimizer::without_rule`).

use std::any::Any;
use std::fmt::Write as _;
use std::sync::Arc;

use goose_exec::PhysicalPlanner;
use goose_io::MemoryTableSource;
use goose_ir::ColumnLengthStats;
use goose_ir::ColumnProjection;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::PartitionLengthSummary;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_optimizer::Optimizer;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;
use goose_session::SessionContext;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;

type Outcome = Result<Vec<Vec<ScalarValue>>, ErrorCode>;

struct RuleCase {
    name: &'static str,
    sql: &'static str,
    expect_fired: bool,
}

fn make_batch(schema: &Schema, cols: Vec<Vec<ScalarValue>>) -> RowVector {
    let vectors = schema
        .fields
        .iter()
        .zip(cols)
        .map(|(f, vals)| Vector::from_scalars(&f.data_type, &vals).unwrap())
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

/// Deterministic multi-table fixture exercising duplicate keys, unmatched keys,
/// NULLs, zero denominators, negative/special floats, empty sets, and NULL-only sets.
fn rule_fixture_ctx() -> SessionContext {
    let mut ctx = SessionContext::new();

    // `dim`: duplicate id=1, unmatched id=99, NULL region, NULL id, -0.0/+0.0/NaN fkey.
    let dim_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("tag", DataType::Int32, true),
        Field::new("fkey", DataType::Float64, true),
    ]);
    let dim_batch = make_batch(
        &dim_schema,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Int32(99),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Utf8("north".into()),
                ScalarValue::Utf8("north".into()),
                ScalarValue::Utf8("south".into()),
                ScalarValue::Utf8("north".into()),
                ScalarValue::Utf8("west".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
            vec![
                ScalarValue::Int32(10),
                ScalarValue::Int32(20),
                ScalarValue::Int32(10),
                ScalarValue::Int32(30),
                ScalarValue::Int32(40),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(1.5),
                ScalarValue::Float64(2.5),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Null(DataType::Float64),
            ],
        ],
    );
    ctx.register_memory("dim", dim_schema, vec![dim_batch]);

    // `fact`: multiple rows per key, NULL qty/amt/k/flag, qty=0 for fallible division guards.
    let fact_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("k2", DataType::Int32, true),
        Field::new("qty", DataType::Int64, true),
        Field::new("amt", DataType::Decimal(12, 2), true),
        Field::new("flag", DataType::Int32, true),
        Field::new("fkey", DataType::Float64, true),
    ]);
    let fact_batch = make_batch(
        &fact_schema,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Int32(88),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Int32(10),
                ScalarValue::Int32(10),
                ScalarValue::Int32(20),
                ScalarValue::Int32(10),
                ScalarValue::Int32(10),
                ScalarValue::Int32(30),
                ScalarValue::Int32(10),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Int64(5),
                ScalarValue::Int64(8),
                ScalarValue::Int64(0),
                ScalarValue::Int64(3),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(12),
                ScalarValue::Int64(20),
                ScalarValue::Int64(4),
            ],
            vec![
                ScalarValue::Decimal128(500, 12, 2),
                ScalarValue::Decimal128(800, 12, 2),
                ScalarValue::Decimal128(100, 12, 2),
                ScalarValue::Decimal128(300, 12, 2),
                ScalarValue::Null(DataType::Decimal(12, 2)),
                ScalarValue::Decimal128(1200, 12, 2),
                ScalarValue::Decimal128(2000, 12, 2),
                ScalarValue::Decimal128(400, 12, 2),
            ],
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(0),
                ScalarValue::Int32(1),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(1),
                ScalarValue::Int32(0),
                ScalarValue::Int32(1),
            ],
            vec![
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(1.5),
                ScalarValue::Float64(1.5),
                ScalarValue::Float64(2.5),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Null(DataType::Float64),
            ],
        ],
    );
    ctx.register_memory("fact", fact_schema, vec![fact_batch]);

    // `metrics`: grouped values with NULLs and duplicates for scalar/window/quantified subqueries.
    let metrics_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("grp", DataType::Int32, true),
        Field::new("val", DataType::Int64, true),
        Field::new("flag", DataType::Int32, true),
    ]);
    let metrics_batch = make_batch(
        &metrics_schema,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Int32(4),
                ScalarValue::Int32(5),
                ScalarValue::Int32(6),
                ScalarValue::Int32(7),
            ],
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Int64(30),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(20),
                ScalarValue::Int64(40),
                ScalarValue::Int64(5),
                ScalarValue::Int64(15),
            ],
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(0),
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(0),
                ScalarValue::Int32(1),
            ],
        ],
    );
    ctx.register_memory("metrics", metrics_schema, vec![metrics_batch]);

    // `empty_tbl`: 0 rows for empty-subquery boundary cases.
    let empty_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int64, true),
    ]);
    ctx.register_memory("empty_tbl", empty_schema, vec![]);

    // `null_only`: contains only NULL `val` for three-valued NOT IN / ANY / ALL guards.
    let null_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int64, true),
    ]);
    let null_batch = make_batch(
        &null_schema,
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Null(DataType::Int64),
            ],
        ],
    );
    ctx.register_memory("null_only", null_schema, vec![null_batch]);

    ctx
}

fn has_outer_order(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort { .. } => true,
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithCtes { body: input, .. } => has_outer_order(input),
        _ => false,
    }
}

fn execute_plan(ctx: &SessionContext, plan: &LogicalPlan) -> Outcome {
    let catalog = ctx
        .catalog_for_plan_tables(&plan.referenced_tables(), false)
        .unwrap();
    let planner = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(ctx));
    let physical = planner.plan(plan).map_err(|e| e.code)?;
    let (batches, _) = ctx
        .execute_physical(goose_session::context::StatementPlan::standalone(&physical))
        .map_err(|e| e.code)?;
    Ok(concat_batches_to_rows(Arc::new(plan.schema()), &batches).unwrap())
}

fn normalize(outcome: Outcome, ordered: bool) -> Outcome {
    outcome.map(|mut rows| {
        if !ordered {
            rows.sort();
        }
        rows
    })
}

fn normalize_numbered_prefix(tree: String, prefix: &str) -> String {
    let mut out = String::with_capacity(tree.len());
    let mut rest = tree.as_str();
    let mut next_id = 0usize;
    let mut map: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    while let Some(pos) = rest.find(prefix) {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + prefix.len()..];
        let digits_len = after.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len > 0 {
            let raw = &after[..digits_len];
            let norm = *map.entry(raw.to_owned()).or_insert_with(|| {
                let id = next_id;
                next_id += 1;
                id
            });
            write!(out, "{prefix}{norm}").unwrap();
            rest = &after[digits_len..];
        } else {
            out.push_str(prefix);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn normalize_snapshot_plan(tree: String) -> String {
    // `ProjectionPruning` names pushed columns `__narrow_<ColumnId>` and `__narrow_or_<ColumnId>`,
    // which depend on process-global ColumnId allocation across parallel tests.
    let tree = normalize_numbered_prefix(tree, "__narrow_or_");
    normalize_numbered_prefix(tree, "__narrow_")
}

fn run_rule_suite(
    ctx: &SessionContext,
    rule_name: &'static str,
    snapshot_name: &'static str,
    cases: &[RuleCase],
) {
    let mut rendered = String::new();

    for case in cases {
        let query = ctx
            .fixture_query(case.sql)
            .unwrap_or_else(|e| panic!("[{snapshot_name}::{}] bind failed: {e:?}", case.name));
        let bound = query.logical_plan().clone();
        verify_plan(&bound, Phase::Bound).unwrap_or_else(|e| {
            panic!("[{snapshot_name}::{}] bound verify failed: {e}", case.name)
        });

        let ordered = has_outer_order(&bound);
        let oracle_outcome = normalize(eval_oracle(&bound, ctx).map_err(|e| e.code), ordered);

        // 1. Optimize with rule ON and verify fire expectation + plan validity.
        let opt_on = Optimizer::new()
            .optimize_with_trace_and_stats(bound.clone(), Some(ctx))
            .unwrap_or_else(|e| panic!("[{snapshot_name}::{}] optimize ON failed: {e}", case.name));
        verify_plan(&opt_on.plan, Phase::Optimized).unwrap_or_else(|e| {
            panic!(
                "[{snapshot_name}::{}] optimized ON verify failed: {e}\n{}",
                case.name,
                opt_on.plan.display_tree()
            )
        });
        let fired = opt_on
            .trace
            .iter()
            .any(|step| step.rule_name == rule_name && step.changed);
        assert_eq!(
            fired,
            case.expect_fired,
            "[{snapshot_name}::{}] expected rule `{rule_name}` fired={}, got {}\nSQL:\n{}\nPlan:\n{}",
            case.name,
            case.expect_fired,
            fired,
            case.sql,
            opt_on.plan.display_tree()
        );

        // 2. Canonicality & strict 1-pass idempotence: the optimized plan must satisfy
        //    `verify_canonical`, the target rule must never fire a second time (except cooperating
        //    `JoinReorder`/`ProjectionPruning` projection-flattening pairs), and every registered
        //    rule must reach an exact 1-pass fixed point.
        goose_optimizer::verify::verify_canonical(&opt_on.plan).unwrap_or_else(|e| {
            panic!(
                "[{snapshot_name}::{}] optimized plan is not canonical: {e}\n{}",
                case.name,
                opt_on.plan.display_tree()
            )
        });
        let second = Optimizer::new()
            .optimize_with_trace_and_stats(opt_on.plan.clone(), Some(ctx))
            .unwrap_or_else(|e| panic!("[{snapshot_name}::{}] re-optimize failed: {e}", case.name));
        verify_plan(&second.plan, Phase::Optimized).unwrap_or_else(|e| {
            panic!(
                "[{snapshot_name}::{}] second-pass verify failed: {e}\n{}",
                case.name,
                second.plan.display_tree()
            )
        });
        let fired_again = second
            .trace
            .iter()
            .any(|step| step.rule_name == rule_name && step.changed);
        if !matches!(rule_name, "JoinReorder" | "ProjectionPruning") {
            assert!(
                !fired_again,
                "[{snapshot_name}::{}] rule `{rule_name}` fired a second time (not idempotent)\nPass 1:\n{}\nPass 2:\n{}",
                case.name,
                opt_on.plan.display_tree(),
                second.plan.display_tree()
            );
        }
        assert_eq!(
            second.plan.display_tree(),
            opt_on.plan.display_tree(),
            "[{snapshot_name}::{}] optimizer is not 1-pass idempotent for `{rule_name}`\nPass 1:\n{}\nPass 2:\n{}",
            case.name,
            opt_on.plan.display_tree(),
            second.plan.display_tree()
        );

        // 3. Exact semantic parity: rule ON vs direct oracle AND vs rule OFF (`without_rule`).
        let outcome_on = normalize(execute_plan(ctx, &opt_on.plan), ordered);
        assert_eq!(
            outcome_on,
            oracle_outcome,
            "[{snapshot_name}::{}] rule ON diverged from eval_oracle\nSQL:\n{}\nPlan:\n{}",
            case.name,
            case.sql,
            opt_on.plan.display_tree()
        );

        let opt_off = Optimizer::new()
            .without_rule(rule_name)
            .optimize_with_stats(bound, Some(ctx))
            .unwrap_or_else(|e| {
                panic!("[{snapshot_name}::{}] optimize OFF failed: {e}", case.name)
            });
        let opt_off_phase = if rule_name == "SubqueryDecorrelation"
            && opt_off.any_expr(&mut Expr::contains_subquery)
        {
            Phase::Bound
        } else {
            Phase::Optimized
        };
        verify_plan(&opt_off, opt_off_phase).unwrap_or_else(|e| {
            panic!(
                "[{snapshot_name}::{}] optimized OFF verify failed: {e}\n{}",
                case.name,
                opt_off.display_tree()
            )
        });
        let outcome_off = if rule_name == "SubqueryDecorrelation"
            && opt_off.any_expr(&mut Expr::contains_subquery)
        {
            normalize(eval_oracle(&opt_off, ctx).map_err(|e| e.code), ordered)
        } else {
            normalize(execute_plan(ctx, &opt_off), ordered)
        };
        assert_eq!(
            outcome_on,
            outcome_off,
            "[{snapshot_name}::{}] rule ON vs OFF (`without_rule({rule_name})`) diverged\nSQL:\n{}\nON:\n{}\nOFF:\n{}",
            case.name,
            case.sql,
            opt_on.plan.display_tree(),
            opt_off.display_tree()
        );

        // 4. Append merged SQL + optimized plan section for snapshot review.
        writeln!(
            rendered,
            "== {}\n{}\n---- optimized\n{}\n",
            case.name,
            case.sql.trim(),
            normalize_snapshot_plan(opt_on.plan.display_tree())
        )
        .unwrap();
    }

    insta::with_settings!({
        snapshot_path => "../../../tests/optimizer/rules",
        prepend_module_to_snapshot => false,
        omit_expression => true,
    }, {
        insta::assert_snapshot!(snapshot_name, rendered);
    });
}

#[test]
fn rule_grouped_membership() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "GroupedMembership",
        "grouped_membership",
        &[
            RuleCase {
                name: "positive_sum_reused_across_coarse_group_and_duplicate_dim",
                sql: "SELECT d.region, SUM(f.qty) AS total_qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING SUM(qty) > 5)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_count_star_reused_from_having",
                sql: "SELECT d.region, COUNT(*) AS row_cnt
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING COUNT(*) >= 2)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_composite_key_sum_reused",
                sql: "SELECT d.region, SUM(f.qty) AS total_qty
FROM dim d
JOIN fact f ON d.id = f.k AND d.tag = f.k2
WHERE EXISTS (
  SELECT 1
  FROM (SELECT k, k2 FROM fact GROUP BY k, k2 HAVING SUM(qty) > 5) m
  WHERE m.k = d.id AND m.k2 = d.tag
)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_measure_not_demanded_by_having",
                sql: "SELECT d.region, SUM(f.amt) AS total_amt
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING COUNT(*) >= 2)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_float_join_key",
                sql: "SELECT d.region, SUM(f.qty) AS total_qty
FROM dim d
JOIN fact f ON d.fkey = f.fkey
WHERE d.fkey IN (SELECT fkey FROM fact GROUP BY fkey HAVING SUM(qty) > 5)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_filtered_outer_fact_scan",
                sql: "SELECT d.region, SUM(f.qty) AS total_qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE f.flag = 1
  AND d.id IN (SELECT k FROM fact GROUP BY k HAVING SUM(qty) > 5)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_avg_aggregate_not_reusable",
                sql: "SELECT d.region, AVG(f.qty) AS avg_qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING SUM(qty) > 5)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_outer_aggregate() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "JoinReductions",
        "outer_aggregate",
        &[
            RuleCase {
                name: "positive_left_join_count_star_count_col_and_sum",
                sql: "SELECT d.id, COUNT(*) AS all_rows, COUNT(f.amt) AS non_null_amt, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_right_join_sum_and_count",
                sql: "SELECT d.id, COUNT(f.amt) AS non_null_amt, SUM(f.amt) AS total_amt
FROM fact f
RIGHT JOIN dim d ON f.k = d.id
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_inner_join_unique_dim_collapses_outer_aggregate",
                sql: "SELECT u.id, COUNT(*) AS row_cnt, SUM(f.amt) AS total_amt, MIN(f.qty) AS min_qty, MAX(f.qty) AS max_qty
FROM (SELECT DISTINCT id FROM dim) u
JOIN fact f ON u.id = f.k
GROUP BY u.id
ORDER BY u.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_left_join_coarse_group_by_region",
                sql: "SELECT d.region, COUNT(*) AS all_rows, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_left_join_unbounded_int64_sum_overflow_guard",
                sql: "SELECT d.id, SUM(f.qty) AS total_qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_min_max_not_pushed",
                sql: "SELECT d.id, MIN(f.qty) AS min_qty, MAX(f.qty) AS max_qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_avg_not_pushed",
                sql: "SELECT d.id, AVG(f.amt) AS avg_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_non_equi_condition",
                sql: "SELECT d.id, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k AND d.tag < f.k2
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_float_join_key",
                sql: "SELECT d.id, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.fkey = f.fkey
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_group_by_fact_column",
                sql: "SELECT d.id, f.flag, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id, f.flag
ORDER BY d.id NULLS LAST, f.flag NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_merge_same_table_aggregates() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "MergeSameTableAggregates",
        "merge_same_table_aggregates",
        &[
            RuleCase {
                name: "positive_disjoint_scalar_subqueries_in_select",
                sql: "SELECT
  (SELECT COUNT(*) FROM fact WHERE flag = 1) AS active_cnt,
  (SELECT SUM(qty) FROM fact WHERE flag = 0) AS inactive_qty,
  (SELECT AVG(qty) FROM fact WHERE qty > 0) AS pos_avg",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_cross_joined_overlapping_predicates_with_nulls",
                sql: "SELECT a.c1, b.s2, c.s3
FROM (SELECT COUNT(*) AS c1 FROM metrics WHERE flag = 1) a
CROSS JOIN (SELECT SUM(val) AS s2 FROM metrics WHERE grp = 1) b
CROSS JOIN (SELECT SUM(val) AS s3 FROM metrics WHERE flag = 1 AND val > 10) c",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_distinct_and_min_max_scalar_branches",
                sql: "SELECT a.d_cnt, b.lo, c.hi
FROM (SELECT COUNT(DISTINCT grp) AS d_cnt FROM metrics WHERE flag = 1) a
CROSS JOIN (SELECT MIN(val) AS lo FROM metrics WHERE grp = 1) b
CROSS JOIN (SELECT MAX(val) AS hi FROM metrics WHERE grp = 2) c",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_different_tables_not_fused",
                sql: "SELECT
  (SELECT COUNT(*) FROM fact WHERE flag = 1) AS f_cnt,
  (SELECT COUNT(*) FROM metrics WHERE flag = 1) AS m_cnt",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_grouped_branch_not_fused",
                sql: "SELECT a.grp, a.s1, b.s2
FROM (SELECT grp, SUM(val) AS s1 FROM metrics GROUP BY grp) a
CROSS JOIN (SELECT SUM(val) AS s2 FROM metrics WHERE flag = 1) b
ORDER BY a.grp NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_fallible_predicate_not_fused",
                sql: "SELECT
  (SELECT COUNT(*) FROM fact WHERE CASE WHEN qty > 0 THEN 100 / qty > 1 ELSE false END) AS safe_div,
  (SELECT SUM(qty) FROM fact WHERE k = 2) AS other_sum",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_limited_scan_branch_not_fused",
                sql: "SELECT a.s1, b.s2
FROM (SELECT SUM(val) AS s1 FROM (SELECT val FROM metrics ORDER BY id LIMIT 3) t) a
CROSS JOIN (SELECT SUM(val) AS s2 FROM metrics WHERE flag = 1) b",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_subquery_decorrelation() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "SubqueryDecorrelation",
        "subquery_decorrelation",
        &[
            RuleCase {
                name: "positive_correlated_scalar_sum_with_empty_group",
                sql: "SELECT d.id,
  (SELECT SUM(f.qty) FROM fact f WHERE f.k = d.id) AS total_qty
FROM dim d
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_scalar_count_zero_on_empty_group",
                sql: "SELECT d.id,
  (SELECT COUNT(*) FROM fact f WHERE f.k = d.id) AS match_cnt
FROM dim d
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_scalar_having_distinguishes_rejected_vs_empty",
                sql: "SELECT d.id,
  (SELECT COUNT(*) FROM fact f WHERE f.k = d.id HAVING COUNT(*) >= 2) AS big_cnt
FROM dim d
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_exists_and_not_exists",
                sql: "SELECT d.id, d.region
FROM dim d
WHERE EXISTS (SELECT 1 FROM fact f WHERE f.k = d.id AND f.flag = 1)
  AND NOT EXISTS (SELECT 1 FROM fact f2 WHERE f2.k = d.id AND f2.qty = 0)
ORDER BY d.id NULLS LAST, d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_in_and_not_in_with_nulls",
                sql: "SELECT m.id, m.val
FROM metrics m
WHERE m.grp IN (SELECT k FROM fact WHERE flag = 1)
  AND m.val NOT IN (SELECT qty FROM fact WHERE k = 1 AND qty IS NOT NULL)
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_not_in_empty_and_null_only_subqueries",
                sql: "SELECT m.id,
  m.val NOT IN (SELECT val FROM empty_tbl) AS not_in_empty,
  m.val NOT IN (SELECT val FROM null_only) AS not_in_nulls
FROM metrics m
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_quantified_any_all_with_nulls_and_empty",
                sql: "SELECT m.id,
  m.val > ANY (SELECT val FROM metrics WHERE grp = 1) AS gt_any_g1,
  m.val > ALL (SELECT val FROM empty_tbl) AS gt_all_empty,
  m.val > ALL (SELECT val FROM null_only) AS gt_all_nulls,
  m.val <= ALL (SELECT val FROM metrics WHERE grp = 2) AS le_all_g2
FROM metrics m
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_scalar_window_sharing",
                sql: "SELECT f.k, f.amt
FROM fact f
WHERE f.amt > (SELECT AVG(f2.amt) FROM fact f2 WHERE f2.k = f.k)
ORDER BY f.k, f.amt",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_having_global_scalar_window_sharing",
                sql: "SELECT k, SUM(amt) AS grp_amt
FROM fact
GROUP BY k
HAVING SUM(amt) > (SELECT SUM(amt) / 4 FROM fact)
ORDER BY k NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_subquery_in_left_join_on_preserves_unmatched_rows",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f
  ON d.id = f.k
 AND EXISTS (SELECT 1 FROM metrics m WHERE m.grp = f.k AND m.flag = 1)
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_subquery_inside_case_guard",
                sql: "SELECT m.id,
  CASE WHEN m.flag = 1
       THEN (SELECT MAX(f.qty) FROM fact f WHERE f.k = m.grp)
       ELSE -1
  END AS guarded_max
FROM metrics m
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_subquery_referencing_outer_cte",
                sql: "WITH active_m AS (
  SELECT id, grp, val FROM metrics WHERE flag = 1
)
SELECT a.id, a.val
FROM active_m a
WHERE EXISTS (
  SELECT 1 FROM active_m b WHERE b.grp = a.grp AND b.val > a.val
)
ORDER BY a.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_disjunctive_exists_in_or_predicate",
                sql: "SELECT m.id, m.grp
FROM metrics m
WHERE m.flag = 1
   OR EXISTS (SELECT 1 FROM fact f WHERE f.k = m.grp AND f.qty >= 10)
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_plain_join_without_subquery_unchanged",
                sql: "SELECT d.id, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
ORDER BY d.id, f.qty NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_uncorrelated_derived_table_in_from_unchanged",
                sql: "SELECT t.grp, t.total_val
FROM (SELECT grp, SUM(val) AS total_val FROM metrics GROUP BY grp) t
ORDER BY t.grp NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

struct StatsMemoryTable {
    inner: MemoryTableSource,
    ndvs: Vec<(&'static str, u64)>,
}

impl TableSource for StatsMemoryTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        morsel_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.inner.read_morsel(morsel, morsel_size)
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn column_stats(&self, column: &str) -> Option<ColumnStatistics> {
        let (_, ndv) = self.ndvs.iter().find(|(c, _)| *c == column)?;
        Some(ColumnStatistics {
            distinct_count: Some(Estimate::Exact {
                value: *ndv,
                source: Provenance::Catalog,
            }),
            ..ColumnStatistics::default()
        })
    }
}

#[test]
fn eager_split_preserves_multiplicity_and_null_padding() {
    let ctx = rule_fixture_ctx_with_stats();
    for (value, split) in [("b.flag", true), ("COALESCE(b.flag, 1)", false)] {
        let sql = format!(
            "SELECT a.flag, b.flag, COUNT(*), SUM(a.flag), SUM({value}), COUNT({value})
             FROM rep_fact a LEFT JOIN rep_fact b ON a.k = b.k GROUP BY a.flag, b.flag"
        );
        let query = ctx.fixture_query(&sql).unwrap();
        let tree = query.physical_plan().unwrap().display_tree();
        assert_eq!(tree.matches("HashAggExec").count() >= 3, split, "{tree}");
        let mut expected = eval_oracle(query.logical_plan(), &ctx).unwrap();
        let mut actual =
            concat_batches_to_rows(Arc::new(query.schema()), &query.collect().unwrap()).unwrap();
        expected.sort();
        actual.sort();
        assert_eq!(actual, expected, "{sql}");
    }
}

fn rule_fixture_ctx_with_stats() -> SessionContext {
    let mut ctx = rule_fixture_ctx();

    // `rep_fact`: repetitive table (200 rows, 5 distinct `k` values including NULL, two wide
    // Decimal columns) with explicit catalog NDVs for cardinality-driven rules.
    let rep_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("amt1", DataType::Decimal(12, 2), true),
        Field::new("amt2", DataType::Decimal(12, 2), true),
        Field::new("flag", DataType::Int32, true),
    ]);
    let n = 200usize;
    let ks: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(((i % 4) + 1) as i32)
            }
        })
        .collect();
    let amt1s: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Decimal128(((i % 10) * 100) as i128, 12, 2))
        .collect();
    let amt2s: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Decimal128(((i % 7) * 50) as i128, 12, 2))
        .collect();
    let flags: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int32((i % 2) as i32)).collect();
    let rep_batch = make_batch(&rep_schema, vec![ks, amt1s, amt2s, flags]);
    ctx.register_table(
        "rep_fact",
        Arc::new(StatsMemoryTable {
            inner: MemoryTableSource::new("rep_fact", rep_schema, vec![rep_batch]),
            ndvs: vec![("k", 5), ("amt1", 10), ("amt2", 7), ("flag", 2)],
        }),
    );

    // `uniq_keys`: 64 unique keys (NDV == rows) for negative `IntersectInputs`.
    let uniq_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("a1", DataType::Decimal(12, 2), false),
        Field::new("a2", DataType::Decimal(12, 2), false),
    ]);
    let uniq_batch = make_batch(
        &uniq_schema,
        vec![
            (0..64i32).map(ScalarValue::Int32).collect(),
            (0..64i128)
                .map(|i| ScalarValue::Decimal128(i * 100, 12, 2))
                .collect(),
            (0..64i128)
                .map(|i| ScalarValue::Decimal128(i * 25, 12, 2))
                .collect(),
        ],
    );
    ctx.register_table(
        "uniq_keys",
        Arc::new(StatsMemoryTable {
            inner: MemoryTableSource::new("uniq_keys", uniq_schema, vec![uniq_batch]),
            ndvs: vec![("id", 64), ("a1", 64), ("a2", 64)],
        }),
    );

    ctx
}

#[test]
fn rule_existential_self_join() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "ExistentialSelfJoin",
        "existential_self_join",
        &[
            RuleCase {
                name: "positive_distinct_one_side_inner_join_reduces_to_left_semi",
                sql: "SELECT DISTINCT d.region
FROM dim d
JOIN fact f ON d.id = f.k
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_distinct_inequality_self_join_collapses_to_min_max",
                sql: "SELECT DISTINCT a.k
FROM fact a
JOIN fact b ON a.k = b.k AND a.qty < b.qty
ORDER BY a.k",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_in_inequality_self_join_collapses_to_min_max",
                sql: "SELECT d.id
FROM dim d
WHERE d.id IN (
  SELECT a.k FROM fact a JOIN fact b ON a.k = b.k AND a.k2 <> b.k2
)
ORDER BY d.id",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_bag_self_join_preserves_multiplicity",
                sql: "SELECT a.k, a.qty
FROM fact a
JOIN fact b ON a.k = b.k AND a.qty < b.qty
ORDER BY a.k, a.qty",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_distinct_both_sides_inner_join_unchanged",
                sql: "SELECT DISTINCT d.region, f.flag
FROM dim d
JOIN fact f ON d.id = f.k
ORDER BY d.region NULLS LAST, f.flag NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_exists_against_different_table_unchanged",
                sql: "SELECT a.k, a.qty
FROM fact a
WHERE EXISTS (
  SELECT 1 FROM metrics m WHERE m.grp = a.k AND m.val > a.qty
)
ORDER BY a.k, a.qty",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_window_topn_pushdown() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "WindowTopNPushdown",
        "window_topn_pushdown",
        &[
            RuleCase {
                name: "positive_row_number_lte_pushes_partition_limit",
                sql: "SELECT id, grp, val, rn
FROM (
  SELECT id, grp, val,
    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val DESC NULLS LAST, id ASC) AS rn
  FROM metrics
) t
WHERE rn <= 2
ORDER BY grp NULLS LAST, rn, id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_rank_lt_pushes_partition_limit",
                sql: "SELECT id, grp, rnk
FROM (
  SELECT id, grp,
    RANK() OVER (PARTITION BY grp ORDER BY val ASC NULLS LAST) AS rnk
  FROM metrics
) t
WHERE rnk < 3
ORDER BY grp NULLS LAST, rnk, id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_row_number_eq_one_pushes_limit_one",
                sql: "SELECT id, grp, val
FROM (
  SELECT id, grp, val,
    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
  FROM metrics
) t
WHERE rn = 1
ORDER BY grp NULLS LAST, id",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_row_number_lower_bound_only_unchanged",
                sql: "SELECT id, grp, rn
FROM (
  SELECT id, grp,
    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
  FROM metrics
) t
WHERE rn >= 2
ORDER BY grp NULLS LAST, rn, id",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_non_ranking_sum_window_unchanged",
                sql: "SELECT id, grp, running_sum
FROM (
  SELECT id, grp,
    SUM(val) OVER (PARTITION BY grp ORDER BY id ASC) AS running_sum
  FROM metrics
) t
WHERE running_sum <= 30
ORDER BY grp NULLS LAST, id",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_disjunction_with_unbounded_arm_unchanged",
                sql: "SELECT id, grp, val, rn
FROM (
  SELECT id, grp, val,
    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
  FROM metrics
) t
WHERE rn <= 1 OR val > 25
ORDER BY grp NULLS LAST, id",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_narrowing_cast_on_unbounded_rank_unchanged",
                sql: "SELECT id, grp, rn
FROM (
  SELECT id, grp,
    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
  FROM metrics
) t
WHERE CAST(rn AS INTEGER) = 1
ORDER BY grp NULLS LAST, id",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_common_subplans() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "CommonSubplans",
        "common_subplans",
        &[
            RuleCase {
                name: "positive_repeated_aggregate_subquery_lifted_to_shared_cte",
                sql: "SELECT a.k, a.total_qty, b.total_qty AS other_qty
FROM (SELECT k, SUM(qty) AS total_qty FROM fact GROUP BY k) a
JOIN (SELECT k, SUM(qty) AS total_qty FROM fact GROUP BY k) b
  ON a.k = b.k
ORDER BY a.k NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_repeated_aggregate_in_union_all_lifted_to_shared_cte",
                sql: "SELECT k, total_qty FROM (SELECT k, SUM(qty) AS total_qty FROM fact GROUP BY k) a
UNION ALL
SELECT k, total_qty FROM (SELECT k, SUM(qty) AS total_qty FROM fact GROUP BY k) b
ORDER BY k NULLS LAST, total_qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_repeated_inner_join_subplan_lifted_to_shared_cte",
                sql: "SELECT d.region, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.tag + f.k2 > 25
UNION ALL
SELECT d.region, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.tag + f.k2 <= 25
ORDER BY region NULLS LAST, qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_single_use_aggregate_not_lifted",
                sql: "SELECT k, SUM(qty) AS total_qty
FROM fact
GROUP BY k
ORDER BY k NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_distinct_filters_not_shared",
                sql: "SELECT a.k, a.total_qty, b.total_qty AS other_qty
FROM (SELECT k, SUM(qty) AS total_qty FROM fact WHERE flag = 1 GROUP BY k) a
JOIN (SELECT k, SUM(qty) AS total_qty FROM fact WHERE flag = 0 GROUP BY k) b
  ON a.k = b.k
ORDER BY a.k NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_intersect_inputs() {
    let ctx = rule_fixture_ctx_with_stats();
    run_rule_suite(
        &ctx,
        "IntersectInputs",
        "intersect_inputs",
        &[
            RuleCase {
                name: "positive_repetitive_fact_dim_join_intersect_shrunk_before_semi_join",
                sql: "SELECT d.region
FROM rep_fact r
JOIN dim d ON r.k = d.id
INTERSECT
SELECT region FROM dim
ORDER BY region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_both_sides_repetitive_fact_dim_join_intersect",
                sql: "SELECT d.region
FROM rep_fact r
JOIN dim d ON r.k = d.id
WHERE r.flag = 1
INTERSECT
SELECT d.region
FROM rep_fact r
JOIN dim d ON r.k = d.id
WHERE r.flag = 0
ORDER BY region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_except_does_not_shrink_left",
                sql: "SELECT d.region
FROM rep_fact r
JOIN dim d ON r.k = d.id
EXCEPT
SELECT region FROM dim
ORDER BY region NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_direct_scan_without_small_tuple_bound_unchanged",
                sql: "SELECT id FROM uniq_keys
INTERSECT
SELECT id FROM dim
ORDER BY id NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_constant_folding() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "ConstantFolding",
        "constant_folding",
        &[
            RuleCase {
                name: "positive_arithmetic_and_boolean_identities_folded",
                sql: "SELECT k, qty + (2 * 3) AS adj_qty
FROM fact
WHERE true AND NOT (qty < 1 + 4)
ORDER BY k NULLS LAST, adj_qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_literal_in_list_with_null_three_valued_semantics",
                sql: "SELECT
  1 IN (1, NULL) AS hit_with_null,
  2 IN (1, NULL) AS miss_with_null,
  2 NOT IN (1, NULL) AS not_in_with_null",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_constant_case_short_circuits_dead_div_by_zero",
                sql: "SELECT k,
  CASE WHEN 1 = 1 THEN CAST(qty AS DOUBLE) ELSE 1 / 0 END AS safe_val
FROM fact
ORDER BY k NULLS LAST, safe_val NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_pure_column_predicate_unchanged",
                sql: "SELECT k, qty
FROM fact
WHERE flag = 1 AND qty > 5
ORDER BY k, qty",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_runtime_guarded_div_by_zero_not_eagerly_folded",
                sql: "SELECT k,
  CASE WHEN flag = 999 THEN 1 / 0 ELSE CAST(qty AS DOUBLE) END AS guarded_val
FROM fact
ORDER BY k NULLS LAST, guarded_val NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_join_reductions_outer_and_membership() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "JoinReductions",
        "join_reductions",
        &[
            RuleCase {
                name: "positive_left_join_reduced_to_inner_by_null_rejecting_where",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
WHERE f.qty > 0
ORDER BY d.id, f.qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_left_join_is_null_reduced_to_left_anti",
                sql: "SELECT d.id, d.region
FROM dim d
LEFT JOIN fact f ON d.id = f.k
WHERE f.k IS NULL
ORDER BY d.id NULLS LAST, d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_full_join_reduced_to_left_by_left_null_rejecting_where",
                sql: "SELECT d.id, f.qty
FROM dim d
FULL OUTER JOIN fact f ON d.id = f.k
WHERE d.region = 'north'
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_full_join_reduced_to_inner_when_both_sides_reject_null",
                sql: "SELECT d.id, f.qty
FROM dim d
FULL OUTER JOIN fact f ON d.id = f.k
WHERE d.region = 'north' AND f.qty > 0
ORDER BY d.id, f.qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_left_join_reduced_by_strict_coalesce_with_null",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
WHERE COALESCE(f.qty, NULL) > 0
ORDER BY d.id, f.qty",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_left_join_preserved_for_coalesce_with_non_null_default",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
WHERE COALESCE(f.qty, 10) > 5
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_preserved_for_is_not_distinct_from_null",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
WHERE f.qty IS NOT DISTINCT FROM NULL
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_preserved_for_or_passing_unmatched_rows",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
WHERE d.region = 'west' OR f.qty > 0
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_limit_pushdown() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "LimitPushdown",
        "limit_pushdown",
        &[
            RuleCase {
                name: "positive_limit_pushes_into_unfiltered_table_scan",
                sql: "SELECT k, qty
FROM fact
LIMIT 3",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_limit_pushes_through_infallible_project_to_sort",
                sql: "SELECT t.k, COALESCE(t.qty, 0) AS qty_nz
FROM (SELECT k, qty FROM fact ORDER BY qty DESC NULLS LAST, k NULLS LAST) t
LIMIT 3",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_ordered_limit_bounds_union_all_branches",
                sql: "SELECT id, tag FROM dim
UNION ALL
SELECT k, flag FROM fact
ORDER BY id NULLS LAST, tag NULLS LAST
LIMIT 4",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_offset_plus_fetch_bounds_union_all_branches",
                sql: "SELECT id FROM dim
UNION ALL
SELECT k FROM fact
ORDER BY id NULLS LAST
LIMIT 3 OFFSET 2",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_filtered_scan_blocks_scan_limit_pushdown",
                sql: "SELECT k, qty
FROM fact
WHERE qty > 5
LIMIT 2",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_offset_on_scan_blocks_scan_limit_pushdown",
                sql: "SELECT k, qty
FROM fact
LIMIT 2 OFFSET 1",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_fallible_project_blocks_limit_pushdown_below_project",
                sql: "SELECT t.k, 100 % t.qty AS rem
FROM (SELECT k, qty FROM fact ORDER BY qty DESC NULLS LAST, k NULLS LAST) t
LIMIT 2",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_projection_pruning() {
    let ctx = rule_fixture_ctx_with_stats();
    run_rule_suite(
        &ctx,
        "ProjectionPruning",
        "projection_pruning",
        &[
            RuleCase {
                name: "positive_prune_unused_columns_from_table_scan",
                sql: "SELECT id
FROM dim
ORDER BY id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_prune_unused_columns_across_inner_join",
                sql: "SELECT d.region, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
ORDER BY d.region NULLS LAST, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_prune_unused_columns_across_outer_join_both_sides",
                sql: "SELECT d.region, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
ORDER BY d.region NULLS LAST, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_eliminate_unneeded_left_join_against_unique_keys",
                sql: "SELECT d.id, d.region
FROM dim d
LEFT JOIN (SELECT k, COUNT(qty) AS total FROM fact GROUP BY k) g ON d.id = g.k
ORDER BY d.id NULLS LAST, d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_eliminate_unneeded_left_join_with_unused_sum",
                sql: "SELECT d.id, d.region
FROM dim d
LEFT JOIN (SELECT k, SUM(qty) AS total FROM fact GROUP BY k) g ON d.id = g.k
ORDER BY d.id NULLS LAST, d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_prune_unused_columns_from_shared_materialized_cte",
                sql: "WITH m AS MATERIALIZED (
  SELECT id, grp, val, flag FROM metrics
)
SELECT a.id, b.val
FROM m a
JOIN m b ON a.id = b.id
ORDER BY a.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_prune_unused_columns_below_aggregate",
                sql: "SELECT k, SUM(qty) AS total_qty
FROM fact
GROUP BY k
ORDER BY k NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_prune_unused_columns_below_window_and_drop_dead_window",
                sql: "SELECT t.id, t.grp
FROM (
  SELECT id, grp, val, flag,
    ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val DESC NULLS LAST, id) AS rn
  FROM metrics
) t
ORDER BY t.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_prune_unused_columns_across_union_all_branches",
                sql: "SELECT u.k
FROM (
  SELECT id AS k, region, tag FROM dim
  UNION ALL
  SELECT k, 'fact' AS region, flag AS tag FROM fact
) u
ORDER BY u.k NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_prune_union_all_under_count_star_to_narrowest_slot",
                sql: "SELECT COUNT(*) AS cnt
FROM (
  SELECT region, id, tag FROM dim
  UNION ALL
  SELECT 'fact' AS region, k AS id, flag AS tag FROM fact
) u",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_prune_union_all_ignoring_duplicate_discarded_columns",
                sql: "SELECT u.k
FROM (
  SELECT a.id AS k, a.region AS r1, b.region AS r2
  FROM dim a JOIN dim b ON a.id = b.id
  UNION ALL
  SELECT f.k, 'fact' AS r1, 'fact' AS r2 FROM fact f
) u
ORDER BY u.k NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_all_columns_projected_unchanged",
                sql: "SELECT id, val
FROM null_only
ORDER BY id",
                expect_fired: false,
            },
            RuleCase {
                name: "positive_prune_unused_fallible_non_volatile_projection",
                sql: "SELECT t.id
FROM (SELECT id, 100 % val AS rem FROM null_only) t
ORDER BY t.id",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_unused_volatile_projection_retained",
                sql: "SELECT t.id, t.val
FROM (SELECT id, val, RANDOM() AS r FROM null_only LIMIT 10) t
ORDER BY t.id",
                expect_fired: false,
            },
            RuleCase {
                name: "positive_narrow_intermediate_join_payload_after_join_reorder",
                sql: "SELECT r.k, u.a1, d.region
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
JOIN dim d ON r.k = d.id
WHERE d.region = 'south'
ORDER BY r.k, u.a1, d.region",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_narrow_inner_join_payload_below_left_join",
                sql: "SELECT d.region, u.a1, m.val
FROM dim d
JOIN uniq_keys u ON d.id = u.id
LEFT JOIN metrics m ON u.id = m.grp
ORDER BY d.region NULLS LAST, u.a1 NULLS LAST, m.val NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_filtered_scan_join_input_drops_filter_only_columns",
                sql: "SELECT d.region, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.tag >= 10 AND f.flag = 1
ORDER BY d.region NULLS LAST, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_single_table_scan_unchanged",
                sql: "SELECT id, val
FROM null_only
ORDER BY id",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_two_way_join_needing_all_scan_columns_unchanged",
                sql: "SELECT a.id, a.val, b.id AS bid, b.val AS bval
FROM null_only a
JOIN null_only b ON a.id = b.id
ORDER BY a.id",
                expect_fired: false,
            },
            RuleCase {
                name: "positive_narrows_wide_build_side_decimal_payload",
                sql: "SELECT r.k, u.a1 + u.a2 AS combined_a
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
ORDER BY r.k, combined_a",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_pre_evaluates_single_side_filter_disjunction",
                sql: "SELECT r.k, u.id
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
WHERE (r.flag = 1 AND r.amt1 > 200)
   OR (r.flag = 0 AND r.amt2 > 100)
   OR (u.a1 > 100 AND u.a2 > 25)
ORDER BY r.k, u.id",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_left_join_not_narrowed",
                sql: "SELECT r.k, u.a1 + u.a2 AS combined_a
FROM rep_fact r
LEFT JOIN uniq_keys u ON r.k = u.id
ORDER BY r.k NULLS LAST, combined_a NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_cross_side_expression_not_narrowed",
                sql: "SELECT r.k, r.amt1 + u.a1 AS cross_sum
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
ORDER BY r.k, cross_sum",
                expect_fired: true,
            },
        ],
    );
}

#[test]
fn rule_redundant_elimination() {
    let ctx = rule_fixture_ctx_with_stats();
    run_rule_suite(
        &ctx,
        "RedundantElimination",
        "redundant_elimination",
        &[
            RuleCase {
                name: "positive_merge_adjacent_infallible_projections",
                sql: "SELECT t.k, COALESCE(t.x, 0) AS y
FROM (SELECT k, COALESCE(qty, -1) AS x FROM fact) t
ORDER BY t.k NULLS LAST, y NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_drop_dead_inner_sort_below_outer_sort",
                sql: "SELECT t.k, t.qty
FROM (SELECT k, qty FROM fact ORDER BY k NULLS LAST) t
ORDER BY t.qty DESC NULLS LAST, t.k NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_drop_redundant_distinct_above_group_by_key",
                sql: "SELECT DISTINCT t.k
FROM (SELECT k, SUM(qty) AS total FROM fact GROUP BY k) t
ORDER BY t.k NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_collapse_nested_limits",
                sql: "SELECT t.id, t.val
FROM (SELECT id, val FROM metrics ORDER BY id LIMIT 4) t
LIMIT 2",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_multi_use_non_trivial_projection_not_duplicated",
                sql: "SELECT COALESCE(t.x, 0) + COALESCE(t.x, 0) AS doubled
FROM (SELECT COALESCE(val, 1) AS x FROM null_only) t
ORDER BY doubled NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_single_non_identity_project_has_no_redundant_nodes",
                sql: "SELECT id, COALESCE(val, 1) AS v
FROM null_only
ORDER BY id",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_inline_cte() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "InlineCte",
        "inline_cte",
        &[
            RuleCase {
                name: "positive_inline_single_use_aggregate_cte",
                sql: "WITH s AS (
  SELECT k, SUM(qty) AS total FROM fact GROUP BY k
)
SELECT k, total
FROM s
WHERE k IS NOT NULL
ORDER BY k",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_inline_multi_use_simple_scan_cte",
                sql: "WITH d AS (
  SELECT id, region FROM dim WHERE id IS NOT NULL
)
SELECT a.id, b.region
FROM d a
JOIN d b ON a.id = b.id
ORDER BY a.id, b.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_inline_chained_single_use_ctes",
                sql: "WITH base AS (
  SELECT k, qty FROM fact WHERE qty IS NOT NULL
),
agg AS (
  SELECT k, SUM(qty) AS total FROM base GROUP BY k
)
SELECT k, total
FROM agg
WHERE k IS NOT NULL
ORDER BY k",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_materialized_single_use_cte_kept",
                sql: "WITH s AS MATERIALIZED (
  SELECT k, SUM(qty) AS total FROM fact GROUP BY k
)
SELECT k, total
FROM s
ORDER BY k NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_multi_use_aggregate_cte_kept_shared",
                sql: "WITH s AS (
  SELECT k, SUM(qty) AS total FROM fact GROUP BY k
)
SELECT a.k, a.total + b.total AS combined
FROM s a
JOIN s b ON a.k = b.k
ORDER BY a.k",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_predicate_pushdown() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "PredicatePushdown",
        "predicate_pushdown",
        &[
            RuleCase {
                name: "positive_push_conjuncts_through_inner_join_to_both_scans",
                sql: "SELECT d.id, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.region = 'north' AND f.qty >= 5
ORDER BY d.id, f.qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_push_preserved_side_and_on_right_filters_on_left_join",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k AND f.qty >= 5
WHERE d.region = 'north'
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_push_null_rejecting_right_filter_after_left_to_inner_reduction",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
WHERE f.qty >= 5
ORDER BY d.id, f.qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_push_group_key_having_below_aggregate",
                sql: "SELECT k, SUM(qty) AS total
FROM fact
GROUP BY k
HAVING k IN (1, 2) AND SUM(qty) > 5
ORDER BY k",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_push_partition_key_filter_below_window",
                sql: "SELECT t.id, t.grp, t.rn
FROM (
  SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val DESC NULLS LAST, id) AS rn
  FROM metrics
) t
WHERE t.grp = 1
ORDER BY t.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_extract_disjunction_side_factors_to_join_inputs",
                sql: "SELECT d.id, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE (d.region = 'north' AND f.qty >= 5) OR (d.region = 'south' AND f.qty <= 3)
ORDER BY d.id, f.qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_push_filter_into_union_all_branches",
                sql: "SELECT u.id, u.val
FROM (
  SELECT id, val FROM metrics
  UNION ALL
  SELECT id, val FROM empty_tbl
) u
WHERE u.id <= 3
ORDER BY u.id",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_non_partition_qualify_filter_not_pushed_below_window",
                sql: "SELECT id, grp, val, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS rn
FROM metrics
QUALIFY val > 15
ORDER BY id",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_null_accepting_right_filter_not_pushed_into_left_join",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
WHERE f.qty IS NULL OR f.qty > 10
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "positive_push_common_filter_into_shared_non_materialized_cte",
                sql: "WITH s AS (
  SELECT k, SUM(qty) AS total FROM fact GROUP BY k
)
SELECT a.k, a.total, b.total AS b_total
FROM s a
JOIN s b ON a.k = b.k
WHERE a.k IN (1, 2) AND b.k IN (1, 2)
ORDER BY a.k",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_push_common_filter_into_infallible_materialized_cte",
                sql: "WITH s AS MATERIALIZED (
  SELECT k, COUNT(*) AS cnt FROM fact GROUP BY k
)
SELECT a.k, a.cnt, b.cnt AS b_cnt
FROM s a
JOIN s b ON a.k = b.k
WHERE a.k IN (1, 2) AND b.k IN (1, 2)
ORDER BY a.k",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_push_disjunction_of_consumer_filters_into_cte",
                sql: "WITH s AS MATERIALIZED (
  SELECT k, COUNT(*) AS cnt FROM fact GROUP BY k
)
SELECT k, cnt FROM s WHERE k = 1
UNION ALL
SELECT k, cnt FROM s WHERE k = 2
ORDER BY k",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_push_disjoint_range_filters_into_shared_cte",
                sql: "WITH s AS MATERIALIZED (
  SELECT id, val FROM metrics
)
SELECT id, val FROM s WHERE id <= 2
UNION ALL
SELECT id, val FROM s WHERE id >= 4
ORDER BY id",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_unfiltered_consumer_blocks_shared_cte_filter",
                sql: "WITH s AS MATERIALIZED (
  SELECT k, COUNT(*) AS cnt FROM fact GROUP BY k
)
SELECT k, cnt FROM s WHERE k = 1
UNION ALL
SELECT k, cnt FROM s
ORDER BY k NULLS LAST, cnt NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "positive_push_common_filter_into_sum_materialized_cte",
                sql: "WITH s AS MATERIALIZED (
  SELECT k, SUM(qty) AS total FROM fact GROUP BY k
)
SELECT a.k, a.total, b.total AS b_total
FROM s a
JOIN s b ON a.k = b.k
WHERE a.k IN (1, 2) AND b.k IN (1, 2)
ORDER BY a.k",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_fallible_consumer_filter_blocks_shared_cte_pushdown",
                sql: "WITH s AS MATERIALIZED (
  SELECT id, val FROM metrics
)
SELECT id, val FROM s WHERE 100 % val > 0
UNION ALL
SELECT id, val FROM s WHERE 100 % val > 1
ORDER BY id",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_equivalence_propagation() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "EquivalencePropagation",
        "equivalence_propagation",
        &[
            RuleCase {
                name: "positive_propagate_constant_across_inner_join_equality",
                sql: "SELECT d.id, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id = 1
ORDER BY d.id, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_propagate_range_bound_across_inner_join_equality",
                sql: "SELECT d.id, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id >= 2
ORDER BY d.id, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_propagate_transitive_range_across_three_way_join",
                sql: "SELECT d.id, f.qty, m.val
FROM dim d
JOIN fact f ON d.id = f.k
JOIN metrics m ON f.k = m.grp
WHERE d.id >= 2
ORDER BY d.id, f.qty NULLS LAST, m.val NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_eliminate_redundant_is_not_null_implied_by_equality",
                sql: "SELECT k, qty
FROM fact
WHERE k = 1 AND k IS NOT NULL
ORDER BY qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_float_equality_does_not_substitute_signed_zero_key",
                sql: "SELECT d.id, d.fkey, f.qty
FROM dim d
JOIN fact f ON d.fkey = f.fkey
WHERE d.fkey = 0.0
ORDER BY d.id, f.qty NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_nullable_side_constant_not_propagated_to_left",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k AND f.k = 1
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_join_reorder() {
    let ctx = rule_fixture_ctx_with_stats();
    run_rule_suite(
        &ctx,
        "JoinReorder",
        "join_reorder",
        &[
            RuleCase {
                name: "positive_three_way_star_join_reorders_selective_dim_first",
                sql: "SELECT r.k, u.a1, d.region
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
JOIN dim d ON r.k = d.id
WHERE d.region = 'south'
ORDER BY r.k, u.a1, d.region",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_cross_prefix_reordered_to_connected_equi_joins",
                sql: "SELECT r.k, d.region, u.a1
FROM rep_fact r, uniq_keys u, dim d
WHERE r.k = d.id AND d.id = u.id AND d.region = 'south'
ORDER BY r.k, d.region, u.a1",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_four_way_join_reorders_most_selective_dimension_first",
                sql: "SELECT r.k, u.a1, d.region, m.val
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
JOIN dim d ON r.k = d.id
JOIN metrics m ON r.k = m.grp
WHERE m.id = 1
ORDER BY r.k, u.a1, d.region, m.val",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_single_table_scan_unchanged",
                sql: "SELECT k, amt1
FROM rep_fact
WHERE flag = 1
ORDER BY k NULLS LAST, amt1",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_two_way_left_join_preserves_outer_order",
                sql: "SELECT d.id, r.flag
FROM dim d
LEFT JOIN rep_fact r ON d.id = r.k
WHERE d.id <= 2
ORDER BY d.id, r.flag NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_eager_distinct_pushdown() {
    let ctx = rule_fixture_ctx_with_stats();
    run_rule_suite(
        &ctx,
        "EagerDistinctPushdown",
        "eager_distinct_pushdown",
        &[
            RuleCase {
                name: "positive_distinct_fact_and_dim_keys_pushes_fact_group_keys",
                sql: "SELECT DISTINCT r.flag, u.id, u.a1, u.a2
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
ORDER BY r.flag, u.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_distinct_low_ndv_fact_join_key_with_wide_dim",
                sql: "SELECT DISTINCT r.k, u.a1, u.a2
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
ORDER BY r.k",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_aggregate_with_sum_not_pushed",
                sql: "SELECT u.id, SUM(r.amt1) AS total
FROM rep_fact r
JOIN uniq_keys u ON r.k = u.id
GROUP BY u.id
ORDER BY u.id",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_not_pushed",
                sql: "SELECT DISTINCT r.k, u.a1, u.a2
FROM rep_fact r
LEFT JOIN uniq_keys u ON r.k = u.id
ORDER BY r.k NULLS LAST, u.a1 NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_unique_key_join_not_worth_pushing",
                sql: "SELECT DISTINCT a.id, b.a1, b.a2
FROM uniq_keys a
JOIN uniq_keys b ON a.id = b.id
ORDER BY a.id",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_canonicalize() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "Canonicalize",
        "canonicalize",
        &[
            RuleCase {
                name: "positive_constant_on_right_and_sorted_deduped_and_chain",
                sql: "SELECT k, qty
FROM fact
WHERE 1 = flag AND 5 < qty AND flag = 1
ORDER BY k NULLS LAST, qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_unify_or_equality_chain_and_singleton_in_between",
                sql: "SELECT k, qty
FROM fact
WHERE (k = 3 OR 1 = k OR k = 2 OR k = 1)
  AND flag IN (1, 1)
  AND qty BETWEEN 5 AND 5
ORDER BY k NULLS LAST, qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_factor_common_disjunction_and_fold_or_equalities",
                sql: "SELECT k, qty
FROM fact
WHERE (flag = 1 AND k = 3) OR (1 = flag AND k = 1)
ORDER BY k NULLS LAST, qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_merge_same_sign_and_bounded_opposite_sign_linear_arithmetic",
                sql: "SELECT k, ((qty + 2) + 3) AS same_sign, ((qty + 10) - 4) AS bounded_opp
FROM fact
WHERE qty BETWEEN 0 AND 100
ORDER BY k NULLS LAST, same_sign NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_not_in_with_null_deduped_and_sorted_three_valued_semantics",
                sql: "SELECT k, qty
FROM fact
WHERE k NOT IN (NULL, 3, 1, NULL, 3)
ORDER BY k NULLS LAST, qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_already_canonical_float_unbounded_arith_and_fallible_guard_unchanged",
                sql: "SELECT k, (fkey + 0.0) + 1.0 AS f_out, (qty + 10) - 5 AS i_out
FROM fact
WHERE flag != 999 AND CASE WHEN qty != 0 THEN 100 / qty > 1 ELSE false END
ORDER BY k NULLS LAST, f_out NULLS LAST, i_out NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_nullable_inverted_not_between_preserves_null_filtering",
                sql: "SELECT k, qty
FROM fact
WHERE qty NOT BETWEEN 10 AND 5
ORDER BY k NULLS LAST, qty NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "positive_redundant_range_conjunction_simplified",
                sql: "SELECT k, qty
FROM fact
WHERE qty > 5 AND qty > 2
ORDER BY k, qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_singleton_range_collapsed_to_equality",
                sql: "SELECT k, qty
FROM fact
WHERE qty >= 5 AND qty <= 5
ORDER BY k, qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_contradictory_range_simplified_to_false",
                sql: "SELECT k, qty
FROM fact
WHERE qty > 10 AND qty < 5
ORDER BY k, qty",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_tautological_true_filter_removed",
                sql: "SELECT k, qty
FROM fact
WHERE true
ORDER BY k NULLS LAST, qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_independent_column_predicates_unchanged",
                sql: "SELECT k, qty
FROM fact
WHERE flag = 1 AND qty > 5
ORDER BY k, qty",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_limit_barrier_blocks_filter_merging",
                sql: "SELECT id, val
FROM (SELECT id, val FROM metrics WHERE flag = 1 ORDER BY id LIMIT 3) t
WHERE val > 10
ORDER BY id",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_reorder_windows() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "ReorderWindows",
        "reorder_windows",
        &[
            RuleCase {
                name: "positive_folds_order_free_partition_agg_and_orders_prefix_chain_finest_first",
                sql: "SELECT
    k,
    k2,
    qty,
    SUM(qty) OVER (PARTITION BY k) AS part_sum,
    SUM(qty) OVER (PARTITION BY k ORDER BY k2 NULLS FIRST) AS running_k2,
    ROW_NUMBER() OVER (PARTITION BY k ORDER BY k2 NULLS FIRST, qty ASC NULLS LAST) AS rn_k2_qty
FROM fact
ORDER BY k NULLS LAST, k2 NULLS FIRST, qty ASC NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_groups_interleaved_prefix_compatible_stages_finest_first",
                sql: "SELECT
    k,
    k2,
    qty,
    SUM(qty) OVER (PARTITION BY k ORDER BY k2 NULLS FIRST) AS s1,
    SUM(qty) OVER (PARTITION BY k ORDER BY qty DESC NULLS LAST) AS s_desc,
    ROW_NUMBER() OVER (PARTITION BY k ORDER BY k2 NULLS FIRST, qty ASC NULLS LAST) AS rn_finer
FROM fact
ORDER BY k NULLS LAST, k2 NULLS FIRST, qty ASC NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_single_ordered_window_unchanged",
                sql: "SELECT
    k,
    qty,
    ROW_NUMBER() OVER (PARTITION BY k ORDER BY qty ASC NULLS LAST) AS rn
FROM fact
ORDER BY k NULLS LAST, qty ASC NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

const REGISTERED_RULE_SNAPSHOTS: &[(&str, &str)] = &[
    ("SubqueryDecorrelation", "subquery_decorrelation"),
    ("InlineCte", "inline_cte"),
    ("ConstantFolding", "constant_folding"),
    ("MergeSameTableAggregates", "merge_same_table_aggregates"),
    ("Canonicalize", "canonicalize"),
    ("JoinReductions", "join_reductions"),
    ("EquivalencePropagation", "equivalence_propagation"),
    ("PredicatePushdown", "predicate_pushdown"),
    ("WindowTopNPushdown", "window_topn_pushdown"),
    ("ReorderWindows", "reorder_windows"),
    ("ProjectionPruning", "projection_pruning"),
    ("ExistentialSelfJoin", "existential_self_join"),
    ("LimitPushdown", "limit_pushdown"),
    ("RedundantElimination", "redundant_elimination"),
    ("GroupedMembership", "grouped_membership"),
    ("IntersectInputs", "intersect_inputs"),
    ("CommonSubplans", "common_subplans"),
    ("JoinReorder", "join_reorder"),
    ("EagerDistinctPushdown", "eager_distinct_pushdown"),
    ("MinMaxLengthFold", "min_max_length_fold"),
    ("SubColumnProjection", "sub_column_projection"),
];

struct SubColumnMemoryTable {
    inner: MemoryTableSource,
}

impl TableSource for SubColumnMemoryTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn supports_sub_column_projection(&self, col: usize, projection: ColumnProjection) -> bool {
        let Some(field) = self.inner.schema().fields.get(col) else {
            return false;
        };
        projection.output_type(&field.data_type).is_some()
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        morsel_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.inner.read_morsel(morsel, morsel_size)
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }
}

#[test]
fn rule_sub_column_projection() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("url", DataType::Utf8, true),
        Field::new("phrase", DataType::Utf8, true),
    ]);
    let batch = make_batch(
        &schema,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Int32(4),
                ScalarValue::Int32(5),
            ],
            vec![
                ScalarValue::Utf8("https://example.com".into()),
                ScalarValue::Utf8(String::new()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("你好".into()),
                ScalarValue::Utf8("café".into()),
            ],
            vec![
                ScalarValue::Utf8("goosedb".into()),
                ScalarValue::Utf8(String::new()),
                ScalarValue::Utf8("rust".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("sql".into()),
            ],
        ],
    );
    ctx.register_table(
        "pages",
        Arc::new(SubColumnMemoryTable {
            inner: MemoryTableSource::new("pages", schema, vec![batch]),
        }),
    );

    run_rule_suite(
        &ctx,
        "SubColumnProjection",
        "sub_column_projection",
        &[
            RuleCase {
                name: "positive_avg_length_and_non_empty_shares_char_len",
                sql: "SELECT AVG(LENGTH(url)), COUNT(*) FROM pages WHERE url <> ''",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_empty_test_lowers_to_byte_len",
                sql: "SELECT id, COUNT(*) FROM pages WHERE phrase <> '' GROUP BY id ORDER BY id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_null_check_lowers_to_is_valid",
                sql: "SELECT COUNT(*) FILTER (WHERE url IS NULL), COUNT(*) FILTER (WHERE url IS NOT NULL) FROM pages",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_full_and_length_keeps_full_column",
                sql: "SELECT LOWER(url), AVG(LENGTH(url)) FROM pages GROUP BY 1 ORDER BY 1 NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

struct LengthStatsMemoryTable {
    inner: MemoryTableSource,
    url_stats: ColumnLengthStats,
    partitions: Vec<PartitionLengthSummary>,
}

impl TableSource for LengthStatsMemoryTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn column_length_stats(&self, name: &str) -> Option<ColumnLengthStats> {
        (name == "url").then_some(self.url_stats)
    }

    fn length_partitions(
        &self,
        length_columns: &[&str],
        filter_columns: &[&str],
    ) -> Option<Vec<PartitionLengthSummary>> {
        Some(
            self.partitions
                .iter()
                .map(|p| PartitionLengthSummary {
                    num_rows: p.num_rows,
                    has_deletes: p.has_deletes,
                    length_stats: length_columns
                        .iter()
                        .map(|&c| if c == "url" { p.length_stats[0] } else { None })
                        .collect(),
                    filter_stats: filter_columns
                        .iter()
                        .map(|&c| {
                            if c == "id" {
                                p.filter_stats[0].clone()
                            } else {
                                None
                            }
                        })
                        .collect(),
                })
                .collect(),
        )
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        morsel_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.inner.read_morsel(morsel, morsel_size)
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }
}

#[test]
fn rule_min_max_length_fold() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("url", DataType::Utf8, true),
    ]);
    // Partition 0 (id 1..3): "a" (1B/1C), NULL, "café" (5B/4C)
    // Partition 1 (id 10..11): "https://example.com" (19B/19C), "你好世界!!" (14B/6C)
    let batch = make_batch(
        &schema,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Int32(10),
                ScalarValue::Int32(11),
            ],
            vec![
                ScalarValue::Utf8("a".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("café".into()),
                ScalarValue::Utf8("https://example.com".into()),
                ScalarValue::Utf8("你好世界!!".into()),
            ],
        ],
    );
    let p0_ls = ColumnLengthStats {
        min_byte_len: 1,
        max_byte_len: 5,
        min_char_len: 1,
        max_char_len: 4,
        total_rows: 3,
        null_count: 1,
        has_non_null: true,
        all_ascii: false,
        exact: true,
    };
    let p1_ls = ColumnLengthStats {
        min_byte_len: 14,
        max_byte_len: 19,
        min_char_len: 6,
        max_char_len: 19,
        total_rows: 2,
        null_count: 0,
        has_non_null: true,
        all_ascii: false,
        exact: true,
    };
    let global_ls = ColumnLengthStats {
        min_byte_len: 1,
        max_byte_len: 19,
        min_char_len: 1,
        max_char_len: 19,
        total_rows: 5,
        null_count: 1,
        has_non_null: true,
        all_ascii: false,
        exact: true,
    };
    let partitions = vec![
        PartitionLengthSummary {
            num_rows: 3,
            has_deletes: false,
            length_stats: vec![Some(p0_ls)],
            filter_stats: vec![Some(ColumnStatistics {
                min_value: Some(ScalarValue::Int32(1)),
                max_value: Some(ScalarValue::Int32(3)),
                null_count: Some(0),
                nan_count: Some(0),
                distinct_count: None,
            })],
        },
        PartitionLengthSummary {
            num_rows: 2,
            has_deletes: false,
            length_stats: vec![Some(p1_ls)],
            filter_stats: vec![Some(ColumnStatistics {
                min_value: Some(ScalarValue::Int32(10)),
                max_value: Some(ScalarValue::Int32(11)),
                null_count: Some(0),
                nan_count: Some(0),
                distinct_count: None,
            })],
        },
    ];
    ctx.register_table(
        "pages",
        Arc::new(LengthStatsMemoryTable {
            inner: MemoryTableSource::new("pages", schema, vec![batch]),
            url_stats: global_ls,
            partitions,
        }),
    );

    run_rule_suite(
        &ctx,
        "MinMaxLengthFold",
        "min_max_length_fold",
        &[
            RuleCase {
                name: "positive_unfiltered_exact_length_fold",
                sql: "SELECT MIN(LENGTH(url)), MAX(LENGTH(url)), MIN(OCTET_LENGTH(url)), MAX(OCTET_LENGTH(url)), COUNT(*) FROM pages",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_standalone_count_and_numeric_min_max",
                sql: "SELECT COUNT(*), COUNT(id), MIN(id), MAX(id) FROM pages",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_mixed_count_length_and_numeric_fold",
                sql: "SELECT COUNT(*), COUNT(url), MIN(LENGTH(url)), MAX(OCTET_LENGTH(url)), MIN(id), MAX(id) FROM pages",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_filtered_partition_bound_voting_max",
                sql: "SELECT MAX(LENGTH(url)), MAX(OCTET_LENGTH(url)) FROM pages WHERE id >= 2",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_filtered_numeric_partition_bound_voting",
                sql: "SELECT MAX(id) FROM pages WHERE id >= 2",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_partial_bound_blocks_min_fold",
                sql: "SELECT MIN(LENGTH(url)) FROM pages WHERE id >= 2",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_partial_bound_blocks_numeric_min_fold",
                sql: "SELECT MIN(id) FROM pages WHERE id >= 2",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_mixed_avg_stays_scan",
                sql: "SELECT MIN(LENGTH(url)), AVG(LENGTH(url)) FROM pages",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn all_registered_rules_have_snapshot_coverage() {
    let registered = Optimizer::new().registered_rule_names();
    let covered: std::collections::HashMap<&str, &str> =
        REGISTERED_RULE_SNAPSHOTS.iter().copied().collect();
    let rules_dir =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/optimizer/rules");
    for rule in &registered {
        let snap = covered.get(rule).unwrap_or_else(|| {
            panic!(
                "registered optimizer rule `{rule}` is missing from REGISTERED_RULE_SNAPSHOTS; \
                 add a dedicated rule snapshot suite under tests/optimizer/rules/"
            )
        });
        let snap_path = rules_dir.join(format!("{snap}.snap"));
        let content = std::fs::read_to_string(&snap_path).unwrap_or_else(|e| {
            panic!(
                "missing snapshot `{}` for registered rule `{rule}`: {e}",
                snap_path.display()
            )
        });
        assert!(
            content.contains("== positive_"),
            "snapshot `{}` for rule `{rule}` must contain at least one `positive_*` SQL case",
            snap_path.display()
        );
    }
    for &(rule, _) in REGISTERED_RULE_SNAPSHOTS {
        assert!(
            registered.contains(&rule),
            "stale rule `{rule}` in REGISTERED_RULE_SNAPSHOTS is not registered in Optimizer::new()"
        );
    }
}

#[test]
fn multi_stage_fixpoint_converges_in_one_pass() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Boolean, true),
    ]);
    for (name, n) in [("t0", 8i64), ("t1", 6i64), ("t2", 4i64), ("t3", 2i64)] {
        let cols = vec![
            (0..n).map(ScalarValue::Int64).collect(),
            (0..n).map(|i| ScalarValue::Int64(i % 3)).collect(),
            (0..n).map(|i| ScalarValue::Int64(i * 5 - 2)).collect(),
            (0..n)
                .map(|i| ScalarValue::Float64(if i % 2 == 0 { 0.0 } else { -0.0 }))
                .collect(),
            (0..n).map(|i| ScalarValue::Utf8(format!("{i}"))).collect(),
            (0..n).map(|i| ScalarValue::Boolean(i % 2 == 0)).collect(),
        ];
        ctx.register_memory(
            name,
            schema.clone(),
            vec![goose_test_utils::fixtures::row_batch(&schema, &cols)],
        );
    }
    ctx.register_memory(
        "t_empty",
        schema.clone(),
        vec![goose_test_utils::fixtures::row_batch(
            &schema,
            &vec![Vec::new(); schema.len()],
        )],
    );
    let cases = [
        (
            "narrow_join_project_or_factoring_converges",
            "SELECT a.id AS id_0, a.k AS k_0, a.v AS v_0, b.id AS id_1, b.k AS k_1, b.v AS v_1, c.id AS id_2, c.k AS k_2, c.v AS v_2
             FROM t2 AS a
             INNER JOIN t1 AS b ON a.f = b.f
             INNER JOIN t2 AS c ON COALESCE(b.k, -1) = COALESCE(c.k, -1)
             WHERE (((b.f = -0.0 AND c.k NOT IN (10, 10)) OR (b.f = -0.0 AND c.v BETWEEN -1 AND 5))
                 OR ((b.v IS NOT NULL AND a.k IS NOT DISTINCT FROM a.k) OR (b.v IS NOT NULL AND b.k IN (-1, -5, 5))))",
        ),
        (
            "left_semi_lift_re_reorders_inner_join_in_pass_one",
            "SELECT a.id AS id_0, a.k AS k_0, a.v AS v_0, c.id AS id_1, c.k AS k_1, c.v AS v_1, d.id AS id_2, d.k AS k_2, d.v AS v_2
             FROM t0 AS a
             LEFT SEMI JOIN t2 AS b ON a.k = b.k
             INNER JOIN t2 AS c ON a.f = c.f
             INNER JOIN t3 AS d ON c.k = d.k AND c.v > 0
             WHERE d.k IS DISTINCT FROM 1",
        ),
        (
            "count_star_over_chained_semi_anti_avoids_const_project",
            "SELECT COUNT(*) AS cnt
             FROM t0 AS a
             LEFT ANTI JOIN t0 AS b ON a.k = b.k
             LEFT SEMI JOIN t0 AS c ON a.f = c.f
             WHERE a.k = a.k",
        ),
        (
            "three_way_equijoin_constants_fold_completely_in_pass_one",
            "SELECT a.id, b.id AS bid, c.id AS cid, a.k + b.k + c.k AS total_k
             FROM t0 AS a
             INNER JOIN t1 AS b ON a.k = b.k
             INNER JOIN t2 AS c ON b.k = c.k
             WHERE c.k = 1",
        ),
        (
            "narrow_join_project_does_not_duplicate_pushed_or_flags",
            "SELECT a.id AS id_0, a.k AS k_0, a.v AS v_0, b.id AS id_1, b.k AS k_1, b.v AS v_1, d.id AS id_2, d.k AS k_2, d.v AS v_2
             FROM t2 AS a
             INNER JOIN t1 AS b ON a.k = b.k AND (b.v + 0) >= (a.v * 1)
             LEFT ANTI JOIN t_empty AS c ON a.k = c.k AND a.v > 0 AND c.v >= 0
             RIGHT JOIN t0 AS d ON a.k = d.k AND a.v > 0
             WHERE (((a.k IN (CAST(NULL AS BIGINT), 5, 2) AND (d.b OR NOT d.b)) OR (a.k IN (CAST(NULL AS BIGINT), 5, 2) AND a.f >= 2.5))
                 OR ((CASE WHEN b.k = 1 THEN TRUE WHEN b.k = 2 THEN FALSE END) AND (COALESCE(d.k, 0) = 0)))",
        ),
        (
            "shared_computed_filter_scan_cte_survives_fixpoint",
            "SELECT COUNT(*), SUM(k) FROM t0 WHERE SUBSTRING(s, 1, 1) = '1'
             UNION ALL
             SELECT COUNT(*), SUM(k) FROM t0 WHERE k > 0 AND SUBSTRING(s, 1, 1) = '1'",
        ),
    ];
    for (name, sql) in cases {
        let goose_sql::SqlStatement::Query(plan) = goose_sql::sql_to_plan(sql, &ctx).unwrap()
        else {
            panic!("expected query for {name}")
        };
        let oracle = normalize(eval_oracle(&plan, &ctx).map_err(|e| e.code), false);
        let opt = Optimizer::new();
        let p1 = opt.optimize_with_trace_and_stats(plan, Some(&ctx)).unwrap();
        verify_plan(&p1.plan, Phase::Optimized)
            .unwrap_or_else(|e| panic!("[{name}] verify_plan failed: {e}"));
        goose_optimizer::verify::verify_canonical(&p1.plan)
            .unwrap_or_else(|e| panic!("[{name}] verify_canonical failed: {e}"));
        if name == "shared_computed_filter_scan_cte_survives_fixpoint" {
            assert!(
                p1.plan.display_tree().contains("WithCtes"),
                "[{name}] expected shared filtered-scan CTE:\n{}",
                p1.plan.display_tree()
            );
        }
        let p2 = opt
            .optimize_with_trace_and_stats(p1.plan.clone(), Some(&ctx))
            .unwrap();
        assert_eq!(
            p2.plan.display_tree(),
            p1.plan.display_tree(),
            "[{name}] optimizer did not converge in 1 pass\nP1:\n{}\nP2:\n{}",
            p1.plan.display_tree(),
            p2.plan.display_tree()
        );
        let actual = normalize(execute_plan(&ctx, &p1.plan), false);
        assert_eq!(
            actual, oracle,
            "[{name}] optimized execution diverged from eval_oracle"
        );
    }
}
