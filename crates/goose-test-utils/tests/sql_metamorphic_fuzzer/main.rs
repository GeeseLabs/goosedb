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

//! Deterministic seeded SQL metamorphic & optimizer differential fuzzer.
//!
//! For each generated SQL query across 12 structural families (multi-table joins including ASOF &
//! comma joins with fallible subqueries before/between/after non-nullable equi-joins, 3VL & scalar
//! algebra, correlated/uncorrelated subqueries, `GROUP BY`/`DISTINCT`/`HAVING`, `WINDOW`/`QUALIFY`,
//! set operations, multi-reference CTEs & fallible barriers, `ORDER BY`/`LIMIT`/`OFFSET`, combined
//! pipelines, composable `FROM`-first pipelines, `PIVOT`/`UNPIVOT`, and `Parquet NOT NULL` / wide
//! `Decimal` / `Date32` / `TimestampMicros` / `Variant` extraction), compares:
//!
//! 1. **Unoptimized reference**: direct physical execution of the bound plan (or Stage-1-only
//!    subquery decorrelation when correlated expressions exist), plus the row interpreter oracle
//!    (`eval_oracle`) on every query.
//! 2. **Full optimized**: default [`Optimizer::with_verify_each(true)`] + `verify_plan(_,
//!    Phase::Optimized)` + **idempotence** (`optimize(optimize(plan))` produces identical
//!    rows/errors and passes per-rule and final verification).
//! 3. **Ablated / random rule subset**: seeded `without_rule(rule)` or random
//!    `Optimizer::with_rules` subset with `with_verify_each(true)` + `verify_plan(_,
//!    Phase::Bound)`.
//! 4. **Metamorphic SQL equivalence**: semantically identical SQL rewrites (e.g. `AS` vs `AS
//!    MATERIALIZED`, `FROM`-first pipeline vs standard `SELECT`, double-negated 3VL tautology).
//! 5. **Multi-driver & forced-spill parity**: 4-driver (`batch_size = 2`) and tight-memory
//!    `forced_spill` (4-driver, `batch_size = 2`, `morsel_size = 2`, `memory_limit = 256 KiB` with
//!    disk spill directory) execution on sampled seeds.
//!
//! On any mismatch or verifier failure, a shrinker reduces fixture rows and single statements,
//! keeps SQL pairs intact, and emits standalone `CREATE TEMP TABLE` DDL (preserving `NOT NULL`),
//! `INSERT` rows, seed replay command, expected outcome, and actual outcome.
//!
//! Override seed count via `GOOSE_OPT_FUZZ_SEEDS` (default 360 in CI) and starting seed via
//! `GOOSE_OPT_FUZZ_SEED_BASE` (default 1).

mod fixtures;
mod generator;
mod shrink;

use std::collections::BTreeMap;
use std::sync::Arc;

use fixtures::FixtureSet;
use fixtures::TableFixture;
use fixtures::register_tables_in_dir;
use generator::GeneratedQuery;
use generator::QueryFamily;
use generator::generate_query;
use goose_exec::ExecutionConfig;
use goose_exec::PhysicalPlanner;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::tree::Transformed;
use goose_ir::tree::transform_expr_up_infallible;
use goose_ir::tree::transform_plan_exprs_infallible;
use goose_ir::tree::transform_plan_up_infallible;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;
use goose_session::SessionContext;
use goose_test_utils::comparison::canonical_text;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::normalize_for_plan;
use goose_test_utils::fixtures::plan_is_ordered;
use goose_test_utils::sql_fixture::SqlFixture;
use shrink::FailureDetail;
use shrink::PairedFailure;
use shrink::ShrunkCounterexample;
use shrink::format_diagnostic;
use shrink::shrink_counterexample;

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Rows(Vec<Vec<String>>),
    Error(ErrorCode),
}

impl Outcome {
    fn error_code(&self) -> Option<ErrorCode> {
        match self {
            Self::Rows(_) => None,
            Self::Error(code) => Some(*code),
        }
    }
}

/// One-way algebraic refinement (`Unopt(Q) == Ok(rows) => Opt(Q) == Ok(rows)`):
/// - When the unoptimized reference succeeds, the optimized plan must succeed with identical rows.
/// - When the unoptimized reference returns a non-internal runtime error (e.g. arithmetic overflow,
///   division by zero, or cast error on dead columns or filtered-out rows), the optimized plan is
///   valid whether it returns a non-internal runtime error or succeeds after pruning dead work.
fn refines_unopt(unopt: &Outcome, opt: &Outcome) -> bool {
    match (unopt, opt) {
        (Outcome::Rows(expected), Outcome::Rows(actual)) => expected == actual,
        (Outcome::Rows(_), Outcome::Error(_)) => false,
        (Outcome::Error(_), Outcome::Error(code)) => *code != ErrorCode::Internal,
        (Outcome::Error(_), Outcome::Rows(_)) => true,
    }
}

/// When two optimized variants both succeed on a query whose unoptimized reference errored,
/// they must agree on the exact resulting rows.
fn rows_agree_if_both_ok(a: &Outcome, b: &Outcome) -> bool {
    match (a, b) {
        (Outcome::Rows(lhs), Outcome::Rows(rhs)) => lhs == rhs,
        _ => true,
    }
}

/// Strict cell formatting for differential comparison: distinguishes `-0.0` vs `+0.0` (exact
/// IEEE-754 bits for all finite/infinite floats) while canonicalizing `NaN` payloads to `"NaN"`.
fn format_scalar_strict(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Float64(v) if v.is_nan() => "NaN".to_owned(),
        ScalarValue::Float32(v) if v.is_nan() => "NaN".to_owned(),
        ScalarValue::Float64(v) => format!("{v:?}@{:016x}", v.to_bits()),
        ScalarValue::Float32(v) => format!("{v:?}@{:08x}", v.to_bits()),
        other => canonical_text(other),
    }
}

fn normalize_strict(plan: &LogicalPlan, rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<String>> {
    let mut formatted: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(format_scalar_strict).collect())
        .collect();
    if !plan_is_ordered(plan) {
        formatted.sort();
    }
    formatted
}

fn execute_logical_raw(
    ctx: &SessionContext,
    plan: &LogicalPlan,
) -> Result<(Vec<Vec<ScalarValue>>, u64), ErrorCode> {
    let catalog = ctx
        .catalog_for_plan_tables(&plan.referenced_tables(), false)
        .map_err(|e| e.code)?;
    let planner = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(ctx));
    let physical = planner.plan(plan).map_err(|e| e.code)?;
    let (batches, profile) = ctx
        .execute_physical(goose_session::context::StatementPlan::standalone(&physical))
        .map_err(|e| e.code)?;
    let rows = concat_batches_to_rows(Arc::new(plan.schema()), &batches)
        .expect("concat_batches_to_rows failed on executed batches");
    Ok((rows, profile.aggregate_spilled_bytes()))
}

fn execute_logical(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    ordered_plan: &LogicalPlan,
) -> (Outcome, bool) {
    match execute_logical_raw(ctx, plan) {
        Ok((rows, bytes)) => (
            Outcome::Rows(normalize_strict(ordered_plan, rows)),
            bytes > 0,
        ),
        Err(code) => (Outcome::Error(code), false),
    }
}

// The interpreter evaluates binary operands eagerly.
// - At the top level of `LogicalPlan::Filter`, `FilterExec` / `lane_ir` evaluate `A AND B`
//   left-to-right and drop both `FALSE` and `NULL` (`UNKNOWN`) after `A`.
// - Inside general value expressions, a simple `CASE` skips the right operand only for a decisive
//   left value (`FALSE` for `AND`, `TRUE` for `OR`) so `NULL` preserves full 3VL semantics.
fn short_circuit(expr: Expr) -> Transformed<Expr> {
    let Expr::BinaryExpr { left, op, .. } = &expr else {
        return Transformed::no(expr);
    };
    let decisive = match op {
        BinaryOp::And => false,
        BinaryOp::Or => true,
        _ => return Transformed::no(expr),
    };
    let value = Expr::Literal(ScalarValue::Boolean(decisive));
    Transformed::yes(Expr::Case {
        operand: Some(left.clone()),
        when_then: vec![(value.clone(), value)],
        else_expr: Some(Box::new(expr)),
        data_type: DataType::Boolean,
    })
}

fn split_and_conjuncts(expr: &Expr, out: &mut Vec<Expr>) {
    if let Expr::BinaryExpr {
        left,
        op: BinaryOp::And,
        right,
        ..
    } = expr
    {
        split_and_conjuncts(left, out);
        split_and_conjuncts(right, out);
    } else {
        out.push(expr.clone());
    }
}

fn short_circuit_plan(plan: LogicalPlan) -> LogicalPlan {
    transform_plan_up_infallible(plan, &mut |node| {
        if let LogicalPlan::Filter { input, predicate } = &node
            && !predicate.any_expr(&mut Expr::contains_subquery)
        {
            let mut conjuncts = Vec::new();
            split_and_conjuncts(predicate, &mut conjuncts);
            let mut cur = (**input).clone();
            for conjunct in conjuncts {
                let guarded_pred = transform_expr_up_infallible(conjunct, &mut short_circuit).data;
                cur = LogicalPlan::Filter {
                    input: Box::new(cur),
                    predicate: guarded_pred,
                };
            }
            Transformed::yes(cur)
        } else {
            transform_plan_exprs_infallible(node, &mut |expr| {
                let e = transform_expr_up_infallible(expr, &mut short_circuit);
                let e2 = transform_expr_up_infallible(e.data, &mut short_circuit_subqueries);
                Transformed {
                    data: e2.data,
                    transformed: e.transformed || e2.transformed,
                }
            })
        }
    })
    .data
}

fn short_circuit_subqueries(expr: Expr) -> Transformed<Expr> {
    match &expr {
        Expr::ScalarSubquery(sub) => Transformed::yes(Expr::ScalarSubquery(Box::new(
            short_circuit_plan((**sub).clone()),
        ))),
        Expr::Exists { subquery, negated } => Transformed::yes(Expr::Exists {
            subquery: Box::new(short_circuit_plan((**subquery).clone())),
            negated: *negated,
        }),
        Expr::InSubquery {
            expr: probe,
            subquery,
            negated,
            comparison,
        } => Transformed::yes(Expr::InSubquery {
            expr: probe.clone(),
            subquery: Box::new(short_circuit_plan((**subquery).clone())),
            negated: *negated,
            comparison: *comparison,
        }),
        _ => Transformed::no(expr),
    }
}

fn build_random_subset_optimizer(seed: u64, needs_decorrelation: bool) -> (String, Optimizer) {
    let mut rng = SplitMixRng::new(seed ^ 0xD1B5_4A32_D192_ED03);
    if rng.gen_range(0, 2) == 0 {
        let optimizer = Optimizer::new().with_verify_each(true);
        let mut rules = optimizer.registered_rule_names();
        if needs_decorrelation {
            rules.retain(|&name| name != "SubqueryDecorrelation");
        }
        let rule = rules[rng.gen_range(0, rules.len() as u64) as usize];
        return (
            format!("without_rule({rule})"),
            optimizer.without_rule(rule),
        );
    }

    let mut chosen: Vec<Box<dyn OptimizerRule>> = Vec::new();
    if needs_decorrelation {
        chosen.push(Box::new(rules::SubqueryDecorrelation));
    }
    let pool: Vec<Box<dyn OptimizerRule>> = vec![
        Box::new(rules::InlineCte),
        Box::new(rules::ConstantFolding),
        Box::new(rules::Canonicalize),
        Box::new(rules::JoinReductions),
        Box::new(rules::EquivalencePropagation),
        Box::new(rules::PredicatePushdown),
        Box::new(rules::WindowTopNPushdown),
        Box::new(rules::ProjectionPruning),
        Box::new(rules::ExistentialSelfJoin),
        Box::new(rules::LimitPushdown),
        Box::new(rules::RedundantElimination),
        Box::new(rules::EagerDistinctPushdown),
    ];
    chosen.extend(pool.into_iter().filter(|_| rng.gen_range(0, 3) == 0));
    if chosen.is_empty() {
        chosen.push(Box::new(rules::PredicatePushdown));
    }
    let optimizer = Optimizer::with_rules(chosen, 4).with_verify_each(true);
    let names = optimizer.registered_rule_names();
    (format!("subset([{}])", names.join(",")), optimizer)
}

struct Checks {
    family: QueryFamily,
    generated_pair: bool,
    equivalent: bool,
    four_drivers: bool,
    spill_config: bool,
    observed_spill: bool,
}

#[derive(Default)]
struct FuzzStats {
    checks: Vec<Checks>,
    row_queries: usize,
    error_queries: usize,
    transformed_plans: usize,
    non_fixpoint_plans: usize,
    oracle_checked: usize,
}

struct SessionBundle {
    ctx_1d: SessionContext,
    ctx_4d: SessionContext,
    ctx_spill: SessionContext,
    _spill_dir: TestDir,
}

impl SessionBundle {
    fn from_fixture_set(fixtures: &FixtureSet) -> Self {
        let spill_dir = TestDir::new("fuzz_spill");
        let mut ctx_1d =
            SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        fixtures.register_into(&mut ctx_1d);

        let mut ctx_4d = SessionContext::with_config(ExecutionConfig {
            batch_size: 2,
            ..ExecutionConfig::default().with_num_drivers(4)
        });
        fixtures.register_into(&mut ctx_4d);

        let mut ctx_spill = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(4)
                .with_batch_size(2)
                .with_morsel_size(2)
                .with_memory_limit_bytes(Some(256 * 1024)),
        )
        .with_spill_dir(spill_dir.path().to_path_buf());
        fixtures.register_into(&mut ctx_spill);

        Self {
            ctx_1d,
            ctx_4d,
            ctx_spill,
            _spill_dir: spill_dir,
        }
    }

    fn from_tables(tables: &[TableFixture]) -> (Self, TestDir) {
        let data_dir = TestDir::new("fuzz_shrink_data");
        let spill_dir = TestDir::new("fuzz_shrink_spill");

        let mut ctx_1d =
            SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        register_tables_in_dir(&mut ctx_1d, data_dir.path(), tables);

        let mut ctx_4d = SessionContext::with_config(ExecutionConfig {
            batch_size: 2,
            ..ExecutionConfig::default().with_num_drivers(4)
        });
        register_tables_in_dir(&mut ctx_4d, data_dir.path(), tables);

        let mut ctx_spill = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(4)
                .with_batch_size(2)
                .with_morsel_size(2)
                .with_memory_limit_bytes(Some(256 * 1024)),
        )
        .with_spill_dir(spill_dir.path().to_path_buf());
        register_tables_in_dir(&mut ctx_spill, data_dir.path(), tables);

        (
            Self {
                ctx_1d,
                ctx_4d,
                ctx_spill,
                _spill_dir: spill_dir,
            },
            data_dir,
        )
    }
}

fn check_seed(
    sessions: &SessionBundle,
    query: &GeneratedQuery,
    stats: &mut FuzzStats,
) -> Result<(), Box<FailureDetail>> {
    let ctx_1d = &sessions.ctx_1d;
    let ctx_4d = &sessions.ctx_4d;
    let ctx_spill = &sessions.ctx_spill;

    // Each family occurs once per round. Use its absolute round for batch and single-seed
    // replay, staggering the two parallel modes across families.
    let families = QueryFamily::ALL.len() as u64;
    let round = query.seed / families;
    let slot = query.seed % families;
    let mut checks = Checks {
        family: query.family,
        generated_pair: query.metamorphic_sql.is_some(),
        equivalent: false,
        four_drivers: false,
        spill_config: false,
        observed_spill: false,
    };

    let fail = |kind: &'static str, expected: String, actual: String, details: String| {
        Box::new(FailureDetail {
            kind,
            seed: query.seed,
            family: query.family.as_str(),
            sql: query.sql.clone(),
            pair: None,
            expected,
            actual,
            details,
        })
    };

    let bound_query = ctx_1d.fixture_query(&query.sql).map_err(|e| {
        fail(
            "BIND FAILURE",
            "valid bound plan".to_owned(),
            format!("{e:?}"),
            String::new(),
        )
    })?;
    let bound = bound_query.logical_plan().clone();
    verify_plan(&bound, Phase::Bound).map_err(|e| {
        fail(
            "BOUND VERIFY FAILURE",
            "valid Phase::Bound plan".to_owned(),
            format!("{e}"),
            format!("BOUND PLAN:\n{}", bound.display_tree()),
        )
    })?;

    let has_subquery = bound.any_expr(&mut Expr::contains_subquery);

    // Arm 1: Unoptimized physical execution (Stage-1 SubqueryDecorrelation only when required).
    let unopt_plan = if has_subquery {
        Optimizer::with_rules(vec![Box::new(rules::SubqueryDecorrelation)], 4)
            .with_verify_each(true)
            .optimize_with_stats(bound.clone(), Some(ctx_1d))
            .map_err(|e| {
                fail(
                    "DECORRELATE FAILURE",
                    "successful Stage-1 decorrelation".to_owned(),
                    format!("{e}"),
                    format!("BOUND PLAN:\n{}", bound.display_tree()),
                )
            })?
    } else {
        bound.clone()
    };
    let unopt_raw = execute_logical_raw(ctx_1d, &unopt_plan).map(|(rows, _)| rows);
    let expected = match &unopt_raw {
        Ok(rows) => Outcome::Rows(normalize_strict(&bound, rows.clone())),
        Err(code)
            if *code == ErrorCode::Internal
                || (query.has_fallible_short_circuit && !query.may_error) =>
        {
            return Err(fail(
                "UNEXPECTED UNOPTIMIZED ERROR",
                "Outcome::Rows(...)".to_owned(),
                format!("Outcome::Error({code:?})"),
                format!("UNOPT PLAN:\n{}", unopt_plan.display_tree()),
            ));
        }
        Err(code) => Outcome::Error(*code),
    };
    match &expected {
        Outcome::Rows(_) => stats.row_queries += 1,
        Outcome::Error(_) => stats.error_queries += 1,
    }

    // Arm 1b: compare every seed against the row interpreter oracle (`eval_oracle`) using SQL
    // equality (grouping can canonicalize -0.0).
    stats.oracle_checked += 1;
    let oracle = if query.has_fallible_short_circuit {
        let guarded = short_circuit_plan(bound.clone());
        eval_oracle(&guarded, ctx_1d)
    } else {
        eval_oracle(&bound, ctx_1d)
    };
    let oracle_out = match oracle {
        Ok(rows) => Outcome::Rows(normalize_for_plan(&bound, rows)),
        Err(e) => Outcome::Error(e.code),
    };
    let expected_sql = match unopt_raw {
        Ok(rows) => Outcome::Rows(normalize_for_plan(&bound, rows)),
        Err(code) => Outcome::Error(code),
    };
    if oracle_out != expected_sql {
        return Err(fail(
            "ORACLE vs UNOPTIMIZED MISMATCH",
            format!("{oracle_out:?}"),
            format!("{expected_sql:?}"),
            format!(
                "BOUND PLAN:\n{}\nUNOPT PLAN:\n{}",
                bound.display_tree(),
                unopt_plan.display_tree()
            ),
        ));
    }

    // Arm 2: Full default optimizer with `with_verify_each(true)` + Phase::Optimized + idempotence.
    let full_opt = Optimizer::new()
        .with_verify_each(true)
        .optimize_with_stats(bound.clone(), Some(ctx_1d))
        .map_err(|e| {
            fail(
                "OPTIMIZE (verify_each) FAILURE",
                "valid optimized plan passing verify_each".to_owned(),
                format!("{e}"),
                format!("BOUND PLAN:\n{}", bound.display_tree()),
            )
        })?;
    if full_opt != unopt_plan {
        stats.transformed_plans += 1;
    }
    verify_plan(&full_opt, Phase::Optimized).map_err(|e| {
        fail(
            "OPTIMIZED VERIFY FAILURE",
            "valid Phase::Optimized plan".to_owned(),
            format!("{e}"),
            format!("OPT PLAN:\n{}", full_opt.display_tree()),
        )
    })?;
    let (full_out, _) = execute_logical(ctx_1d, &full_opt, &bound);
    if !refines_unopt(&expected, &full_out) {
        return Err(fail(
            "FULL OPTIMIZER MISMATCH",
            format!("{expected:?}"),
            format!("{full_out:?}"),
            format!(
                "BOUND PLAN:\n{}\nOPT PLAN:\n{}",
                bound.display_tree(),
                full_opt.display_tree()
            ),
        ));
    }

    // Idempotence: optimizing an already-optimized plan must pass verify_each and match exactly.
    let opt2 = Optimizer::new()
        .with_verify_each(true)
        .optimize_with_stats(full_opt.clone(), Some(ctx_1d))
        .map_err(|e| {
            fail(
                "IDEMPOTENCE OPTIMIZE FAILURE",
                "valid 2nd-pass optimized plan".to_owned(),
                format!("{e}"),
                format!("OPT1 PLAN:\n{}", full_opt.display_tree()),
            )
        })?;
    verify_plan(&opt2, Phase::Optimized).map_err(|e| {
        fail(
            "IDEMPOTENCE VERIFY FAILURE",
            "valid Phase::Optimized 2nd-pass plan".to_owned(),
            format!("{e}"),
            format!("OPT2 PLAN:\n{}", opt2.display_tree()),
        )
    })?;
    if opt2 != full_opt {
        stats.non_fixpoint_plans += 1;
        if GlobalContext::builder_from_host()
            .build()
            .env_var("GOOSE_OPT_FUZZ_SHOW_NON_FIXPOINT")
            .is_some()
            && stats.non_fixpoint_plans <= 3
        {
            eprintln!(
                "NON-FIXPOINT SAMPLE (seed={}, family={}):\nSQL: {}\nOPT1:\n{}\nOPT2:\n{}",
                query.seed,
                query.family.as_str(),
                query.sql,
                full_opt.display_tree(),
                opt2.display_tree()
            );
        }
        let (opt2_out, _) = execute_logical(ctx_1d, &opt2, &bound);
        if opt2_out != full_out {
            return Err(fail(
                "OPTIMIZE IDEMPOTENCE MISMATCH",
                format!("{full_out:?}"),
                format!("{opt2_out:?}"),
                format!(
                    "OPT1 PLAN:\n{}\nOPT2 PLAN:\n{}",
                    full_opt.display_tree(),
                    opt2.display_tree()
                ),
            ));
        }
    }

    // Arm 3: Seeded ablated or random-subset optimizer with `with_verify_each(true)`.
    let (subset_label, subset_opt) = build_random_subset_optimizer(query.seed, has_subquery);
    let subset_plan = subset_opt
        .optimize_with_stats(bound.clone(), Some(ctx_1d))
        .map_err(|e| {
            fail(
                "SUBSET OPTIMIZE FAILURE",
                format!("valid optimization under {subset_label}"),
                format!("{e}"),
                format!(
                    "SUBSET: {subset_label}\nBOUND PLAN:\n{}",
                    bound.display_tree()
                ),
            )
        })?;
    verify_plan(&subset_plan, Phase::Bound).map_err(|e| {
        fail(
            "SUBSET VERIFY FAILURE",
            format!("valid Phase::Bound under {subset_label}"),
            format!("{e}"),
            format!(
                "SUBSET: {subset_label}\nSUBSET PLAN:\n{}",
                subset_plan.display_tree()
            ),
        )
    })?;
    let (subset_out, _) = execute_logical(ctx_1d, &subset_plan, &bound);
    if !refines_unopt(&expected, &subset_out) || !rows_agree_if_both_ok(&full_out, &subset_out) {
        return Err(fail(
            "SUBSET OPTIMIZER MISMATCH",
            format!("{expected:?}"),
            format!("{subset_out:?}"),
            format!(
                "SUBSET: {subset_label}\nSUBSET PLAN:\n{}",
                subset_plan.display_tree()
            ),
        ));
    }

    // Arm 4: Metamorphic SQL rewrite equivalence (on half of eligible seeds).
    if round.is_multiple_of(2)
        && let Some(meta_sql) = &query.metamorphic_sql
    {
        let paired = |kind, actual_error, expected_text, actual, details| {
            let mut failure = fail(kind, expected_text, actual, details);
            failure.pair = Some(PairedFailure {
                sql: meta_sql.clone(),
                expected_error: expected.error_code(),
                actual_error,
            });
            failure
        };
        let meta_bound = ctx_1d
            .fixture_query(meta_sql)
            .map_err(|e| {
                paired(
                    "METAMORPHIC BIND FAILURE",
                    Some(e.code),
                    "valid metamorphic bound plan".to_owned(),
                    format!("{e:?}"),
                    String::new(),
                )
            })?
            .logical_plan()
            .clone();
        let meta_opt = Optimizer::new()
            .with_verify_each(true)
            .optimize_with_stats(meta_bound, Some(ctx_1d))
            .map_err(|e| {
                paired(
                    "METAMORPHIC OPT FAILURE",
                    Some(e.code()),
                    "valid metamorphic optimized plan".to_owned(),
                    format!("{e}"),
                    String::new(),
                )
            })?;
        let (meta_out, _) = execute_logical(ctx_1d, &meta_opt, &bound);
        checks.equivalent = true;
        if !refines_unopt(&expected, &meta_out) || !rows_agree_if_both_ok(&full_out, &meta_out) {
            return Err(paired(
                "METAMORPHIC SQL MISMATCH",
                meta_out.error_code(),
                format!("{expected:?}"),
                format!("{meta_out:?}"),
                format!("META OPT PLAN:\n{}", meta_opt.display_tree()),
            ));
        }
    }

    // Arm 5: 4-driver parallel parity (`batch_size = 2`) on 1/8th of seeds.
    if round % 8 == slot % 8 {
        let (out_4d, _) = execute_logical(ctx_4d, &full_opt, &bound);
        checks.four_drivers = true;
        if out_4d != full_out {
            return Err(fail(
                "4-DRIVER PARITY MISMATCH",
                format!("{full_out:?}"),
                format!("{out_4d:?}"),
                format!("OPT PLAN:\n{}", full_opt.display_tree()),
            ));
        }
    }

    // Arm 6: Tight-memory `forced_spill` + 4-driver `batch_size = 2` parity on sampled seeds.
    if (round + slot).is_multiple_of(12) {
        let (out_spill, spilled) = execute_logical(ctx_spill, &full_opt, &bound);
        checks.spill_config = true;
        checks.observed_spill = spilled;
        if out_spill != full_out {
            return Err(fail(
                "FORCED-SPILL 4-DRIVER MISMATCH",
                format!("{full_out:?}"),
                format!("{out_spill:?}"),
                format!("OPT PLAN:\n{}", full_opt.display_tree()),
            ));
        }
    }

    stats.checks.push(checks);
    Ok(())
}

fn shrink_failure(
    query: &GeneratedQuery,
    initial: FailureDetail,
    all_tables: &[TableFixture],
) -> ShrunkCounterexample {
    let mut candidate = query.clone();
    if initial.pair.is_none() {
        candidate.metamorphic_sql = None;
    }
    shrink_counterexample(initial, all_tables, |sql, tables| {
        let (sessions, _data_dir) = SessionBundle::from_tables(tables);
        sql.clone_into(&mut candidate.sql);
        check_seed(&sessions, &candidate, &mut FuzzStats::default())
            .err()
            .map(|failure| *failure)
    })
}

impl FuzzStats {
    fn merge(&mut self, other: Self) {
        self.checks.extend(other.checks);
        self.row_queries += other.row_queries;
        self.error_queries += other.error_queries;
        self.transformed_plans += other.transformed_plans;
        self.non_fixpoint_plans += other.non_fixpoint_plans;
        self.oracle_checked += other.oracle_checked;
    }
}

fn run_fuzz_slice(fixtures: &FixtureSet, seeds: &[u64]) -> (FuzzStats, Vec<(u64, String)>) {
    let sessions = SessionBundle::from_fixture_set(fixtures);
    let mut stats = FuzzStats::default();
    let mut failures = Vec::new();
    for &seed in seeds {
        let q = generate_query(seed);
        if let Err(detail) = check_seed(&sessions, &q, &mut stats) {
            let shrunk = shrink_failure(&q, *detail, &fixtures.tables);
            let formatted = format_diagnostic(&q.sql, &shrunk);
            failures.push((seed, formatted));
            if failures.len() >= 10 {
                break;
            }
        }
    }
    (stats, failures)
}

fn run_fuzz_batch(seed_base: u64, count: usize) -> Vec<Checks> {
    let fixtures = FixtureSet::build();
    let all_seeds: Vec<u64> = (0..count).map(|o| seed_base + o as u64).collect();
    let workers = if count >= 16 {
        GlobalContext::current().available_parallelism().min(8)
    } else {
        1
    };

    let mut stats = FuzzStats::default();
    let mut failures: Vec<(u64, String)> = Vec::new();
    if workers <= 1 {
        let (s, f) = run_fuzz_slice(&fixtures, &all_seeds);
        stats.merge(s);
        failures.extend(f);
    } else {
        let chunk_size = count.div_ceil(workers);
        std::thread::scope(|scope| {
            let fixtures_ref = &fixtures;
            let handles: Vec<_> = all_seeds
                .chunks(chunk_size)
                .map(|chunk| scope.spawn(move || run_fuzz_slice(fixtures_ref, chunk)))
                .collect();
            for handle in handles {
                let (s, f) = handle.join().expect("fuzzer worker panicked");
                stats.merge(s);
                failures.extend(f);
            }
        });
        failures.sort_by_key(|(seed, _)| *seed);
        failures.truncate(10);
    }

    let failure_msgs: Vec<String> = failures.into_iter().map(|(_, m)| m).collect();
    assert!(
        failure_msgs.is_empty(),
        "SQL metamorphic differential fuzzer found {} failure(s) (checked {} seeds, base={seed_base}):\n\n{}",
        failure_msgs.len(),
        stats.oracle_checked,
        failure_msgs.join("\n\n========================================\n\n")
    );
    assert_eq!(stats.checks.len(), count);
    assert_eq!(stats.oracle_checked, count);
    if count >= DEFAULT_SEEDS {
        assert!(stats.transformed_plans > 0, "no plans transformed");
    }
    assert_eq!(
        stats.non_fixpoint_plans, 0,
        "expected strict 1-pass fixpoint convergence across all {count} seeds (base={seed_base})"
    );
    eprintln!(
        "sql_metamorphic_fuzzer passed: base={seed_base}, seeds={count}, rows={}, errs={}, transformed={}, oracle={}, pairs={}, equivalent={}, 4d={}, spill_config={}, observed_spill={}",
        stats.row_queries,
        stats.error_queries,
        stats.transformed_plans,
        stats.oracle_checked,
        stats.checks.iter().filter(|c| c.generated_pair).count(),
        stats.checks.iter().filter(|c| c.equivalent).count(),
        stats.checks.iter().filter(|c| c.four_drivers).count(),
        stats.checks.iter().filter(|c| c.spill_config).count(),
        stats.checks.iter().filter(|c| c.observed_spill).count(),
    );
    stats.checks
}

const DEFAULT_SEEDS: usize = 360;

fn assert_mode_matrix(base: u64, checks: &[Checks]) {
    eprintln!(
        "base={base} family: generated_pairs equivalent four_drivers spill_config observed_spill"
    );
    for &family in QueryFamily::ALL {
        let cases = checks.iter().filter(|c| c.family == family);
        let generated = cases.clone().filter(|c| c.generated_pair).count();
        let equivalent = cases.clone().filter(|c| c.equivalent).count();
        let four = cases.clone().filter(|c| c.four_drivers).count();
        let spill = cases.clone().filter(|c| c.spill_config).count();
        let observed = cases.clone().filter(|c| c.observed_spill).count();
        eprintln!("{family:?}: {generated} {equivalent} {four} {spill} {observed}");
        assert_eq!(cases.count(), 30, "{family:?}");
        assert!((3..=4).contains(&four), "{family:?}");
        assert!((2..=3).contains(&spill), "{family:?}");
        match family {
            QueryFamily::WindowQualify
            | QueryFamily::OrderLimitOffset
            | QueryFamily::CombinedPipeline => {
                assert_eq!((generated, equivalent), (0, 0), "{family:?}");
            }
            _ => {
                assert!(equivalent > 0 && equivalent < generated, "{family:?}");
                if generated == 30 {
                    assert_eq!(equivalent, 15, "{family:?}");
                }
            }
        }
    }
}

/// Verifies that the seeded SQL generator is deterministic, covers every query family, the strict
/// comparator distinguishes `-0.0` vs `+0.0` and canonicalizes `NaN`, and the counterexample
/// shrinker minimizes SQL + table rows and emits valid `NOT NULL` DDL.
#[test]
fn sql_metamorphic_fuzzer_is_deterministic() {
    let a = generate_query(42);
    let b = generate_query(42);
    assert_eq!(a.family, b.family);
    assert_eq!(a.sql, b.sql);
    assert_eq!(a.metamorphic_sql, b.metamorphic_sql);

    let mut seen = BTreeMap::new();
    for seed in 1..=QueryFamily::ALL.len() as u64 {
        let q = generate_query(seed);
        *seen.entry(q.family).or_insert(0usize) += 1;
    }
    assert_eq!(seen.len(), QueryFamily::ALL.len());

    // Strict float & error outcome invariants.
    assert_ne!(
        format_scalar_strict(&ScalarValue::Float64(-0.0)),
        format_scalar_strict(&ScalarValue::Float64(0.0)),
        "strict oracle must distinguish -0.0 from +0.0"
    );
    assert_eq!(
        format_scalar_strict(&ScalarValue::Float64(f64::NAN)),
        format_scalar_strict(&ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0001))),
        "strict oracle must canonicalize NaN payloads"
    );
    assert_ne!(
        Outcome::Rows(vec![]),
        Outcome::Error(ErrorCode::DivisionByZero)
    );
    assert_ne!(
        Outcome::Error(ErrorCode::DivisionByZero),
        Outcome::Error(ErrorCode::TypeMismatch)
    );
    // One-way algebraic refinement contract invariants.
    assert!(refines_unopt(
        &Outcome::Rows(vec![vec!["1".into()]]),
        &Outcome::Rows(vec![vec!["1".into()]]),
    ));
    assert!(!refines_unopt(
        &Outcome::Rows(vec![]),
        &Outcome::Error(ErrorCode::DivisionByZero),
    ));
    assert!(refines_unopt(
        &Outcome::Error(ErrorCode::Overflow),
        &Outcome::Rows(vec![vec!["1".into()]]),
    ));
    assert!(refines_unopt(
        &Outcome::Error(ErrorCode::Overflow),
        &Outcome::Error(ErrorCode::Overflow),
    ));
    assert!(!refines_unopt(
        &Outcome::Error(ErrorCode::Overflow),
        &Outcome::Error(ErrorCode::Internal),
    ));

    // Shrinker unit check: minimizes SQL conjuncts and table rows and preserves NOT NULL DDL.
    let all_tables = fixtures::default_table_fixtures();
    let initial = FailureDetail {
        kind: "SYNTHETIC_BUG",
        seed: 999,
        family: "multi_join",
        sql:
            "SELECT a.id, a.nn_k FROM t0 AS a WHERE (a.nn_k = 1 AND a.v > 0) ORDER BY a.id LIMIT 5"
                .to_owned(),
        pair: None,
        expected: "Rows([[\"1\"]])".to_owned(),
        actual: "Rows([])".to_owned(),
        details: String::new(),
    };
    let shrunk = shrink_counterexample(initial, &all_tables, |sql, tables| {
        let has_pred = sql.contains("a.nn_k = 1");
        let t0 = tables.iter().find(|t| t.name == "t0")?;
        let has_key_row = t0
            .rows
            .iter()
            .any(|r| r.get(1) == Some(&ScalarValue::Int64(1)));
        (has_pred && has_key_row).then(|| FailureDetail {
            kind: "SYNTHETIC_BUG",
            seed: 999,
            family: "multi_join",
            sql: sql.to_owned(),
            pair: None,
            expected: "Rows([[\"1\"]])".to_owned(),
            actual: "Rows([])".to_owned(),
            details: String::new(),
        })
    });
    assert_eq!(shrunk.tables.len(), 1);
    assert_eq!(shrunk.tables[0].name, "t0");
    assert_eq!(shrunk.tables[0].rows.len(), 1);
    let diag = format_diagnostic(
        "SELECT a.id, a.nn_k FROM t0 AS a WHERE (a.nn_k = 1 AND a.v > 0) ORDER BY a.id LIMIT 5",
        &shrunk,
    );
    assert!(diag.contains(
        "replay=GOOSE_OPT_FUZZ_SEED_BASE=999 GOOSE_OPT_FUZZ_SEEDS=1 cargo test --locked --release -p goose-test-utils --test sql_metamorphic_fuzzer sql_metamorphic_differential_gate -- --nocapture"
    ));
    assert!(diag.contains("nn_k BIGINT NOT NULL"));
    assert!(diag.contains("d18 DECIMAL(18, 4) NOT NULL"));
    assert!(diag.contains("INSERT INTO t0 VALUES"));
}

#[test]
fn paired_mismatch_survives_row_reduction() {
    let tables = fixtures::default_table_fixtures();
    // Inject a rows-vs-rows mismatch that requires a nonempty table only the rewrite uses.
    let query = GeneratedQuery {
        sql: "SELECT id FROM t0 WHERE id < 0".into(),
        metamorphic_sql: Some("SELECT id FROM t2".into()),
        ..generate_query(1)
    };
    let replay = |tables: &[TableFixture]| {
        let (sessions, _dir) = SessionBundle::from_tables(tables);
        *check_seed(&sessions, &query, &mut FuzzStats::default()).unwrap_err()
    };
    let initial = replay(&tables);
    assert_eq!(initial.kind, "METAMORPHIC SQL MISMATCH");
    let shrunk = shrink_failure(&query, initial.clone(), &tables);
    assert_eq!(shrunk.sql_steps, 0);
    assert!(shrunk.row_steps > 0);
    assert_eq!(shrunk.tables.len(), 2);
    assert_eq!(shrunk.tables[0].name, "t0");
    assert!(shrunk.tables[0].rows.is_empty());
    assert_eq!(shrunk.tables[1].name, "t2");
    assert_eq!(shrunk.tables[1].rows.len(), 1);
    let verified = replay(&shrunk.tables);
    assert_eq!(verified.kind, initial.kind);
    assert_eq!(verified.sql, initial.sql);
    assert_eq!(verified.pair, initial.pair);
    assert_eq!(shrunk.failure.actual, verified.actual);

    // Losing the second table must not turn a bind error into an accepted reduction.
    let bind = replay(&shrunk.tables[..1]);
    assert_eq!(bind.kind, "METAMORPHIC BIND FAILURE");
    let fallback = shrink_counterexample(initial, &tables, |_, _| Some(bind.clone()));
    assert_eq!(fallback.row_steps, 0);
    assert_eq!(fallback.tables.len(), tables.len());
    assert_eq!(fallback.failure.kind, verified.kind);
}

/// Fast deterministic CI gate: 360 seeds across all 12 query families (overridable via
/// `GOOSE_OPT_FUZZ_SEEDS` and `GOOSE_OPT_FUZZ_SEED_BASE`).
#[test]
fn sql_metamorphic_differential_gate() {
    let host = GlobalContext::builder_from_host().build();
    let seed_base = host
        .env_var("GOOSE_OPT_FUZZ_SEED_BASE")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1);
    let count = host
        .env_var("GOOSE_OPT_FUZZ_SEEDS")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(DEFAULT_SEEDS);
    let mut checks = run_fuzz_batch(seed_base, count);
    if (seed_base, count) == (1, DEFAULT_SEEDS) {
        assert_mode_matrix(1, &checks);
        // Reuse the overlap in seed order. A non-aligned shift crosses both family and round
        // boundaries.
        const SHIFT: usize = 17;
        checks.extend(run_fuzz_batch(1 + DEFAULT_SEEDS as u64, SHIFT));
        assert_mode_matrix(1 + SHIFT as u64, &checks[SHIFT..]);
    }
}

/// Deep 10,000-seed soak test for thorough local / nightly optimizer fuzzing.
#[test]
#[ignore]
fn sql_metamorphic_differential_soak_10000() {
    run_fuzz_batch(10_000, 10_000);
}
