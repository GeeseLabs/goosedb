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
//! For each generated SQL query across 9 structural families (multi-table joins, 3VL & scalar
//! algebra, correlated/uncorrelated subqueries, `GROUP BY`/`DISTINCT`/`HAVING`, `WINDOW`/`QUALIFY`,
//! set operations, multi-reference CTEs & fallible barriers, `ORDER BY`/`LIMIT`/`OFFSET`, and
//! combined pipelines), compares:
//!
//! 1. **Unoptimized reference**: direct physical execution of the bound plan (or Stage-1-only
//!    subquery decorrelation when correlated expressions exist), plus the row interpreter oracle
//!    (`eval_oracle`) on every query.
//! 2. **Full optimized**: default [`Optimizer`] + `verify_plan(_, Phase::Optimized)` +
//!    **idempotence** (`optimize(optimize(plan))` produces identical rows/errors and passes
//!    verification).
//! 3. **Ablated / random rule subset**: seeded `without_rule(rule)` or random
//!    `Optimizer::with_rules` subset + `verify_plan(_, Phase::Bound)`.
//! 4. **Metamorphic SQL equivalence**: semantically identical SQL rewrites (e.g. `AS` vs `AS
//!    MATERIALIZED`, double-negated 3VL tautology, derived wrapper).
//! 5. **Multi-driver parity**: 1-driver vs 4-driver (`batch_size = 2`) execution on sampled seeds.
//!
//! Override seed count via `GOOSE_OPT_FUZZ_SEEDS` (default 300 in CI) and starting seed via
//! `GOOSE_OPT_FUZZ_SEED_BASE` (default 1).

mod generator;

use std::collections::BTreeMap;
use std::sync::Arc;

use generator::GeneratedQuery;
use generator::QueryFamily;
use generator::generate_query;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::PhysicalPlanner;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::tree::Transformed;
use goose_ir::tree::transform_expr_up_infallible;
use goose_ir::tree::transform_plan_exprs_infallible;
use goose_ir::tree::transform_plan_up_infallible;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;
use goose_test_utils::comparison::canonical_text;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::normalize_for_plan;
use goose_test_utils::fixtures::plan_is_ordered;
use goose_test_utils::fixtures::row_batch;
use goose_test_utils::sql_fixture::SqlFixture;

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Rows(Vec<Vec<String>>),
    Error(ErrorCode),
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

fn int(v: Option<i64>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
}

fn flt(v: Option<f64>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64)
}

fn txt(v: Option<&str>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Utf8), |s| {
        ScalarValue::Utf8(s.to_owned())
    })
}

fn bl(v: Option<bool>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean)
}

fn fixture_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Boolean, true),
    ])
}

fn register_table(ctx: &mut SessionContext, name: &str, rows: &[Vec<ScalarValue>]) {
    let schema = fixture_schema();
    let make = |chunk: &[Vec<ScalarValue>]| {
        let cols: Vec<Vec<ScalarValue>> = (0..schema.len())
            .map(|c| chunk.iter().map(|r| r[c].clone()).collect())
            .collect();
        row_batch(&schema, &cols)
    };
    let batches = if rows.is_empty() {
        vec![make(&[])]
    } else {
        rows.chunks(2).map(make).collect()
    };
    ctx.register_memory(name, schema, batches);
}

fn register_fixture_tables(ctx: &mut SessionContext) {
    // `t0`: adversarial values including NULLs, 0, -1, -0.0, +0.0, NaN, +/-Inf, numeric/non-numeric
    // strings.
    register_table(
        ctx,
        "t0",
        &[
            vec![
                int(Some(1)),
                int(Some(1)),
                int(Some(10)),
                flt(Some(1.5)),
                txt(Some("1")),
                bl(Some(true)),
            ],
            vec![
                int(Some(2)),
                int(Some(1)),
                int(Some(0)),
                flt(Some(-0.0)),
                txt(Some("0")),
                bl(Some(false)),
            ],
            vec![
                int(Some(3)),
                int(Some(2)),
                int(Some(-5)),
                flt(Some(0.0)),
                txt(Some("a")),
                bl(None),
            ],
            vec![
                int(Some(4)),
                int(None),
                int(Some(20)),
                flt(Some(f64::NAN)),
                txt(Some("b")),
                bl(Some(true)),
            ],
            vec![
                int(Some(5)),
                int(Some(3)),
                int(None),
                flt(None),
                txt(None),
                bl(Some(false)),
            ],
            vec![
                int(Some(6)),
                int(Some(2)),
                int(Some(10)),
                flt(Some(f64::INFINITY)),
                txt(Some("")),
                bl(Some(true)),
            ],
            vec![
                int(Some(7)),
                int(Some(-1)),
                int(Some(-1)),
                flt(Some(f64::NEG_INFINITY)),
                txt(Some("1")),
                bl(None),
            ],
            vec![
                int(Some(8)),
                int(Some(0)),
                int(Some(5)),
                flt(Some(2.5)),
                txt(Some("0")),
                bl(Some(false)),
            ],
        ],
    );
    // `t1`: overlapping keys with duplicates and NULLs.
    register_table(
        ctx,
        "t1",
        &[
            vec![
                int(Some(10)),
                int(Some(1)),
                int(Some(100)),
                flt(Some(1.5)),
                txt(Some("1")),
                bl(Some(true)),
            ],
            vec![
                int(Some(11)),
                int(Some(1)),
                int(None),
                flt(Some(f64::NAN)),
                txt(Some("a")),
                bl(None),
            ],
            vec![
                int(Some(12)),
                int(Some(2)),
                int(Some(0)),
                flt(Some(-0.0)),
                txt(None),
                bl(Some(false)),
            ],
            vec![
                int(Some(13)),
                int(None),
                int(Some(7)),
                flt(Some(0.0)),
                txt(Some("0")),
                bl(Some(true)),
            ],
            vec![
                int(Some(14)),
                int(Some(5)),
                int(Some(-5)),
                flt(None),
                txt(Some("b")),
                bl(Some(false)),
            ],
            vec![
                int(Some(15)),
                int(Some(3)),
                int(Some(30)),
                flt(Some(-1.5)),
                txt(Some("")),
                bl(Some(true)),
            ],
        ],
    );
    // `t2`: smaller skewed table for 3/4-way joins and subqueries.
    register_table(
        ctx,
        "t2",
        &[
            vec![
                int(Some(20)),
                int(Some(1)),
                int(Some(-1)),
                flt(Some(0.0)),
                txt(Some("a")),
                bl(Some(true)),
            ],
            vec![
                int(Some(21)),
                int(Some(2)),
                int(Some(10)),
                flt(Some(2.5)),
                txt(Some("1")),
                bl(Some(false)),
            ],
            vec![
                int(Some(22)),
                int(None),
                int(None),
                flt(Some(f64::NAN)),
                txt(None),
                bl(None),
            ],
            vec![
                int(Some(23)),
                int(Some(3)),
                int(Some(0)),
                flt(Some(-0.0)),
                txt(Some("0")),
                bl(Some(true)),
            ],
        ],
    );
    // `t3`: 2-row corner-case table (negative & zero keys).
    register_table(
        ctx,
        "t3",
        &[
            vec![
                int(Some(30)),
                int(Some(0)),
                int(Some(0)),
                flt(Some(-0.0)),
                txt(Some("0")),
                bl(Some(false)),
            ],
            vec![
                int(Some(31)),
                int(Some(-1)),
                int(Some(5)),
                flt(Some(1.5)),
                txt(Some("b")),
                bl(Some(true)),
            ],
        ],
    );
    // `t_empty`: 0-row table exercising empty-relation elimination and outer-join null padding.
    register_table(ctx, "t_empty", &[]);
}

fn execute_logical_raw(
    ctx: &SessionContext,
    plan: &LogicalPlan,
) -> Result<Vec<Vec<ScalarValue>>, ErrorCode> {
    let catalog = ctx
        .catalog_for_plan_tables(&plan.referenced_tables(), false)
        .map_err(|e| e.code)?;
    let planner = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(ctx));
    let physical = planner.plan(plan).map_err(|e| e.code)?;
    let (batches, _) = ctx
        .execute_physical(goose_dataframe::context::StatementPlan::standalone(
            &physical,
        ))
        .map_err(|e| e.code)?;
    Ok(concat_batches_to_rows(Arc::new(plan.schema()), &batches)
        .expect("concat_batches_to_rows failed on executed batches"))
}

fn execute_logical(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    ordered_plan: &LogicalPlan,
) -> Outcome {
    match execute_logical_raw(ctx, plan) {
        Ok(rows) => Outcome::Rows(normalize_strict(ordered_plan, rows)),
        Err(code) => Outcome::Error(code),
    }
}

// The interpreter evaluates binary operands eagerly. A simple CASE skips the right
// operand only for a decisive left value. NULL still needs the full three-valued result.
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

fn build_random_subset_optimizer(seed: u64, needs_decorrelation: bool) -> (String, Optimizer) {
    let mut rng = SplitMixRng::new(seed ^ 0xD1B5_4A32_D192_ED03);
    if rng.gen_range(0, 2) == 0 {
        let optimizer = Optimizer::new();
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

    // Custom pipelines take rule instances. Obtain their labels from the rules themselves.
    let mut chosen: Vec<Box<dyn OptimizerRule>> = Vec::new();
    if needs_decorrelation {
        chosen.push(Box::new(rules::SubqueryDecorrelation));
    }
    let pool: Vec<Box<dyn OptimizerRule>> = vec![
        Box::new(rules::InlineCte),
        Box::new(rules::ConstantFolding),
        Box::new(rules::FilterMerge),
        Box::new(rules::JoinReductions),
        Box::new(rules::EquivalencePropagation),
        Box::new(rules::PredicatePushdown),
        Box::new(rules::SharedCteFilters),
        Box::new(rules::WindowTopNPushdown),
        Box::new(rules::ProjectionPruning::new()),
        Box::new(rules::ExistentialSelfJoin),
        Box::new(rules::LimitPushdown),
        Box::new(rules::RedundantElimination),
        Box::new(rules::EagerDistinctPushdown),
    ];
    chosen.extend(pool.into_iter().filter(|_| rng.gen_range(0, 3) == 0));
    if chosen.is_empty() {
        chosen.push(Box::new(rules::PredicatePushdown));
    }
    let optimizer = Optimizer::with_rules(chosen, 4);
    let names = optimizer.registered_rule_names();
    (format!("subset([{}])", names.join(",")), optimizer)
}

#[derive(Default)]
struct FuzzStats {
    total: usize,
    by_family: BTreeMap<&'static str, usize>,
    row_queries: usize,
    error_queries: usize,
    transformed_plans: usize,
    non_fixpoint_plans: usize,
    metamorphic_checked: usize,
    oracle_checked: usize,
    multidriver_checked: usize,
}

fn check_seed(
    ctx_1d: &SessionContext,
    ctx_4d: &SessionContext,
    query: &GeneratedQuery,
    stats: &mut FuzzStats,
) -> Result<(), String> {
    stats.total += 1;
    *stats.by_family.entry(query.family.as_str()).or_default() += 1;

    let bound_query = ctx_1d.fixture_query(&query.sql).map_err(|e| {
        format!(
            "BIND FAILURE (seed={}, family={}): {e:?}\nSQL:\n{}",
            query.seed,
            query.family.as_str(),
            query.sql
        )
    })?;
    let bound = bound_query.logical_plan().clone();
    verify_plan(&bound, Phase::Bound).map_err(|e| {
        format!(
            "BOUND VERIFY FAILURE (seed={}, family={}): {e}\nSQL:\n{}\nPLAN:\n{}",
            query.seed,
            query.family.as_str(),
            query.sql,
            bound.display_tree()
        )
    })?;

    let has_subquery = bound.any_expr(&mut Expr::contains_subquery);

    // Arm 1: Unoptimized physical execution (Stage-1 SubqueryDecorrelation only when required).
    let unopt_plan = if has_subquery {
        Optimizer::with_rules(vec![Box::new(rules::SubqueryDecorrelation)], 4)
            .optimize_with_stats(bound.clone(), Some(ctx_1d))
            .map_err(|e| {
                format!(
                    "DECORRELATE FAILURE (seed={}, family={}): {e}\nSQL:\n{}",
                    query.seed,
                    query.family.as_str(),
                    query.sql
                )
            })?
    } else {
        bound.clone()
    };
    let unopt_raw = execute_logical_raw(ctx_1d, &unopt_plan);
    let expected = match &unopt_raw {
        Ok(rows) => Outcome::Rows(normalize_strict(&bound, rows.clone())),
        // All generated fallible expressions are guarded and must return rows.
        Err(code) if *code == ErrorCode::Internal || query.has_fallible_short_circuit => {
            return Err(format!(
                "UNEXPECTED UNOPTIMIZED ERROR {code:?} (seed={})\nSQL:\n{}",
                query.seed, query.sql
            ));
        }
        Err(code) => Outcome::Error(*code),
    };
    match &expected {
        Outcome::Rows(_) => stats.row_queries += 1,
        Outcome::Error(_) => stats.error_queries += 1,
    }

    // Arm 1b: compare every seed using SQL equality because grouping can canonicalize -0.
    stats.oracle_checked += 1;
    let oracle = if query.has_fallible_short_circuit {
        let guarded = transform_plan_up_infallible(bound.clone(), &mut |plan| {
            transform_plan_exprs_infallible(plan, &mut |expr| {
                transform_expr_up_infallible(expr, &mut short_circuit)
            })
        })
        .data;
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
        return Err(format!(
            "ORACLE vs UNOPTIMIZED MISMATCH (seed={}, family={})\nSQL:\n{}\nORACLE: {oracle_out:?}\nUNOPT:  {expected_sql:?}\nBOUND PLAN:\n{}",
            query.seed,
            query.family.as_str(),
            query.sql,
            bound.display_tree()
        ));
    }

    // Arm 2: Full default optimizer + Phase::Optimized verifier + idempotence check.
    let full_opt = Optimizer::new()
        .optimize_with_stats(bound.clone(), Some(ctx_1d))
        .map_err(|e| {
            format!(
                "OPTIMIZE FAILURE (seed={}, family={}): {e}\nSQL:\n{}",
                query.seed,
                query.family.as_str(),
                query.sql
            )
        })?;
    if full_opt != unopt_plan {
        stats.transformed_plans += 1;
    }
    verify_plan(&full_opt, Phase::Optimized).map_err(|e| {
        format!(
            "OPTIMIZED VERIFY FAILURE (seed={}, family={}): {e}\nSQL:\n{}\nOPT PLAN:\n{}",
            query.seed,
            query.family.as_str(),
            query.sql,
            full_opt.display_tree()
        )
    })?;
    let full_out = execute_logical(ctx_1d, &full_opt, &bound);
    if full_out != expected {
        return Err(format!(
            "FULL OPTIMIZER MISMATCH (seed={}, family={})\nSQL:\n{}\nEXPECTED (unopt): {expected:?}\nACTUAL (full):    {full_out:?}\nBOUND PLAN:\n{}\nOPT PLAN:\n{}",
            query.seed,
            query.family.as_str(),
            query.sql,
            bound.display_tree(),
            full_opt.display_tree()
        ));
    }

    // Idempotence: optimizing an already-optimized plan must pass verification and match exactly.
    let opt2 = Optimizer::new()
        .optimize_with_stats(full_opt.clone(), Some(ctx_1d))
        .map_err(|e| {
            format!(
                "IDEMPOTENCE OPTIMIZE FAILURE (seed={}, family={}): {e}\nSQL:\n{}",
                query.seed,
                query.family.as_str(),
                query.sql
            )
        })?;
    verify_plan(&opt2, Phase::Optimized).map_err(|e| {
        format!(
            "IDEMPOTENCE VERIFY FAILURE (seed={}, family={}): {e}\nSQL:\n{}\nOPT2 PLAN:\n{}",
            query.seed,
            query.family.as_str(),
            query.sql,
            opt2.display_tree()
        )
    })?;
    if opt2 != full_opt {
        stats.non_fixpoint_plans += 1;
        if GlobalContext::global()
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
        let opt2_out = execute_logical(ctx_1d, &opt2, &bound);
        if opt2_out != expected {
            return Err(format!(
                "OPTIMIZE IDEMPOTENCE MISMATCH (seed={}, family={})\nSQL:\n{}\nOPT1: {full_out:?}\nOPT2: {opt2_out:?}",
                query.seed,
                query.family.as_str(),
                query.sql
            ));
        }
    }

    // Arm 3: Seeded ablated or random-subset optimizer.
    let (subset_label, subset_opt) = build_random_subset_optimizer(query.seed, has_subquery);
    let subset_plan = subset_opt
        .optimize_with_stats(bound.clone(), Some(ctx_1d))
        .map_err(|e| {
            format!(
                "SUBSET OPTIMIZE FAILURE [{subset_label}] (seed={}, family={}): {e}\nSQL:\n{}",
                query.seed,
                query.family.as_str(),
                query.sql
            )
        })?;
    verify_plan(&subset_plan, Phase::Bound).map_err(|e| {
        format!(
            "SUBSET VERIFY FAILURE [{subset_label}] (seed={}, family={}): {e}\nSQL:\n{}\nPLAN:\n{}",
            query.seed,
            query.family.as_str(),
            query.sql,
            subset_plan.display_tree()
        )
    })?;
    let subset_out = execute_logical(ctx_1d, &subset_plan, &bound);
    if subset_out != expected {
        return Err(format!(
            "SUBSET OPTIMIZER MISMATCH [{subset_label}] (seed={}, family={})\nSQL:\n{}\nEXPECTED: {expected:?}\nACTUAL:   {subset_out:?}\nSUBSET PLAN:\n{}",
            query.seed,
            query.family.as_str(),
            query.sql,
            subset_plan.display_tree()
        ));
    }

    // Arm 4: Metamorphic SQL rewrite equivalence (on half of eligible seeds to keep CI < 5s).
    if query.seed.is_multiple_of(2)
        && let Some(meta_sql) = &query.metamorphic_sql
    {
        stats.metamorphic_checked += 1;
        let meta_bound = ctx_1d
            .fixture_query(meta_sql)
            .map_err(|e| {
                format!(
                    "METAMORPHIC BIND FAILURE (seed={}, family={}): {e:?}\nMETA SQL:\n{meta_sql}",
                    query.seed,
                    query.family.as_str()
                )
            })?
            .logical_plan()
            .clone();
        let meta_opt = Optimizer::new()
            .optimize_with_stats(meta_bound.clone(), Some(ctx_1d))
            .map_err(|e| {
                format!(
                    "METAMORPHIC OPT FAILURE (seed={}, family={}): {e}\nMETA SQL:\n{meta_sql}",
                    query.seed,
                    query.family.as_str()
                )
            })?;
        let meta_out = execute_logical(ctx_1d, &meta_opt, &bound);
        if meta_out != expected {
            return Err(format!(
                "METAMORPHIC SQL MISMATCH (seed={}, family={})\nORIG SQL:\n{}\nMETA SQL:\n{meta_sql}\nEXPECTED: {expected:?}\nMETA OUT: {meta_out:?}",
                query.seed,
                query.family.as_str(),
                query.sql
            ));
        }
    }

    // Arm 5: 4-driver parallel parity on 1/8th of seeds (batch_size = 2).
    if query.seed.is_multiple_of(8) {
        stats.multidriver_checked += 1;
        let out_4d = execute_logical(ctx_4d, &full_opt, &bound);
        if out_4d != expected {
            return Err(format!(
                "4-DRIVER PARITY MISMATCH (seed={}, family={})\nSQL:\n{}\n1D: {expected:?}\n4D: {out_4d:?}",
                query.seed,
                query.family.as_str(),
                query.sql
            ));
        }
    }

    Ok(())
}

impl FuzzStats {
    fn merge(&mut self, other: Self) {
        self.total += other.total;
        for (k, v) in other.by_family {
            *self.by_family.entry(k).or_default() += v;
        }
        self.row_queries += other.row_queries;
        self.error_queries += other.error_queries;
        self.transformed_plans += other.transformed_plans;
        self.non_fixpoint_plans += other.non_fixpoint_plans;
        self.metamorphic_checked += other.metamorphic_checked;
        self.oracle_checked += other.oracle_checked;
        self.multidriver_checked += other.multidriver_checked;
    }
}

fn run_fuzz_slice(seeds: &[u64]) -> (FuzzStats, Vec<(u64, String)>) {
    let mut ctx_1d = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    register_fixture_tables(&mut ctx_1d);
    let mut ctx_4d = SessionContext::with_config(ExecutionConfig {
        batch_size: 2,
        ..ExecutionConfig::default().with_num_drivers(4)
    });
    register_fixture_tables(&mut ctx_4d);

    let mut stats = FuzzStats::default();
    let mut failures = Vec::new();
    for &seed in seeds {
        let q = generate_query(seed);
        if let Err(msg) = check_seed(&ctx_1d, &ctx_4d, &q, &mut stats) {
            failures.push((seed, msg));
            if failures.len() >= 10 {
                break;
            }
        }
    }
    (stats, failures)
}

fn run_fuzz_batch(seed_base: u64, count: usize) {
    let all_seeds: Vec<u64> = (0..count).map(|o| seed_base + o as u64).collect();
    let workers = if count >= 16 {
        GlobalContext::current().available_parallelism().min(4)
    } else {
        1
    };

    let mut stats = FuzzStats::default();
    let mut failures: Vec<(u64, String)> = Vec::new();
    if workers <= 1 {
        let (s, f) = run_fuzz_slice(&all_seeds);
        stats.merge(s);
        failures.extend(f);
    } else {
        let chunk_size = count.div_ceil(workers);
        std::thread::scope(|scope| {
            let handles: Vec<_> = all_seeds
                .chunks(chunk_size)
                .map(|chunk| scope.spawn(move || run_fuzz_slice(chunk)))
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
        stats.total,
        failure_msgs.join("\n\n========================================\n\n")
    );
    assert_eq!(stats.total, count);
    assert_eq!(stats.oracle_checked, count);
    if count >= QueryFamily::ALL.len() {
        for fam in QueryFamily::ALL {
            assert!(
                stats.by_family.get(fam.as_str()).copied().unwrap_or(0) > 0,
                "family {} had zero coverage",
                fam.as_str()
            );
        }
    }
    assert!(
        count < 10 || stats.transformed_plans > 0,
        "expected optimizer to transform at least one plan across {count} seeds"
    );
    assert_eq!(
        stats.non_fixpoint_plans, 0,
        "expected strict 1-pass fixpoint convergence across all {count} seeds (base={seed_base})"
    );
    eprintln!(
        "sql_metamorphic_fuzzer passed: seeds={}, rows={}, errs={}, transformed={}, non_fixpoint={}, oracle={}, metamorphic={}, 4d={}, families={:?}",
        stats.total,
        stats.row_queries,
        stats.error_queries,
        stats.transformed_plans,
        stats.non_fixpoint_plans,
        stats.oracle_checked,
        stats.metamorphic_checked,
        stats.multidriver_checked,
        stats.by_family
    );
}

/// Verifies that the seeded SQL generator is deterministic, covers every query family, and the
/// strict differential comparator distinguishes `-0.0` vs `+0.0`, canonicalizes `NaN`, and
/// strictly separates `Rows` vs `Error` outcomes.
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
}

/// Fast deterministic CI gate: 300 seeds across all 9 query families (overridable via
/// `GOOSE_OPT_FUZZ_SEEDS` and `GOOSE_OPT_FUZZ_SEED_BASE`).
#[test]
fn sql_metamorphic_differential_gate() {
    let seed_base = GlobalContext::global()
        .env_var("GOOSE_OPT_FUZZ_SEED_BASE")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1);
    let count = GlobalContext::global()
        .env_var("GOOSE_OPT_FUZZ_SEEDS")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(300);
    run_fuzz_batch(seed_base, count);
}

/// Deep 2,500-seed soak test for thorough local / nightly optimizer fuzzing.
#[test]
#[ignore]
fn sql_metamorphic_differential_soak_2500() {
    run_fuzz_batch(10_000, 2_500);
}
