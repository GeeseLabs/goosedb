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

//! Three-stage RBO/CBO fixed-point query optimizer (normalization, main cost/rule rewrites, and
//! common-subplan sharing) with catalog-based cardinality, join fanout, and NDV estimation.

pub(crate) mod algebra;
pub mod cardinality;
pub mod rules;
pub mod trace;
pub mod verify;

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub mod test_utils;

use std::fmt::Write;

use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
pub use goose_ir::memo::MemoStats;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::recursion;
pub use rules::join_reorder::JoinTrace;
pub use rules::join_reorder::PricedSubset;
pub use trace::OptimizationResult;
pub use trace::OptimizerStage;
pub use trace::RuleTraceEntry;
pub use trace::TraceOptions;
pub use trace::VerifyStatus;

use crate::rules::Canonicalize;
use crate::rules::ConstantFolding;
use crate::rules::FilterMerge;
use crate::rules::JoinReorder;
use crate::rules::LimitPushdown;
use crate::rules::PredicatePushdown;
use crate::rules::ProjectionPruning;
use crate::rules::PruneGroupByKeys;
use crate::rules::RedundantElimination;
use crate::verify::Phase;
use crate::verify::RuleChecks;
use crate::verify::verify_canonical;
use crate::verify::verify_plan;

pub(crate) const SUBTREE_CANONICALIZE: u8 = 1;
pub(crate) const SUBTREE_REDUNDANT_ELIM: u8 = 2;
pub(crate) const SUBTREE_CONSTANT_FOLDING: u8 = 3;
pub(crate) const SUBTREE_JOIN_REDUCTIONS: u8 = 4;
pub(crate) const SUBTREE_PREDICATE_PUSHDOWN_INV: u8 = 5;
pub(crate) const SUBTREE_PREDICATE_PUSHDOWN_NOINV: u8 = 6;
pub(crate) const SUBTREE_EQUIV_INV: u8 = 7;
pub(crate) const SUBTREE_EXISTENTIAL_TRUE: u8 = 8;
pub(crate) const SUBTREE_EXISTENTIAL_FALSE: u8 = 9;
pub(crate) const SUBTREE_FILTER_MERGE: u8 = 10;
pub(crate) const SUBTREE_PRUNE_ALL_NORMAL: u8 = 11;
pub(crate) const SUBTREE_PRUNE_ALL_PAYLOAD: u8 = 12;
pub(crate) const SUBTREE_SHARED_CTE_FILTERS: u8 = 13;
pub(crate) const SUBTREE_FUSE_AGGREGATES: u8 = 14;
pub(crate) const SUBTREE_PRUNE_GROUP_KEYS: u8 = 15;

pub(crate) const FACT_INFALLIBLE: u8 = 1;
pub(crate) const FACT_STRUCT_INFALLIBLE: u8 = 2;
pub(crate) const FACT_EQUIV_SAFE_INV: u8 = 3;

const RULE_KEY_JOIN_REORDER: u16 = 23;

/// O(1) structural precondition check using bottom-up [`PlanFeatures`] cached on each `PlanId`.
/// Returns `false` only when the rule is guaranteed to be a no-op on the entire plan.
fn builtin_rule_can_apply(rule_name: &str, features: PlanFeatures) -> bool {
    let has_subq = features.intersects(PlanFeatures::HAS_SUBQUERY_OR_OUTER);
    if rule_name == "SubqueryDecorrelation" {
        return has_subq;
    }
    if has_subq {
        return true;
    }
    match rule_name {
        "InlineCte" | "SharedCteFilters" => features.intersects(PlanFeatures::HAS_CTE),
        "WindowTopNPushdown" | "ReorderWindows" => features.intersects(PlanFeatures::HAS_WINDOW),
        "MergeSameTableAggregates" => {
            features.contains(PlanFeatures::HAS_AGGREGATE)
                && features.contains(PlanFeatures::HAS_JOIN)
        }
        "FilterMerge" => features.intersects(PlanFeatures::HAS_FILTER),
        "LimitPushdown" => {
            features.intersects(PlanFeatures::HAS_LIMIT.union(PlanFeatures::HAS_JOIN))
        }
        "JoinReductions" | "ExistentialSelfJoin" | "IntersectInputs" | "NarrowJoinProject" => {
            features.intersects(PlanFeatures::HAS_JOIN)
        }
        "PredicatePushdown" => {
            features.intersects(PlanFeatures::HAS_FILTER.union(PlanFeatures::HAS_JOIN_CONDITION))
        }
        "GroupedMembership" | "PruneGroupByKeys" => {
            features.intersects(PlanFeatures::HAS_AGGREGATE)
        }
        "EagerDistinctPushdown" => {
            features.contains(PlanFeatures::HAS_AGGREGATE)
                && features.contains(PlanFeatures::HAS_INNER_OR_CROSS_JOIN)
        }
        _ => true,
    }
}

fn builtin_rule_cache_key(stage: OptimizerStage, rule_name: &str) -> Option<u16> {
    Some(match (stage, rule_name) {
        (_, "SubqueryDecorrelation") => 1,
        (_, "InlineCte") => 2,
        (_, "ConstantFolding") => 3,
        (_, "MergeSameTableAggregates") => 4,
        (_, "FilterMerge") => 5,
        (_, "Canonicalize") => 6,
        (_, "JoinReductions") => 7,
        (_, "EquivalencePropagation") => 8,
        (_, "PredicatePushdown") => 9,
        (_, "SharedCteFilters") => 10,
        (_, "WindowTopNPushdown") => 11,
        (_, "ProjectionPruning") => 12,
        (_, "ExistentialSelfJoin") => 13,
        (_, "LimitPushdown") => 14,
        (_, "RedundantElimination") => 15,
        (_, "GroupedMembership") => 16,
        (_, "IntersectInputs") => 17,
        (OptimizerStage::PreReorder, "CommonSubplans") => 18,
        (_, "CommonSubplans") => 19,
        (_, "FinalProjectionPruning") => 20,
        (_, "NarrowJoinProject") => 21,
        (_, "EagerDistinctPushdown") => 22,
        (_, "JoinReorder") => RULE_KEY_JOIN_REORDER,
        (_, "PruneGroupByKeys") => 24,
        (_, "ReorderWindows") => 25,
        _ => return None,
    })
}

pub trait OptimizerRule: Send + Sync {
    fn name(&self) -> &'static str;
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError>;
    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        _stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), IrError> {
        self.optimize(plan)
    }
    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        _memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), IrError> {
        self.optimize_with_stats(plan, stats)
    }
    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        _root_id: PlanId,
        stats: Option<&dyn StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        let (plan, changed) = self.optimize_with_memo(plan, stats, memo)?;
        Ok((plan, changed, None))
    }
}

struct PreRoutingState {
    initial_plan_tree: Option<String>,
    next_iteration: usize,
    checks: RuleChecks,
    memo: PlanMemo,
}

/// Topology-independent work retained while a coordinator prices and admits the query.
pub struct PreRoutingPlan {
    pub plan: LogicalPlan,
    pub trace: Option<Vec<RuleTraceEntry>>,
    state: Box<PreRoutingState>,
}

#[derive(Clone, Copy)]
struct RuleEvent<'a> {
    stage: OptimizerStage,
    iteration: usize,
    rule_name: &'static str,
    changed: bool,
    skipped: bool,
    plan: &'a LogicalPlan,
}

fn verify_status(plan: &LogicalPlan, phase: Phase, check_canonical: bool) -> VerifyStatus {
    if let Err(err) = verify_plan(plan, phase) {
        return VerifyStatus::Error(err.to_string());
    }
    if check_canonical && let Err(err) = verify_canonical(plan) {
        return VerifyStatus::Error(format!("canonical violation: {err}"));
    }
    VerifyStatus::Ok
}

fn record_entry(
    trace: &mut Vec<RuleTraceEntry>,
    event: RuleEvent<'_>,
    options: &TraceOptions,
    has_stats: bool,
) -> bool {
    let is_canon = event.rule_name == "Canonicalize" && !event.skipped;
    let verify = if options.verify_each_pass && (event.changed || is_canon) {
        verify_status(event.plan, Phase::Bound, is_canon)
    } else {
        VerifyStatus::NotRun
    };
    let verify_failed = verify.is_error();
    let needs_why_not = !event.changed
        && (options.matches_why_not(event.rule_name) || (options.all_passes && event.skipped));
    let why_not = needs_why_not
        .then(|| trace::diagnose_why_not(event.rule_name, event.plan, event.skipped, has_stats));
    let plan_tree = if event.changed {
        event.plan.display_tree()
    } else {
        String::new()
    };
    let plan_tree_with_facts = if event.changed && options.include_facts {
        trace::display_tree_with_facts(event.plan)
    } else {
        String::new()
    };
    let root_facts = if event.changed && options.include_facts {
        trace::summarize_root_facts(event.plan)
    } else {
        String::new()
    };
    trace.push(RuleTraceEntry {
        stage: event.stage,
        iteration: event.iteration,
        rule_name: event.rule_name,
        changed: event.changed,
        skipped: event.skipped,
        plan_tree,
        plan_tree_with_facts,
        root_facts,
        verify,
        why_not,
    });
    options.stop_on_verify_error && verify_failed
}

/// Staged Rule-Based & Cost-Based Optimizer with per-rule trace logging.
pub struct Optimizer {
    skipped_rule: Option<String>,
    topology: Option<JoinReorder>,
    normalize_rules: Vec<Box<dyn OptimizerRule>>,
    rules: Vec<Box<dyn OptimizerRule>>,
    max_iterations: usize,
    verify_each: bool,
}

impl Default for Optimizer {
    fn default() -> Self {
        Self::new()
    }
}

const MAX_STAGE_ROUNDS: usize = 3;

const PRE_REORDER_STRUCTURAL_RULES: &[&dyn OptimizerRule] = &[
    &rules::aggregate_membership::GroupedMembership,
    &rules::intersect_inputs::IntersectInputs,
    &rules::common_subplans::PreReorderCommonSubplans,
    &rules::cte::SharedCteFilters,
];

const PRE_REORDER_NARROW_RULES: &[&dyn OptimizerRule] = &[
    &rules::projection_pruning::FinalProjectionPruning,
    &RedundantElimination,
];

const POST_REORDER_RULES: &[&dyn OptimizerRule] = &[
    &PredicatePushdown,
    &rules::join_reductions::JoinReductions,
    &rules::existential::ExistentialSelfJoin,
    &PredicatePushdown,
];

const POST_LAYOUT_CTE_RULES: &[&dyn OptimizerRule] = &[
    &rules::common_subplans::CommonSubplans,
    &rules::cte::SharedCteFilters,
];

const POST_LAYOUT_NARROW_RULES: &[&dyn OptimizerRule] = &[
    &rules::projection_pruning::FinalProjectionPruning,
    &RedundantElimination,
];

const POST_LAYOUT_NARROW_JOIN_PROJECT: &[&dyn OptimizerRule] =
    &[&rules::narrow_join_project::NarrowJoinProject];

const POST_LAYOUT_EAGER_DISTINCT: &[&dyn OptimizerRule] =
    &[&rules::eager_distinct::EagerDistinctPushdown];

const NARROW_FOLLOWUP_PROBE: &[&dyn OptimizerRule] = &[
    &rules::EquivalencePropagation,
    &rules::existential::ExistentialSelfJoin,
];

impl Optimizer {
    pub fn new() -> Self {
        Self::for_worker_pool(1, 0)
    }

    pub fn for_worker_pool(workers: usize, broadcast_threshold: u64) -> Self {
        Self {
            skipped_rule: None,
            topology: Some(JoinReorder {
                workers,
                broadcast_threshold,
            }),
            // Stage 1: Decorrelate subqueries and inline single-use and repeatable scan CTEs before
            // RBO/CBO.
            normalize_rules: vec![
                Box::new(rules::SubqueryDecorrelation),
                Box::new(rules::InlineCte),
            ],
            // Stage 2: Main RBO/CBO fixed-point without CommonSubplans CTE barriers.
            rules: vec![
                Box::new(rules::SubqueryDecorrelation),
                Box::new(rules::InlineCte),
                Box::new(ConstantFolding),
                Box::new(rules::fuse_aggregates::MergeSameTableAggregates),
                Box::new(FilterMerge),
                Box::new(Canonicalize),
                Box::new(rules::join_reductions::JoinReductions),
                Box::new(rules::EquivalencePropagation),
                Box::new(PredicatePushdown),
                Box::new(rules::cte::SharedCteFilters),
                Box::new(rules::WindowTopNPushdown),
                Box::new(rules::ReorderWindows),
                Box::new(ProjectionPruning),
                Box::new(rules::existential::ExistentialSelfJoin),
                Box::new(LimitPushdown),
                Box::new(PruneGroupByKeys),
                Box::new(RedundantElimination),
            ],
            max_iterations: 8,
            verify_each: cfg!(debug_assertions),
        }
    }

    pub fn with_rules(rules: Vec<Box<dyn OptimizerRule>>, max_iterations: usize) -> Self {
        Self {
            skipped_rule: None,
            topology: None,
            normalize_rules: Vec::new(),
            rules,
            max_iterations,
            verify_each: cfg!(debug_assertions),
        }
    }

    pub fn max_iterations(&self) -> usize {
        self.max_iterations
    }

    /// Returns the deduplicated names of every rule registered in this optimizer
    /// across all stages, in first-registration order.
    pub fn registered_rule_names(&self) -> Vec<&'static str> {
        let mut names = Vec::new();
        let mut push = |name: &'static str| {
            if !names.contains(&name) {
                names.push(name);
            }
        };
        for rule in &self.normalize_rules {
            push(rule.name());
        }
        for rule in &self.rules {
            push(rule.name());
        }
        if self.topology.is_some() {
            for rule in PRE_REORDER_STRUCTURAL_RULES {
                push(rule.name());
            }
            for rule in PRE_REORDER_NARROW_RULES {
                push(rule.name());
            }
            push(JoinReorder::NAME);
            for rule in POST_LAYOUT_CTE_RULES {
                push(rule.name());
            }
            for rule in POST_LAYOUT_NARROW_RULES {
                push(rule.name());
            }
            for rule in POST_LAYOUT_NARROW_JOIN_PROJECT {
                push(rule.name());
            }
            for rule in POST_LAYOUT_EAGER_DISTINCT {
                push(rule.name());
            }
        }
        names
    }

    /// Enable or disable per-pass verification (`-verify-each`) across every
    /// changing pass and canonical verification after [`Canonicalize`].
    /// Defaults to `true` in debug/test builds and `false` in release builds.
    pub fn with_verify_each(mut self, enabled: bool) -> Self {
        self.verify_each = enabled;
        self
    }

    /// Returns whether per-pass verification (`-verify-each`) is active.
    pub fn verify_each(&self) -> bool {
        self.verify_each
    }

    /// Omit one named rewrite in every stage while preserving the other rules and topology.
    pub fn without_rule(mut self, name: impl Into<String>) -> Self {
        self.skipped_rule = Some(name.into());
        self
    }

    fn is_skipped(&self, rule_name: &str) -> bool {
        self.skipped_rule
            .as_deref()
            .is_some_and(|skipped| skipped.eq_ignore_ascii_case(rule_name))
    }

    fn has_active_canonicalize(&self) -> bool {
        self.rules.iter().any(|r| r.name() == "Canonicalize") && !self.is_skipped("Canonicalize")
    }

    pub fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan, IrError> {
        self.optimize_with_stats(plan, None)
    }

    pub fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<LogicalPlan, IrError> {
        self.optimize_with_stats_and_memo(plan, stats)
            .map(|(plan, _)| plan)
    }

    /// Optimize `plan` using an isolated per-query [`PlanMemo`] and return the memo hit/miss
    /// counters alongside the optimized plan.
    pub fn optimize_with_stats_and_memo(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, MemoStats), IrError> {
        let (plan, memo) = self.optimize_with_stats_returning_memo(plan, stats)?;
        Ok((plan, memo.stats()))
    }

    /// Optimize `plan` and return the populated [`PlanMemo`] so downstream physical planning
    /// can reuse interned `PlanId`s and cached `LogicalProperties` directly.
    pub fn optimize_with_stats_returning_memo(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, PlanMemo), IrError> {
        let checks = RuleChecks::for_input_with_mode(&plan, self.verify_each);
        let mut memo = PlanMemo::new();
        let mut noop = |_: RuleEvent<'_>| -> bool { false };
        let (plan, current_id, next_iteration, _) =
            self.normalize_with_checks(plan, &checks, stats, &mut memo, &mut noop)?;
        let (plan, _) = self.finish(
            plan,
            current_id,
            self.topology,
            stats,
            (next_iteration, &checks),
            None,
            &mut memo,
            &mut noop,
        )?;
        Ok((plan, memo))
    }

    pub fn optimize_with_trace(&self, plan: LogicalPlan) -> Result<OptimizationResult, IrError> {
        self.optimize_with_trace_and_stats(plan, None)
    }

    pub fn optimize_with_trace_and_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<OptimizationResult, IrError> {
        self.optimize_with_trace_options(plan, stats, &TraceOptions::default())
    }

    /// Runs the optimizer with explicit [`TraceOptions`] controlling algebraic fact annotations,
    /// per-pass verification, unchanged-pass visibility, and `why-not` diagnostics.
    pub fn optimize_with_trace_options(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        options: &TraceOptions,
    ) -> Result<OptimizationResult, IrError> {
        let initial_plan_tree = plan.display_tree();
        let initial_plan_tree_with_facts = if options.include_facts {
            trace::display_tree_with_facts(&plan)
        } else {
            String::new()
        };
        let initial_verify = if options.verify_each_pass {
            verify_status(&plan, Phase::Bound, false)
        } else {
            VerifyStatus::NotRun
        };
        let mut trace = Vec::new();
        let join_trace = std::cell::RefCell::new(JoinTrace::default());
        let has_stats = stats.is_some();
        let mut observe =
            |event: RuleEvent<'_>| -> bool { record_entry(&mut trace, event, options, has_stats) };
        // When diagnostic per-pass verification is enabled, record failures into the trace
        // instead of discarding earlier passes via `RuleChecks` early-bail.
        let checks = if options.verify_each_pass {
            RuleChecks::disabled()
        } else {
            RuleChecks::for_input_with_mode(&plan, self.verify_each)
        };
        let mut memo = PlanMemo::new();
        let (plan, current_id, iteration, halted) =
            self.normalize_with_checks(plan, &checks, stats, &mut memo, &mut observe)?;
        let (plan, halted) = if halted {
            (plan, true)
        } else {
            self.finish(
                plan,
                current_id,
                self.topology,
                stats,
                (iteration, &checks),
                Some(&join_trace),
                &mut memo,
                &mut observe,
            )?
        };
        let final_plan_tree = plan.display_tree();
        let final_plan_tree_with_facts = if options.include_facts {
            trace::display_tree_with_facts(&plan)
        } else {
            String::new()
        };
        let final_verify = if options.verify_each_pass {
            if halted {
                VerifyStatus::NotRun
            } else {
                let phase = if self.topology.is_some() && self.skipped_rule.is_none() {
                    Phase::Optimized
                } else {
                    Phase::Bound
                };
                let check_canonical = phase == Phase::Optimized && self.has_active_canonicalize();
                verify_status(&plan, phase, check_canonical)
            }
        } else {
            VerifyStatus::NotRun
        };
        let join_trace = join_trace.into_inner();
        Ok(OptimizationResult {
            plan,
            initial_plan_tree,
            initial_plan_tree_with_facts,
            initial_verify,
            final_plan_tree,
            final_plan_tree_with_facts,
            final_verify,
            trace,
            join_trace: join_trace.text,
            join_subsets: join_trace.subsets,
            join_scan_components: join_trace.scan_components,
            memo,
        })
    }

    pub fn optimize_pre_routing(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        trace_enabled: bool,
    ) -> Result<PreRoutingPlan, IrError> {
        let initial_plan_tree = trace_enabled.then(|| plan.display_tree());
        let mut trace = trace_enabled.then(Vec::new);
        let options = TraceOptions::default();
        let has_stats = stats.is_some();
        let checks = RuleChecks::for_input_with_mode(&plan, self.verify_each);
        let mut memo = PlanMemo::new();
        let (plan, _, next_iteration, _) =
            self.normalize_with_checks(plan, &checks, stats, &mut memo, &mut |event| {
                if let Some(trace) = &mut trace {
                    record_entry(trace, event, &options, has_stats);
                }
                false
            })?;
        Ok(PreRoutingPlan {
            plan,
            trace,
            state: Box::new(PreRoutingState {
                initial_plan_tree,
                next_iteration,
                checks,
                memo,
            }),
        })
    }

    /// Complete the optimizer exactly once after the worker topology is known.
    pub fn finalize_for_topology(
        &self,
        prepared: PreRoutingPlan,
        workers: usize,
        broadcast_threshold: u64,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<OptimizationResult, IrError> {
        let PreRoutingPlan {
            plan,
            mut trace,
            state,
        } = prepared;
        let PreRoutingState {
            initial_plan_tree,
            next_iteration,
            checks,
            mut memo,
        } = *state;
        // Stats provider or worker topology may differ across pre-routing -> finalize;
        // retain structural interning, schemas, and proven logical properties only.
        memo.clear_stats_and_rule_fixpoints();
        let current_id = memo.intern(&plan);
        let pool = self.topology.map(|_| JoinReorder {
            workers,
            broadcast_threshold,
        });
        let join_trace = trace
            .as_ref()
            .map(|_| std::cell::RefCell::new(JoinTrace::default()));
        let options = TraceOptions::default();
        let has_stats = stats.is_some();
        let (plan, _) = self.finish(
            plan,
            current_id,
            pool,
            stats,
            (next_iteration, &checks),
            join_trace.as_ref(),
            &mut memo,
            &mut |event| {
                if let Some(trace) = &mut trace {
                    record_entry(trace, event, &options, has_stats);
                }
                false
            },
        )?;
        let final_plan_tree = if trace.is_some() {
            plan.display_tree()
        } else {
            String::new()
        };
        let join_trace = join_trace
            .map(std::cell::RefCell::into_inner)
            .unwrap_or_default();
        Ok(OptimizationResult {
            plan,
            initial_plan_tree: initial_plan_tree.unwrap_or_default(),
            initial_plan_tree_with_facts: String::new(),
            initial_verify: VerifyStatus::NotRun,
            final_plan_tree,
            final_plan_tree_with_facts: String::new(),
            final_verify: VerifyStatus::NotRun,
            trace: trace.unwrap_or_default(),
            join_trace: join_trace.text,
            join_subsets: join_trace.subsets,
            join_scan_components: join_trace.scan_components,
            memo,
        })
    }

    /// Run the standard optimizer and borrow the plan after each rule, including
    /// unchanged applications. Observers can inspect structured plans without
    /// cloning them or parsing EXPLAIN text.
    pub fn optimize_with_observer(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        mut observe: impl FnMut(usize, &'static str, bool, &LogicalPlan),
    ) -> Result<LogicalPlan, IrError> {
        let checks = RuleChecks::for_input_with_mode(&plan, self.verify_each);
        let mut memo = PlanMemo::new();
        let mut forward = |event: RuleEvent<'_>| -> bool {
            if !event.skipped {
                observe(event.iteration, event.rule_name, event.changed, event.plan);
            }
            false
        };
        let (plan, current_id, next_iteration, _) =
            self.normalize_with_checks(plan, &checks, stats, &mut memo, &mut forward)?;
        self.finish(
            plan,
            current_id,
            self.topology,
            stats,
            (next_iteration, &checks),
            None,
            &mut memo,
            &mut forward,
        )
        .map(|(plan, _)| plan)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Internal stage driver threads current PlanId and PlanMemo across rule passes"
    )]
    fn apply_rules(
        &self,
        mut plan: LogicalPlan,
        current_id: &mut PlanId,
        rules: &[&dyn OptimizerRule],
        stage: OptimizerStage,
        (iteration, checks): (usize, &RuleChecks),
        stats: Option<&dyn StatisticsProvider>,
        memo: &mut PlanMemo,
        observe: &mut impl FnMut(RuleEvent<'_>) -> bool,
    ) -> Result<(LogicalPlan, bool, bool, bool), IrError> {
        let mut any_changed = false;
        let mut structural_changed = false;
        for &rule in rules {
            if self.is_skipped(rule.name()) {
                let halt = observe(RuleEvent {
                    stage,
                    iteration,
                    rule_name: rule.name(),
                    changed: false,
                    skipped: true,
                    plan: &plan,
                });
                if halt {
                    return Ok((plan, any_changed, structural_changed, true));
                }
                continue;
            }
            let rule_key = builtin_rule_cache_key(stage, rule.name());
            if let Some(key) = rule_key
                && (memo.is_rule_fixed(*current_id, key)
                    || !builtin_rule_can_apply(rule.name(), memo.features_of(*current_id)))
            {
                memo.record_rule_fixpoint_skip();
                let halt = observe(RuleEvent {
                    stage,
                    iteration,
                    rule_name: rule.name(),
                    changed: false,
                    skipped: false,
                    plan: &plan,
                });
                if halt {
                    return Ok((plan, any_changed, structural_changed, true));
                }
                continue;
            }
            let before = checks.before(&plan);
            let (next_plan, changed, next_id) =
                rule.optimize_with_memo_id(plan, *current_id, stats, memo)?;
            checks.after(rule.name(), before, &next_plan, changed)?;
            if changed {
                *current_id = next_id.unwrap_or_else(|| memo.intern(&next_plan));
                if rule.name() != "Canonicalize" {
                    structural_changed = true;
                }
            } else if let Some(key) = rule_key {
                memo.mark_rule_fixed(*current_id, key);
            }
            let halt = observe(RuleEvent {
                stage,
                iteration,
                rule_name: rule.name(),
                changed,
                skipped: false,
                plan: &next_plan,
            });
            plan = next_plan;
            any_changed |= changed;
            if halt {
                return Ok((plan, any_changed, structural_changed, true));
            }
        }
        Ok((plan, any_changed, structural_changed, false))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Internal fixpoint loop threads PlanId and PlanMemo across iterations"
    )]
    fn run_main_fixpoint(
        &self,
        mut plan: LogicalPlan,
        current_id: &mut PlanId,
        checks: &RuleChecks,
        stats: Option<&dyn StatisticsProvider>,
        start_iter: usize,
        memo: &mut PlanMemo,
        observe: &mut impl FnMut(RuleEvent<'_>) -> bool,
    ) -> Result<(LogicalPlan, bool, usize, bool), IrError> {
        let main: Vec<_> = self.rules.iter().map(|r| r.as_ref()).collect();
        let mut next_iter = start_iter;
        let mut structural_changed = false;
        for offset in 0..self.max_iterations {
            let iteration = start_iter + offset;
            next_iter = iteration + 1;
            let (next_plan, any_changed, iter_structural, halted) = self.apply_rules(
                plan,
                current_id,
                &main,
                OptimizerStage::Main,
                (iteration, checks),
                stats,
                memo,
                observe,
            )?;
            plan = next_plan;
            structural_changed |= iter_structural;
            if halted {
                return Ok((plan, structural_changed, next_iter, true));
            }
            if !any_changed {
                break;
            }
        }
        Ok((plan, structural_changed, next_iter, false))
    }

    /// Runs `rewrite` on the query and on each branch of its recursive CTEs as separate plans, so
    /// no rule moves work across an iteration boundary.
    fn rewrite_recursive_branches<T>(
        &self,
        plan: LogicalPlan,
        memo: &mut PlanMemo,
        mut rewrite: impl FnMut(
            LogicalPlan,
            &RuleChecks,
            &mut PlanMemo,
        ) -> Result<(LogicalPlan, T), IrError>,
    ) -> Result<(LogicalPlan, PlanId, T), IrError> {
        let (body, mut recursive) = recursion::detach(plan);
        let mut run = |plan: LogicalPlan, memo: &mut PlanMemo| {
            let checks = RuleChecks::for_input_with_mode(&plan, self.verify_each);
            rewrite(plan, &checks, memo)
        };
        for cte in &mut recursive {
            for branch in [&mut cte.base, &mut cte.step] {
                *branch = run(branch.take(), memo)?.0;
            }
        }
        let (body, outcome) = run(body, memo)?;
        let plan = recursion::attach(body, recursive);
        let id = memo.intern(&plan);
        Ok((plan, id, outcome))
    }

    fn normalize_with_checks(
        &self,
        mut plan: LogicalPlan,
        checks: &RuleChecks,
        stats: Option<&dyn StatisticsProvider>,
        memo: &mut PlanMemo,
        observe: &mut impl FnMut(RuleEvent<'_>) -> bool,
    ) -> Result<(LogicalPlan, PlanId, usize, bool), IrError> {
        if recursion::has_recursive_cte(&plan) {
            let (plan, id, (iterations, halted)) =
                self.rewrite_recursive_branches(plan, memo, |plan, checks, memo| {
                    let (plan, _, iterations, halted) =
                        self.normalize_with_checks(plan, checks, stats, memo, observe)?;
                    Ok((plan, (iterations, halted)))
                })?;
            return Ok((plan, id, iterations, halted));
        }
        let mut current_id = memo.intern(&plan);
        // Stage 1: budgeted fixpoint for decorrelation and CTE inlining.
        if !self.normalize_rules.is_empty() {
            let norm: Vec<_> = self.normalize_rules.iter().map(|r| r.as_ref()).collect();
            let norm_budget = self.max_iterations.max(1);
            for iteration in 0..norm_budget {
                let (next, any_changed, _, halted) = self.apply_rules(
                    plan,
                    &mut current_id,
                    &norm,
                    OptimizerStage::Normalize,
                    (iteration, checks),
                    stats,
                    memo,
                    observe,
                )?;
                plan = next;
                if halted {
                    return Ok((plan, current_id, 0, true));
                }
                if !any_changed {
                    break;
                }
            }
        }
        // Stage 2 + 3: budgeted fixpoint across Main and structural PreReorder rules so
        // pre-reorder rewrites (e.g. GroupedMembership, IntersectInputs, SharedCteFilters)
        // immediately expose follow-up Main simplifications before JoinReorder.
        let mut next_iter = 0usize;
        let max_rounds = if self.topology.is_some() && self.max_iterations > 0 {
            MAX_STAGE_ROUNDS
        } else {
            1
        };
        for round in 0..max_rounds {
            let (next, _, iter_after, halted) = self.run_main_fixpoint(
                plan,
                &mut current_id,
                checks,
                stats,
                next_iter,
                memo,
                observe,
            )?;
            plan = next;
            next_iter = iter_after;
            if halted {
                return Ok((plan, current_id, next_iter, true));
            }
            if self.topology.is_none() {
                break;
            }
            let (next, pre_changed, _, halted) = self.apply_rules(
                plan,
                &mut current_id,
                PRE_REORDER_STRUCTURAL_RULES,
                OptimizerStage::PreReorder,
                (next_iter, checks),
                stats,
                memo,
                observe,
            )?;
            plan = next;
            if halted {
                return Ok((plan, current_id, next_iter, true));
            }
            if !pre_changed || round + 1 == max_rounds {
                break;
            }
        }
        // Admission and execution must see the same materialized scans and projected widths,
        // including non-join common subplans and grouped membership.
        // Defer inner-join CTE lifting until after JoinReorder so SQL FROM order cannot
        // freeze an unselective fact-dimension prefix across selective dimensions.
        if self.topology.is_some() {
            let (next, pre_narrow_changed, _, halted) = self.apply_rules(
                plan,
                &mut current_id,
                PRE_REORDER_NARROW_RULES,
                OptimizerStage::PreReorder,
                (next_iter, checks),
                stats,
                memo,
                observe,
            )?;
            plan = next;
            if halted {
                return Ok((plan, current_id, next_iter, true));
            }
            if pre_narrow_changed {
                let mut need_main = self.skipped_rule.is_some();
                if !need_main {
                    let (next, probe_changed, _, halted) = self.apply_rules(
                        plan,
                        &mut current_id,
                        NARROW_FOLLOWUP_PROBE,
                        OptimizerStage::Main,
                        (next_iter, checks),
                        stats,
                        memo,
                        observe,
                    )?;
                    plan = next;
                    next_iter += 1;
                    if halted {
                        return Ok((plan, current_id, next_iter, true));
                    }
                    need_main = probe_changed;
                }
                if need_main {
                    let (next, _, iter_after, halted) = self.run_main_fixpoint(
                        plan,
                        &mut current_id,
                        checks,
                        stats,
                        next_iter,
                        memo,
                        observe,
                    )?;
                    plan = next;
                    next_iter = iter_after;
                    if halted {
                        return Ok((plan, current_id, next_iter, true));
                    }
                }
            }
        }
        Ok((plan, current_id, next_iter, false))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Internal post-routing driver threads PlanId and PlanMemo across reorder/layout rounds"
    )]
    fn finish(
        &self,
        mut plan: LogicalPlan,
        mut current_id: PlanId,
        pool: Option<JoinReorder>,
        stats: Option<&dyn StatisticsProvider>,
        (mut next_iter, checks): (usize, &RuleChecks),
        join_trace: Option<&std::cell::RefCell<JoinTrace>>,
        memo: &mut PlanMemo,
        observe: &mut impl FnMut(RuleEvent<'_>) -> bool,
    ) -> Result<(LogicalPlan, bool), IrError> {
        if recursion::has_recursive_cte(&plan) {
            let (plan, _, halted) =
                self.rewrite_recursive_branches(plan, memo, |plan, checks, memo| {
                    let id = memo.intern(&plan);
                    let progress = (next_iter, checks);
                    self.finish(plan, id, pool, stats, progress, join_trace, memo, observe)
                })?;
            return Ok((plan, halted));
        }
        if let (Some(trace), Some(stats)) = (join_trace, stats) {
            for table in plan.referenced_tables() {
                for reason in stats.ignored_statistics(&table) {
                    writeln!(
                        trace.borrow_mut().text,
                        "statistics table={table} ignored={reason}"
                    )
                    .unwrap();
                }
            }
        }
        if let Some(rule) = pool {
            let max_rounds = if self.max_iterations == 0 {
                1
            } else {
                MAX_STAGE_ROUNDS
            };
            for round in 0..max_rounds {
                let round_start_id = (round > 0).then_some(current_id);
                let mut needs_another_round = false;
                if self.is_skipped(JoinReorder::NAME) {
                    if round == 0 {
                        let halt = observe(RuleEvent {
                            stage: OptimizerStage::JoinReorder,
                            iteration: next_iter,
                            rule_name: JoinReorder::NAME,
                            changed: false,
                            skipped: true,
                            plan: &plan,
                        });
                        if halt {
                            return Ok((plan, true));
                        }
                    }
                } else if join_trace.is_none()
                    && (memo.is_rule_fixed(current_id, RULE_KEY_JOIN_REORDER)
                        || !memo
                            .features_of(current_id)
                            .intersects(PlanFeatures::HAS_JOIN))
                {
                    memo.record_rule_fixpoint_skip();
                    let halt = observe(RuleEvent {
                        stage: OptimizerStage::JoinReorder,
                        iteration: next_iter,
                        rule_name: JoinReorder::NAME,
                        changed: false,
                        skipped: false,
                        plan: &plan,
                    });
                    if halt {
                        return Ok((plan, true));
                    }
                } else {
                    if round > 0
                        && let Some(trace) = join_trace
                    {
                        let mut guard = trace.borrow_mut();
                        guard.subsets.clear();
                        guard.scan_components.clear();
                    }
                    let before = checks.before(&plan);
                    let (next, changed, out_id) =
                        rule.search_with_memo_id(plan, Some(current_id), stats, join_trace, memo)?;
                    checks.after(JoinReorder::NAME, before, &next, changed)?;
                    if changed {
                        current_id = out_id.unwrap_or_else(|| memo.intern(&next));
                    } else {
                        memo.mark_rule_fixed(current_id, RULE_KEY_JOIN_REORDER);
                    }
                    let halt = observe(RuleEvent {
                        stage: OptimizerStage::JoinReorder,
                        iteration: next_iter,
                        rule_name: JoinReorder::NAME,
                        changed,
                        skipped: false,
                        plan: &next,
                    });
                    plan = next;
                    if halt {
                        return Ok((plan, true));
                    }
                    // Reordering exposes new join inputs for predicate, membership, and
                    // existential placement. Revisit those rules and fold any new constants
                    // or canonical forms before layout rules run.
                    if changed {
                        next_iter += 1;
                        let (next, post_reorder_changed, _, halted) = self.apply_rules(
                            plan,
                            &mut current_id,
                            POST_REORDER_RULES,
                            OptimizerStage::PostReorder,
                            (next_iter, checks),
                            stats,
                            memo,
                            observe,
                        )?;
                        plan = next;
                        if halted {
                            return Ok((plan, true));
                        }
                        if post_reorder_changed {
                            let (next, _, iter_after, halted) = self.run_main_fixpoint(
                                plan,
                                &mut current_id,
                                checks,
                                stats,
                                next_iter,
                                memo,
                                observe,
                            )?;
                            plan = next;
                            next_iter = iter_after;
                            if halted {
                                return Ok((plan, true));
                            }
                            needs_another_round = true;
                        }
                    }
                }
                // Lift shared inner-join subplans and apply post-layout payload/distinct
                // rules after JoinReorder has placed selective dimensions at the bottom
                // of each branch.
                let layout_iter = next_iter + 1;
                let (next, cte_changed, _, halted) = self.apply_rules(
                    plan,
                    &mut current_id,
                    POST_LAYOUT_CTE_RULES,
                    OptimizerStage::PostLayout,
                    (layout_iter, checks),
                    stats,
                    memo,
                    observe,
                )?;
                plan = next;
                if halted {
                    return Ok((plan, true));
                }
                let (next, narrow_prune_changed, _, halted) = self.apply_rules(
                    plan,
                    &mut current_id,
                    POST_LAYOUT_NARROW_RULES,
                    OptimizerStage::PostLayout,
                    (layout_iter, checks),
                    stats,
                    memo,
                    observe,
                )?;
                plan = next;
                if halted {
                    return Ok((plan, true));
                }
                let (next, narrow_changed, _, halted) = self.apply_rules(
                    plan,
                    &mut current_id,
                    POST_LAYOUT_NARROW_JOIN_PROJECT,
                    OptimizerStage::PostLayout,
                    (layout_iter, checks),
                    stats,
                    memo,
                    observe,
                )?;
                plan = next;
                if halted {
                    return Ok((plan, true));
                }
                if narrow_changed {
                    let (next, _, _, halted) = self.apply_rules(
                        plan,
                        &mut current_id,
                        POST_LAYOUT_NARROW_RULES,
                        OptimizerStage::PostLayout,
                        (layout_iter, checks),
                        stats,
                        memo,
                        observe,
                    )?;
                    plan = next;
                    if halted {
                        return Ok((plan, true));
                    }
                    let (next, _, _, halted) = self.apply_rules(
                        plan,
                        &mut current_id,
                        POST_LAYOUT_NARROW_JOIN_PROJECT,
                        OptimizerStage::PostLayout,
                        (layout_iter, checks),
                        stats,
                        memo,
                        observe,
                    )?;
                    plan = next;
                    if halted {
                        return Ok((plan, true));
                    }
                }
                let (next, eager_changed, _, halted) = self.apply_rules(
                    plan,
                    &mut current_id,
                    POST_LAYOUT_EAGER_DISTINCT,
                    OptimizerStage::PostLayout,
                    (layout_iter, checks),
                    stats,
                    memo,
                    observe,
                )?;
                plan = next;
                if halted {
                    return Ok((plan, true));
                }
                let layout_structural = cte_changed || narrow_changed || eager_changed;
                let mut need_post_main =
                    layout_structural || (narrow_prune_changed && self.skipped_rule.is_some());
                let mut probe_changed = false;
                if !need_post_main && narrow_prune_changed {
                    let (next, changed, _, halted) = self.apply_rules(
                        plan,
                        &mut current_id,
                        NARROW_FOLLOWUP_PROBE,
                        OptimizerStage::Main,
                        (layout_iter, checks),
                        stats,
                        memo,
                        observe,
                    )?;
                    plan = next;
                    if halted {
                        return Ok((plan, true));
                    }
                    probe_changed = changed;
                    need_post_main = changed;
                }
                if need_post_main {
                    let (next, main_changed, iter_after, halted) = self.run_main_fixpoint(
                        plan,
                        &mut current_id,
                        checks,
                        stats,
                        layout_iter + usize::from(probe_changed),
                        memo,
                        observe,
                    )?;
                    plan = next;
                    next_iter = iter_after;
                    if halted {
                        return Ok((plan, true));
                    }
                    if layout_structural || main_changed || probe_changed {
                        let (next, _, _, halted) = self.apply_rules(
                            plan,
                            &mut current_id,
                            POST_LAYOUT_NARROW_RULES,
                            OptimizerStage::PostLayout,
                            (next_iter, checks),
                            stats,
                            memo,
                            observe,
                        )?;
                        plan = next;
                        if halted {
                            return Ok((plan, true));
                        }
                    }
                    if eager_changed || cte_changed || main_changed || probe_changed {
                        needs_another_round = true;
                    }
                } else {
                    next_iter = layout_iter;
                }
                if !needs_another_round || round_start_id == Some(current_id) {
                    break;
                }
            }
            if self.has_active_canonicalize() {
                let (next, _, _, halted) = self.apply_rules(
                    plan,
                    &mut current_id,
                    &[&Canonicalize],
                    OptimizerStage::PostLayout,
                    (next_iter, checks),
                    stats,
                    memo,
                    observe,
                )?;
                plan = next;
                if halted {
                    return Ok((plan, true));
                }
            }
        }
        // Only the complete pipeline promises a plan that physical planning accepts.
        if pool.is_some() && self.skipped_rule.is_none() {
            checks.output(&plan, self.has_active_canonicalize())?;
        }
        Ok((plan, false))
    }
}
