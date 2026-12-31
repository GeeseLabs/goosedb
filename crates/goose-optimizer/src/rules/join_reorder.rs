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

pub(crate) mod cost;
pub(crate) mod equivalent;
pub(crate) mod graph;
pub(crate) mod hypergraph;
pub(crate) mod idp;
pub(crate) mod partitioned;
pub(crate) mod search;

use std::collections::HashMap;
use std::sync::OnceLock;

pub use cost::JoinCostModel;
pub use cost::JoinTrace;
pub use cost::PricedSubset;
use cost::SubsetPricingInput;
pub(crate) use cost::join_domain;
#[cfg(feature = "test-utils")]
pub(crate) use cost::join_plan_cost;
#[cfg(feature = "test-utils")]
pub(crate) use cost::join_step_work;
use cost::price_join_pairs;
use cost::price_subset_mask_rows;
#[cfg(feature = "test-utils")]
pub(crate) use cost::price_subsets;
use cost::price_subsets_with_residuals;
#[cfg(feature = "test-utils")]
pub(crate) use cost::single_key_factor;
#[cfg(feature = "test-utils")]
pub(crate) use cost::subset_estimates;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;
use goose_ir::map_plan_children;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::expr_supports_numeric_bound;
use goose_ir::stats::Estimate;
use goose_ir::stats::RowEstimate;
use goose_ir::stats::cardinality::estimate_with_evidence;
use goose_ir::stats::cardinality::source_column;
use graph::VisitedLeaves;
#[cfg(feature = "test-utils")]
pub(crate) use graph::components;
#[cfg(feature = "test-utils")]
pub(crate) use graph::select_bridges;
use graph::trivial_project_map;
use search::admission_leaf;
#[cfg(feature = "test-utils")]
pub(crate) use search::best_connected_tree;
use search::connected_splits;
pub(crate) use search::greedy_tree;
use search::reorder_component;

use crate::OptimizerRule;
use crate::support::bindings::column_id;

/// Chosen distributed exchange strategy for one join step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExchangeStrategy {
    Repartition,
    BroadcastRight,
    BroadcastLeft,
}

/// Enumerates connected inner-join trees and restores the original output schema.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct JoinReorder {
    pub workers: usize,
    pub broadcast_threshold: u64,
}

impl JoinReorder {
    /// Unified distributed exchange cost decision shared by exact DP, hypergraph DP,
    /// and IDP join enumeration under the `goose_ir::stats` exchange cost contract.
    pub(crate) fn choose_exchange(
        self,
        left_bytes: u64,
        right_bytes: u64,
        left_aligned: bool,
        right_aligned: bool,
        allow_left_broadcast: bool,
        prefer_broadcast_on_tie: bool,
    ) -> (ExchangeStrategy, u64) {
        let repart_in = (if left_aligned { 0 } else { left_bytes })
            .saturating_add(if right_aligned { 0 } else { right_bytes });
        let repart = goose_ir::stats::repartition_exchange_cost(
            repart_in,
            self.broadcast_threshold,
            self.workers,
        );
        let right_bcast = goose_ir::stats::broadcast_exchange_cost(
            right_bytes,
            left_bytes,
            Some(repart),
            self.broadcast_threshold,
            self.workers,
        );
        let left_bcast = allow_left_broadcast
            .then(|| {
                goose_ir::stats::broadcast_exchange_cost(
                    left_bytes,
                    right_bytes,
                    Some(repart),
                    self.broadcast_threshold,
                    self.workers,
                )
            })
            .flatten();
        let beats = |cand: u64, best: u64| {
            if prefer_broadcast_on_tie {
                cand <= best
            } else {
                cand < best
            }
        };
        let mut strategy = ExchangeStrategy::Repartition;
        let mut cost = repart;
        if let Some(rb) = right_bcast
            && beats(rb, cost)
        {
            strategy = ExchangeStrategy::BroadcastRight;
            cost = rb;
        }
        if let Some(lb) = left_bcast
            && if strategy == ExchangeStrategy::BroadcastRight {
                lb < cost
            } else {
                beats(lb, cost)
            }
        {
            strategy = ExchangeStrategy::BroadcastLeft;
            cost = lb;
        }
        (strategy, cost)
    }
}
pub(crate) mod types {
    use std::collections::HashSet;

    use goose_ir::ColumnId;
    use goose_ir::Expr;
    use goose_ir::LogicalPlan;
    use goose_ir::StatisticsProvider;
    use goose_ir::memo::PlanMemo;
    use goose_ir::memo::ScopeId;
    use goose_ir::stats::CardinalityEstimate;
    use goose_ir::stats::Estimate;
    use goose_ir::stats::cardinality::JoinEstimate;

    use crate::rules::join_reorder::JoinReorder;
    use crate::rules::join_reorder::JoinTrace;

    #[derive(Clone, Copy)]
    pub struct Context<'a> {
        pub stats: Option<&'a dyn StatisticsProvider>,
        pub pool: JoinReorder,
        pub admission: bool,
        pub trace: Option<&'a std::cell::RefCell<JoinTrace>>,
        pub memo: Option<&'a std::cell::RefCell<&'a mut PlanMemo>>,
        pub scope: ScopeId,
    }

    #[derive(Clone)]
    pub struct EquiEdge {
        pub left_leaf: usize,
        pub right_leaf: usize,
        pub left_expr: Expr,
        pub right_expr: Expr,
    }

    // Node addresses identify occurrences within a single borrowed input tree.
    pub type PlanNodes = HashSet<*const LogicalPlan>;

    #[derive(Clone, Copy)]
    pub enum SubsetSource {
        Leaf,
        Uniform,
        UniformDefaultInputs,
        Factors,
        Mixed,
        Disconnected,
        Uncertain,
    }

    /// Work and output are separate: even a very selective residual must first
    /// examine the pairs produced by the equality keys (or the entire product).
    pub struct JoinCost {
        pub work: f64,
        pub rows: CardinalityEstimate,
    }

    pub struct Candidate {
        pub plan: LogicalPlan,
        pub guard_cost: bool,
        pub delayed: Vec<*const LogicalPlan>,
        pub unknown: PlanNodes,
    }

    pub enum JoinTree {
        Leaf(usize),
        Join(Box<Self>, Box<Self>),
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub enum FactorModel {
        ForeignKey,
        ManyToMany,
        Composite,
    }

    #[derive(Default)]
    pub struct PairPricing {
        pub factors: Vec<PairFactor>,
        pub risks: Vec<PairRisk>,
        pub expansions: Vec<KeyExpansion>,
        pub lookups: Vec<KeyLookup>,
    }

    /// A foreign key referencing fewer values than its parent's unique key holds.
    pub struct KeyLookup {
        pub child: usize,
        pub parent: usize,
        pub child_ndv: u64,
        pub parent_ndv: u64,
    }

    /// An equality on a column that repeats on both inputs. Attaching the input
    /// farther from the largest relation then multiplies rows by its matches
    /// per key, unlike a key lookup.
    pub struct KeyExpansion {
        pub leaves: (usize, usize),
        pub domain: f64,
        /// Part of that multiplication already carried by a [`PairFactor`].
        pub priced: f64,
    }

    pub struct PairFactor {
        pub model: FactorModel,
        // Retain only inputs to an accepted pricing adjustment when verbose output is requested.
        pub inputs: Vec<(String, String, Estimate<u64>, Estimate<u64>)>,
        pub pair: u64,
        pub factor: f64,
        pub edge: FanoutEdge,
        /// Extra equijoin keys already priced inside a `Composite` domain so subset pricing
        /// does not double-apply `extra_key_selectivity`.
        pub composite_extra_keys: usize,
    }

    pub struct PairRisk {
        pub pair: u64,
        pub input_base: f64,
        pub estimate: JoinEstimate,
        // Present only for a single column pair with an independent path in the component.
        pub cycle_edge: Option<FanoutEdge>,
    }

    pub struct FanoutEdge {
        pub left_leaf: usize,
        pub right_leaf: usize,
        pub fanout_key_cols: Option<(ColumnId, ColumnId)>,
    }
}
use types::Candidate;
use types::Context;
use types::EquiEdge;
use types::FactorModel;
use types::FanoutEdge;
use types::JoinCost;
use types::JoinTree;
use types::KeyExpansion;
use types::KeyLookup;
use types::PairFactor;
use types::PairPricing;
use types::PairRisk;
use types::PlanNodes;
use types::SubsetSource;

impl Context<'_> {
    fn report(self, write: impl FnOnce(&mut String)) {
        if let Some(trace) = self.trace {
            write(&mut trace.borrow_mut().text);
        }
    }

    fn estimate<'a>(
        self,
        plan: &'a LogicalPlan,
        cte_plans: &HashMap<u64, &'a LogicalPlan>,
        cte_ests: &HashMap<u64, RowEstimate>,
    ) -> RowEstimate {
        if let Some(memo) = self.memo {
            memo.borrow_mut()
                .row_estimate_with_ctes(plan, self.scope, self.stats, cte_plans)
        } else {
            estimate_with_evidence(plan, self.stats, cte_ests, |id| cte_plans.get(&id).copied())
        }
    }
}

impl JoinReorder {
    pub const LOCAL: Self = Self {
        workers: 1,
        broadcast_threshold: 0,
    };

    /// Optional workers are priced before the execution topology is selected.
    /// Use one connected witness for a base-table join region, without running
    /// subset search or moving a join across a materialized/preserved-side input.
    pub fn admission_shape(
        plan: &LogicalPlan,
        stats: &dyn StatisticsProvider,
    ) -> Option<LogicalPlan> {
        Self::admission_shape_with_trace(plan, stats, None)
    }

    pub fn admission_shape_with_trace(
        plan: &LogicalPlan,
        stats: &dyn StatisticsProvider,
        trace: Option<&std::cell::RefCell<JoinTrace>>,
    ) -> Option<LogicalPlan> {
        let mut root = plan;
        while !matches!(root, LogicalPlan::Join { .. }) {
            let children = root.children();
            let [child] = children.as_slice() else {
                return None;
            };
            root = child;
        }
        if !matches!(
            root,
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                ..
            }
        ) {
            return None;
        }
        let shaped = reorder(
            plan.clone(),
            Context {
                stats: Some(stats),
                pool: Self::LOCAL,
                admission: true,
                trace,
                memo: None,
                scope: ScopeId::EMPTY,
            },
            &HashMap::new(),
            &HashMap::new(),
            &[],
        )
        .ok()?;
        if !shaped.transformed {
            return None;
        }
        crate::rules::projection_pruning::ProjectionPruning
            .optimize(shaped.data)
            .ok()
            .map(|(p, _)| p)
    }
}

/// Costing a parent walks the joins inside its opaque inputs again. Share
/// source metadata for one search, including negative answers. The two kinds
/// of distinct estimates can differ for nullable join keys.
pub(crate) struct PricingStats<'a> {
    source: &'a dyn StatisticsProvider,
    tables: HashMap<String, TableEstimates>,
}

#[derive(Default)]
struct TableEstimates {
    stats: OnceLock<Option<goose_ir::TableStatistics>>,
    keys: HashMap<String, KeyEstimates>,
}

#[derive(Default)]
struct KeyEstimates {
    distinct: OnceLock<Option<Estimate<u64>>>,
    matching: OnceLock<Option<Estimate<u64>>>,
}

pub(crate) fn split_reorder_condition(
    condition: Option<&Expr>,
    left: &Schema,
    right: &Schema,
) -> (Vec<(Expr, Expr)>, Option<Expr>) {
    let merged = left.merge(right);
    goose_ir::split_join_condition_with(condition, left, right, |c| {
        crate::support::bindings::total(c, &merged)
            || matches!(
                c,
                Expr::BinaryExpr {
                    left: a,
                    op: goose_ir::BinaryOp::Eq,
                    right: b,
                    ..
                } if a.get_type().is_integer()
                    && a.get_type() == b.get_type()
                    && expr_supports_numeric_bound(a, &merged, false)
                    && expr_supports_numeric_bound(b, &merged, false)
            )
    })
}

impl<'a> PricingStats<'a> {
    fn new(source: &'a dyn StatisticsProvider, plan: &LogicalPlan) -> Self {
        // Reserve only join keys. Discovering a key must never read the source.
        let mut tables = HashMap::<String, TableEstimates>::new();
        let Ok(()) = plan.try_visit(&mut |node| {
            if let LogicalPlan::Join {
                left,
                right,
                condition,
                ..
            } = node
            {
                let (on, _) = split_reorder_condition(
                    condition.as_ref(),
                    &left.schema_ref(),
                    &right.schema_ref(),
                );
                for (l, r) in &on {
                    for (input, key) in [(left, l), (right, r)] {
                        if let Some((table, col)) = source_column(input, key) {
                            tables
                                .entry(table.to_owned())
                                .or_default()
                                .keys
                                .entry(col)
                                .or_default();
                        }
                    }
                }
            } else if let LogicalPlan::TableScan(scan) = node {
                tables.entry(scan.table_name.clone()).or_default();
            }
            Ok::<_, std::convert::Infallible>(())
        });
        Self { source, tables }
    }

    fn key(&self, table: &str, col: &str) -> Option<&KeyEstimates> {
        self.tables.get(table)?.keys.get(col)
    }
}

impl StatisticsProvider for PricingStats<'_> {
    fn table_stats(&self, table: &str) -> Option<goose_ir::TableStatistics> {
        let read = || self.source.table_stats(table);
        self.tables
            .get(table)
            .map_or_else(read, |t| t.stats.get_or_init(read).clone())
    }

    fn distinct_estimate(&self, table: &str, col: &str) -> Option<Estimate<u64>> {
        let read = || self.source.distinct_estimate(table, col);
        self.key(table, col)
            .map_or_else(read, |k| *k.distinct.get_or_init(read))
    }

    fn equi_join_distinct_estimate(&self, table: &str, col: &str) -> Option<Estimate<u64>> {
        let read = || self.source.equi_join_distinct_estimate(table, col);
        self.key(table, col)
            .map_or_else(read, |k| *k.matching.get_or_init(read))
    }

    fn column_stats(&self, table: &str, col: &str) -> Option<goose_ir::ColumnStatistics> {
        self.source.column_stats(table, col)
    }

    fn column_distinct_count(&self, table: &str, col: &str) -> Option<u64> {
        self.source.column_distinct_count(table, col)
    }

    fn integer_bounds(&self, table: &str, col: &str) -> Option<(i128, i128)> {
        self.source.integer_bounds(table, col)
    }

    fn equality_rows(&self, table: &str, col: &str, value: &goose_ir::ScalarValue) -> Option<f64> {
        self.source.equality_rows(table, col, value)
    }

    fn sampled_selectivity(&self, table: &str, filters: &[Expr]) -> Option<f64> {
        self.source.sampled_selectivity(table, filters)
    }

    fn ignored_statistics(&self, table: &str) -> Vec<&'static str> {
        self.source.ignored_statistics(table)
    }

    fn supports_sub_column_projection(
        &self,
        table: &str,
        column_idx: usize,
        projection: goose_ir::ColumnProjection,
    ) -> bool {
        self.source
            .supports_sub_column_projection(table, column_idx, projection)
    }
}

impl JoinReorder {
    pub(crate) const NAME: &'static str = "JoinReorder";

    #[cfg(feature = "test-utils")]
    pub(crate) fn search(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        trace: Option<&std::cell::RefCell<JoinTrace>>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let mut memo = PlanMemo::new();
        let (plan, changed, _) = self.search_with_memo_id(plan, None, stats, trace, &mut memo)?;
        Ok((plan, changed))
    }

    pub(crate) fn search_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: Option<PlanId>,
        stats: Option<&dyn StatisticsProvider>,
        trace: Option<&std::cell::RefCell<JoinTrace>>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let cached = stats.map(|source| PricingStats::new(source, &plan));
        let memo_cell = std::cell::RefCell::new(memo);
        let (result, out_id) = reorder_with_id(
            plan,
            root_id,
            Context {
                stats: cached.as_ref().map(|s| s as &dyn StatisticsProvider),
                pool: *self,
                admission: false,
                trace,
                memo: Some(&memo_cell),
                scope: ScopeId::EMPTY,
            },
            &HashMap::new(),
            &HashMap::new(),
            &[],
        )?;
        Ok((result.data, result.transformed, out_id))
    }
}

pub(crate) fn same_typed_bare_slots(
    pairs: &[(Expr, Expr)],
    ls: &Schema,
    rs: &Schema,
) -> Option<(Vec<usize>, Vec<usize>)> {
    if pairs.is_empty() || pairs.len() > 4 {
        return None;
    }
    let mut left_slots = Vec::with_capacity(pairs.len());
    let mut right_slots = Vec::with_capacity(pairs.len());
    for (l, r) in pairs {
        let a = goose_ir::properties::column_slot(l, ls)?;
        let b = goose_ir::properties::column_slot(r, rs)?;
        if ls.field(a).data_type != rs.field(b).data_type {
            return None;
        }
        left_slots.push(a);
        right_slots.push(b);
    }
    Some((left_slots, right_slots))
}

pub(crate) fn estimated_plan_bytes(
    plan: &LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
) -> u64 {
    let est = cx.estimate(plan, cte_plans, cte_ests);
    goose_ir::stats::estimated_bytes(
        est.cardinality().est_rows,
        plan.schema_ref().nominal_row_bytes(),
    )
}

pub(crate) fn likely_broadcasts(build_bytes: u64, probe_bytes: u64, pool: JoinReorder) -> bool {
    if pool.workers <= 1 || pool.broadcast_threshold == 0 {
        return false;
    }
    let repart = goose_ir::stats::repartition_exchange_cost(
        build_bytes.saturating_add(probe_bytes),
        pool.broadcast_threshold,
        pool.workers,
    );
    goose_ir::stats::broadcast_exchange_cost(
        build_bytes,
        probe_bytes,
        Some(repart),
        pool.broadcast_threshold,
        pool.workers,
    )
    .is_some_and(|b| b <= repart)
}

pub(crate) fn remap_desired_through_project(
    desired: &[ColumnId],
    exprs: &[Expr],
    schema: &Schema,
    input_schema: &Schema,
) -> Vec<ColumnId> {
    if desired.is_empty() {
        return Vec::new();
    }
    let Some(mapping) = trivial_project_map(exprs, schema, input_schema) else {
        return Vec::new();
    };
    desired
        .iter()
        .map(|key| mapping.get(key).and_then(column_id))
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default()
}

pub(crate) fn filter_desired_for_schema(desired: &[ColumnId], schema: &Schema) -> Vec<ColumnId> {
    if desired.is_empty() {
        return Vec::new();
    }
    if desired.iter().all(|&key| schema.index_of_id(key).is_some()) {
        desired.to_vec()
    } else {
        Vec::new()
    }
}

/// Derive the expected output hash-partitioning slots of a leaf subplan when
/// planning for a multi-worker pool, propagating probe partitioning through
/// `Left`, `LeftSemi`, `LeftAnti`, `LeftMark`, `LeftMarkIn`, `Single`,
/// `Right`, `RightSemi`, and distribution-preserving unary operators (`Filter`,
/// `Project`). Operators that gather to `Single` (`Sort`,
/// `Limit`, `TopN`) or repartition globally (`Distinct`) stop propagation.
pub(crate) fn estimated_leaf_layout(
    plan: &LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
) -> Option<Vec<usize>> {
    if cx.pool.workers <= 1 {
        return None;
    }
    match plan {
        LogicalPlan::Filter { input, .. } => estimated_leaf_layout(input, cx, cte_plans, cte_ests),
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let in_schema = input.schema_ref();
            let in_slots = estimated_leaf_layout(input, cx, cte_plans, cte_ests)?;
            let mut out_slots = Vec::with_capacity(in_slots.len());
            for in_slot in in_slots {
                let out_pos = exprs.iter().enumerate().position(|(out_idx, expr)| {
                    goose_ir::properties::column_slot(expr, &in_schema) == Some(in_slot)
                        && schema.field(out_idx).data_type == in_schema.field(in_slot).data_type
                })?;
                out_slots.push(out_pos);
            }
            Some(out_slots)
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let join_type = kind.non_asof_join_type()?;
            if matches!(join_type, JoinType::Full | JoinType::Cross) {
                return None;
            }
            let ls = left.schema_ref();
            let rs = right.schema_ref();
            let l_bytes = estimated_plan_bytes(left, cx, cte_plans, cte_ests);
            let r_bytes = estimated_plan_bytes(right, cx, cte_plans, cte_ests);
            let (pairs, _) = split_reorder_condition(condition.as_ref(), &ls, &rs);
            match join_type {
                JoinType::Left
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::LeftMarkIn
                | JoinType::Single => {
                    if likely_broadcasts(r_bytes, l_bytes, cx.pool) {
                        return estimated_leaf_layout(left, cx, cte_plans, cte_ests);
                    }
                    let (l_slots, _) = same_typed_bare_slots(&pairs, &ls, &rs)?;
                    if let Some(existing) = estimated_leaf_layout(left, cx, cte_plans, cte_ests)
                        && existing.iter().all(|s| l_slots.contains(s))
                    {
                        return Some(existing);
                    }
                    Some(l_slots)
                }
                JoinType::Right | JoinType::RightSemi => {
                    let offset = if join_type == JoinType::RightSemi {
                        0
                    } else {
                        ls.len()
                    };
                    if join_type == JoinType::Right && likely_broadcasts(l_bytes, r_bytes, cx.pool)
                    {
                        return estimated_leaf_layout(right, cx, cte_plans, cte_ests)
                            .map(|slots| slots.into_iter().map(|s| s + offset).collect());
                    }
                    let (_, r_slots) = same_typed_bare_slots(&pairs, &ls, &rs)?;
                    let chosen = if let Some(existing) =
                        estimated_leaf_layout(right, cx, cte_plans, cte_ests)
                        && existing.iter().all(|s| r_slots.contains(s))
                    {
                        existing
                    } else {
                        r_slots
                    };
                    Some(chosen.into_iter().map(|s| s + offset).collect())
                }
                JoinType::Inner => {
                    if likely_broadcasts(r_bytes, l_bytes, cx.pool) {
                        return estimated_leaf_layout(left, cx, cte_plans, cte_ests);
                    }
                    if likely_broadcasts(l_bytes, r_bytes, cx.pool) {
                        return estimated_leaf_layout(right, cx, cte_plans, cte_ests)
                            .map(|slots| slots.into_iter().map(|s| s + ls.len()).collect());
                    }
                    let (l_slots, r_slots) = same_typed_bare_slots(&pairs, &ls, &rs)?;
                    let l_in = estimated_leaf_layout(left, cx, cte_plans, cte_ests)
                        .filter(|s| s.iter().all(|k| l_slots.contains(k)));
                    let r_in = estimated_leaf_layout(right, cx, cte_plans, cte_ests)
                        .filter(|s| s.iter().all(|k| r_slots.contains(k)));
                    if l_bytes >= r_bytes {
                        if let Some(s) = l_in {
                            return Some(s);
                        }
                        if let Some(s) = r_in {
                            return Some(s.into_iter().map(|k| k + ls.len()).collect());
                        }
                    } else {
                        if let Some(s) = r_in {
                            return Some(s.into_iter().map(|k| k + ls.len()).collect());
                        }
                        if let Some(s) = l_in {
                            return Some(s);
                        }
                    }
                    Some(l_slots)
                }
                JoinType::Full | JoinType::Cross => None,
            }
        }
        _ => None,
    }
}

pub(crate) fn reorder(
    plan: LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    desired: &[ColumnId],
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    Ok(reorder_with_id(plan, None, cx, cte_plans, cte_ests, desired)?.0)
}

pub(crate) fn reorder_with_id(
    mut plan: LogicalPlan,
    orig_id: Option<PlanId>,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    desired: &[ColumnId],
) -> Result<(Transformed<LogicalPlan>, Option<PlanId>), goose_ir::IrError> {
    if let (Some(id), Some(memo)) = (orig_id, cx.memo)
        && !memo
            .borrow()
            .features_of(id)
            .intersects(PlanFeatures::HAS_JOIN)
    {
        return Ok((Transformed::no(plan), Some(id)));
    }
    let orig_children: Option<Vec<PlanId>> =
        orig_id.and_then(|id| cx.memo.map(|m| m.borrow().child_ids_of(id).to_vec()));
    match &mut plan {
        LogicalPlan::WithCtes { ctes, body } => {
            let mut changed = false;
            let orig_children = orig_children.filter(|ids| ids.len() == ctes.len() + 1);
            let mut scoped_plans = cte_plans.clone();
            let mut scoped_ests = cte_ests.clone();
            let mut cur_scope = cx.scope;
            let num_ctes = ctes.len();
            let mut new_cids: Vec<PlanId> = Vec::with_capacity(num_ctes + 1);
            let mut all_cids = cx.memo.is_some();
            for (idx, cte) in ctes.iter_mut().enumerate() {
                let def_scope = cx
                    .memo
                    .map_or(cur_scope, |m| m.borrow_mut().mask_scope(cur_scope, cte.id));
                let def_cx = Context {
                    scope: def_scope,
                    ..cx
                };
                let def_orig_id = orig_children.as_ref().map(|ids| ids[idx]);
                let (r, r_id) = reorder_with_id(
                    cte.plan.take(),
                    def_orig_id,
                    def_cx,
                    &scoped_plans,
                    &scoped_ests,
                    &[],
                )?;
                changed |= r.transformed;
                let est = def_cx.estimate(&r.data, &scoped_plans, &scoped_ests);
                if let Some(memo) = cx.memo {
                    let mut m = memo.borrow_mut();
                    let def_id = r_id.unwrap_or_else(|| m.intern(&r.data));
                    cur_scope = m.extend_scope(cur_scope, cte.id, def_id, def_scope);
                    new_cids.push(def_id);
                } else {
                    all_cids = false;
                }
                scoped_ests.insert(cte.id, est);
                cte.plan = r.data;
                scoped_plans.insert(cte.id, &cte.plan);
            }
            let body_cx = Context {
                scope: cur_scope,
                ..cx
            };
            let body_orig_id = orig_children.and_then(|mut ids| ids.pop());
            let (result, body_id) = reorder_with_id(
                body.take(),
                body_orig_id,
                body_cx,
                &scoped_plans,
                &scoped_ests,
                desired,
            )?;
            changed |= result.transformed;
            **body = result.data;
            let out_id = if !changed {
                orig_id
            } else if all_cids && let Some(memo) = cx.memo {
                let mut m = memo.borrow_mut();
                let bid = body_id.unwrap_or_else(|| m.intern(body));
                new_cids.push(bid);
                Some(m.intern_with_children(&plan, &new_cids))
            } else {
                None
            };
            Ok((
                Transformed {
                    data: plan,
                    transformed: changed,
                },
                out_id,
            ))
        }
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            ..
        } => {
            if let Some(reordered) =
                hypergraph::try_reorder_hypergraph(&plan, cx, cte_plans, cte_ests)?
            {
                let out_id = cx.memo.map(|m| m.borrow_mut().intern(&reordered));
                return Ok((Transformed::yes(reordered), out_id));
            }
            let res = reorder_component(
                plan,
                cx,
                cte_plans,
                cte_ests,
                desired,
                &mut VisitedLeaves::new(),
            )?;
            let out_id = if !res.transformed {
                orig_id
            } else {
                cx.memo.map(|m| m.borrow_mut().intern(&res.data))
            };
            Ok((res, out_id))
        }
        LogicalPlan::Join { kind, .. } if !kind.is_asof() => {
            if !cx.admission
                && matches!(
                    kind,
                    goose_ir::JoinKind::Regular(
                        JoinType::Left | JoinType::Right | JoinType::LeftSemi | JoinType::LeftAnti,
                    )
                )
                && let Some(reordered) =
                    hypergraph::try_reorder_hypergraph(&plan, cx, cte_plans, cte_ests)?
            {
                let out_id = cx.memo.map(|m| m.borrow_mut().intern(&reordered));
                return Ok((Transformed::yes(reordered), out_id));
            }
            let LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                ..
            } = &mut plan
            else {
                unreachable!();
            };
            let (l_desired, r_desired) = if cx.pool.workers > 1 {
                let Some(join_type) = kind.non_asof_join_type() else {
                    unreachable!("asof excluded above");
                };
                let ls = left.schema_ref();
                let rs = right.schema_ref();
                let l_bytes = estimated_plan_bytes(left, cx, cte_plans, cte_ests);
                let r_bytes = estimated_plan_bytes(right, cx, cte_plans, cte_ests);
                let (pairs, _) = split_reorder_condition(condition.as_ref(), &ls, &rs);
                let bare_keys =
                    same_typed_bare_slots(&pairs, &ls, &rs).map(|(l_slots, r_slots)| {
                        let lk: Vec<_> = l_slots
                            .into_iter()
                            .map(|i| ls.field(i).column_id())
                            .collect();
                        let rk: Vec<_> = r_slots
                            .into_iter()
                            .map(|i| rs.field(i).column_id())
                            .collect();
                        (lk, rk)
                    });
                match join_type {
                    JoinType::Left
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::LeftMark
                    | JoinType::LeftMarkIn
                    | JoinType::Single => {
                        if likely_broadcasts(r_bytes, l_bytes, cx.pool) {
                            (filter_desired_for_schema(desired, &ls), Vec::new())
                        } else {
                            bare_keys.unwrap_or_default()
                        }
                    }
                    JoinType::Right | JoinType::RightSemi => {
                        if join_type == JoinType::Right
                            && likely_broadcasts(l_bytes, r_bytes, cx.pool)
                        {
                            (Vec::new(), filter_desired_for_schema(desired, &rs))
                        } else {
                            bare_keys.unwrap_or_default()
                        }
                    }
                    JoinType::Full => bare_keys.unwrap_or_default(),
                    JoinType::Inner | JoinType::Cross => unreachable!(),
                }
            } else {
                (Vec::new(), Vec::new())
            };
            let l_orig = orig_children.as_ref().map(|ids| ids[0]);
            let r_orig = orig_children.as_ref().map(|ids| ids[1]);
            let (lr, lid) =
                reorder_with_id(left.take(), l_orig, cx, cte_plans, cte_ests, &l_desired)?;
            let (rr, rid) =
                reorder_with_id(right.take(), r_orig, cx, cte_plans, cte_ests, &r_desired)?;
            **left = lr.data;
            **right = rr.data;
            let changed = lr.transformed || rr.transformed;
            let out_id = if !changed {
                orig_id
            } else if let (Some(l), Some(r), Some(memo)) = (lid, rid, cx.memo) {
                Some(memo.borrow_mut().intern_with_children(&plan, &[l, r]))
            } else {
                None
            };
            Ok((
                Transformed {
                    data: plan,
                    transformed: changed,
                },
                out_id,
            ))
        }
        LogicalPlan::Filter { input, .. } if cx.pool.workers > 1 && !desired.is_empty() => {
            let c_orig = orig_children.as_ref().map(|ids| ids[0]);
            let (r, cid) = reorder_with_id(input.take(), c_orig, cx, cte_plans, cte_ests, desired)?;
            **input = r.data;
            let out_id = if !r.transformed {
                orig_id
            } else if let (Some(c), Some(memo)) = (cid, cx.memo) {
                Some(memo.borrow_mut().intern_with_children(&plan, &[c]))
            } else {
                None
            };
            Ok((
                Transformed {
                    data: plan,
                    transformed: r.transformed,
                },
                out_id,
            ))
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } if cx.pool.workers > 1 && !desired.is_empty() => {
            let c_orig = orig_children.as_ref().map(|ids| ids[0]);
            let mapped = remap_desired_through_project(desired, exprs, schema, &input.schema_ref());
            let (r, cid) = reorder_with_id(input.take(), c_orig, cx, cte_plans, cte_ests, &mapped)?;
            **input = r.data;
            let out_id = if !r.transformed {
                orig_id
            } else if let (Some(c), Some(memo)) = (cid, cx.memo) {
                Some(memo.borrow_mut().intern_with_children(&plan, &[c]))
            } else {
                None
            };
            Ok((
                Transformed {
                    data: plan,
                    transformed: r.transformed,
                },
                out_id,
            ))
        }
        _ => {
            let mut idx = 0usize;
            let mut child_buf: [Option<PlanId>; 2] = [None; 2];
            let mut child_vec: Vec<PlanId> = Vec::new();
            let mut all_ids = cx.memo.is_some();
            let res = map_plan_children(plan, |child| {
                let c_orig = orig_children.as_ref().and_then(|ids| ids.get(idx).copied());
                let (r, cid) = reorder_with_id(child, c_orig, cx, cte_plans, cte_ests, &[])?;
                if let Some(id) = cid {
                    if idx < 2 {
                        child_buf[idx] = Some(id);
                    } else {
                        if idx == 2 {
                            child_vec.extend(child_buf.into_iter().flatten());
                        }
                        child_vec.push(id);
                    }
                } else {
                    all_ids = false;
                }
                idx += 1;
                Ok(r)
            })?;
            let out_id = if !res.transformed {
                orig_id
            } else if all_ids && let Some(memo) = cx.memo {
                let id = match idx {
                    0 => memo.borrow_mut().intern_with_children(&res.data, &[]),
                    1 => memo
                        .borrow_mut()
                        .intern_with_children(&res.data, &[child_buf[0].unwrap()]),
                    2 => memo.borrow_mut().intern_with_children(
                        &res.data,
                        &[child_buf[0].unwrap(), child_buf[1].unwrap()],
                    ),
                    _ => memo
                        .borrow_mut()
                        .intern_with_children(&res.data, &child_vec),
                };
                Some(id)
            } else {
                None
            };
            Ok((res, out_id))
        }
    }
}
