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

pub(crate) mod equivalent;
pub(crate) mod hypergraph;
pub(crate) mod idp;
pub(crate) mod partitioned;

use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;
use std::sync::OnceLock;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::map_plan_children;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::NumericBound;
use goose_ir::properties::expr_numeric_bound;
use goose_ir::properties::expr_supports_numeric_bound;
use goose_ir::split_conjunction;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::RowEstimate;
use goose_ir::stats::cardinality::JoinEstimate;
use goose_ir::stats::cardinality::estimate_with_evidence;
use goose_ir::stats::cardinality::foreign_key_overlap;
use goose_ir::stats::cardinality::key_domain;
use goose_ir::stats::cardinality::key_range;
use goose_ir::stats::cardinality::price_join_uncertainty;
use goose_ir::stats::cardinality::source_column;
use goose_ir::stats::cardinality::uncertain_join;
use goose_ir::stats::estimate_join_cardinality_with_ndvs;
use goose_ir::stats::estimate_predicate_selectivity;

use super::bindings::column_id;
use super::bindings::substitute_by_id;
use crate::OptimizerRule;
use crate::cardinality::CardinalityEstimate;

/// Enumerates connected inner-join trees and restores the original output schema.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct JoinReorder {
    pub workers: usize,
    pub broadcast_threshold: u64,
}
pub(crate) mod types {
    use super::*;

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
    }

    pub struct PairFactor {
        pub model: FactorModel,
        // Retain only inputs to an accepted pricing adjustment when verbose output is requested.
        pub inputs: Vec<(String, String, Estimate<u64>, Estimate<u64>)>,
        pub pair: u64,
        pub factor: f64,
        pub edge: FanoutEdge,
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
use types::*;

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
        super::projection_pruning::FinalProjectionPruning
            .optimize(shaped.data)
            .ok()
            .map(|(p, _)| p)
    }
}

/// Costing a parent walks the joins inside its opaque inputs again. Share
/// source metadata for one search, including negative answers. The two kinds
/// of distinct estimates can differ for nullable join keys.
struct PricingStats<'a> {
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
        super::bindings::total(c, &merged)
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

    fn column_histogram(&self, table: &str, col: &str) -> Option<goose_ir::stats::ColumnHistogram> {
        self.source.column_histogram(table, col)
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

fn same_typed_bare_slots(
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

fn estimated_plan_bytes(
    plan: &LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
) -> u64 {
    let est = cx.estimate(plan, cte_plans, cte_ests);
    (est.cardinality().est_rows * plan.schema_ref().nominal_row_bytes() as f64).ceil() as u64
}

fn likely_broadcasts(build_bytes: u64, probe_bytes: u64, pool: JoinReorder) -> bool {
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

fn remap_desired_through_project(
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
        .map(|key| mapping.get(key).and_then(bare_column_id))
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default()
}

fn filter_desired_for_schema(desired: &[ColumnId], schema: &Schema) -> Vec<ColumnId> {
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

fn reorder_with_id(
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
            let body_orig_id = orig_children.as_ref().map(|ids| ids[num_ctes]);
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
        LogicalPlan::Join {
            kind:
                goose_ir::JoinKind::Regular(
                    JoinType::Left | JoinType::Right | JoinType::LeftSemi | JoinType::LeftAnti,
                ),
            ..
        } if !cx.admission => {
            if let Some(reordered) =
                hypergraph::try_reorder_hypergraph(&plan, cx, cte_plans, cte_ests)?
            {
                let out_id = cx.memo.map(|m| m.borrow_mut().intern(&reordered));
                return Ok((Transformed::yes(reordered), out_id));
            }
            // Fall through to recursive child optimization (preserving distributed desired keys).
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
                    unreachable!();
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
                    JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => {
                        if likely_broadcasts(r_bytes, l_bytes, cx.pool) {
                            (filter_desired_for_schema(desired, &ls), Vec::new())
                        } else {
                            bare_keys.unwrap_or_default()
                        }
                    }
                    JoinType::Right => {
                        if likely_broadcasts(l_bytes, r_bytes, cx.pool) {
                            (Vec::new(), filter_desired_for_schema(desired, &rs))
                        } else {
                            bare_keys.unwrap_or_default()
                        }
                    }
                    _ => unreachable!(),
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
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } if cx.pool.workers > 1 && !kind.is_asof() => {
            let Some(join_type) = kind.non_asof_join_type() else {
                unreachable!("asof excluded above");
            };
            let ls = left.schema_ref();
            let rs = right.schema_ref();
            let l_bytes = estimated_plan_bytes(left, cx, cte_plans, cte_ests);
            let r_bytes = estimated_plan_bytes(right, cx, cte_plans, cte_ests);
            let (pairs, _) = split_reorder_condition(condition.as_ref(), &ls, &rs);
            let bare_keys = same_typed_bare_slots(&pairs, &ls, &rs).map(|(l_slots, r_slots)| {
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
            let (l_desired, r_desired) = match join_type {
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
                    if join_type == JoinType::Right && likely_broadcasts(l_bytes, r_bytes, cx.pool)
                    {
                        (Vec::new(), filter_desired_for_schema(desired, &rs))
                    } else {
                        bare_keys.unwrap_or_default()
                    }
                }
                JoinType::Full => bare_keys.unwrap_or_default(),
                JoinType::Inner | JoinType::Cross => unreachable!(),
            };
            drop(ls);
            drop(rs);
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

/// Returns a column remapping if `Project` only renames, reorders, or subsets bare columns from
/// its input schema without computing derived expressions or duplicating keys.
fn trivial_project_map(
    exprs: &[Expr],
    schema: &Schema,
    input_schema: &Schema,
) -> Option<HashMap<ColumnId, Expr>> {
    if exprs.len() != schema.len() {
        return None;
    }
    let mut map = HashMap::with_capacity(exprs.len());
    for (expr, field) in exprs.iter().zip(&schema.fields) {
        let id = field.column_id();
        if !id.is_bound() {
            return None;
        }
        let in_idx = goose_ir::properties::column_slot(expr, input_schema)?;
        let target = col_ref(input_schema.field(in_idx));
        if map.insert(id, target).is_some() {
            return None;
        }
    }
    Some(map)
}

fn rewrite_with_map(expr: &Expr, remap: &HashMap<ColumnId, Expr>) -> Expr {
    substitute_by_id(expr.clone(), remap)
}

struct Residual {
    node: *const LogicalPlan,
    edge_count: usize,
    subtree_leaves: Range<usize>,
    predicate: Expr,
}

#[derive(Default)]
struct JoinRegion<'a> {
    leaves: Vec<&'a LogicalPlan>,
    on: Vec<(Expr, Expr)>,
    filters: Vec<Residual>,
    aliases: Vec<ColumnId>,
}

impl<'a> JoinRegion<'a> {
    fn collect(
        &mut self,
        plan: &'a LogicalPlan,
        opaque: &PlanNodes,
    ) -> Option<HashMap<ColumnId, Expr>> {
        let node = std::ptr::from_ref(plan);
        if opaque.contains(&node) {
            return None;
        }
        let start = self.leaves.len();
        let (remap, predicate) =
            match plan {
                LogicalPlan::Join {
                    left,
                    right,
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                    condition,
                    ..
                } => {
                    let (on, residual) = split_reorder_condition(
                        condition.as_ref(),
                        &left.schema_ref(),
                        &right.schema_ref(),
                    );
                    let mut child = |p: &'a LogicalPlan| {
                        self.collect(p, opaque).unwrap_or_else(|| {
                            self.leaves.push(p);
                            HashMap::new()
                        })
                    };
                    let mut remap = child(left);
                    let right_map = child(right);
                    self.on.extend(on.iter().map(|(l, r)| {
                        (rewrite_with_map(l, &remap), rewrite_with_map(r, &right_map))
                    }));
                    remap.extend(right_map);
                    (remap, residual)
                }
                LogicalPlan::Filter { input, predicate } => {
                    (self.collect(input, opaque)?, Some(predicate.clone()))
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } => {
                    let mapping = trivial_project_map(exprs, schema, &input.schema_ref())?;
                    let child = self.collect(input, opaque)?;
                    // Reserve even names hidden by a later projection. An identity
                    // projection simply forwards the existing key.
                    for (&key, source) in &mapping {
                        if column_id(source) != Some(key) {
                            self.aliases.push(key);
                        }
                    }
                    return Some(
                        mapping
                            .into_iter()
                            .map(|(key, expr)| (key, rewrite_with_map(&expr, &child)))
                            .collect(),
                    );
                }
                _ => return None,
            };
        if let Some(predicate) = predicate {
            self.filters.push(Residual {
                node,
                edge_count: self.on.len(),
                subtree_leaves: start..self.leaves.len(),
                predicate: rewrite_with_map(&predicate, &remap),
            });
        }
        Some(remap)
    }
}

/// Keep leaf order within each search so that masks and tie breaks are stable.
pub(crate) fn components(n: usize, edges: Vec<EquiEdge>) -> Vec<(Vec<usize>, Vec<EquiEdge>)> {
    let mut eq = crate::algebra::EquivClasses::new();
    for i in 0..n {
        eq.add(i);
    }
    for edge in &edges {
        eq.union(edge.left_leaf, edge.right_leaf);
    }
    let mut group = vec![usize::MAX; n];
    let mut result = Vec::new();
    for i in 0..n {
        let root = eq.find(i);
        if group[root] == usize::MAX {
            group[root] = result.len();
            result.push((Vec::new(), Vec::new()));
        }
        group[i] = group[root];
    }
    let mut local = Vec::with_capacity(n);
    for (i, &g) in group.iter().enumerate() {
        local.push(result[g].0.len());
        result[g].0.push(i);
    }
    for mut edge in edges {
        let g = group[edge.left_leaf];
        edge.left_leaf = local[edge.left_leaf];
        edge.right_leaf = local[edge.right_leaf];
        result[g].1.push(edge);
    }
    result
}

fn covered_by(predicate: &Expr, schema: &Schema) -> bool {
    !predicate.any_expr(&mut |e| {
        matches!(e, Expr::Column { id, .. } if !id.is_bound() || schema.index_of_id(*id).is_none())
    })
}

fn single_owner_leaf(expr: &Expr, owners: &HashMap<ColumnId, usize>) -> Option<usize> {
    if let Some(key) = column_id(expr) {
        return owners.get(&key).copied();
    }
    let mut refs = HashSet::new();
    expr.referenced_column_ids(&mut refs);
    let mut refs = refs.iter();
    let owner = owners.get(refs.next()?)?;
    refs.all(|key| owners.get(key) == Some(owner))
        .then_some(*owner)
}

/// The price used for one enumerated subset, with independently supported row evidence.
#[derive(Debug, Clone)]
pub struct PricedSubset {
    /// Output column names of a single leaf, in projection order.
    pub leaf_columns: Option<Vec<String>>,
    pub component: usize,
    pub mask: usize,
    pub cost_rows: Option<f64>,
    pub point: Option<f64>,
    pub upper: Option<f64>,
    pub source: String,
}

/// Captures one search without inspecting its rendered output.
#[derive(Debug, Clone, Default)]
pub struct JoinTrace {
    pub text: String,
    pub subsets: Vec<PricedSubset>,
    /// Physical scan identities by component and leaf. Aliases are display names only.
    pub(crate) scan_components: Vec<Vec<Option<String>>>,
}

impl JoinTrace {
    pub fn append_to(&self, out: &mut String, operators: &HashMap<String, Option<usize>>) {
        use std::fmt::Write;
        out.push_str(&self.text);
        for (component, leaves) in self.scan_components.iter().enumerate() {
            let mut seen = HashSet::new();
            let repeated: HashSet<_> = leaves
                .iter()
                .flatten()
                .filter(|t| !seen.insert(*t))
                .collect();
            for (leaf, table) in leaves.iter().enumerate() {
                if let Some(Some(id)) = table
                    .as_ref()
                    .filter(|t| !repeated.contains(t))
                    .and_then(|t| operators.get(t))
                {
                    writeln!(
                        out,
                        "executed scan component={component} leaf={leaf} operator=[{id}]"
                    )
                    .unwrap();
                }
            }
        }
    }
}

enum SearchPath {
    Binary,
    Admission,
    Enumerate,
    Greedy,
}

impl SearchPath {
    fn label(&self) -> &'static str {
        match self {
            Self::Binary => "two-table",
            Self::Admission => "admission",
            Self::Enumerate => "dynamic-programming",
            Self::Greedy => "greedy",
        }
    }
}

impl SubsetSource {
    fn label(self) -> &'static str {
        match self {
            Self::Leaf => "leaf",
            Self::UniformDefaultInputs => "default:max-base-selectivity-with-default-inputs",
            Self::Uniform => "default:max-base-selectivity",
            Self::Factors => "derived:join-factors",
            Self::Mixed => "mixed:statistics-and-default",
            Self::Uncertain => JoinEstimate::RISK_SOURCE,
            Self::Disconnected => "unreachable:disconnected",
        }
    }
}

/// Hash join work in units of one cache-resident probe. Widths are decoded
/// bytes from `Schema::nominal_row_bytes` (including 24 for Utf8, 32 for Variant).
#[derive(Clone, Copy, Debug)]
pub struct JoinCostModel {
    pub llc_bytes: usize,
    pub entry_overhead: usize,
    pub copy_per_byte: f64,
    pub miss_penalty: f64,
}

impl Default for JoinCostModel {
    fn default() -> Self {
        Self {
            llc_bytes: 32 * 1024 * 1024,
            // A 12-byte hash entry and an 8-byte directory slot at 1.5 slots per row.
            entry_overhead: 24,
            // Budget one probe unit per cache line copied and up to five per random lookup.
            copy_per_byte: 1. / 64.,
            miss_penalty: 4.,
        }
    }
}

impl JoinCostModel {
    /// Price an equijoin. Probe payload is streamed and charged only when emitted.
    pub fn estimate_hash_join_cost(
        self,
        build_rows: f64,
        build_row_bytes: usize,
        probe_rows: f64,
        output_rows: f64,
        output_row_bytes: usize,
    ) -> f64 {
        let build_rows = clamp_non_negative(build_rows);
        let probe_rows = clamp_non_negative(probe_rows);
        let output_rows = clamp_non_negative(output_rows);
        let output_bytes = if output_rows == 0. || output_row_bytes == 0 {
            0.
        } else {
            output_rows * output_row_bytes as f64
        };
        join_step_work(probe_rows, build_rows, output_rows)
            + self.memory_work(build_rows, build_row_bytes, probe_rows, output_bytes)
    }

    fn memory_work(
        self,
        build_rows: f64,
        build_row_bytes: usize,
        probe_rows: f64,
        output_bytes: f64,
    ) -> f64 {
        let build_rows = clamp_non_negative(build_rows);
        let probe_rows = clamp_non_negative(probe_rows);
        let output_bytes = clamp_non_negative(output_bytes);
        let copy_per_byte = clamp_non_negative(self.copy_per_byte);
        let miss_penalty = clamp_non_negative(self.miss_penalty);
        let payload = if build_rows == 0. || build_row_bytes == 0 {
            0.
        } else {
            build_rows * build_row_bytes as f64
        };
        let entry_bytes = if build_rows == 0. || self.entry_overhead == 0 {
            0.
        } else {
            build_rows * self.entry_overhead as f64
        };
        let footprint = payload + entry_bytes;
        let cache = self.llc_bytes.max(1) as f64;
        // Guard against `Inf / Inf = NaN` when an extreme cardinality estimate overflows `f64`.
        let miss = if footprint <= cache {
            0.
        } else if (footprint + cache).is_finite() {
            (footprint - cache) / (footprint + cache)
        } else {
            1.
        };
        let copy_work = if copy_per_byte == 0. || (payload == 0. && output_bytes == 0.) {
            0.
        } else {
            copy_per_byte * (payload + output_bytes)
        };
        let miss_work = if miss_penalty == 0. || probe_rows == 0. || miss == 0. {
            0.
        } else {
            miss_penalty * probe_rows * miss
        };
        copy_work + miss_work
    }
}

#[inline]
fn clamp_non_negative(value: f64) -> f64 {
    if value.is_nan() || value <= 0. {
        0.
    } else {
        value
    }
}

impl JoinCost {
    pub fn join(self, right: Self, kind: JoinType, ndvs: &[(Option<u64>, Option<u64>)]) -> Self {
        let mut rows = estimate_join_cardinality_with_ndvs(
            self.rows,
            right.rows,
            kind,
            ndvs.len(),
            ndvs,
            None,
        );
        // One measured endpoint gives an average fanout estimate, not a hard
        // bound under skew. Use the strongest such direction, retaining any
        // more selective estimate based on complete NDV pairs.
        if kind == JoinType::Inner
            && let Some(domain) = ndvs.iter().filter_map(|&(a, b)| a.xor(b)).max()
        {
            let pairs = (self.rows.est_rows * right.rows.est_rows / domain as f64).max(1.);
            rows.est_rows = if ndvs.iter().any(|(a, b)| a.is_some() && b.is_some()) {
                rows.est_rows.min(pairs)
            } else {
                pairs
            };
        }
        Self {
            work: self.work
                + right.work
                + join_step_work(self.rows.est_rows, right.rows.est_rows, rows.est_rows),
            rows,
        }
    }

    fn filtered(mut self, predicate: &Expr) -> Self {
        self.rows.est_rows =
            (self.rows.est_rows * estimate_predicate_selectivity(predicate)).max(1.);
        self
    }
}

pub(crate) fn join_domain(
    plan: &LogicalPlan,
    key: &Expr,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<u64> {
    key_domain(plan, key, ctes, |t, c| {
        stats?.equi_join_distinct_estimate(t, c)
    })?
    .point()
    .filter(|&n| n > 0)
}

/// Opacity limits enumeration only. Charge all three plans for the work inside
/// retained joins, applying each residual after counting its candidate pairs.
#[stacksafe::stacksafe]
pub(crate) fn join_plan_cost(
    plan: &LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &HashMap<u64, &LogicalPlan>,
    estimates: &HashMap<u64, RowEstimate>,
) -> JoinCost {
    let child = |p| join_plan_cost(p, stats, ctes, estimates);
    match plan {
        LogicalPlan::Join {
            left,
            right,
            condition,
            kind: goose_ir::JoinKind::Regular(kind @ (JoinType::Inner | JoinType::Cross)),
            ..
        } => {
            let build_schema = right.schema_ref();
            let (on, filter) =
                split_reorder_condition(condition.as_ref(), &left.schema_ref(), &build_schema);
            let ndvs = on
                .iter()
                .map(|(a, b)| {
                    (
                        join_domain(left, a, stats, ctes),
                        join_domain(right, b, stats, ctes),
                    )
                })
                .collect::<Vec<_>>();
            let probe = child(left);
            let build = child(right);
            let (probe_rows, build_rows) = (probe.rows.est_rows, build.rows.est_rows);
            let mut cost = probe.join(build, *kind, &ndvs);
            if let Some(p) = filter {
                cost = cost.filtered(&p);
            }
            // The row work above examines every candidate pair. Only surviving
            // rows materialize, and a product without equality keys has no hash table.
            if !on.is_empty() {
                cost.work += JoinCostModel::default().memory_work(
                    build_rows,
                    build_schema.nominal_row_bytes(),
                    probe_rows,
                    cost.rows.est_rows * plan.schema_ref().nominal_row_bytes() as f64,
                );
            }
            cost
        }
        LogicalPlan::Project { input, .. } => child(input),
        LogicalPlan::Filter { input, predicate }
            if !matches!(input.as_ref(), LogicalPlan::TableScan(_)) =>
        {
            child(input).filtered(predicate)
        }
        _ => JoinCost {
            work: 0.,
            rows: estimate_with_evidence(plan, stats, estimates, |id| ctes.get(&id).copied())
                .cardinality(),
        },
    }
}

/// A lower residual spanning groups that were disconnected at its original join.
struct Bridge {
    node: *const LogicalPlan,
    refs: HashSet<ColumnId>,
    subtree_leaves: Range<usize>,
}

impl Bridge {
    fn delayed(
        &self,
        candidate: &LogicalPlan,
        leaves: &PlanNodes,
        owners: &HashMap<ColumnId, usize>,
        stats: Option<&dyn StatisticsProvider>,
        ctes: &HashMap<u64, &LogicalPlan>,
    ) -> Result<bool, &'static str> {
        // join_inputs places the residual at the first join covering all its keys.
        let mut at = candidate;
        while let Some(child) = at.children().into_iter().find(|p| {
            let schema = p.schema_ref();
            self.refs
                .iter()
                .all(|&key| schema.index_of_id(key).is_some())
        }) {
            at = child;
        }
        let outside = |key: ColumnId| {
            owners
                .get(&key)
                .is_some_and(|i| !self.subtree_leaves.contains(i))
        };
        if !at
            .schema_ref()
            .fields
            .iter()
            .any(|f| outside(f.column_id()))
        {
            return Ok(false);
        }
        // Check each newly crossed join step. Any one of its equality keys
        // can supply directional evidence, even on just one side.
        let mut pending = vec![at];
        while let Some(node) = pending.pop() {
            if leaves.contains(&std::ptr::from_ref(node)) {
                continue;
            }
            match node {
                LogicalPlan::Filter { input, .. } => pending.push(input),
                LogicalPlan::Join {
                    left,
                    right,
                    condition,
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                    ..
                } => {
                    let (on, _) = split_reorder_condition(
                        condition.as_ref(),
                        &left.schema_ref(),
                        &right.schema_ref(),
                    );
                    let external = |e| {
                        single_owner_leaf(e, owners)
                            .is_some_and(|i| !self.subtree_leaves.contains(&i))
                    };
                    if on.iter().any(|(a, b)| external(a) || external(b))
                        && !on.iter().any(|(a, b)| {
                            join_domain(left, a, stats, ctes).is_some()
                                || join_domain(right, b, stats, ctes).is_some()
                        })
                    {
                        return Err("unknown bridge multiplicity");
                    }
                    pending.extend([left.as_ref(), right.as_ref()]);
                }
                _ => {}
            }
        }
        Ok(true)
    }
}

/// Compare a flattened candidate with delayed bridge filters against single-pass
/// opaque baselines (each delayed bridge individually, plus all together).
/// A candidate is eligible to win only when every bridge it delays has a measured
/// known baseline (`protected ∪ {d}`).
pub(crate) fn select_bridges(
    best: Candidate,
    flat: f64,
    mut search: impl FnMut(&PlanNodes) -> Result<Option<(Candidate, f64)>, goose_ir::IrError>,
) -> Result<Option<(Candidate, f64)>, goose_ir::IrError> {
    if best.delayed.is_empty() {
        return Ok(best.unknown.is_empty().then_some((best, flat)));
    }
    let mut trials: Vec<Vec<*const LogicalPlan>> = best.delayed.iter().map(|&b| vec![b]).collect();
    if best.delayed.len() > 1 {
        trials.push(best.delayed.clone());
    }
    let mut known_masks: Vec<Vec<*const LogicalPlan>> = Vec::with_capacity(trials.len());
    let mut candidates: Vec<(Vec<*const LogicalPlan>, Candidate, f64)> =
        Vec::with_capacity(trials.len() + 1);
    if best.unknown.is_empty() {
        candidates.push((Vec::new(), best, flat));
    }
    for mut nodes in trials {
        nodes.sort_unstable();
        let set: PlanNodes = nodes.iter().copied().collect();
        if let Some((candidate, cost)) = search(&set)?
            && candidate.unknown.is_empty()
        {
            known_masks.push(nodes.clone());
            candidates.push((nodes, candidate, cost));
        }
    }
    let mut winner: Option<(Candidate, f64, usize)> = None;
    for (protected, candidate, cost) in candidates {
        let justified = candidate.delayed.iter().all(|&d| {
            let mut key = protected.clone();
            key.push(d);
            key.sort_unstable();
            key.dedup();
            known_masks.contains(&key)
        });
        if !justified {
            continue;
        }
        let count = protected.len();
        if winner
            .as_ref()
            .is_none_or(|(_, price, prot)| cost < *price || (cost == *price && count > *prot))
        {
            winner = Some((candidate, cost, count));
        }
    }
    Ok(winner.map(|(plan, cost, _)| (plan, cost)))
}

/// None records a visited, unchanged leaf. Its original tree remains available.
type VisitedLeaves = HashMap<*const LogicalPlan, Option<LogicalPlan>>;

/// A protected join can contain several independently optimized inputs.
/// Match against the borrowed tree before cloning any of its children.
#[stacksafe::stacksafe]
fn graft_optimized_leaves(
    plan: &LogicalPlan,
    optimized: &VisitedLeaves,
) -> Result<LogicalPlan, goose_ir::IrError> {
    if let Some(replacement) = optimized.get(&std::ptr::from_ref(plan)) {
        return Ok(replacement.as_ref().unwrap_or(plan).clone());
    }
    if optimized.is_empty()
        || !matches!(
            plan,
            LogicalPlan::Join { .. } | LogicalPlan::Filter { .. } | LogicalPlan::Project { .. }
        )
    {
        return Ok(plan.clone());
    }
    plan.with_new_children(
        plan.children()
            .into_iter()
            .map(|p| graft_optimized_leaves(p, optimized))
            .collect::<Result<_, _>>()?,
    )
}

/// Check each boxed child before taking it out of its original allocation.
/// Intermediate joins still get their own search with the same leaf cache.
#[stacksafe::stacksafe]
fn abandon(
    mut plan: LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    visited: &mut VisitedLeaves,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    if cx.admission {
        return Ok(Transformed::no(plan));
    }
    let mut transformed = false;
    plan.try_for_each_child_mut(|child| {
        if let Some(cached) = visited.remove(&std::ptr::from_ref(child)) {
            if let Some(replacement) = cached {
                *child = replacement;
                transformed = true;
            }
        } else {
            let result = match child {
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                    ..
                } => reorder_component(child.take(), cx, cte_plans, cte_ests, &[], visited)?,
                LogicalPlan::Filter { .. } | LogicalPlan::Project { .. } => {
                    abandon(child.take(), cx, cte_plans, cte_ests, visited)?
                }
                _ => reorder(child.take(), cx, cte_plans, cte_ests, &[])?,
            };
            transformed |= result.transformed;
            *child = result.data;
        }
        Ok::<_, goose_ir::IrError>(())
    })?;
    Ok(Transformed {
        data: plan,
        transformed,
    })
}

fn reorder_component(
    orig_plan: LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    desired: &[ColumnId],
    visited: &mut VisitedLeaves,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    use std::fmt::Write;
    let mut search = |opaque: &PlanNodes| {
        region_candidate(
            &orig_plan, cx, cte_plans, cte_ests, desired, opaque, visited,
        )
    };
    let Some(mut best) = search(&PlanNodes::new())? else {
        return abandon(orig_plan, cx, cte_plans, cte_ests, visited);
    };
    if best.guard_cost {
        let work = |p: &LogicalPlan| join_plan_cost(p, cx.stats, cte_plans, cte_ests).work;
        let flat = work(&best.plan);
        let flat_delays = best.delayed.clone();
        let Some((selected, candidate)) = select_bridges(best, flat, |nodes| {
            cx.report(|out| writeln!(out, "opaque bridge baseline nodes={}", nodes.len()).unwrap());
            Ok(search(nodes)?.map(|trial| {
                let cost = work(&trial.plan);
                (trial, cost)
            }))
        })?
        else {
            cx.report(|out| writeln!(out, "join retained reason=missing bridge baseline").unwrap());
            return abandon(orig_plan, cx, cte_plans, cte_ests, visited);
        };
        best = selected;
        let original = if visited.values().any(Option::is_some) {
            work(&graft_optimized_leaves(&orig_plan, visited)?)
        } else {
            work(&orig_plan)
        };
        // Do not move a residual across a product to save a fraction of one cache line.
        let accepted = original - candidate >= 1.;
        cx.report(|out| {
            if !flat_delays.is_empty() {
                let winner = if best.delayed == flat_delays {
                    "flattened"
                } else {
                    "opaque"
                };
                writeln!(
                    out,
                    "bridge work flattened={flat} selected={candidate} preferred={winner}"
                )
                .unwrap();
            }
            writeln!(
                out,
                "join work original={original} candidate={candidate} accepted={accepted}"
            )
            .unwrap()
        });
        if !accepted {
            return abandon(orig_plan, cx, cte_plans, cte_ests, visited);
        }
    }
    if same_join_structure_root(&best.plan, &orig_plan, visited) {
        if !visited.values().any(Option::is_some) {
            return Ok(Transformed::no(orig_plan));
        }
        let grafted = graft_optimized_leaves(&orig_plan, visited)?;
        return Ok(Transformed {
            transformed: grafted != orig_plan,
            data: grafted,
        });
    }
    Ok(Transformed {
        transformed: best.plan != orig_plan,
        data: best.plan,
    })
}

fn is_narrowing_identity_project(exprs: &[Expr], schema: &Schema, input_schema: &Schema) -> bool {
    if exprs.len() != schema.len() || schema.len() >= input_schema.len() {
        return false;
    }
    exprs.iter().zip(&schema.fields).all(|(expr, field)| {
        let id = field.column_id();
        id.is_bound()
            && matches!(expr, Expr::Column { id: cid, .. } if *cid == id)
            && input_schema.fields.iter().any(|f| f.id == Some(id))
    })
}

fn collect_conjunct_refs<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr {
        left,
        op: goose_ir::BinaryOp::And,
        right,
        ..
    } = expr
    {
        collect_conjunct_refs(left, out);
        collect_conjunct_refs(right, out);
    } else {
        out.push(expr);
    }
}

fn same_conjunction(a: &Expr, b: &Expr) -> bool {
    if a == b {
        return true;
    }
    let mut ca = Vec::new();
    let mut cb = Vec::new();
    collect_conjunct_refs(a, &mut ca);
    collect_conjunct_refs(b, &mut cb);
    if ca.len() != cb.len() {
        return false;
    }
    let mut used = vec![false; cb.len()];
    for ea in ca {
        let Some(pos) = cb
            .iter()
            .enumerate()
            .position(|(i, eb)| !used[i] && ea == *eb)
        else {
            return false;
        };
        used[pos] = true;
    }
    true
}

fn same_conjunction_opt(a: Option<&Expr>, b: Option<&Expr>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(ea), Some(eb)) => same_conjunction(ea, eb),
        _ => false,
    }
}

#[stacksafe::stacksafe]
fn same_join_structure(a: &LogicalPlan, mut b: &LogicalPlan, visited: &VisitedLeaves) -> bool {
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = b
    {
        if is_narrowing_identity_project(exprs, schema, &input.schema_ref()) {
            b = input;
        } else {
            break;
        }
    }
    match (a, b) {
        (
            LogicalPlan::Join {
                left: al,
                right: ar,
                kind: ak,
                condition: ac,
                ..
            },
            LogicalPlan::Join {
                left: bl,
                right: br,
                kind: bk,
                condition: bc,
                ..
            },
        ) => {
            ak == bk
                && same_conjunction_opt(ac.as_ref(), bc.as_ref())
                && same_join_structure(al, bl, visited)
                && same_join_structure(ar, br, visited)
        }
        (
            LogicalPlan::Filter {
                input: ai,
                predicate: ap,
            },
            LogicalPlan::Filter {
                input: bi,
                predicate: bp,
            },
        ) => same_conjunction(ap, bp) && same_join_structure(ai, bi, visited),
        _ => {
            let expected = visited
                .get(&std::ptr::from_ref(b))
                .and_then(Option::as_ref)
                .unwrap_or(b);
            a == expected
        }
    }
}

fn same_join_structure_root(
    candidate: &LogicalPlan,
    original: &LogicalPlan,
    visited: &VisitedLeaves,
) -> bool {
    // `region_candidate` wraps the reordered join tree in a single `Project` only when
    // column order or aliases differ from `orig_schema`. Peel that root wrapper if it
    // only projects bare columns with matching bound `ColumnId`s.
    let cand_inner = match candidate {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } if exprs.len() == schema.len()
            && exprs.iter().zip(&schema.fields).all(|(expr, field)| {
                let id = field.column_id();
                id.is_bound() && matches!(expr, Expr::Column { id: cid, .. } if *cid == id)
            }) =>
        {
            input.as_ref()
        }
        other => other,
    };
    same_join_structure(cand_inner, original, visited)
}

fn region_candidate(
    orig_plan: &LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    desired: &[ColumnId],
    opaque: &PlanNodes,
    optimized: &mut VisitedLeaves,
) -> Result<Option<Candidate>, goose_ir::IrError> {
    use std::fmt::Write;
    let stats = cx.stats;
    let reject = |reason: &str| {
        cx.report(|out| writeln!(out, "join path=abandoned reason={reason}").unwrap());
        Ok(None)
    };
    let orig_schema = orig_plan.schema();
    let mut region = JoinRegion::default();
    let root_remap = region
        .collect(orig_plan, opaque)
        .expect("root is an inner or cross join");
    let JoinRegion {
        leaves: leaf_refs,
        on: raw_on,
        filters: raw_filter_refs,
        aliases,
    } = region;
    let root = std::ptr::from_ref(orig_plan);
    if cx.admission
        && (!(3..=12).contains(&leaf_refs.len())
            || leaf_refs.iter().any(|p| admission_leaf(p).is_none()))
    {
        return reject("admission constraints");
    }
    let mut filters = Vec::new();
    let mut final_filter = None;
    let mut bridges = Vec::new();
    let mut owners = HashMap::new();
    let groups = {
        // Require pairwise-disjoint bound leaf ColumnIds so references never collide.
        for (i, leaf) in leaf_refs.iter().enumerate() {
            for field in &leaf.schema_ref().fields {
                let id = field.column_id();
                if !id.is_bound() || owners.insert(id, i).is_some() {
                    return reject("ambiguous column ownership");
                }
            }
        }
        // Flattening erases projection scopes. A name introduced on one side
        // must never redirect a sibling output or a residual on the other side.
        let mut seen = HashSet::new();
        for key in aliases {
            if owners.contains_key(&key) || !seen.insert(key) {
                return reject("ambiguous projection alias");
            }
        }
        if !root_remap.is_empty() {
            seen.clear();
            for field in &orig_schema.fields {
                let key = field.column_id();
                if !key.is_bound() {
                    return reject("ambiguous output mapping");
                }
                let source = root_remap.get(&key).and_then(column_id).unwrap_or(key);
                if !seen.insert(key) || !owners.contains_key(&source) {
                    return reject("ambiguous output mapping");
                }
            }
        }
        // Preflight every key and required residual before any domain lookup.
        // Even one lookup may scan an entire in-memory column.
        let mut edges = Vec::with_capacity(raw_on.len());
        for (left_expr, right_expr) in raw_on {
            let pair = single_owner_leaf(&left_expr, &owners)
                .zip(single_owner_leaf(&right_expr, &owners))
                .filter(|(l, r)| l != r);
            let Some((left_leaf, right_leaf)) = pair else {
                return reject("key ownership");
            };
            if [(left_leaf, &left_expr), (right_leaf, &right_expr)]
                .into_iter()
                .any(|(owner, e)| {
                    !e.is_infallible()
                        && !expr_supports_numeric_bound(e, &leaf_refs[owner].schema_ref(), false)
                })
            {
                return reject("fallible join expression");
            }
            edges.push(EquiEdge {
                left_leaf,
                right_leaf,
                left_expr,
                right_expr,
            });
        }
        // A protected input can contain the region's only equality.
        // Price the remaining singleton components in the retry.
        if edges.is_empty() && opaque.is_empty() {
            return reject("disconnected equijoin graph");
        }
        // A residual can span leaves. Resolve each slot against its own input,
        // never against facts implied by another edge or residual.
        let schema = std::cell::LazyCell::new(|| {
            Schema::new(
                leaf_refs
                    .iter()
                    .flat_map(|p| p.schema_ref().fields.clone())
                    .collect(),
            )
        });
        let supported_filter = |expr: &Expr| {
            if expr.is_infallible() {
                return true;
            }
            let Expr::BinaryExpr {
                left, op, right, ..
            } = expr
            else {
                return false;
            };
            op.is_comparison()
                && left.get_type().is_integer()
                && left.get_type() == right.get_type()
                && [left, right]
                    .into_iter()
                    .all(|e| expr_supports_numeric_bound(e, &schema, false))
        };
        let mut residuals = Vec::new();
        let mut connectivity = std::cell::LazyCell::new(|| {
            let mut eq = crate::algebra::EquivClasses::new();
            for i in 0..leaf_refs.len() {
                eq.add(i);
            }
            eq
        });
        let mut through = 0;
        for residual in raw_filter_refs {
            let parts = split_conjunction(residual.predicate.clone());
            if !parts.iter().all(supported_filter) {
                if residual.node == root {
                    final_filter = Some(residual.predicate);
                    continue;
                }
                return reject("fallible join expression");
            }
            if residual.node != root {
                // Postorder edges from earlier siblings are disjoint. This prefix
                // includes the current join's edges but no ancestor equalities.
                for edge in &edges[through..residual.edge_count] {
                    connectivity.union(edge.left_leaf, edge.right_leaf);
                }
                through = residual.edge_count;
                for part in &parts {
                    let mut refs = HashSet::new();
                    part.referenced_column_ids(&mut refs);
                    let mut groups = refs
                        .iter()
                        .filter_map(|key| owners.get(key).map(|&i| connectivity.find(i)));
                    if let Some(first) = groups.next()
                        && groups.any(|g| g != first)
                    {
                        bridges.push(Bridge {
                            node: residual.node,
                            refs,
                            subtree_leaves: residual.subtree_leaves.clone(),
                        });
                    }
                }
            }
            residuals.push((residual, parts));
        }
        let groups = components(leaf_refs.len(), edges);
        if cx.admission && groups.len() > 1 {
            return reject("disconnected equijoin graph");
        }
        if groups.len() == 1 && final_filter.is_some() {
            return reject("fallible join expression");
        }

        // Only structurally eligible regions can reach the statistics provider.
        let bounds = crate::algebra::BoundLookup::new(stats, cte_plans);
        let safe = |expr: &Expr, owner: usize| {
            let leaf = leaf_refs[owner];
            expr.is_infallible()
                || matches!(
                    expr_numeric_bound(expr, &leaf.schema_ref(), false, &|slot| bounds
                        .column(leaf, slot)),
                    Some(NumericBound::Integer(..))
                )
        };
        for (indices, edges) in &groups {
            if edges.iter().any(|edge| {
                !safe(&edge.left_expr, indices[edge.left_leaf])
                    || !safe(&edge.right_expr, indices[edge.right_leaf])
            }) {
                return reject("fallible join expression");
            }
        }
        let safe_filter = |expr: &Expr| {
            if expr.is_infallible() {
                return true;
            }
            let Expr::BinaryExpr { left, right, .. } = expr else {
                return false;
            };
            [left, right].into_iter().all(|e| {
                matches!(
                    expr_numeric_bound(e, &schema, false, &|i| {
                        let key = schema.field(i).column_id();
                        let leaf = leaf_refs[*owners.get(&key)?];
                        bounds.column(leaf, leaf.schema_ref().index_of_id(key)?)
                    }),
                    Some(NumericBound::Integer(..))
                )
            })
        };
        for (residual, parts) in residuals {
            if parts.iter().all(safe_filter) {
                filters.extend(parts);
            } else if residual.node == root && groups.len() > 1 {
                // Preserve short circuiting and evaluate on exactly the original matches.
                final_filter = Some(residual.predicate);
            } else {
                return reject("fallible join expression");
            }
        }
        groups
    };
    let component_count = groups.len();
    let disconnected = component_count > 1;
    let target: Vec<_> = desired
        .iter()
        .filter(|_| !disconnected)
        .map(|key| root_remap.get(key).and_then(bare_column_id).unwrap_or(*key))
        .collect();
    let guard_cost = disconnected || !bridges.is_empty();
    let mut leaf_nodes = PlanNodes::new();
    let mut plans = Vec::with_capacity(groups.len());
    for (indices, edges) in groups {
        let leaves = indices
            .iter()
            .map(|&i| {
                let leaf = leaf_refs[i];
                let node = std::ptr::from_ref(leaf);
                // Both a protected subtree and an independently retried
                // child can include leaves from an earlier search.
                if !opaque.is_empty() || optimized.contains_key(&node) {
                    return graft_optimized_leaves(leaf, optimized);
                }
                let child = reorder(leaf.clone(), cx, cte_plans, cte_ests, &[])?;
                optimized.insert(node, child.transformed.then(|| child.data.clone()));
                Ok::<_, goose_ir::IrError>(child.data)
            })
            .collect::<Result<Vec<_>, _>>()?;
        // Map component-internal residual non-equi predicates to local leaf bitmasks
        // so subset costing accounts for cross-table non-equi selectivity without
        // disabling equivalent equality-basis enumeration.
        let mut comp_owners = HashMap::new();
        for (local_i, &orig_i) in indices.iter().enumerate() {
            for field in &leaf_refs[orig_i].schema_ref().fields {
                let id = field.column_id();
                if id.is_bound() {
                    comp_owners.insert(id, local_i);
                }
            }
        }
        let mut comp_residuals: Vec<(u64, f64)> = Vec::new();
        for f in &filters {
            let mut ids = HashSet::new();
            f.referenced_column_ids(&mut ids);
            if ids.is_empty() {
                continue;
            }
            let mut mask = 0u64;
            let mut all_local = true;
            for id in ids {
                if let Some(&local_i) = comp_owners.get(&id) {
                    if local_i < 64 {
                        mask |= 1u64 << local_i;
                    } else {
                        all_local = false;
                        break;
                    }
                } else {
                    all_local = false;
                    break;
                }
            }
            if all_local && mask.count_ones() >= 2 {
                comp_residuals.push((mask, estimate_predicate_selectivity(f)));
            }
        }
        let (tree, edges) = if leaves.len() == 1 {
            (JoinTree::Leaf(0), edges)
        } else if let Some(result) = search_connected(
            &leaves,
            edges,
            &comp_residuals,
            true,
            cx,
            cte_plans,
            cte_ests,
            &target,
        ) {
            result
        } else {
            return reject("no legal tree");
        };
        let mut available = leaves
            .into_iter()
            .map(|plan| {
                let leaf = Box::new(plan);
                if !bridges.is_empty() {
                    leaf_nodes.insert(std::ptr::from_ref(leaf.as_ref()));
                }
                Some(leaf)
            })
            .collect::<Vec<_>>();
        let plan = tree.build(&mut available, &edges, &mut filters).0;
        let rows = if disconnected {
            cx.estimate(&plan, cte_plans, cte_ests)
                .cardinality()
                .est_rows
        } else {
            0.0
        };
        plans.push((rows, plan));
    }
    if disconnected {
        plans.sort_by(|a, b| a.0.total_cmp(&b.0));
    }
    let mut plan = *plans
        .into_iter()
        .map(|(_, p)| p)
        .reduce(|left, right| join_inputs(left, right, Vec::new(), &mut filters))
        .unwrap();
    if !filters.is_empty() {
        return reject("unplaced residual");
    }
    if let Some(predicate) = final_filter {
        if !covered_by(&predicate, &plan.schema_ref()) {
            return reject("unplaced residual");
        }
        plan = LogicalPlan::Filter {
            input: Box::new(plan),
            predicate,
        };
    }
    let mut delayed = Vec::new();
    let mut unknown = PlanNodes::new();
    for bridge in &bridges {
        match bridge.delayed(&plan, &leaf_nodes, &owners, stats, cte_plans) {
            Ok(false) => continue,
            Ok(true) => {}
            Err(reason) => {
                cx.report(|out| writeln!(out, "join candidate rejected reason={reason}").unwrap());
                unknown.insert(bridge.node);
            }
        }
        // Conjuncts of a single node are contiguous in collection order.
        if delayed.last() != Some(&bridge.node) {
            delayed.push(bridge.node);
        }
    }
    if disconnected {
        cx.report(|out| writeln!(out, "join path=cross components={component_count}").unwrap());
    }
    let plan = if root_remap.is_empty() && plan.schema() == orig_schema {
        plan
    } else {
        let exprs = orig_schema
            .fields
            .iter()
            .map(|f| {
                root_remap
                    .get(&f.column_id())
                    .cloned()
                    .unwrap_or_else(|| col_ref(f))
            })
            .collect();
        LogicalPlan::Project {
            input: Box::new(plan),
            exprs,
            schema: orig_schema,
        }
    };
    Ok(Some(Candidate {
        plan,
        guard_cost,
        delayed,
        unknown,
    }))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Connected search coordinates leaves, edges, cross-table residuals, equivalent bases, and layout hints"
)]
fn search_connected(
    leaves: &[LogicalPlan],
    mut edges: Vec<EquiEdge>,
    residuals: &[(u64, f64)],
    allow_equivalents: bool,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    desired: &[ColumnId],
) -> Option<(JoinTree, Vec<EquiEdge>)> {
    use std::fmt::Write;
    let stats = cx.stats;
    let sources: Vec<_> = leaves
        .iter()
        .map(|leaf| cx.estimate(leaf, cte_plans, cte_ests))
        .collect();
    let ests: Vec<_> = sources.iter().map(|e| e.cardinality()).collect();
    let path = match leaves.len() {
        2 => SearchPath::Binary,
        _ if cx.admission => SearchPath::Admission,
        3..=12 => SearchPath::Enumerate,
        _ => SearchPath::Greedy,
    };
    if let Some(trace) = cx.trace {
        let mut trace = trace.borrow_mut();
        let component = trace.scan_components.len();
        trace.scan_components.push(
            leaves
                .iter()
                .map(|p| scan_leaf(p).map(|(_, table)| table.to_owned()))
                .collect(),
        );
        writeln!(
            trace.text,
            "join component={component} path={} leaves={}",
            path.label(),
            leaves.len()
        )
        .unwrap();
    }
    cx.report(|out| {
        for (i, ((leaf, est), evidence)) in leaves.iter().zip(&ests).zip(&sources).enumerate() {
            let table = admission_leaf(leaf).unwrap_or("<subplan>");
            writeln!(
                out,
                "leaf id={i} table={table} base={} rows={} base_evidence={} rows_evidence={}",
                est.base_rows, est.est_rows, evidence.base, evidence.output
            )
            .unwrap();
        }
        for edge in &edges {
            writeln!(
                out,
                "edge left={} right={} keys={}={}",
                edge.left_leaf, edge.right_leaf, edge.left_expr, edge.right_expr
            )
            .unwrap();
        }
    });
    let price_pairs = |edges: &[EquiEdge]| {
        price_join_pairs(
            leaves,
            &ests,
            &sources,
            edges,
            stats,
            cte_plans,
            cx.trace.is_some(),
        )
    };
    let tree = match path {
        SearchPath::Binary => {
            // The two orientations share the same output distribution. Only
            // materialize its evidence if the caller asks for a trace.
            cx.report(|out| price_pairs(&edges).write_risks(out, 0));
            // Output work cancels. Keep the right build on ties without
            // requesting key statistics to estimate the shared result.
            let work = |build: usize, probe: usize| {
                JoinCostModel::default().estimate_hash_join_cost(
                    ests[build].est_rows,
                    leaves[build].schema_ref().nominal_row_bytes(),
                    ests[probe].est_rows,
                    0.,
                    0,
                )
            };
            // Equal fallback counts provide no cardinality evidence for a swap.
            let unmeasured_tie =
                ests[0].est_rows == ests[1].est_rows && sources.iter().all(|e| e.uses_default());
            let (probe, build) = if !unmeasured_tie && work(0, 1) < work(1, 0) {
                (1, 0)
            } else {
                (0, 1)
            };
            Some(JoinTree::join(JoinTree::Leaf(probe), JoinTree::Leaf(build)))
        }
        SearchPath::Admission => {
            if allow_equivalents {
                equivalent::prepare_bases(leaves, &mut edges, Some(&ests));
            }
            admission_tree(leaves, &ests, &edges)
        }
        SearchPath::Enumerate => {
            let alternatives = if allow_equivalents {
                equivalent::bases(leaves, &mut edges)
            } else {
                Vec::new()
            };
            let mut evidence = cx.trace.map(|_| Vec::new());
            let mut graphs: Vec<_> = std::iter::once(std::mem::take(&mut edges))
                .chain(alternatives)
                .enumerate()
                .map(|(i, basis)| {
                    let pricing = price_pairs(&basis);
                    cx.report(|out| {
                        pricing.write_risks(out, i);
                        for factor in &pricing.factors {
                            write!(
                                out,
                                "factor basis={i} mask={} multiplier={} model={}",
                                factor.pair, factor.factor, factor.model
                            )
                            .unwrap();
                            for (left, right, a, b) in &factor.inputs {
                                write!(out, " keys={left}={right} ndv_left={a} ndv_right={b}")
                                    .unwrap();
                            }
                            out.push('\n');
                        }
                    });
                    let dp_residuals: Vec<(usize, f64)> =
                        residuals.iter().map(|&(m, s)| (m as usize, s)).collect();
                    let (neighbors, rows, origin) = price_subsets_with_residuals(
                        &ests,
                        &basis,
                        &pricing,
                        cx.trace.map(|_| sources.as_slice()),
                        &dp_residuals,
                    );
                    if let Some(evidence) = &mut evidence {
                        evidence.push(origin);
                    }
                    (basis, neighbors, rows)
                })
                .collect();
            // Subsets shared by equivalent bases must carry the same fanout estimate.
            // This also prices the smaller dimension-first join output before its exchange.
            let mut picked = cx
                .trace
                .map(|_| vec![SubsetSource::Disconnected; 1 << leaves.len()]);
            let mut select = |basis: usize, set: usize| {
                if let (Some(chosen), Some(origins)) = (&mut picked, &evidence) {
                    chosen[set] = origins[basis][set];
                }
            };
            let rows = if graphs.len() == 1 {
                if cx.trace.is_some() {
                    for set in 1..graphs[0].2.len() {
                        if equivalent::reachable(set, &graphs[0].1) {
                            select(0, set);
                        }
                    }
                }
                std::mem::take(&mut graphs[0].2)
            } else {
                equivalent::common_rows(&graphs, select)
            };
            if let (Some(trace), Some(picked)) = (cx.trace, picked) {
                let mut trace = trace.borrow_mut();
                let component = trace.scan_components.len() - 1;
                for (mask, (&price, origin)) in rows.iter().zip(picked).enumerate().skip(1) {
                    let (cost_rows, point, upper, source) = if mask.is_power_of_two() {
                        let evidence = sources[mask.trailing_zeros() as usize].output;
                        (
                            Some(price),
                            evidence.point(),
                            evidence.certificate().map(|c| c.0),
                            evidence.to_string(),
                        )
                    } else {
                        let cost = (!matches!(origin, SubsetSource::Disconnected)).then_some(price);
                        let point = cost.filter(|_| !matches!(origin, SubsetSource::Uncertain));
                        (cost, point, None, origin.label().to_owned())
                    };
                    let display = cost_rows.map_or_else(
                        || "n/a".to_owned(),
                        |n| {
                            let rounded = n.round();
                            if !mask.is_power_of_two()
                                && (n - rounded).abs() <= f64::EPSILON * n.abs() * 2.0
                            {
                                rounded.to_string()
                            } else {
                                n.to_string()
                            }
                        },
                    );
                    writeln!(
                        trace.text,
                        "subset mask={mask} rows={display} source={source}"
                    )
                    .unwrap();
                    let leaf_columns = mask.is_power_of_two().then(|| {
                        leaves[mask.trailing_zeros() as usize]
                            .schema()
                            .fields
                            .iter()
                            .map(|field| field.name.clone())
                            .collect()
                    });
                    trace.subsets.push(PricedSubset {
                        leaf_columns,
                        component,
                        mask,
                        cost_rows,
                        point,
                        upper,
                        source,
                    });
                }
            }
            let layouts = (cx.pool.workers > 1 && (3..=12).contains(&leaves.len()))
                .then(|| {
                    let leaf_hints: Vec<_> = leaves
                        .iter()
                        .map(|leaf| estimated_leaf_layout(leaf, cx, cte_plans, cte_ests))
                        .collect();
                    let root_target: Option<Vec<(usize, usize)>> = (!desired.is_empty())
                        .then(|| {
                            desired
                                .iter()
                                .map(|&key| {
                                    leaves.iter().enumerate().find_map(|(i, leaf)| {
                                        Some((i, leaf.schema_ref().index_of_id(key)?))
                                    })
                                })
                                .collect()
                        })
                        .flatten();
                    graphs
                        .iter()
                        .map(|(basis, _, _)| {
                            partitioned::Layout::new_with_hints(
                                leaves,
                                basis,
                                &rows,
                                cx.pool,
                                &leaf_hints,
                                root_target.as_deref(),
                            )
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .flatten();
            if layouts.is_some() {
                cx.report(|out| {
                    writeln!(
                        out,
                        "join layout-aware workers={} leaves={}",
                        cx.pool.workers,
                        leaves.len()
                    )
                    .unwrap()
                });
            }
            let mut best = None;
            for (i, (basis, neighbors, _)) in graphs.into_iter().enumerate() {
                // Price every equivalent basis in the same units. An unproved layout
                // falls back to row costs for the entire equivalence class.
                let candidate = match &layouts {
                    Some(layouts) if leaves.len() <= 8 => {
                        partitioned::search::<4>(&neighbors, &rows, Some(&layouts[i]))
                    }
                    Some(layouts) => partitioned::search::<2>(&neighbors, &rows, Some(&layouts[i])),
                    None => partitioned::search::<1>(&neighbors, &rows, None),
                };
                cx.report(|out| {
                    if let Some((tree, cost)) = &candidate {
                        writeln!(out, "candidate basis={i} tree={tree} cost={cost}").unwrap();
                    }
                });
                if let Some((tree, cost)) =
                    candidate.filter(|(_, cost)| best.as_ref().is_none_or(|(_, old)| cost < old))
                {
                    best = Some((tree, cost));
                    edges = basis;
                }
            }
            best.map(|(tree, _)| tree)
        }
        SearchPath::Greedy => {
            idp::idp_tree(leaves, &ests, &sources, &edges, residuals, cx, cte_plans)
        }
    };
    let tree = tree?;
    cx.report(|out| writeln!(out, "chosen tree={tree}").unwrap());
    Some((tree, edges))
}

impl std::fmt::Display for JoinTree {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Leaf(n) => write!(f, "{n}"),
            Self::Join(l, r) => write!(f, "({l},{r})"),
        }
    }
}

impl JoinTree {
    fn join(l: Self, r: Self) -> Self {
        Self::Join(Box::new(l), Box::new(r))
    }

    fn build(
        self,
        leaves: &mut [Option<Box<LogicalPlan>>],
        edges: &[EquiEdge],
        filters: &mut Vec<Expr>,
    ) -> (Box<LogicalPlan>, HashSet<usize>) {
        let (l, r) = match self {
            Self::Leaf(i) => return (leaves[i].take().unwrap(), HashSet::from([i])),
            Self::Join(l, r) => (l, r),
        };
        let (left, mut left_group) = l.build(leaves, edges, filters);
        let (right, right_group) = r.build(leaves, edges, filters);
        let mut on = Vec::new();
        for e in edges {
            if left_group.contains(&e.left_leaf) && right_group.contains(&e.right_leaf) {
                on.push((e.left_expr.clone(), e.right_expr.clone()));
            } else if left_group.contains(&e.right_leaf) && right_group.contains(&e.left_leaf) {
                on.push((e.right_expr.clone(), e.left_expr.clone()));
            }
        }
        left_group.extend(right_group);
        (join_inputs(left, right, on, filters), left_group)
    }
}

fn join_inputs(
    left: Box<LogicalPlan>,
    right: Box<LogicalPlan>,
    on: Vec<(Expr, Expr)>,
    filters: &mut Vec<Expr>,
) -> Box<LogicalPlan> {
    let schema = left.schema().merge(&right.schema_ref());
    let (ready, remaining) = std::mem::take(filters)
        .into_iter()
        .partition(|f| covered_by(f, &schema));
    *filters = remaining;
    if on.is_empty() {
        let join = LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema,
        };
        Box::new(match combine_conjunction(ready) {
            Some(predicate) => LogicalPlan::Filter {
                input: Box::new(join),
                predicate,
            },
            None => join,
        })
    } else {
        // Match `PredicatePushdown` and `NarrowJoinProject`: keep two-sided `OR`
        // disjunctions in a `Filter` above `Inner` joins so disjunction narrowing can
        // rewrite them, and place non-`OR` residuals directly in `Join.condition` so
        // `JoinReorder` and `PredicatePushdown` never ping-pong and blocked outer-join
        // `ON`-predicate safety guards stay intact.
        let (or_filters, join_filters): (Vec<_>, Vec<_>) = ready.into_iter().partition(|f| {
            matches!(
                f,
                Expr::BinaryExpr {
                    op: goose_ir::BinaryOp::Or,
                    ..
                }
            )
        });
        let join = LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: goose_ir::join_condition(on, combine_conjunction(join_filters)),
            schema,
        };
        Box::new(match combine_conjunction(or_filters) {
            Some(predicate) => LogicalPlan::Filter {
                input: Box::new(join),
                predicate,
            },
            None => join,
        })
    }
}

impl std::fmt::Display for FactorModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ForeignKey => "fk-overlap",
            Self::ManyToMany => "many-to-many",
            Self::Composite => "composite-domain",
        })
    }
}

impl PairPricing {
    fn write_risks(&self, out: &mut String, basis: usize) {
        use std::fmt::Write;
        for risk in &self.risks {
            let (mask, e) = (risk.pair, risk.estimate);
            write!(out, "join estimate basis={basis} mask={mask} assumed_domain={} capped_floor={} floor_source={} risk={} risk_source={}", e.assumed_domain, e.capped_floor.costing_value(), e.capped_floor.source(), e.risk, JoinEstimate::RISK_SOURCE).unwrap();
            if let Some(upper) = e.upper {
                writeln!(
                    out,
                    " upper={} upper_source={}",
                    upper.costing_value(),
                    upper.source()
                )
                .unwrap();
            } else {
                out.push_str(" upper=unknown\n");
            }
        }
    }
}

pub(crate) fn bare_column_id(expr: &Expr) -> Option<ColumnId> {
    column_id(expr)
}

/// Returns `true` when `set` contains an alternative path between `pf.left_leaf` and
/// `pf.right_leaf` that constrains both endpoints on columns distinct from the single M:N key
/// `(ki, kj)` — i.e., a true multi-key join cycle rather than a redundant equivalence triangle.
fn has_independent_cycle(set: u64, pf: &FanoutEdge, edges: &[EquiEdge]) -> bool {
    let mut visited = 1u64 << pf.left_leaf;
    let target = 1u64 << pf.right_leaf;
    let mut changed = true;
    while changed {
        changed = false;
        for e in edges {
            if (e.left_leaf == pf.left_leaf && e.right_leaf == pf.right_leaf)
                || (e.left_leaf == pf.right_leaf && e.right_leaf == pf.left_leaf)
            {
                continue;
            }
            if set & (1u64 << e.left_leaf) == 0 || set & (1u64 << e.right_leaf) == 0 {
                continue;
            }
            if let Some((ki, kj)) = pf.fanout_key_cols {
                // Wrapping the fanout key in a predicate or cast still depends
                // on that key. Such an edge cannot establish a second constraint.
                let uses_key = |expr: &Expr, key: ColumnId| {
                    expr.any_expr(&mut |node| column_id(node) == Some(key))
                };
                let touches_same_left = (e.left_leaf == pf.left_leaf && uses_key(&e.left_expr, ki))
                    || (e.right_leaf == pf.left_leaf && uses_key(&e.right_expr, ki));
                let touches_same_right = (e.left_leaf == pf.right_leaf
                    && uses_key(&e.left_expr, kj))
                    || (e.right_leaf == pf.right_leaf && uses_key(&e.right_expr, kj));
                if touches_same_left || touches_same_right {
                    continue;
                }
            }
            if visited & (1u64 << e.left_leaf) != 0 && visited & (1u64 << e.right_leaf) == 0 {
                visited |= 1u64 << e.right_leaf;
                changed = true;
            } else if visited & (1u64 << e.right_leaf) != 0 && visited & (1u64 << e.left_leaf) == 0
            {
                visited |= 1u64 << e.left_leaf;
                changed = true;
            }
        }
        if visited & target != 0 {
            return true;
        }
    }
    false
}

fn uniform_join_estimate(ei: CardinalityEstimate, ej: CardinalityEstimate) -> f64 {
    let uniform_sel = (ei.est_rows / ei.base_rows.max(1.)).clamp(1e-6, 1.)
        * (ej.est_rows / ej.base_rows.max(1.)).clamp(1e-6, 1.);
    (ei.base_rows.max(ej.base_rows) * uniform_sel).max(1.)
}

/// Select a single-key model from the distinct counts reported with its factor.
pub(crate) fn single_key_factor(
    ei: CardinalityEstimate,
    ej: CardinalityEstimate,
    left_ndv: Estimate<u64>,
    right_ndv: Estimate<u64>,
    ranges_overlap: impl FnOnce() -> bool,
) -> Option<(f64, FactorModel)> {
    let (a, b) = (left_ndv.costing_value(), right_ndv.costing_value());
    let uniform = uniform_join_estimate(ei, ej);
    if let Some(fk) = foreign_key_overlap(ei, ej, a, b, uniform)
        .or_else(|| foreign_key_overlap(ej, ei, b, a, uniform))
    {
        let factor = (fk / uniform).clamp(0.05, 20.0);
        return ((factor - 1.).abs() > 1e-3).then_some((factor, FactorModel::ForeignKey));
    }
    let (a, b) = (a as f64, b as f64);
    if a * 2.0 < ei.base_rows && b * 2.0 < ej.base_rows {
        // Without observed key populations and compatible ranges, the uniform
        // frequency model has too little evidence to price extreme fanout.
        const UNVERIFIED_FANOUT_CAP: f64 = 1_000.;
        let fanout = ei.base_rows.min(ej.base_rows) / a.max(b).max(1.);
        let observed = |ndv| {
            matches!(
                ndv,
                Estimate::Exact { value: 1.., .. } | Estimate::Sketch { point: 1.., .. }
            )
        };
        let factor = if fanout > UNVERIFIED_FANOUT_CAP
            && observed(left_ndv)
            && observed(right_ndv)
            && ranges_overlap()
        {
            fanout
        } else {
            fanout.min(UNVERIFIED_FANOUT_CAP)
        };
        return (factor > 1.05).then_some((factor, FactorModel::ManyToMany));
    }
    None
}

fn retained_join(mut plan: &LogicalPlan) -> bool {
    while let LogicalPlan::Filter { input, .. } | LogicalPlan::Project { input, .. } = plan {
        plan = input;
    }
    matches!(
        plan,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            ..
        }
    )
}

/// Price equality keys using measured factors or an explicit model of the unknown domain.
fn price_join_pairs(
    leaves: &[LogicalPlan],
    estimates: &[CardinalityEstimate],
    sources: &[RowEstimate],
    edges: &[EquiEdge],
    stats: Option<&dyn StatisticsProvider>,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    capture: bool,
) -> PairPricing {
    let domain_sizes = equivalent::domain_sizes(leaves, edges, estimates);
    let mut cte_props = HashMap::with_capacity(cte_plans.len());
    let mut cte_ids: Vec<u64> = cte_plans.keys().copied().collect();
    cte_ids.sort_unstable();
    for id in cte_ids {
        if let Some(plan) = cte_plans.get(&id) {
            let props = goose_ir::properties::LogicalProperties::in_scope(plan, &cte_props);
            cte_props.insert(id, props);
        }
    }
    let leaf_props: Vec<goose_ir::properties::LogicalProperties> = leaves
        .iter()
        .map(|leaf| goose_ir::properties::LogicalProperties::in_scope(leaf, &cte_props))
        .collect();
    let mut risks = Vec::new();
    let mut pairs = std::collections::BTreeMap::<(usize, usize), Vec<(&Expr, &Expr)>>::new();
    for e in edges {
        let (i, j, l, r) = if e.left_leaf < e.right_leaf {
            (e.left_leaf, e.right_leaf, &e.left_expr, &e.right_expr)
        } else {
            (e.right_leaf, e.left_leaf, &e.right_expr, &e.left_expr)
        };
        pairs.entry((i, j)).or_default().push((l, r));
    }
    let factors = pairs
        .into_iter()
        .filter_map(|((i, j), keys)| {
            let (ei, ej) = (estimates[i], estimates[j]);
            let mut inputs = Vec::new();
            let domains = |l: &Expr, r: &Expr| {
                let lookup = |t: &str, c: &str| stats?.equi_join_distinct_estimate(t, c);
                [
                    key_domain(&leaves[i], l, cte_plans, lookup),
                    key_domain(&leaves[j], r, cte_plans, lookup),
                ]
            };
            let keys: Vec<_> = keys
                .into_iter()
                .map(|(l, r)| (l, r, domains(l, r)))
                .collect();
            let left_slots: Vec<usize> = keys
                .iter()
                .filter_map(|(l, _, _)| {
                    goose_ir::properties::direct_slot(l, &leaves[i].schema_ref())
                })
                .collect();
            let right_slots: Vec<usize> = keys
                .iter()
                .filter_map(|(_, r, _)| {
                    goose_ir::properties::direct_slot(r, &leaves[j].schema_ref())
                })
                .collect();
            let unique_left = leaf_props[i].unique_on(&left_slots);
            let unique_right = leaf_props[j].unique_on(&right_slots);
            let has_unique_side = unique_left || unique_right;
            let limits = [i, j].map(|leaf| sources[leaf].output.upper_bound());
            let tuple_size = ei.base_rows.min(ej.base_rows);
            // A provably unique join side (e.g. GROUP BY / DISTINCT / single-row leaf)
            // bounds per-row multiplicity to <= 1, ruling out unknown M:N fanout risk.
            let uncertainty = if has_unique_side {
                None
            } else {
                match keys.as_slice() {
                    [(l, _, evidence)] => {
                        let size = bare_column_id(l)
                            .and_then(|key| domain_sizes.get(&(i, key)).copied())
                            .unwrap_or(tuple_size);
                        uncertain_join(ei, ej, size, *evidence, limits)
                    }
                    // Marginal caps do not give a point for the joint tuple. With an
                    // incomplete composite key, use the same prior on the tuple domain.
                    keys if keys.iter().any(|(_, _, evidence)| {
                        evidence
                            .iter()
                            .any(|n| n.and_then(Estimate::point).is_none())
                    }) =>
                    {
                        uncertain_join(ei, ej, tuple_size, [None; 2], limits)
                    }
                    _ => None,
                }
            };
            if let Some(estimate) = uncertainty {
                // A cap below both base cardinalities indicates repeated keys
                // on both sides. Keep ordinary dimension-key uncertainty intact.
                let cycle_edge = match keys.as_slice() {
                    [(l, r, _)] if estimate.capped_floor.source() == Provenance::KeyDomain => {
                        bare_column_id(l)
                            .zip(bare_column_id(r))
                            .map(|columns| FanoutEdge {
                                left_leaf: i,
                                right_leaf: j,
                                fanout_key_cols: Some(columns),
                            })
                    }
                    _ => None,
                };
                risks.push(PairRisk {
                    pair: (1u64 << i) | (1u64 << j),
                    input_base: ei.base_rows.max(ej.base_rows).max(1.),
                    estimate,
                    cycle_edge: cycle_edge
                        .filter(|edge| has_independent_cycle(u64::MAX, edge, edges)),
                });
                return None;
            }
            let unique_side_bound = || {
                if !has_unique_side {
                    return None;
                }
                let uniform = uniform_join_estimate(ei, ej);
                let bound = match (unique_left, unique_right) {
                    (true, true) => ei.est_rows.min(ej.est_rows),
                    (true, false) => ej.est_rows,
                    (false, true) => ei.est_rows,
                    (false, false) => return None,
                }
                .max(1.0);
                (bound < uniform * 0.999).then(|| {
                    (
                        (bound / uniform).clamp(0.05, 1.0),
                        FactorModel::ForeignKey,
                        None,
                    )
                })
            };
            let mut ndvs = |l: &Expr, r: &Expr, values: [Option<Estimate<u64>>; 2]| {
                let [Some(a), Some(b)] = values else {
                    return None;
                };
                if capture {
                    inputs.push((l.to_string(), r.to_string(), a, b));
                }
                Some((a, b))
            };
            let measured = if let [(l, r, values)] = keys.as_slice() {
                ndvs(l, r, *values).and_then(|(a, b)| {
                    let ranges_overlap = || {
                        let Some(stats) = stats else {
                            return false;
                        };
                        let pair = key_range(&leaves[i], l, cte_plans, stats)
                            .zip(key_range(&leaves[j], r, cte_plans, stats));
                        pair.is_some_and(|((a, b), (c, d))| {
                            a.sql_partial_cmp(&d).is_some_and(|o| o.is_le())
                                && c.sql_partial_cmp(&b).is_some_and(|o| o.is_le())
                        })
                    };
                    let (factor, model) = single_key_factor(ei, ej, a, b, ranges_overlap)?;
                    let cols = bare_column_id(l).zip(bare_column_id(r));
                    Some((factor, model, cols))
                })
            } else {
                let mut domain = 1.;
                let mut left_keys = HashSet::new();
                let mut right_keys = HashSet::new();
                let mut ok = true;
                for (l, r, values) in keys {
                    let (Some(lid), Some(rid), Some((a, b))) =
                        (column_id(l), column_id(r), ndvs(l, r, values))
                    else {
                        ok = false;
                        break;
                    };
                    if !left_keys.insert(lid) || !right_keys.insert(rid) {
                        ok = false;
                        break;
                    }
                    let (a, b) = (a.costing_value(), b.costing_value());
                    // A near-key often has dependent attributes. Avoid multiplying their domains.
                    if a as f64 * 2. >= ei.base_rows || b as f64 * 2. >= ej.base_rows {
                        ok = false;
                        break;
                    }
                    domain *= a.max(b).max(1) as f64;
                }
                if ok {
                    let ratio = ei.base_rows.min(ej.base_rows) / domain;
                    // Keeping a bridge together can turn two edges to different
                    // tables into one composite key. Retain measured fanout here
                    // so the search does not build on a large intermediate.
                    if ratio >= 1. && !retained_join(&leaves[i]) && !retained_join(&leaves[j]) {
                        None
                    } else {
                        Some((ratio.max(0.05), FactorModel::Composite, None))
                    }
                } else {
                    None
                }
            };
            let (factor, model, fanout_key_cols) = measured.or_else(unique_side_bound)?;
            Some(PairFactor {
                pair: (1u64 << i) | (1u64 << j),
                factor,
                model,
                inputs,
                edge: FanoutEdge {
                    left_leaf: i,
                    right_leaf: j,
                    fanout_key_cols: if model == FactorModel::ManyToMany {
                        fanout_key_cols
                    } else {
                        None
                    },
                },
            })
        })
        .collect();
    PairPricing { factors, risks }
}

#[cfg(feature = "test-utils")]
pub(crate) fn subset_estimates(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
) -> (Vec<usize>, Vec<f64>) {
    let (neighbors, rows, _) =
        price_subsets_with_residuals(ests, edges, &PairPricing::default(), None, &[]);
    (neighbors, rows)
}

#[cfg(feature = "test-utils")]
pub(crate) fn price_subsets(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    pricing: &PairPricing,
    sources: Option<&[RowEstimate]>,
) -> (Vec<usize>, Vec<f64>, Vec<SubsetSource>) {
    price_subsets_with_residuals(ests, edges, pricing, sources, &[])
}

pub(crate) fn price_subsets_with_residuals(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    pricing: &PairPricing,
    sources: Option<&[RowEstimate]>,
    residuals: &[(usize, f64)],
) -> (Vec<usize>, Vec<f64>, Vec<SubsetSource>) {
    let size = 1usize << ests.len();
    let mut origins = if sources.is_some() {
        vec![SubsetSource::Leaf; size]
    } else {
        Vec::new()
    };
    let default_inputs =
        sources
            .unwrap_or_default()
            .iter()
            .enumerate()
            .fold(0, |mask, (i, evidence)| {
                if evidence.uses_default() {
                    mask | (1 << i)
                } else {
                    mask
                }
            });
    let mut adjacency = vec![0; ests.len()];
    for edge in edges {
        adjacency[edge.left_leaf] |= 1 << edge.right_leaf;
        adjacency[edge.right_leaf] |= 1 << edge.left_leaf;
    }
    let mut neighbors = vec![0; size];
    let mut rows = vec![0.; size];
    let mut closed_pairs = Vec::new();
    for set in 1..size {
        let leaf = set.trailing_zeros() as usize;
        let rest = set & (set - 1);
        neighbors[set] = neighbors[rest] | adjacency[leaf];
        if rest == 0 {
            rows[set] = ests[leaf].est_rows;
            continue;
        }
        let mut base = 1.0_f64;
        let mut sel = 1.0;
        for (_, est) in ests.iter().enumerate().filter(|(i, _)| set & (1 << i) != 0) {
            base = base.max(est.base_rows);
            sel *= (est.est_rows / est.base_rows.max(1.)).clamp(1e-6, 1.);
        }
        let internal = edges
            .iter()
            .filter(|e| set & (1 << e.left_leaf) != 0 && set & (1 << e.right_leaf) != 0)
            .count();
        let extra = internal.saturating_sub(set.count_ones() as usize - 1);
        let mut priced_keys = 0;
        let set_u64 = set as u64;
        for pf in &pricing.factors {
            if set_u64 & pf.pair == pf.pair {
                if pf.factor > 1.0 && extra > 0 && has_independent_cycle(set_u64, &pf.edge, edges) {
                    continue;
                }
                sel *= pf.factor;
                if sources.is_some() {
                    priced_keys += pf.inputs.len();
                }
            }
        }
        if sources.is_some() {
            origins[set] = if priced_keys > 0
                && (set & default_inputs != 0 || priced_keys < internal || extra > 0)
            {
                SubsetSource::Mixed
            } else if priced_keys > 0 {
                SubsetSource::Factors
            } else if set & default_inputs != 0 {
                SubsetSource::UniformDefaultInputs
            } else {
                SubsetSource::Uniform
            };
        }
        let mut residual_factor = 1.0_f64;
        if !residuals.is_empty() {
            let mut app: Vec<f64> = residuals
                .iter()
                .filter(|&&(rmask, _)| rmask != 0 && (set & rmask) == rmask)
                .map(|&(_, s)| s)
                .collect();
            if !app.is_empty() {
                residual_factor = goose_ir::stats::combine_conjunctive_selectivities(&mut app);
            }
        }
        let point =
            (base * sel * crate::cardinality::extra_key_selectivity(extra) * residual_factor)
                .max(1.);
        // A second path can constrain a much larger input independently of a
        // smaller partner. A risk on the smaller partner's other key then
        // describes that pair's population, not every row of the larger input.
        closed_pairs.clear();
        let mut constrained_inputs = 0u64;
        if extra > 0 {
            for risk in &pricing.risks {
                if set_u64 & risk.pair == risk.pair
                    && risk
                        .cycle_edge
                        .as_ref()
                        .is_some_and(|edge| has_independent_cycle(set_u64, edge, edges))
                {
                    closed_pairs.push(risk.pair);
                    if risk.input_base == base {
                        constrained_inputs |= risk.pair;
                    }
                }
            }
        }
        rows[set] = pricing
            .risks
            .iter()
            .filter(|risk| set_u64 & risk.pair == risk.pair && !closed_pairs.contains(&risk.pair))
            .fold(point, |largest, risk| {
                let basis = if risk.pair & constrained_inputs != 0 {
                    point * (risk.input_base / base)
                } else {
                    point
                };
                largest.max(price_join_uncertainty(
                    basis,
                    std::iter::once(risk.estimate),
                ))
            });
        if sources.is_some() && rows[set] > point {
            origins[set] = SubsetSource::Uncertain;
        }
    }
    (neighbors, rows, origins)
}

/// The local cost ignores delivery, so a single winner per subset suffices.
#[cfg(feature = "test-utils")]
pub(crate) fn best_connected_tree(neighbors: &[usize], rows: &[f64]) -> Option<JoinTree> {
    partitioned::search::<1>(neighbors, rows, None).map(|(tree, _)| tree)
}

/// Enumerate oriented connected bipartitions in deterministic submask order.
fn connected_splits(set: usize, neighbors: &[usize]) -> impl Iterator<Item = (usize, usize)> + '_ {
    std::iter::successors(Some((set - 1) & set), move |&left| {
        (left != 0).then(|| (left - 1) & set)
    })
    .filter_map(move |left| {
        let right = set ^ left;
        (neighbors[left] & right != 0).then_some((left, right))
    })
}

fn join_work(rows: &[f64], left: usize, right: usize) -> f64 {
    join_step_work(rows[left], rows[right], rows[left | right])
}

pub(crate) fn join_step_work(probe: f64, build: f64, pairs: f64) -> f64 {
    probe + 2.75 * build + pairs
}

fn admission_leaf(input: &LogicalPlan) -> Option<&str> {
    scan_leaf(input).map(|(name, _)| name)
}

fn scan_leaf(mut input: &LogicalPlan) -> Option<(&str, &str)> {
    loop {
        match input {
            LogicalPlan::Filter { input: child, .. }
            | LogicalPlan::Project { input: child, .. } => input = child,
            LogicalPlan::TableScan(s) => {
                let alias = s
                    .schema
                    .fields
                    .first()
                    .and_then(|f| f.qualifier.as_deref())
                    .unwrap_or(&s.table_name);
                return Some((alias, &s.table_name));
            }
            _ => return None,
        }
    }
}

fn admission_tree(
    leaves: &[LogicalPlan],
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
) -> Option<JoinTree> {
    // Visit the smallest connected input pairs first. No subset table or
    // competing execution candidates are constructed during pool admission.
    let mut forest: Vec<_> = (0..ests.len())
        .map(|i| (1usize << i, JoinTree::Leaf(i)))
        .collect();
    let names = leaves
        .iter()
        .map(admission_leaf)
        .collect::<Option<Vec<_>>>()?;
    let pair = |e: &EquiEdge| {
        let (l, r) = (names[e.left_leaf], names[e.right_leaf]);
        (l.min(r), l.max(r))
    };
    let mut order: Vec<_> = edges.iter().collect();
    order.sort_by(|a, b| {
        let volume = |e: &EquiEdge| ests[e.left_leaf].est_rows + ests[e.right_leaf].est_rows;
        volume(a)
            .total_cmp(&volume(b))
            .then_with(|| pair(a).cmp(&pair(b)))
    });
    for edge in order {
        let index = |leaf| {
            forest
                .iter()
                .position(|(mask, _)| mask & (1usize << leaf) != 0)
                .unwrap()
        };
        let (a, b) = (index(edge.left_leaf), index(edge.right_leaf));
        if a != b {
            let (rm, r) = forest.swap_remove(a.max(b));
            let (lm, l) = forest.swap_remove(a.min(b));
            forest.push((lm | rm, JoinTree::join(l, r)));
        }
    }
    forest.pop().map(|(_, tree)| tree)
}

pub(crate) fn greedy_tree(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    trace: Option<&std::cell::RefCell<JoinTrace>>,
) -> Option<JoinTree> {
    let n = ests.len();
    // Seed left-deep chain with largest estimated relation (probe side), breaking ties by base_rows
    let root = (0..n)
        .max_by(|&a, &b| {
            ests[a]
                .est_rows
                .total_cmp(&ests[b].est_rows)
                .then_with(|| ests[a].base_rows.total_cmp(&ests[b].base_rows))
                .then_with(|| b.cmp(&a))
        })
        .unwrap();

    let mut in_tree = vec![false; n];
    in_tree[root] = true;
    let mut order = Vec::with_capacity(n);
    order.push(root);

    for _ in 1..n {
        let mut best: Option<(f64, f64, usize)> = None;
        for cand in 0..n {
            if in_tree[cand] {
                continue;
            }
            let connected = edges.iter().any(|e| {
                (e.left_leaf == cand && in_tree[e.right_leaf])
                    || (e.right_leaf == cand && in_tree[e.left_leaf])
            });
            if !connected {
                continue;
            }
            let sel = (ests[cand].est_rows / ests[cand].base_rows.max(1.0)).clamp(1e-4, 1.0);
            let key = (sel, ests[cand].est_rows, cand);
            let better = match best {
                None => true,
                Some(cur) => {
                    key.0 < cur.0 - 1e-9
                        || ((key.0 - cur.0).abs() <= 1e-9
                            && (key.1 < cur.1 - 1e-6
                                || ((key.1 - cur.1).abs() <= 1e-6 && key.2 < cur.2)))
                }
            };
            if better {
                best = Some(key);
            }
        }
        let (selectivity, rows, next_leaf) = best?;
        if let Some(out) = trace {
            use std::fmt::Write;
            writeln!(
                out.borrow_mut().text,
                "greedy step={} chosen={next_leaf} selectivity={selectivity} rows={rows}",
                order.len()
            )
            .unwrap();
        }
        in_tree[next_leaf] = true;
        order.push(next_leaf);
    }
    order.into_iter().map(JoinTree::Leaf).reduce(JoinTree::join)
}
