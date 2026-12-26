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

//! Bounded top-down `PlanMemo`-backed physical search engine.
//!
//! Uses compact `Copy` keys `(PlanId, ScopeId, ReqPropsId, CteEnvId)` with
//! branch-and-bound pruning, single-point zero-stacking enforcer synthesis,
//! top-down `OrderReq` propagation, `Union` branch distribution coordination,
//! and structured [`PhysicalPlannerTrace`] output.

mod intern;
mod operators;
mod remap;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
pub use intern::CteBinding;
pub use intern::CteEnvId;
use intern::CteEnvInterner;
pub use intern::MAX_SEARCH_STATES;
pub(in crate::planner) use intern::NodeSearchReq;
pub(in crate::planner) use intern::OperatorCandidate;
pub use intern::PhysSearchKey;
pub use intern::PhysWinner;
pub(in crate::planner) use intern::RawCandidate;
#[cfg(feature = "test-utils")]
pub use intern::ReqPropsId;
use intern::ReqPropsInterner;
pub(crate) use intern::SearchCtx;
use remap::collect_free_ctes;
use remap::logical_op_name;
use remap::max_cte_id_in_plan;
use remap::plan_contains_exchange;
use remap::plan_contains_sort_or_exchange;
use remap::remap_logical_cte_ids;

use super::PhysicalPlan;
use super::PhysicalPlanner;
use super::demand::ColumnDemand;
use super::prop_model::CteDeliveredMap;
use super::prop_model::EnforceAction;
use super::prop_model::PhysicalCost;
use super::prop_model::PropKey;
use super::prop_model::RequiredProps;
use super::prop_model::apply_enforcer;
use super::prop_model::derive_delivered;
use super::prop_model::plan_enforcer;
use super::size;
use super::trace::CandidateStatus;
use super::trace::PhysicalCandidateTrace;
use super::trace::PhysicalPlannerTrace;
use super::trace::format_logical_facts;
use crate::error::ExecError;

/// Top-down memoized physical planner backed by [`goose_ir::memo::PlanMemo`].
pub struct PhysicalSearchEngine<'a, 'b> {
    planner: &'a PhysicalPlanner<'a>,
    memo: &'b mut PlanMemo,
    sizes: &'b mut size::PlanSizer<'a>,
    workers: usize,
    max_states: usize,
    states_visited: usize,
    cache_hits: usize,
    budget_fallbacks: usize,
    in_greedy_fallback: bool,
    req_interner: ReqPropsInterner,
    cte_envs: CteEnvInterner,
    winners: HashMap<PhysSearchKey, PhysWinner>,
    soft_pref_winners: HashMap<PhysSearchKey, PhysWinner>,
    failed_bounds: HashMap<PhysSearchKey, PhysicalCost>,
    free_ctes_cache: HashMap<PlanId, Arc<[u64]>>,
    active_cte_defs: Vec<(u64, LogicalPlan)>,
    next_synthetic_cte_id: u64,
    explained_joins: HashSet<(PlanId, ScopeId)>,
    demand: Option<ColumnDemand>,
    trace: Option<PhysicalPlannerTrace>,
}

/// Summary metrics collected during one [`PhysicalSearchEngine`] run.
#[cfg(feature = "test-utils")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchStats {
    pub states_visited: usize,
    pub cache_hits: usize,
    pub budget_fallbacks: usize,
    pub cached_winners: usize,
}

impl<'a, 'b> PhysicalSearchEngine<'a, 'b> {
    pub fn new(
        planner: &'a PhysicalPlanner<'a>,
        memo: &'b mut PlanMemo,
        sizes: &'b mut size::PlanSizer<'a>,
        workers: usize,
        enable_trace: bool,
    ) -> Self {
        let workers = workers.max(1);
        Self {
            planner,
            memo,
            sizes,
            workers,
            max_states: MAX_SEARCH_STATES,
            states_visited: 0,
            cache_hits: 0,
            budget_fallbacks: 0,
            in_greedy_fallback: false,
            req_interner: ReqPropsInterner::new(workers),
            cte_envs: CteEnvInterner::default(),
            winners: HashMap::new(),
            soft_pref_winners: HashMap::new(),
            failed_bounds: HashMap::new(),
            free_ctes_cache: HashMap::new(),
            active_cte_defs: Vec::new(),
            next_synthetic_cte_id: 0,
            explained_joins: HashSet::new(),
            demand: None,
            trace: enable_trace.then(|| PhysicalPlannerTrace::new(workers)),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn with_max_states(mut self, max_states: usize) -> Self {
        self.max_states = max_states;
        self
    }

    #[cfg(feature = "test-utils")]
    pub fn stats(&self) -> SearchStats {
        SearchStats {
            states_visited: self.states_visited,
            cache_hits: self.cache_hits,
            budget_fallbacks: self.budget_fallbacks,
            cached_winners: self.winners.len(),
        }
    }

    pub fn into_trace(self) -> Option<PhysicalPlannerTrace> {
        self.trace
    }

    pub(super) fn prepare_root(&mut self, logical: &LogicalPlan) {
        if self.demand.is_none() {
            self.demand = Some(ColumnDemand::analyze(logical, self.memo));
        }
        let min_next = max_cte_id_in_plan(logical).map_or(0, |m| m.saturating_add(1));
        if self.next_synthetic_cte_id < min_next {
            self.next_synthetic_cte_id = min_next;
        }
    }

    /// Optimize `logical` at the root under `req` and return the winning [`PhysWinner`].
    pub fn optimize_root(
        &mut self,
        logical: &LogicalPlan,
        req: &RequiredProps,
    ) -> exn::Result<PhysWinner, ExecError> {
        self.prepare_root(logical);
        let winner = self
            .optimize(
                logical,
                ScopeId::EMPTY,
                req,
                CteEnvId::EMPTY,
                PhysicalCost::MAX,
            )?
            .ok_or_else(|| ExecError::internal("Physical search produced no valid candidate"))?;
        Ok(winner)
    }

    /// Optimize a subtree for one `(logical, scope, req, cte_env)` state under `upper_bound`.
    #[stacksafe::stacksafe]
    pub(super) fn optimize(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let plan_id = self.memo.intern(logical);
        let free_ctes = self.free_cte_ids(logical, plan_id);
        let effective_env = self.cte_envs.project(cte_env, &free_ctes);
        let req_id = self.req_interner.intern(req.clone());
        let key = PhysSearchKey {
            plan: plan_id,
            scope,
            req: req_id,
            cte_env: effective_env,
        };

        let schema = self.memo.schema_of(plan_id);
        let lprops = self.memo.properties(logical, scope);

        if let Some(cached) = self.winners.get(&key).cloned() {
            self.cache_hits += 1;
            if let Some(trace) = &mut self.trace {
                trace.enter_node(
                    logical_op_name(logical),
                    req.format_with_schema(&schema),
                    Some(plan_id.as_u32()),
                    Some(scope.as_u32()),
                    Some(effective_env.0),
                );
                trace.mark_cache_hit(cached.delivered.format_with_schema(&schema), cached.cost);
                trace.finish_node(
                    Some(cached.delivered.format_with_schema(&schema)),
                    Some(cached.cost),
                );
            }
            if cached.cost.exceeds(upper_bound) {
                return Ok(None);
            }
            return Ok(Some(cached));
        }

        if self
            .failed_bounds
            .get(&key)
            .is_some_and(|&failed| failed >= upper_bound)
        {
            return Ok(None);
        }

        if let Some(trace) = &mut self.trace {
            trace.enter_node(
                logical_op_name(logical),
                req.format_with_schema(&schema),
                Some(plan_id.as_u32()),
                Some(scope.as_u32()),
                Some(effective_env.0),
            );
            trace.set_logical_facts(format_logical_facts(&lprops, &schema));
        }

        if !self.in_greedy_fallback && self.states_visited >= self.max_states {
            self.budget_fallbacks += 1;
            self.in_greedy_fallback = true;
            let res = self.search_node(
                logical,
                &schema,
                NodeSearchReq {
                    scope,
                    req,
                    cte_env: effective_env,
                    lprops: &lprops,
                    upper_bound: PhysicalCost::MAX,
                },
            );
            self.in_greedy_fallback = false;
            let fallback = res?
                .ok_or_else(|| ExecError::internal("Greedy physical fallback produced no plan"))?;
            if let Some(trace) = &mut self.trace {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: "GreedyFallback".to_owned(),
                    delivered: Some(fallback.delivered.format_with_schema(&schema)),
                    enforcer: EnforceAction::None,
                    cost: Some(fallback.cost),
                    status: CandidateStatus::Winner,
                    note: Some(format!("search budget ({}) exhausted", self.max_states)),
                });
                trace.finish_node(
                    Some(fallback.delivered.format_with_schema(&schema)),
                    Some(fallback.cost),
                );
            }
            if fallback.cost.exceeds(upper_bound) {
                return Ok(None);
            }
            return Ok(Some(fallback));
        }
        if !self.in_greedy_fallback {
            self.states_visited += 1;
        }

        let best = self.search_node(
            logical,
            &schema,
            NodeSearchReq {
                scope,
                req,
                cte_env: effective_env,
                lprops: &lprops,
                upper_bound,
            },
        )?;

        if let Some(winner) = best {
            if let Some(trace) = &mut self.trace {
                trace.finish_node(
                    Some(winner.delivered.format_with_schema(&schema)),
                    Some(winner.cost),
                );
            }
            self.winners.insert(key, winner.clone());
            Ok(Some(winner))
        } else {
            if let Some(trace) = &mut self.trace {
                trace.finish_node(None, None);
            }
            self.failed_bounds
                .entry(key)
                .and_modify(|prev| {
                    if upper_bound > *prev {
                        *prev = upper_bound;
                    }
                })
                .or_insert(upper_bound);
            Ok(None)
        }
    }

    pub(in crate::planner) fn finish_single_candidate(
        &mut self,
        strategy: &str,
        cand: RawCandidate,
        logical: &LogicalPlan,
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let mut candidates = Vec::new();
        if let Some((winner, action)) =
            self.try_enforce_candidate(cand, logical, node_req, node_req.upper_bound)
        {
            candidates.push((strategy.to_owned(), winner, action, None));
        }
        Ok(self.pick_best_candidate(candidates, schema))
    }

    pub(super) fn try_enforce_candidate(
        &mut self,
        cand: RawCandidate,
        logical: &LogicalPlan,
        node_req: NodeSearchReq<'_>,
        upper_bound: PhysicalCost,
    ) -> Option<(PhysWinner, EnforceAction)> {
        let RawCandidate {
            plan,
            delivered,
            base_cost,
        } = cand;
        let NodeSearchReq { req, lprops, .. } = node_req;
        let action = plan_enforcer(&plan, &delivered, req, Some(lprops), false);
        if let EnforceAction::Rejected(reason) = &action {
            if let Some(trace) = &mut self.trace {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: "Enforcer".to_owned(),
                    delivered: Some(delivered.format_with_schema(&plan.schema())),
                    enforcer: action.clone(),
                    cost: None,
                    status: CandidateStatus::Rejected {
                        reason: (*reason).to_owned(),
                    },
                    note: None,
                });
            }
            return None;
        }
        let enforce_cost = self.enforcer_cost(&action, logical);
        let total_cost = base_cost.saturating_add(enforce_cost);
        if total_cost.exceeds(upper_bound) {
            if let Some(trace) = &mut self.trace {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: "Enforcer".to_owned(),
                    delivered: Some(delivered.format_with_schema(&plan.schema())),
                    enforcer: action,
                    cost: Some(total_cost),
                    status: CandidateStatus::PrunedByBound { bound: upper_bound },
                    note: None,
                });
            }
            return None;
        }
        let (enforced_plan, enforced_del) =
            apply_enforcer(plan, delivered, action.clone(), Some(lprops)).ok()?;
        Some((
            PhysWinner {
                plan: Arc::new(enforced_plan),
                delivered: enforced_del,
                cost: total_cost,
            },
            action,
        ))
    }

    pub(super) fn pick_best_candidate(
        &mut self,
        candidates: Vec<(String, PhysWinner, EnforceAction, Option<String>)>,
        schema: &Schema,
    ) -> Option<PhysWinner> {
        let best_idx = candidates
            .iter()
            .enumerate()
            .min_by_key(|&(idx, (_, w, _, _))| (w.cost, idx))?
            .0;
        if let Some(trace) = &mut self.trace {
            for (idx, (strategy, winner, action, note)) in candidates.iter().enumerate() {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: strategy.clone(),
                    delivered: Some(winner.delivered.format_with_schema(schema)),
                    enforcer: action.clone(),
                    cost: Some(winner.cost),
                    status: if idx == best_idx {
                        CandidateStatus::Winner
                    } else {
                        CandidateStatus::Dominated
                    },
                    note: note.clone(),
                });
            }
        }
        Some(candidates.into_iter().nth(best_idx)?.1)
    }

    fn enforcer_cost(&mut self, action: &EnforceAction, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.demanded_size(logical, ScopeId::EMPTY);
        let profile = self.planner.config.cost_profile;
        let mem_limit = self.planner.config.memory_limit_bytes;
        let broadcast_threshold = self
            .planner
            .config
            .effective_broadcast_threshold_bytes(self.workers);
        match action {
            EnforceAction::None | EnforceAction::Rejected(_) => PhysicalCost::ZERO,
            EnforceAction::Exchange(part) => match part {
                Partitioning::Broadcast => {
                    let net = super::cost_profile::CostProfile::scale_milli(
                        est.broadcast_bytes
                            .saturating_mul(self.workers.saturating_sub(1) as u64),
                        profile.broadcast_wire_per_byte_milli,
                    );
                    PhysicalCost::new(net, est.broadcast_bytes, est.broadcast_bytes)
                }
                Partitioning::Single => profile.exchange_cost(est.est_bytes),
                Partitioning::Hash(_, w) | Partitioning::RoundRobin(w) => {
                    let net =
                        profile.repartition_net(est.est_bytes, broadcast_threshold, (*w).max(1));
                    PhysicalCost::exchange(net)
                }
            },
            EnforceAction::Sort(_) => profile.sort_cost(est.est_bytes, mem_limit),
            EnforceAction::ExchangeThenSort { partitioning, .. } => {
                let ex =
                    self.enforcer_cost(&EnforceAction::Exchange(partitioning.clone()), logical);
                ex.saturating_add(profile.sort_cost(est.est_bytes, mem_limit))
            }
        }
    }

    pub(super) fn scan_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        self.planner.config.cost_profile.scan_cost(est.est_bytes)
    }

    pub(super) fn leaf_work_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        self.planner.config.cost_profile.scan_cost(est.est_bytes)
    }

    pub(super) fn filter_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        self.planner.config.cost_profile.filter_cost(est.est_bytes)
    }

    pub(super) fn project_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        self.planner.config.cost_profile.project_cost(est.est_bytes)
    }

    pub(super) fn estimate_ordered_limit_cost(
        &mut self,
        source: &LogicalPlan,
        plan: &PhysicalPlan,
        child_cost: PhysicalCost,
        fetch: usize,
    ) -> PhysicalCost {
        let est = self.sizes.size(source);
        let profile = self.planner.config.cost_profile;
        let mem_limit = self.planner.config.memory_limit_bytes;
        let mut extra = PhysicalCost::ZERO;
        if matches!(plan, PhysicalPlan::Limit { .. }) && !plan_contains_sort_or_exchange(plan) {
            return child_cost;
        }
        if plan_contains_exchange(plan) {
            let partial_rows = (fetch.saturating_mul(self.workers) as f64).min(est.est_rows);
            let moved = (est.est_bytes as f64 * partial_rows / est.est_rows.max(1.0)).ceil() as u64;
            extra = extra.saturating_add(profile.exchange_cost(moved));
        }
        let state_bytes = est.est_bytes.min(64 * 1024 * 1024);
        let op_cost = if matches!(plan, PhysicalPlan::TopN { .. })
            || matches!(
                plan,
                PhysicalPlan::Limit { input, .. } if matches!(**input, PhysicalPlan::TopN { .. })
            ) {
            profile.topn_cost(est.est_bytes, state_bytes, mem_limit)
        } else {
            profile.sort_cost(est.est_bytes, mem_limit)
        };
        extra = extra.saturating_add(op_cost);
        child_cost.saturating_add(extra)
    }

    fn free_cte_ids(&mut self, logical: &LogicalPlan, plan_id: PlanId) -> Arc<[u64]> {
        if let Some(cached) = self.free_ctes_cache.get(&plan_id) {
            return cached.clone();
        }
        let mut refs = Vec::new();
        let mut bound = HashSet::new();
        collect_free_ctes(logical, &mut bound, &mut refs);
        refs.sort_unstable();
        refs.dedup();
        let arc: Arc<[u64]> = Arc::from(refs);
        self.free_ctes_cache.insert(plan_id, arc.clone());
        arc
    }

    /// Access underlying `PlanSizer` for bridged `Join`/`Aggregate` planning.
    pub(super) fn sizer_mut(&mut self) -> &mut size::PlanSizer<'a> {
        self.sizes
    }

    pub(super) fn planner_ref(&self) -> &'a PhysicalPlanner<'a> {
        self.planner
    }

    pub(super) fn workers(&self) -> usize {
        self.workers
    }

    pub(super) fn intern_plan(&mut self, logical: &LogicalPlan) -> PlanId {
        self.memo.intern(logical)
    }

    pub(super) fn extend_scope(
        &mut self,
        base: ScopeId,
        cte_id: u64,
        def_plan_id: PlanId,
        def_scope: ScopeId,
    ) -> ScopeId {
        self.memo.extend_scope(base, cte_id, def_plan_id, def_scope)
    }

    pub(super) fn extend_cte_env(
        &mut self,
        base: CteEnvId,
        cte_id: u64,
        binding: CteBinding,
    ) -> CteEnvId {
        self.cte_envs.extend(base, cte_id, binding)
    }

    pub(super) fn active_cte_defs_len(&self) -> usize {
        self.active_cte_defs.len()
    }

    pub(super) fn push_active_cte_def(&mut self, id: u64, plan: LogicalPlan) {
        self.active_cte_defs.push((id, plan));
    }

    pub(super) fn truncate_active_cte_defs(&mut self, len: usize) {
        self.active_cte_defs.truncate(len);
    }

    pub(super) fn take_trace(&mut self) -> Option<PhysicalPlannerTrace> {
        self.trace.take()
    }

    pub(super) fn restore_trace(&mut self, trace: Option<PhysicalPlannerTrace>) {
        self.trace = trace;
    }

    pub(super) fn trace_mut(&mut self) -> Option<&mut PhysicalPlannerTrace> {
        self.trace.as_mut()
    }

    /// Allocate a fresh synthetic `cte_id` guaranteed not to collide with any existing
    /// logical or synthetic CTE definition in the query.
    pub(super) fn alloc_synthetic_cte_id(&mut self) -> u64 {
        let id = self.next_synthetic_cte_id;
        self.next_synthetic_cte_id = self.next_synthetic_cte_id.saturating_add(1);
        id
    }

    /// Estimate `logical`'s size, applying [`ColumnDemand`]-pruned row width on joins when
    /// available so downstream broadcasts and shuffles price true post-pruning bytes.
    pub(super) fn demanded_size(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
    ) -> size::PlanSizeEstimate {
        let est = self.sizes.size(logical);
        if matches!(logical, LogicalPlan::Join { .. })
            && let Some(demand) = &self.demand
        {
            let plan_id = self.memo.intern(logical);
            let schema = logical.schema_ref();
            if let Some(demanded_bytes) = demand.demanded_row_bytes(plan_id, scope, &schema) {
                return size::PlanSizer::scale_by_demanded_width(
                    est,
                    demanded_bytes,
                    schema.nominal_row_bytes(),
                );
            }
        }
        est
    }

    pub(super) fn should_record_join_explain(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
    ) -> bool {
        if self.sizes.trace.is_none() {
            return false;
        }
        let plan_id = self.memo.intern(logical);
        self.explained_joins.insert((plan_id, scope))
    }

    pub(super) fn memo_properties(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
    ) -> Arc<LogicalProperties> {
        self.memo.properties(logical, scope)
    }

    pub(super) fn cte_delivered_map(&self, cte_env: CteEnvId) -> CteDeliveredMap {
        self.cte_envs.to_delivered_map(cte_env)
    }

    pub(super) fn in_greedy_fallback(&self) -> bool {
        self.in_greedy_fallback
    }

    /// Optimize a child subtree under `RequiredProps::any(workers)` and return its full
    /// [`PhysWinner`].
    pub(super) fn optimize_any_winner(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        local_only: bool,
    ) -> exn::Result<PhysWinner, ExecError> {
        let any = RequiredProps::any(self.workers).with_local_only(local_only);
        let winner = self
            .optimize(logical, scope, &any, cte_env, PhysicalCost::MAX)?
            .ok_or_else(|| ExecError::internal("Physical search produced no candidate"))?;
        Ok(winner)
    }

    pub(super) fn with_preference_benefit<T>(
        &mut self,
        benefit: Option<u64>,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let prev = self.sizes.swap_preference_benefit(benefit);
        let result = f(self);
        self.sizes.swap_preference_benefit(prev);
        result
    }

    /// Plan a subtree with `workers = 1` (e.g., `OrderedProducer` for ASOF non-unique build),
    /// returning both the physical plan and its cumulative [`PhysicalCost`].
    pub(super) fn plan_single_worker_subtree(
        &mut self,
        logical: &LogicalPlan,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost), ExecError> {
        let mut sub = PhysicalSearchEngine::new(self.planner, self.memo, self.sizes, 1, false);
        sub.next_synthetic_cte_id = self.next_synthetic_cte_id;
        let winner = sub.optimize_root(logical, &RequiredProps::any(1))?;
        self.next_synthetic_cte_id = self.next_synthetic_cte_id.max(sub.next_synthetic_cte_id);
        Ok(((*winner.plan).clone(), winner.cost))
    }

    /// Plan a subtree with `workers = 1` while wrapping only the transitive outer CTE
    /// definitions referenced by `logical` into a self-contained local `WithCtes` with
    /// fresh synthetic IDs so `OrderedProducer` never forces sibling CTEs or the outer
    /// query onto a single worker.
    pub(super) fn plan_single_worker_subtree_in_scope(
        &mut self,
        logical: &LogicalPlan,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost), ExecError> {
        let plan_id = self.memo.intern(logical);
        let free_ids = self.free_cte_ids(logical, plan_id);
        if free_ids.is_empty() {
            return self.plan_single_worker_subtree(logical);
        }

        // Compute transitive closure of needed lexical CTE stack indices.
        let mut needed_positions: Vec<usize> = Vec::new();
        let mut worklist: Vec<(u64, usize)> = free_ids
            .iter()
            .map(|&id| (id, self.active_cte_defs.len()))
            .collect();
        while let Some((target_id, limit)) = worklist.pop() {
            if let Some(pos) = self.active_cte_defs[..limit]
                .iter()
                .rposition(|(id, _)| *id == target_id)
                && !needed_positions.contains(&pos)
            {
                needed_positions.push(pos);
                let mut nested_free = Vec::new();
                let mut bound = HashSet::new();
                collect_free_ctes(&self.active_cte_defs[pos].1, &mut bound, &mut nested_free);
                for nested_id in nested_free {
                    worklist.push((nested_id, pos));
                }
            }
        }
        if needed_positions.is_empty() {
            return self.plan_single_worker_subtree(logical);
        }
        needed_positions.sort_unstable();

        // Assign fresh synthetic IDs to each captured definition so nested local execution
        // cannot collide with outer CTE definitions in `CteResults` or `verify.rs`.
        let mut id_map: HashMap<u64, u64> = HashMap::with_capacity(needed_positions.len());
        let mut local_ctes = Vec::with_capacity(needed_positions.len());
        for pos in needed_positions {
            let (orig_id, orig_plan) = self.active_cte_defs[pos].clone();
            let rewritten_plan = remap_logical_cte_ids(&orig_plan, &id_map);
            let fresh_id = self.alloc_synthetic_cte_id();
            id_map.insert(orig_id, fresh_id);
            local_ctes.push(goose_ir::CteDef {
                id: fresh_id,
                plan: rewritten_plan,
                materialized: true,
            });
        }
        let rewritten_body = remap_logical_cte_ids(logical, &id_map);
        let wrapped = LogicalPlan::WithCtes {
            ctes: local_ctes,
            body: Box::new(rewritten_body),
        };
        self.plan_single_worker_subtree(&wrapped)
    }

    /// Returns `true` when `cte_id` is currently bound as pre-broadcast in `cte_env`.
    pub(super) fn is_broadcast_cte(&self, cte_env: CteEnvId, cte_id: u64) -> bool {
        self.cte_envs.is_broadcast(cte_env, cte_id)
    }

    pub(super) fn filter_cost_for(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        self.filter_cost(logical)
    }

    pub(super) fn project_cost_for(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        self.project_cost(logical)
    }

    pub(super) fn leaf_work_cost_for(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        self.leaf_work_cost(logical)
    }

    pub(super) fn plan_broadcast_join_winner(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
    ) -> exn::Result<PhysWinner, ExecError> {
        let req = RequiredProps::broadcast(self.workers);
        let winner = self
            .optimize(logical, scope, &req, cte_env, PhysicalCost::MAX)?
            .ok_or_else(|| ExecError::internal("Broadcast join input planning failed"))?;
        Ok(winner)
    }

    /// Plan a child subtree with a soft hash preference hint, caching results by
    /// `(PlanId, ScopeId, ReqPropsId, CteEnvId)` and preserving exact cumulative [`PhysicalCost`].
    pub(super) fn plan_soft_pref_winner(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        preferred: &[Expr],
    ) -> exn::Result<PhysWinner, ExecError> {
        if preferred.is_empty() || self.workers <= 1 {
            return self.optimize_any_winner(logical, scope, cte_env, self.workers <= 1);
        }
        let schema = logical.schema();
        let keys: Vec<PropKey> = preferred
            .iter()
            .map(|e| PropKey::from_expr(e, &schema))
            .collect();
        if keys.is_empty() {
            return self.optimize_any_winner(logical, scope, cte_env, false);
        }
        let plan_id = self.memo.intern(logical);
        let free = self.free_cte_ids(logical, plan_id);
        let eff_env = self.cte_envs.project(cte_env, &free);
        let req_id = self
            .req_interner
            .intern(RequiredProps::hash_subset(keys, self.workers));
        let key = PhysSearchKey {
            plan: plan_id,
            scope,
            req: req_id,
            cte_env: eff_env,
        };
        if let Some(cached) = self.soft_pref_winners.get(&key).cloned() {
            self.cache_hits += 1;
            if let Some(trace) = &mut self.trace {
                let soft_req = self.req_interner.get(req_id).clone();
                trace.enter_node(
                    logical_op_name(logical),
                    soft_req.format_with_schema(&schema),
                    Some(plan_id.as_u32()),
                    Some(scope.as_u32()),
                    Some(eff_env.0),
                );
                trace.mark_cache_hit(cached.delivered.format_with_schema(&schema), cached.cost);
                trace.finish_node(
                    Some(cached.delivered.format_with_schema(&schema)),
                    Some(cached.cost),
                );
            }
            return Ok(cached);
        }
        if let Some(trace) = &mut self.trace {
            let soft_req = self.req_interner.get(req_id).clone();
            let lprops = self.memo.properties(logical, scope);
            trace.enter_node(
                logical_op_name(logical),
                soft_req.format_with_schema(&schema),
                Some(plan_id.as_u32()),
                Some(scope.as_u32()),
                Some(eff_env.0),
            );
            trace.set_logical_facts(format_logical_facts(&lprops, &schema));
        }
        let winner = self.planner.plan_with_preference_winner(
            logical,
            self.workers,
            self,
            scope,
            eff_env,
            preferred,
        );
        match winner {
            Ok(w) => {
                if let Some(trace) = &mut self.trace {
                    trace.finish_node(Some(w.delivered.format_with_schema(&schema)), Some(w.cost));
                }
                self.soft_pref_winners.insert(key, w.clone());
                Ok(w)
            }
            Err(err) => {
                if let Some(trace) = &mut self.trace {
                    trace.finish_node(None, None);
                }
                Err(err)
            }
        }
    }

    pub(super) fn record_candidates_trace(
        &mut self,
        candidates: &[OperatorCandidate],
        best_idx: usize,
        schema: &Schema,
    ) {
        if let Some(trace) = &mut self.trace {
            for (idx, cand) in candidates.iter().enumerate() {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: cand.strategy.clone(),
                    delivered: Some(cand.delivered.format_with_schema(schema)),
                    enforcer: EnforceAction::None,
                    cost: Some(cand.cost),
                    status: if idx == best_idx {
                        CandidateStatus::Winner
                    } else {
                        CandidateStatus::Dominated
                    },
                    note: cand.note.clone(),
                });
            }
        }
    }

    /// Look up a cached multi-key grouped join input winner in `PlanMemo`-backed search state.
    pub(super) fn cached_join_input(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        required_keys: &[Expr],
    ) -> Option<PhysWinner> {
        let schema = logical.schema();
        let keys: Vec<PropKey> = required_keys
            .iter()
            .map(|e| PropKey::from_expr(e, &schema))
            .collect();
        if keys.is_empty() || self.workers <= 1 {
            return None;
        }
        let req = RequiredProps::hash_subset(keys, self.workers);
        let plan_id = self.memo.intern(logical);
        let free = self.free_cte_ids(logical, plan_id);
        let eff_env = self.cte_envs.project(cte_env, &free);
        let req_id = self.req_interner.intern(req);
        let key = PhysSearchKey {
            plan: plan_id,
            scope,
            req: req_id,
            cte_env: eff_env,
        };
        let cached = self.winners.get(&key)?.clone();
        self.cache_hits += 1;
        Some(cached)
    }

    /// Cache a chosen grouped join input winner under its `(PlanId, ScopeId, ReqPropsId,
    /// CteEnvId)`.
    pub(super) fn remember_join_input(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        required_keys: &[Expr],
        plan: &PhysicalPlan,
        cost: PhysicalCost,
    ) {
        let schema = logical.schema();
        let keys: Vec<PropKey> = required_keys
            .iter()
            .map(|e| PropKey::from_expr(e, &schema))
            .collect();
        if keys.is_empty() || self.workers <= 1 {
            return;
        }
        let req = RequiredProps::hash_subset(keys, self.workers);
        let plan_id = self.memo.intern(logical);
        let free = self.free_cte_ids(logical, plan_id);
        let eff_env = self.cte_envs.project(cte_env, &free);
        let lprops = self.memo.properties(logical, scope);
        let cte_map = self.cte_envs.to_delivered_map(eff_env);
        let delivered = derive_delivered(plan, self.workers, &cte_map, Some(&lprops));
        if delivered.satisfies(&req, &schema, Some(&lprops)) {
            let req_id = self.req_interner.intern(req);
            let key = PhysSearchKey {
                plan: plan_id,
                scope,
                req: req_id,
                cte_env: eff_env,
            };
            self.winners.insert(
                key,
                PhysWinner {
                    plan: Arc::new(plan.clone()),
                    delivered,
                    cost,
                },
            );
        }
    }
}
