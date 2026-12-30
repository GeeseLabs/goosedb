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

//! Bounded, memoized physical search.
//!
//! Hard requirements and soft hash preferences share operator builders.
//! Only hard requests enforce properties and prune against a cost bound.
//! Their cache keys include the logical plan, scope and visible CTE bindings.

pub(crate) mod cte;
pub(crate) mod demand;
pub(crate) mod intern;
pub(crate) mod operators;
pub(crate) mod order;
pub(crate) mod remap;
pub(crate) mod trace;
pub(crate) mod window;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use demand::ColumnDemand;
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
pub(crate) use intern::HashPreference;
pub use intern::MAX_SEARCH_STATES;
pub(crate) use intern::NodeSearchReq;
pub(crate) use intern::OperatorCandidate;
pub use intern::PhysSearchKey;
pub use intern::PhysWinner;
pub(crate) use intern::RawCandidate;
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
use trace::CandidateStatus;
use trace::PhysicalCandidateTrace;
use trace::PhysicalPlannerTrace;
use trace::format_logical_facts;

use crate::error::ExecError;
use crate::planner::PhysicalCost;
use crate::planner::PhysicalPlan;
use crate::planner::PhysicalPlanner;
use crate::planner::properties::CteDeliveredMap;
use crate::planner::properties::EnforceAction;
use crate::planner::properties::RequiredProps;
use crate::planner::properties::apply_enforcer;
use crate::planner::properties::derive_delivered;
use crate::planner::properties::plan_enforcer;
use crate::planner::size;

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
    // The same keys can save different shuffle costs for different parents.
    soft_pref_winners: HashMap<(PhysSearchKey, Option<u64>), PhysWinner>,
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

    pub(crate) fn prepare_root(&mut self, logical: &LogicalPlan) {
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

    /// Only CTEs referenced by this subtree distinguish memo entries.
    fn search_key(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        req: RequiredProps,
    ) -> PhysSearchKey {
        let plan = self.memo.intern(logical);
        let free = self.free_cte_ids(logical, plan);
        PhysSearchKey {
            plan,
            scope,
            req: self.req_interner.intern(req),
            cte_env: self.cte_envs.project(cte_env, &free),
        }
    }

    /// A preferred and a required grouping have the same normalized key.
    /// Keep them in separate caches: a preference does not promise delivery.
    fn grouped_input_key(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        keys: &[Expr],
    ) -> Option<PhysSearchKey> {
        if keys.is_empty() || self.workers <= 1 {
            return None;
        }
        let req = RequiredProps::grouped(keys, &logical.schema_ref(), self.workers);
        Some(self.search_key(logical, scope, cte_env, req))
    }

    fn trace_search(
        &mut self,
        logical: &LogicalPlan,
        key: PhysSearchKey,
        schema: &Schema,
        cached: Option<&PhysWinner>,
    ) {
        let Some(trace) = &mut self.trace else { return };
        trace.enter_node(
            logical_op_name(logical),
            self.req_interner.get(key.req).format_with_schema(schema),
            Some(key.plan.as_u32()),
            Some(key.scope.as_u32()),
            Some(key.cte_env.0),
        );
        if let Some(winner) = cached {
            let delivered = winner.delivered.format_with_schema(schema);
            trace.mark_cache_hit(delivered.clone(), winner.cost);
            trace.finish_node(Some(delivered), Some(winner.cost));
        } else {
            let facts = self.memo.properties(logical, key.scope);
            trace.set_logical_facts(format_logical_facts(&facts, schema));
        }
    }

    /// Optimize a subtree for one `(logical, scope, req, cte_env)` state under `upper_bound`.
    #[stacksafe::stacksafe]
    pub(crate) fn optimize(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let key = self.search_key(logical, scope, cte_env, req.clone());
        let cached = self.winners.get(&key).cloned();
        if cached.is_none()
            && self
                .failed_bounds
                .get(&key)
                .is_some_and(|&failed| failed >= upper_bound)
        {
            return Ok(None);
        }
        let schema = self.memo.schema_of(key.plan);
        self.trace_search(logical, key, &schema, cached.as_ref());
        if let Some(winner) = cached {
            self.cache_hits += 1;
            return Ok((!winner.cost.exceeds(upper_bound)).then_some(winner));
        }

        let lprops = self.memo.properties(logical, scope);
        let request = NodeSearchReq {
            scope,
            req,
            preferred: None,
            cte_env: key.cte_env,
            lprops: &lprops,
            upper_bound,
        };
        if !self.in_greedy_fallback && self.states_visited >= self.max_states {
            self.budget_fallbacks += 1;
            self.in_greedy_fallback = true;
            let res = self.search_node(
                logical,
                &schema,
                NodeSearchReq {
                    upper_bound: PhysicalCost::MAX,
                    ..request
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

        let best = self.search_node(logical, &schema, request)?;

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

    pub(crate) fn finish_single_candidate(
        &mut self,
        strategy: &str,
        cand: RawCandidate,
        logical: &LogicalPlan,
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        if node_req.preferred.is_some() {
            return Ok(Some(cand.into_winner()));
        }
        let mut candidates = Vec::new();
        if let Some((winner, action)) =
            self.try_enforce_candidate(cand, logical, node_req, node_req.upper_bound)
        {
            candidates.push((strategy.to_owned(), winner, action, None));
        }
        Ok(self.pick_best_candidate(candidates, schema))
    }

    pub(crate) fn try_enforce_candidate(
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
        let enforce_cost = self.enforcer_cost(&action, logical, node_req.scope);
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

    pub(crate) fn pick_best_candidate(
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

    fn enforcer_cost(
        &mut self,
        action: &EnforceAction,
        logical: &LogicalPlan,
        scope: ScopeId,
    ) -> PhysicalCost {
        if action.is_none() || action.is_rejected() {
            return PhysicalCost::ZERO;
        }
        let est = self.demanded_size(logical, scope);
        let config = self.planner.config;
        let profile = config.cost_profile;
        let movement = match action.partitioning() {
            None => PhysicalCost::ZERO,
            Some(Partitioning::Broadcast) => {
                let net = profile
                    .exchange_weights()
                    .broadcast_wire(est.broadcast_bytes, self.workers);
                PhysicalCost::new(net, est.broadcast_bytes, est.broadcast_bytes)
            }
            Some(Partitioning::Single) => profile.exchange_cost(est.est_bytes),
            Some(Partitioning::Hash(_, w) | Partitioning::RoundRobin(w)) => {
                let threshold = config.effective_broadcast_threshold_bytes(self.workers);
                PhysicalCost::exchange(profile.repartition_net(
                    est.est_bytes,
                    threshold,
                    (*w).max(1),
                ))
            }
        };
        if action.ordering().is_some() {
            movement.saturating_add(profile.sort_cost(est.est_bytes, config.memory_limit_bytes))
        } else {
            movement
        }
    }

    pub(crate) fn scan_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        self.planner.config.cost_profile.scan_cost(est.est_bytes)
    }

    pub(crate) fn filter_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        self.planner.config.cost_profile.filter_cost(est.est_bytes)
    }

    pub(crate) fn project_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        self.planner.config.cost_profile.project_cost(est.est_bytes)
    }

    pub(crate) fn estimate_ordered_limit_cost(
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
    pub(crate) fn sizer_mut(&mut self) -> &mut size::PlanSizer<'a> {
        self.sizes
    }

    pub(crate) fn planner_ref(&self) -> &'a PhysicalPlanner<'a> {
        self.planner
    }

    pub(crate) fn workers(&self) -> usize {
        self.workers
    }

    pub(crate) fn intern_plan(&mut self, logical: &LogicalPlan) -> PlanId {
        self.memo.intern(logical)
    }

    pub(crate) fn extend_scope(
        &mut self,
        base: ScopeId,
        cte_id: u64,
        def_plan_id: PlanId,
        def_scope: ScopeId,
    ) -> ScopeId {
        self.memo.extend_scope(base, cte_id, def_plan_id, def_scope)
    }

    pub(crate) fn extend_cte_env(
        &mut self,
        base: CteEnvId,
        cte_id: u64,
        binding: CteBinding,
    ) -> CteEnvId {
        self.cte_envs.extend(base, cte_id, binding)
    }

    pub(crate) fn active_cte_defs_len(&self) -> usize {
        self.active_cte_defs.len()
    }

    pub(crate) fn push_active_cte_def(&mut self, id: u64, plan: LogicalPlan) {
        self.active_cte_defs.push((id, plan));
    }

    pub(crate) fn truncate_active_cte_defs(&mut self, len: usize) {
        self.active_cte_defs.truncate(len);
    }

    pub(crate) fn take_trace(&mut self) -> Option<PhysicalPlannerTrace> {
        self.trace.take()
    }

    pub(crate) fn restore_trace(&mut self, trace: Option<PhysicalPlannerTrace>) {
        self.trace = trace;
    }

    pub(crate) fn trace_mut(&mut self) -> Option<&mut PhysicalPlannerTrace> {
        self.trace.as_mut()
    }

    /// Allocate a fresh synthetic `cte_id` guaranteed not to collide with any existing
    /// logical or synthetic CTE definition in the query.
    pub(crate) fn alloc_synthetic_cte_id(&mut self) -> u64 {
        let id = self.next_synthetic_cte_id;
        self.next_synthetic_cte_id = self.next_synthetic_cte_id.saturating_add(1);
        id
    }

    /// Estimate `logical`'s size, applying [`ColumnDemand`]-pruned row width on joins when
    /// available so downstream broadcasts and shuffles price true post-pruning bytes.
    pub(crate) fn demanded_size(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
    ) -> size::PlanSizeEstimate {
        if let Some(demand) = &self.demand {
            let scan_target = match logical {
                LogicalPlan::TableScan(s) => Some((logical, s, None)),
                LogicalPlan::Filter { input, predicate } => {
                    let (node, filters) =
                        goose_ir::stats::cardinality::filter_chain(input, predicate);
                    match node {
                        LogicalPlan::TableScan(s) => Some((node, s, Some(filters))),
                        _ => None,
                    }
                }
                _ => None,
            };
            if let Some((scan_node, s, extra_filters)) = scan_target
                && self
                    .planner
                    .catalog
                    .get(&s.table_name)
                    .is_some_and(|ts| ts.supports_unprojected_filters())
            {
                let scan_id = self.memo.intern(scan_node);
                if let Some(mask) = demand.demanded_slots(scan_id, scope) {
                    let current_len = s.projection.as_ref().map_or(s.schema.len(), Vec::len);
                    if mask.len() == current_len && mask.iter().any(|&kept| !kept) {
                        let projection = match &s.projection {
                            Some(indices) => indices
                                .iter()
                                .zip(mask)
                                .filter_map(|(&idx, &kept)| kept.then_some(idx))
                                .collect(),
                            None => mask
                                .iter()
                                .enumerate()
                                .filter_map(|(idx, &kept)| kept.then_some(idx))
                                .collect(),
                        };
                        let mut pruned = s.clone();
                        pruned.projection = Some(projection);
                        return match extra_filters {
                            Some(mut filters) => {
                                filters.extend_from_slice(&s.filters);
                                self.sizes.scan(&pruned, &filters)
                            }
                            None => self.sizes.scan(&pruned, &s.filters),
                        };
                    }
                }
            }
        }
        let est = self.sizes.size(logical);
        let join_target = match logical {
            LogicalPlan::Join { .. } => Some(logical),
            LogicalPlan::Filter { input, predicate } => {
                let (node, _) = goose_ir::stats::cardinality::filter_chain(input, predicate);
                matches!(node, LogicalPlan::Join { .. }).then_some(node)
            }
            _ => None,
        };
        if let (Some(join_node), Some(demand)) = (join_target, &self.demand) {
            let plan_id = self.memo.intern(join_node);
            let schema = join_node.schema_ref();
            if let Some(demanded_bytes) = demand.demanded_row_bytes(plan_id, scope, &schema)
                && let Some(mask) = demand.demanded_slots(plan_id, scope)
                && mask.iter().any(|&kept| !kept)
            {
                let has_varwidth = schema
                    .fields
                    .iter()
                    .zip(mask)
                    .any(|(field, &kept)| kept && field.data_type.is_variable_width());
                if !has_varwidth {
                    let bytes = (est.est_rows * demanded_bytes.max(1) as f64).ceil() as u64;
                    return size::PlanSizeEstimate {
                        est_bytes: bytes,
                        broadcast_bytes: bytes,
                        ..est
                    };
                }
                return size::PlanSizer::scale_by_demanded_width(
                    est,
                    demanded_bytes,
                    schema.nominal_row_bytes(),
                );
            }
        }
        est
    }

    pub(crate) fn should_record_join_explain(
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

    pub(crate) fn memo_properties(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
    ) -> Arc<LogicalProperties> {
        self.memo.properties(logical, scope)
    }

    pub(crate) fn cte_delivered_map(&self, cte_env: CteEnvId) -> CteDeliveredMap {
        self.cte_envs.to_delivered_map(cte_env)
    }

    pub(crate) fn in_greedy_fallback(&self) -> bool {
        self.in_greedy_fallback
    }

    /// Optimize a child subtree under `RequiredProps::any(workers)` and return its full
    /// [`PhysWinner`].
    pub(crate) fn optimize_any_winner(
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

    /// Plan a subtree with `workers = 1` (e.g., `OrderedProducer` for ASOF non-unique build),
    /// returning both the physical plan and its cumulative [`PhysicalCost`].
    pub(crate) fn plan_single_worker_subtree(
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
    pub(crate) fn plan_single_worker_subtree_in_scope(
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
            let raw_fresh = self.alloc_synthetic_cte_id();
            let fresh_id = if goose_ir::is_permission_cte_id(orig_id) {
                goose_ir::tag_permission_cte_id(raw_fresh)
            } else {
                raw_fresh
            };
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
    pub(crate) fn is_broadcast_cte(&self, cte_env: CteEnvId, cte_id: u64) -> bool {
        self.cte_envs.is_broadcast(cte_env, cte_id)
    }

    pub(crate) fn plan_broadcast_join_winner(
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

    /// Price a soft preference against the parent's possible savings. The
    /// winner's cumulative cost excludes any hypothetical parent exchange.
    pub(crate) fn plan_soft_pref_winner(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        preferred: HashPreference<'_>,
    ) -> exn::Result<PhysWinner, ExecError> {
        let Some(key) = self.grouped_input_key(logical, scope, cte_env, preferred.keys) else {
            return self.optimize_any_winner(logical, scope, cte_env, self.workers <= 1);
        };
        let schema = self.memo.schema_of(key.plan);
        let soft_key = (key, preferred.max_exchange_bytes);
        let cached = self.soft_pref_winners.get(&soft_key).cloned();
        self.trace_search(logical, key, &schema, cached.as_ref());
        if let Some(winner) = cached {
            self.cache_hits += 1;
            return Ok(winner);
        }

        let lprops = self.memo.properties(logical, scope);
        let winner = self
            .search_node(
                logical,
                &schema,
                NodeSearchReq {
                    scope,
                    req: &RequiredProps::any(self.workers),
                    preferred: Some(preferred),
                    cte_env: key.cte_env,
                    lprops: &lprops,
                    upper_bound: PhysicalCost::MAX,
                },
            )
            .and_then(|winner| {
                winner.ok_or_else(|| ExecError::internal("Preferred input produced no plan").into())
            });
        match winner {
            Ok(w) => {
                if let Some(trace) = &mut self.trace {
                    trace.finish_node(Some(w.delivered.format_with_schema(&schema)), Some(w.cost));
                }
                self.soft_pref_winners.insert(soft_key, w.clone());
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

    pub(crate) fn record_candidates_trace(
        &mut self,
        candidates: &[OperatorCandidate],
        best_idx: usize,
        schema: &Schema,
    ) {
        if let Some(trace) = &mut self.trace {
            for (idx, cand) in candidates.iter().enumerate() {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: cand.strategy.clone(),
                    delivered: Some(cand.raw.delivered.format_with_schema(schema)),
                    enforcer: EnforceAction::None,
                    cost: Some(cand.raw.base_cost),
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
    pub(crate) fn cached_join_input(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        required_keys: &[Expr],
    ) -> Option<PhysWinner> {
        let key = self.grouped_input_key(logical, scope, cte_env, required_keys)?;
        let cached = self.winners.get(&key)?.clone();
        self.cache_hits += 1;
        Some(cached)
    }

    /// Cache a chosen grouped join input winner under its `(PlanId, ScopeId, ReqPropsId,
    /// CteEnvId)`.
    pub(crate) fn remember_join_input(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        required_keys: &[Expr],
        plan: &PhysicalPlan,
        cost: PhysicalCost,
    ) {
        let Some(key) = self.grouped_input_key(logical, scope, cte_env, required_keys) else {
            return;
        };
        let schema = self.memo.schema_of(key.plan);
        let lprops = self.memo.properties(logical, scope);
        let cte_map = self.cte_envs.to_delivered_map(key.cte_env);
        let delivered = derive_delivered(plan, self.workers, &cte_map, Some(&lprops));
        if delivered.satisfies(self.req_interner.get(key.req), &schema, Some(&lprops)) {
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
