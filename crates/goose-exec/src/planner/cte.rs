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

//! Unified CTE physical optimization (`PHY-6d`).
//!
//! Replaces the legacy pre-search CTE heuristic bypass with bounded coordinate
//! search inside [`PhysicalSearchEngine`]:
//! - For every materialized CTE `i`, generates at most 5 candidates: `Natural` (materialize first,
//!   let consumers filter/project/shuffle), optional `Broadcast` (when every consumer is a
//!   broadcast-legal join right build), and up to 3 `Hash(slots)` candidates from consumer key
//!   demands (including skew-guarded high-NDV single-column subsets).
//! - Prices each candidate by its real cumulative [`PhysicalCost`] (`def_cost + downstream_cost`)
//!   through [`PhysicalSearchEngine`], reusing cached unrelated subtrees via `free_cte_ids`
//!   projection on `CteEnvId`.
//! - Records every CTE candidate decision cleanly in [`PhysicalPlannerTrace`].

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::memo::ScopeId;

use super::PhysicalCteDef;
use super::PhysicalPlan;
use super::hash_partitioning;
use super::prop_model::DeliveredDist;
use super::prop_model::DeliveredProps;
use super::prop_model::EnforceAction;
use super::prop_model::PhysicalCost;
use super::prop_model::PropKey;
use super::prop_model::RequiredProps;
use super::prop_model::derive_delivered;
use super::properties;
use super::search::CteBinding;
use super::search::CteEnvId;
use super::search::NodeSearchReq;
use super::search::PhysWinner;
use super::search::PhysicalSearchEngine;
use super::search::RawCandidate;
use super::size;
use super::trace::CandidateStatus;
use super::trace::PhysicalCandidateTrace;
use crate::config::JoinDistribution;
use crate::error::ExecError;
use crate::operators::hash_join::emits_build_after_probe;

/// Maximum number of `Hash(slots)` candidates explored per CTE definition.
/// Together with `Natural` and optional `Broadcast`, keeps `|C(cte_i)| <= 5`.
const MAX_HASH_CANDIDATES_PER_CTE: usize = 3;

#[derive(Debug, Clone)]
struct HashDemand {
    slots: Vec<usize>,
    bytes: u64,
    subset_ok: bool,
}

#[derive(Debug, Default)]
struct CteConsumerProfile {
    ref_count: usize,
    all_broadcast_right_builds: bool,
    hash_demands: Vec<HashDemand>,
}

struct BuiltCteCandidate {
    label: String,
    plan: PhysicalPlan,
    def_cost: PhysicalCost,
    binding: CteBinding,
}

struct EvaluatedCteCandidate {
    built: BuiltCteCandidate,
    downstream_cost: PhysicalCost,
    total_cost: PhysicalCost,
}

pub(super) fn cte_delivered_partitioning(plan: &PhysicalPlan) -> Option<Partitioning> {
    match plan {
        PhysicalPlan::Exchange {
            partitioning: Partitioning::Broadcast,
            ..
        } => Some(Partitioning::Broadcast),
        _ => hash_partitioning(plan),
    }
}

/// Build the materialized [`CteBinding`] exposed to consumers of `plan`.
///
/// Materialized `CteRefExec` only preserves runtime `Hash` or `Broadcast`
/// partitioning — never `Single` (on `workers > 1`) or cross-driver row order.
pub(super) fn build_cte_binding(
    plan: &PhysicalPlan,
    def_delivered: DeliveredProps,
    workers: usize,
) -> CteBinding {
    let schema = Arc::new(plan.schema());
    let runtime_partitioning = cte_delivered_partitioning(plan);
    let delivered = DeliveredProps {
        workers,
        dist: match (&runtime_partitioning, def_delivered.dist) {
            (Some(_), dist @ (DeliveredDist::Hash { .. } | DeliveredDist::Broadcast)) => dist,
            _ => DeliveredDist::Any,
        },
        order: Vec::new(),
        local_only: workers == 1,
    };
    CteBinding {
        schema,
        delivered,
        runtime_partitioning,
        inlined: false,
    }
}

#[derive(Clone, Copy)]
struct CteTrialCtx<'a> {
    next_scope: ScopeId,
    base_env: CteEnvId,
    body_req: &'a RequiredProps,
}

impl PhysicalSearchEngine<'_, '_> {
    #[stacksafe::stacksafe]
    pub(super) fn search_with_ctes_unified(
        &mut self,
        logical: &LogicalPlan,
        ctes: &[goose_ir::CteDef],
        body: &LogicalPlan,
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            upper_bound,
            ..
        } = node_req;
        let mut active_scope = scope;
        let mut active_env = cte_env;
        let mut phys_ctes = Vec::with_capacity(ctes.len());
        let mut total_def_cost = PhysicalCost::ZERO;
        let broadcast_threshold = self
            .planner_ref()
            .config
            .effective_broadcast_threshold_bytes(self.workers());
        let allow_broadcast_cte = self.planner_ref().config.plan_overrides.join_distribution
            != JoinDistribution::Repartition;

        let prev_sizer_ctes = self.sizer_mut().save_cte_entries(ctes);
        let prev_active_defs_len = self.active_cte_defs_len();

        let result = (|| -> exn::Result<Option<PhysWinner>, ExecError> {
            for (idx, cte) in ctes.iter().enumerate() {
                self.sizer_mut().record_cte(cte.id, &cte.plan);
                let cte_schema = cte.plan.schema();
                let def_plan_id = self.intern_plan(&cte.plan);

                // Always build the `Natural` (materialize-first) candidate under `Any`.
                let natural_req =
                    RequiredProps::any(self.workers()).with_local_only(req.local_only);
                let def_winner = self
                    .optimize(
                        &cte.plan,
                        active_scope,
                        &natural_req,
                        active_env,
                        PhysicalCost::MAX,
                    )?
                    .ok_or_else(|| ExecError::internal("CTE definition planning failed"))?;

                let natural_plan = (*def_winner.plan).clone();
                let def_lprops = self.memo_properties(&cte.plan, active_scope);
                let cte_map = self.cte_delivered_map(active_env);
                let natural_del =
                    derive_delivered(&natural_plan, self.workers(), &cte_map, Some(&def_lprops));
                let natural_binding = build_cte_binding(&natural_plan, natural_del, self.workers());

                let mut candidates = vec![BuiltCteCandidate {
                    label: format!("Cte#{}(Natural)", cte.id),
                    plan: natural_plan.clone(),
                    def_cost: def_winner.cost,
                    binding: natural_binding,
                }];

                let search_cte_layouts =
                    self.workers() > 1 && !req.local_only && !self.in_greedy_fallback();
                if search_cte_layouts {
                    let consumers: Vec<&LogicalPlan> = ctes[idx + 1..]
                        .iter()
                        .map(|c| &c.plan)
                        .chain(std::iter::once(body))
                        .collect();
                    let profile =
                        collect_cte_consumer_profile(cte.id, &consumers, self.sizer_mut());
                    let cte_est = self.demanded_size(&cte.plan, active_scope);

                    // Candidate family 2: Shared pre-broadcast when every consumer is a
                    // broadcast-legal join right build and the CTE fits within the threshold.
                    if allow_broadcast_cte
                        && profile.ref_count >= 2
                        && profile.all_broadcast_right_builds
                        && let Some(bcast_net) =
                            self.planner_ref().config.cost_profile.broadcast_net(
                                cte_est.broadcast_bytes,
                                u64::MAX,
                                None,
                                broadcast_threshold,
                                self.workers(),
                            )
                    {
                        let bcast_plan = if matches!(
                            natural_plan,
                            PhysicalPlan::Exchange {
                                partitioning: Partitioning::Broadcast,
                                ..
                            }
                        ) {
                            natural_plan.clone()
                        } else {
                            PhysicalPlan::Exchange {
                                input: Box::new(natural_plan.clone()),
                                partitioning: Partitioning::Broadcast,
                            }
                        };
                        let bcast_cost = if matches!(
                            natural_plan,
                            PhysicalPlan::Exchange {
                                partitioning: Partitioning::Broadcast,
                                ..
                            }
                        ) {
                            def_winner.cost
                        } else {
                            let b_work = super::cost_profile::CostProfile::scale_milli(
                                cte_est.broadcast_bytes,
                                self.planner_ref()
                                    .config
                                    .cost_profile
                                    .hash_build_per_byte_milli,
                            );
                            def_winner.cost.saturating_add(PhysicalCost::new(
                                bcast_net,
                                b_work,
                                cte_est.broadcast_bytes,
                            ))
                        };
                        let bcast_del = derive_delivered(
                            &bcast_plan,
                            self.workers(),
                            &cte_map,
                            Some(&def_lprops),
                        );
                        let bcast_binding =
                            build_cte_binding(&bcast_plan, bcast_del, self.workers());
                        push_dedup_candidate(
                            &mut candidates,
                            BuiltCteCandidate {
                                label: format!("Cte#{}(Broadcast)", cte.id),
                                plan: bcast_plan,
                                def_cost: bcast_cost,
                                binding: bcast_binding,
                            },
                        );
                    }

                    // Candidate family 3: Top-3 distinct consumer Hash(slots) candidates
                    // (plus skew-safe high-NDV single-column subsets).
                    let workers = self.workers();
                    let top_hash_sets = select_top_hash_candidates(
                        &profile,
                        &cte.plan,
                        &cte_schema,
                        self.sizer_mut(),
                        workers,
                    );
                    for slots in top_hash_sets {
                        let keys: Vec<Expr> = slots
                            .iter()
                            .filter_map(|&slot| cte_schema.fields.get(slot).map(col_ref))
                            .collect();
                        if keys.is_empty() {
                            continue;
                        }
                        let prop_keys: Vec<PropKey> = keys
                            .iter()
                            .map(|k| PropKey::from_expr(k, &cte_schema))
                            .collect();
                        let hash_req = RequiredProps::hash_subset(prop_keys, self.workers());

                        // First try soft-pref natural alignment (zero extra exchange when the
                        // CTE definition can natively deliver `Hash(slots)`).
                        let saved_trace = self.take_trace();
                        let soft_res =
                            self.plan_soft_pref_winner(&cte.plan, active_scope, active_env, &keys);
                        self.restore_trace(saved_trace);
                        let soft_winner = soft_res?;
                        let soft_plan = (*soft_winner.plan).clone();
                        let soft_del = derive_delivered(
                            &soft_plan,
                            self.workers(),
                            &cte_map,
                            Some(&def_lprops),
                        );
                        let soft_binding =
                            build_cte_binding(&soft_plan, soft_del.clone(), self.workers());

                        let (hash_plan, hash_cost, hash_binding) = if soft_binding
                            .delivered
                            .satisfies(&hash_req, &cte_schema, Some(&def_lprops))
                        {
                            (soft_plan, soft_winner.cost, soft_binding)
                        } else {
                            let pre_part_net =
                                self.planner_ref().config.cost_profile.repartition_net(
                                    cte_est.est_bytes,
                                    broadcast_threshold,
                                    self.workers(),
                                );
                            let exchanged = properties::exchange(
                                natural_plan.clone(),
                                Partitioning::Hash(keys.clone(), self.workers()),
                            );
                            let ex_cost = def_winner
                                .cost
                                .saturating_add(PhysicalCost::exchange(pre_part_net));
                            let ex_del = derive_delivered(
                                &exchanged,
                                self.workers(),
                                &cte_map,
                                Some(&def_lprops),
                            );
                            let ex_binding = build_cte_binding(&exchanged, ex_del, self.workers());
                            (exchanged, ex_cost, ex_binding)
                        };

                        let key_names = slots
                            .iter()
                            .filter_map(|&s| cte_schema.fields.get(s).map(|f| f.name.as_str()))
                            .collect::<Vec<_>>()
                            .join(", ");
                        push_dedup_candidate(
                            &mut candidates,
                            BuiltCteCandidate {
                                label: format!("Cte#{}(Hash({key_names}))", cte.id),
                                plan: hash_plan,
                                def_cost: hash_cost,
                                binding: hash_binding,
                            },
                        );
                    }
                }

                // Extend logical scope and lexical CTE stack before downstream evaluation.
                let next_scope = self.extend_scope(active_scope, cte.id, def_plan_id, active_scope);
                self.push_active_cte_def(cte.id, cte.plan.clone());

                let chosen = if candidates.len() <= 1 {
                    candidates.into_iter().next().expect("Natural candidate")
                } else {
                    self.pick_best_cte_candidate(
                        (cte.id, &cte_schema),
                        candidates,
                        &ctes[idx + 1..],
                        body,
                        CteTrialCtx {
                            next_scope,
                            base_env: active_env,
                            body_req: req,
                        },
                    )?
                };

                self.sizer_mut().record_cte_partitioning(
                    cte.id,
                    (*chosen.binding.schema).clone(),
                    chosen.binding.runtime_partitioning.clone(),
                );
                total_def_cost = total_def_cost.saturating_add(chosen.def_cost);
                active_scope = next_scope;
                active_env = self.extend_cte_env(active_env, cte.id, chosen.binding);
                phys_ctes.push(PhysicalCteDef {
                    id: cte.id,
                    plan: chosen.plan,
                });
            }

            let Some(body_winner) =
                self.optimize(body, active_scope, req, active_env, upper_bound)?
            else {
                return Ok(None);
            };
            let raw = PhysicalPlan::WithCtes {
                ctes: phys_ctes,
                body: Box::new((*body_winner.plan).clone()),
            };
            let cost = total_def_cost.saturating_add(body_winner.cost);
            self.finish_single_candidate(
                "WithCtes",
                RawCandidate {
                    plan: raw,
                    delivered: body_winner.delivered,
                    base_cost: cost,
                },
                logical,
                schema,
                node_req,
            )
        })();

        self.truncate_active_cte_defs(prev_active_defs_len);
        self.sizer_mut().restore_cte_entries(prev_sizer_ctes);
        result
    }

    fn pick_best_cte_candidate(
        &mut self,
        cte: (u64, &Schema),
        candidates: Vec<BuiltCteCandidate>,
        remaining_ctes: &[goose_ir::CteDef],
        body: &LogicalPlan,
        trial: CteTrialCtx<'_>,
    ) -> exn::Result<BuiltCteCandidate, ExecError> {
        let (cte_id, cte_schema) = cte;
        let CteTrialCtx {
            next_scope,
            base_env,
            body_req,
        } = trial;
        let mut evaluated = Vec::with_capacity(candidates.len());

        // Suppress per-trial trace subtrees so `PhysicalPlannerTrace` stays clean and
        // summarizes all CTE candidates directly under a single `Cte#<id>` node.
        let mut saved_trace = self.take_trace();
        if let Some(trace) = &mut saved_trace {
            trace.enter_node(
                format!("Cte#{cte_id}"),
                body_req.format_with_schema(cte_schema),
                None,
                Some(next_scope.as_u32()),
                Some(base_env.0),
            );
        }

        let eval_res = (|| -> exn::Result<(), ExecError> {
            for built in candidates {
                let trial_env = self.extend_cte_env(base_env, cte_id, built.binding.clone());
                self.sizer_mut().record_cte_partitioning(
                    cte_id,
                    (*built.binding.schema).clone(),
                    built.binding.runtime_partitioning.clone(),
                );
                let Some(downstream_cost) = self.evaluate_cte_downstream_cost(
                    remaining_ctes,
                    body,
                    next_scope,
                    trial_env,
                    body_req,
                )?
                else {
                    continue;
                };
                let total_cost = built.def_cost.saturating_add(downstream_cost);
                evaluated.push(EvaluatedCteCandidate {
                    built,
                    downstream_cost,
                    total_cost,
                });
            }
            Ok(())
        })();

        self.restore_trace(saved_trace);
        eval_res?;

        let best_idx = evaluated
            .iter()
            .enumerate()
            .min_by_key(|&(idx, cand)| (cand.total_cost, idx))
            .map(|(idx, _)| idx)
            .ok_or_else(|| ExecError::internal("No valid CTE distribution candidate found"))?;

        if let Some(trace) = self.trace_mut() {
            for (idx, cand) in evaluated.iter().enumerate() {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: cand.built.label.clone(),
                    delivered: Some(cand.built.binding.delivered.format_with_schema(cte_schema)),
                    enforcer: EnforceAction::None,
                    cost: Some(cand.total_cost),
                    status: if idx == best_idx {
                        CandidateStatus::Winner
                    } else {
                        CandidateStatus::Dominated
                    },
                    note: Some(format!(
                        "def={} + downstream={}",
                        cand.built.def_cost, cand.downstream_cost
                    )),
                });
            }
            let winner = &evaluated[best_idx];
            trace.finish_node(
                Some(
                    winner
                        .built
                        .binding
                        .delivered
                        .format_with_schema(cte_schema),
                ),
                Some(winner.total_cost),
            );
        }

        Ok(evaluated.into_iter().nth(best_idx).unwrap().built)
    }

    /// Evaluate the downstream cost (`remaining_ctes` under `Natural` + `body` under `body_req`)
    /// for one trial binding of the current CTE.
    ///
    /// Unrelated subtrees hit the memo cache in O(1) via `free_cte_ids` projection on `CteEnvId`.
    fn evaluate_cte_downstream_cost(
        &mut self,
        remaining_ctes: &[goose_ir::CteDef],
        body: &LogicalPlan,
        mut scope: ScopeId,
        mut env: CteEnvId,
        body_req: &RequiredProps,
    ) -> exn::Result<Option<PhysicalCost>, ExecError> {
        let prev_sizer_ctes = self.sizer_mut().save_cte_entries(remaining_ctes);
        let prev_defs_len = self.active_cte_defs_len();

        let result = (|| -> exn::Result<Option<PhysicalCost>, ExecError> {
            let mut cost = PhysicalCost::ZERO;
            let any_req = RequiredProps::any(self.workers()).with_local_only(body_req.local_only);
            for rem in remaining_ctes {
                self.sizer_mut().record_cte(rem.id, &rem.plan);
                let plan_id = self.intern_plan(&rem.plan);
                let Some(w) = self.optimize(&rem.plan, scope, &any_req, env, PhysicalCost::MAX)?
                else {
                    return Ok(None);
                };
                let lprops = self.memo_properties(&rem.plan, scope);
                let cte_map = self.cte_delivered_map(env);
                let del = derive_delivered(&w.plan, self.workers(), &cte_map, Some(&lprops));
                let binding = build_cte_binding(&w.plan, del, self.workers());
                self.sizer_mut().record_cte_partitioning(
                    rem.id,
                    (*binding.schema).clone(),
                    binding.runtime_partitioning.clone(),
                );
                cost = cost.saturating_add(w.cost);
                scope = self.extend_scope(scope, rem.id, plan_id, scope);
                env = self.extend_cte_env(env, rem.id, binding);
                self.push_active_cte_def(rem.id, rem.plan.clone());
            }
            let Some(body_w) = self.optimize(body, scope, body_req, env, PhysicalCost::MAX)? else {
                return Ok(None);
            };
            Ok(Some(cost.saturating_add(body_w.cost)))
        })();

        self.truncate_active_cte_defs(prev_defs_len);
        self.sizer_mut().restore_cte_entries(prev_sizer_ctes);
        result
    }
}

fn push_dedup_candidate(candidates: &mut Vec<BuiltCteCandidate>, cand: BuiltCteCandidate) {
    if let Some(existing) = candidates.iter_mut().find(|c| {
        c.binding.delivered == cand.binding.delivered
            && c.binding.runtime_partitioning == cand.binding.runtime_partitioning
    }) {
        if cand.def_cost < existing.def_cost {
            *existing = cand;
        }
    } else {
        candidates.push(cand);
    }
}

/// Resolve a consumer key expression through pass-through `Filter`/`Project`
/// wrappers down to a column slot in `CteRef { id: cte_id }`.
fn resolve_cte_key_slot(mut plan: &LogicalPlan, cte_id: u64, expr: &Expr) -> Option<usize> {
    let mut current = expr.clone();
    loop {
        match plan {
            LogicalPlan::CteRef { id, schema } if *id == cte_id => {
                return goose_ir::properties::column_slot(&current, schema);
            }
            LogicalPlan::Filter { input, .. } => {
                plan = input;
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let slot = goose_ir::properties::column_slot(&current, schema)?;
                let mapped = exprs.get(slot)?;
                if !matches!(mapped, Expr::Column { .. }) {
                    return None;
                }
                current = mapped.clone();
                plan = input;
            }
            _ => return None,
        }
    }
}

fn resolve_cte_expr_slots(plan: &LogicalPlan, cte_id: u64, exprs: &[&Expr]) -> Option<Vec<usize>> {
    let mut slots = Vec::new();
    for expr in exprs {
        let slot = resolve_cte_key_slot(plan, cte_id, expr)?;
        if !slots.contains(&slot) {
            slots.push(slot);
        }
    }
    (!slots.is_empty()).then_some(slots)
}

#[stacksafe::stacksafe]
fn visit_cte_consumers(
    plan: &LogicalPlan,
    cte_id: u64,
    in_broadcast_right_context: bool,
    sizes: &mut size::PlanSizer<'_>,
    profile: &mut CteConsumerProfile,
) {
    match plan {
        LogicalPlan::CteRef { id, .. } if *id == cte_id => {
            profile.ref_count += 1;
            if !in_broadcast_right_context {
                profile.all_broadcast_right_builds = false;
            }
        }
        // `Filter` and `Project` preserve `Distribution::Broadcast` in `stage_layout.rs` and
        // `verify.rs`, so a broadcast right-build context propagates through them cleanly.
        LogicalPlan::Filter { input, .. } | LogicalPlan::Project { input, .. } => {
            visit_cte_consumers(input, cte_id, in_broadcast_right_context, sizes, profile);
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } if !kind.is_asof() => {
            let Some(join_type) = kind.non_asof_join_type() else {
                unreachable!("asof excluded above");
            };
            let right_bcast_allowed = !emits_build_after_probe(join_type);
            let l_schema = left.schema();
            let r_schema = right.schema();
            let (dist_keys, _) = sizes.split_join_condition(condition.as_ref(), left, right);
            let same_type_equi_keys = !dist_keys.is_empty()
                && dist_keys.iter().all(|(l, r)| {
                    l.data_type(&l_schema)
                        .ok()
                        .zip(r.data_type(&r_schema).ok())
                        .is_some_and(|(lt, rt)| lt == rt)
                });
            if same_type_equi_keys && !matches!(join_type, JoinType::Cross) {
                let left_keys: Vec<&Expr> = dist_keys.iter().map(|(l, _)| l).collect();
                if let Some(slots) = resolve_cte_expr_slots(left, cte_id, &left_keys) {
                    let bytes = sizes.size(left).est_bytes;
                    profile.hash_demands.push(HashDemand {
                        slots,
                        bytes,
                        subset_ok: true,
                    });
                }
                let right_keys: Vec<&Expr> = dist_keys.iter().map(|(_, r)| r).collect();
                if let Some(slots) = resolve_cte_expr_slots(right, cte_id, &right_keys) {
                    let bytes = sizes.size(right).est_bytes;
                    profile.hash_demands.push(HashDemand {
                        slots,
                        bytes,
                        subset_ok: true,
                    });
                }
            }
            visit_cte_consumers(left, cte_id, false, sizes, profile);
            visit_cte_consumers(right, cte_id, right_bcast_allowed, sizes, profile);
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            default_groups,
            ..
        } => {
            if !group_exprs.is_empty() && grouping_sets.is_empty() {
                let keys: Vec<&Expr> = group_exprs.iter().collect();
                if let Some(slots) = resolve_cte_expr_slots(input, cte_id, &keys) {
                    let bytes = sizes.size(input).est_bytes;
                    profile.hash_demands.push(HashDemand {
                        slots,
                        bytes,
                        subset_ok: default_groups.is_empty(),
                    });
                }
            }
            visit_cte_consumers(input, cte_id, false, sizes, profile);
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            ..
        } => {
            if let Some(first) = window_exprs.first()
                && !first.partition_by.is_empty()
                && window_exprs
                    .iter()
                    .all(|w| w.partition_by == first.partition_by)
            {
                let keys: Vec<&Expr> = first.partition_by.iter().collect();
                if let Some(slots) = resolve_cte_expr_slots(input, cte_id, &keys) {
                    let bytes = sizes.size(input).est_bytes;
                    profile.hash_demands.push(HashDemand {
                        slots,
                        bytes,
                        subset_ok: true,
                    });
                }
            }
            visit_cte_consumers(input, cte_id, false, sizes, profile);
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let shadowed = ctes.iter().any(|c| c.id == cte_id);
            for c in ctes {
                if c.id == cte_id {
                    break;
                }
                visit_cte_consumers(&c.plan, cte_id, false, sizes, profile);
            }
            if !shadowed {
                visit_cte_consumers(body, cte_id, false, sizes, profile);
            }
        }
        other => {
            for child in other.children() {
                visit_cte_consumers(child, cte_id, false, sizes, profile);
            }
        }
    }
}

fn collect_cte_consumer_profile(
    cte_id: u64,
    consumers: &[&LogicalPlan],
    sizes: &mut size::PlanSizer<'_>,
) -> CteConsumerProfile {
    let mut profile = CteConsumerProfile {
        ref_count: 0,
        all_broadcast_right_builds: true,
        hash_demands: Vec::new(),
    };
    for consumer in consumers {
        visit_cte_consumers(consumer, cte_id, false, sizes, &mut profile);
    }
    if profile.ref_count == 0 {
        profile.all_broadcast_right_builds = false;
    }
    profile
}

fn subset_slot_has_safe_ndv(
    cte_plan: &LogicalPlan,
    cte_schema: &Schema,
    slot: usize,
    sizes: &size::PlanSizer<'_>,
    workers: usize,
) -> bool {
    let Some(field) = cte_schema.fields.get(slot) else {
        return false;
    };
    let min_ndv = (workers as u64).saturating_mul(8).max(64);
    let key = col_ref(field);
    let Some(mut domain) = sizes.ndv(cte_plan, &key) else {
        return false;
    };
    if field.data_type == DataType::Boolean {
        domain = domain.min(3);
    }
    domain >= min_ndv
}

/// Rank and return up to [`MAX_HASH_CANDIDATES_PER_CTE`] distinct hash-key slot sets
/// derived from consumer demands (including skew-safe high-NDV single-column subsets).
fn select_top_hash_candidates(
    profile: &CteConsumerProfile,
    cte_plan: &LogicalPlan,
    cte_schema: &Schema,
    sizes: &size::PlanSizer<'_>,
    workers: usize,
) -> Vec<Vec<usize>> {
    let mut candidates: Vec<Vec<usize>> = Vec::new();
    for d in &profile.hash_demands {
        if !candidates.contains(&d.slots) {
            candidates.push(d.slots.clone());
        }
    }
    for d in &profile.hash_demands {
        if !d.subset_ok || d.slots.len() <= 1 {
            continue;
        }
        for &slot in &d.slots {
            let single = vec![slot];
            if !candidates.contains(&single)
                && subset_slot_has_safe_ndv(cte_plan, cte_schema, slot, sizes, workers)
            {
                candidates.push(single);
            }
        }
    }
    let mut scored: Vec<(Vec<usize>, u64)> = candidates
        .into_iter()
        .map(|slots| {
            let score = profile
                .hash_demands
                .iter()
                .filter(|d| {
                    if d.subset_ok {
                        slots.iter().all(|s| d.slots.contains(s))
                    } else {
                        slots.len() == d.slots.len() && slots.iter().all(|s| d.slots.contains(s))
                    }
                })
                .fold(0u64, |acc, d| acc.saturating_add(d.bytes));
            (slots, score)
        })
        .collect();
    scored.sort_by(|(a_slots, a_score), (b_slots, b_score)| {
        b_score
            .cmp(a_score)
            .then_with(|| b_slots.len().cmp(&a_slots.len()))
            .then_with(|| a_slots.cmp(b_slots))
    });
    scored
        .into_iter()
        .take(MAX_HASH_CANDIDATES_PER_CTE)
        .map(|(slots, _)| slots)
        .collect()
}
