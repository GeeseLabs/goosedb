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

//! Per-operator physical candidate generation and search dispatch.

use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::col_ref;

use crate::error::ExecError;
use crate::planner::PhysicalCost;
use crate::planner::PhysicalPlan;
use crate::planner::properties::DeliveredProps;
use crate::planner::properties::DistributionReq;
use crate::planner::properties::EnforceAction;
use crate::planner::properties::RequiredProps;
use crate::planner::properties::derive_delivered;
use crate::planner::properties::derive_delivered_from_children;
use crate::planner::search::HashPreference;
use crate::planner::search::NodeSearchReq;
use crate::planner::search::OperatorCandidate;
use crate::planner::search::PhysWinner;
use crate::planner::search::PhysicalSearchEngine;
use crate::planner::search::RawCandidate;
use crate::planner::search::SearchCtx;
use crate::planner::search::remap::inline_infallible_project;
use crate::planner::search::remap::logical_op_name;
use crate::planner::search::remap::remap_dist_by_position;
use crate::planner::search::remap::remap_preference;
use crate::planner::search::remap::remap_req_through_project;
use crate::planner::search::remap::remap_req_through_unnest;
use crate::planner::search::remap::req_to_preferred_exprs;
use crate::planner::search::trace::CandidateStatus;
use crate::planner::search::trace::PhysicalCandidateTrace;

impl<'a> NodeSearchReq<'a> {
    /// Operator builders can align their own output with a hard requirement
    /// before the search prices any remaining enforcement.
    fn operator_ctx(self, workers: usize, required_keys: &'a [Expr]) -> SearchCtx<'a> {
        SearchCtx {
            workers: if self.req.local_only { 1 } else { workers },
            scope: self.scope,
            cte_env: self.cte_env,
            preferred: self
                .preferred
                .unwrap_or_else(|| HashPreference::new(required_keys)),
        }
    }
}

impl PhysicalSearchEngine<'_, '_> {
    #[stacksafe::stacksafe]
    pub(crate) fn search_node(
        &mut self,
        logical: &LogicalPlan,
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            cte_env,
            lprops,
            ..
        } = node_req;
        match logical {
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::Unnest { input, .. } => {
                self.search_unary(logical, input, schema, node_req)
            }
            LogicalPlan::Union { inputs, schema } => {
                self.search_union(logical, inputs, schema, node_req)
            }
            LogicalPlan::Join { .. } => self.search_join(logical, node_req),
            LogicalPlan::Aggregate { .. } => self.search_aggregate(logical, node_req),
            // Other operators stop a soft preference. Reuse their ordinary Any winner.
            _ if node_req.preferred.is_some() => self
                .optimize_any_winner(logical, scope, cte_env, false)
                .map(Some),
            LogicalPlan::TableScan(spec) => {
                // Storage schemas need not carry planner IDs. Resolve each bound
                // reference before shipping filters to pruning and decoding.
                let mut spec = spec.clone();
                let mut canonical = |mut node: Expr| {
                    if let Expr::Column { id, name, .. } = &mut node
                        && let Some(slot) = spec.schema.unique_index_of_id(*id)
                        && *name != spec.schema.field(slot).name
                    {
                        name.clone_from(&spec.schema.field(slot).name);
                        return goose_ir::Transformed::yes(node);
                    }
                    goose_ir::Transformed::no(node)
                };
                spec.filters = spec
                    .filters
                    .into_iter()
                    .map(|expr| goose_ir::transform_expr_up_infallible(expr, &mut canonical).data)
                    .collect();
                let raw = PhysicalPlan::Scan { spec };
                let raw_del = DeliveredProps::any(self.workers);
                let self_cost = self.scan_cost(logical);
                self.finish_single_candidate(
                    "Scan",
                    RawCandidate {
                        plan: raw,
                        delivered: raw_del,
                        base_cost: self_cost,
                    },
                    logical,
                    schema,
                    node_req,
                )
            }
            LogicalPlan::Values {
                schema: val_schema,
                rows,
            } => {
                let raw = if rows.is_empty() {
                    PhysicalPlan::EmptyRelation {
                        produce_one_row: false,
                        schema: val_schema.clone(),
                    }
                } else if rows.len() == 1 && val_schema.is_empty() {
                    PhysicalPlan::EmptyRelation {
                        produce_one_row: true,
                        schema: val_schema.clone(),
                    }
                } else {
                    PhysicalPlan::Values {
                        schema: val_schema.clone(),
                        rows: rows.clone(),
                    }
                };
                let raw_del = DeliveredProps::any(self.workers);
                let self_cost = self.scan_cost(logical);
                self.finish_single_candidate(
                    "Values",
                    RawCandidate {
                        plan: raw,
                        delivered: raw_del,
                        base_cost: self_cost,
                    },
                    logical,
                    schema,
                    node_req,
                )
            }
            LogicalPlan::CteRef { id, schema: r_sch } => {
                let cte_map = self.cte_envs.to_delivered_map(cte_env);
                let partitioning = self
                    .cte_envs
                    .cte_partitioning(cte_env, *id, r_sch)
                    .or_else(|| self.sizes.cte_partitioning(*id, r_sch));
                let raw = PhysicalPlan::CteRef {
                    id: *id,
                    schema: r_sch.clone(),
                    partitioning,
                };
                let raw_del = derive_delivered(&raw, self.workers, &cte_map, Some(lprops));
                let self_cost = self.scan_cost(logical);
                self.finish_single_candidate(
                    "CteRef",
                    RawCandidate {
                        plan: raw,
                        delivered: raw_del,
                        base_cost: self_cost,
                    },
                    logical,
                    schema,
                    node_req,
                )
            }
            LogicalPlan::Sort { input, exprs } => {
                self.search_sort(logical, input, exprs, schema, node_req)
            }
            LogicalPlan::Limit { input, skip, fetch } => {
                self.search_limit(logical, input, *skip, *fetch, schema, node_req)
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                schema: win_schema,
            } => self.search_window(
                logical,
                input,
                window_exprs,
                *partition_limit,
                win_schema,
                node_req,
            ),
            LogicalPlan::WithCtes { ctes, body } => {
                self.search_with_ctes_unified(logical, ctes, body, schema, node_req)
            }
        }
    }

    /// Construct each unary operator once, regardless of how its child was requested.
    fn unary_candidate(
        &mut self,
        logical: &LogicalPlan,
        child: PhysWinner,
        node: NodeSearchReq<'_>,
    ) -> exn::Result<RawCandidate, ExecError> {
        let input = (*child.plan).clone();
        let (plan, cost) = match logical {
            LogicalPlan::Filter { predicate, .. } => (
                self.planner.elide_exact_scan_filters(input, predicate),
                self.filter_cost(logical),
            ),
            LogicalPlan::Project { exprs, schema, .. } => (
                PhysicalPlan::Project {
                    input: Box::new(input),
                    exprs: exprs.clone(),
                    schema: schema.clone(),
                },
                self.project_cost(logical),
            ),
            LogicalPlan::Unnest {
                mode,
                outer_on,
                exprs,
                fields,
                ..
            } => {
                goose_ir::plan::validate_unnest(
                    &input.schema_ref(),
                    exprs,
                    fields,
                    outer_on.as_ref(),
                    *mode,
                )
                .map_err(ExecError::from)?;
                (
                    PhysicalPlan::Unnest {
                        mode: *mode,
                        outer_on: outer_on.clone(),
                        input: Box::new(input),
                        exprs: exprs.clone(),
                        fields: fields.clone(),
                    },
                    self.scan_cost(logical),
                )
            }
            _ => unreachable!("expected a filter, project or unnest"),
        };
        let delivered = derive_delivered_from_children(
            &plan,
            &[child.delivered],
            self.workers,
            &self.cte_envs.to_delivered_map(node.cte_env),
            Some(node.lprops),
        );
        Ok(RawCandidate {
            plan,
            delivered,
            base_cost: child.cost.saturating_add(cost),
        })
    }

    fn search_unary(
        &mut self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        schema: &Schema,
        node: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            upper_bound,
            ..
        } = node;
        if let Some(preference) = node.preferred {
            let preferred = preference.keys;
            let mapped;
            let keys = match logical {
                LogicalPlan::Project { exprs, .. } => {
                    mapped = remap_preference(preferred, schema, |i| {
                        exprs
                            .get(i)
                            .filter(|e| matches!(e, Expr::Column { .. }))
                            .cloned()
                    });
                    &mapped[..]
                }
                LogicalPlan::Unnest { .. } => {
                    let source = input.schema_ref();
                    mapped =
                        remap_preference(preferred, &source, |i| Some(col_ref(source.field(i))));
                    &mapped[..]
                }
                _ => preferred,
            };
            let child = self.plan_soft_pref_winner(
                input,
                scope,
                cte_env,
                HashPreference { keys, ..preference },
            )?;
            return Ok(Some(
                self.unary_candidate(logical, child, node)?.into_winner(),
            ));
        }

        let mapped = match logical {
            LogicalPlan::Project { exprs, .. } => {
                remap_req_through_project(req, exprs, &input.schema_ref(), schema)
            }
            LogicalPlan::Unnest { .. } => {
                let child_req = remap_req_through_unnest(req, &input.schema_ref());
                let Some(child) = self.optimize(input, scope, &child_req, cte_env, upper_bound)?
                else {
                    return Ok(None);
                };
                let candidate = self.unary_candidate(logical, child, node)?;
                return self.finish_single_candidate("Unnest", candidate, logical, schema, node);
            }
            _ => req.clone(),
        };
        // Search Any first so filters reach bare scans and ties avoid shuffling
        // unfiltered rows. A broadcast CTE can require the second path.
        let any = RequiredProps::any(self.workers).with_local_only(req.local_only);
        let mut candidates = Vec::with_capacity(2);
        let mut bound = upper_bound;
        let filter = matches!(logical, LogicalPlan::Filter { .. });
        let can_push = if filter { !req.is_any() } else { mapped != any };
        for push in [false, true] {
            if push && (!can_push || (self.in_greedy_fallback && !candidates.is_empty())) {
                break;
            }
            let (child_req, strategy) = if push {
                (&mapped, "PushReq")
            } else {
                (&any, "Enforce")
            };
            let Some(child) = self.optimize(input, scope, child_req, cte_env, bound)? else {
                continue;
            };
            if push && filter && matches!(*child.plan, PhysicalPlan::Exchange { .. }) {
                continue;
            }
            let raw = self.unary_candidate(logical, child, node)?;
            if let Some((winner, action)) = self.try_enforce_candidate(raw, logical, node, bound) {
                bound = winner.cost;
                let label = format!("{}({strategy})", logical_op_name(logical));
                candidates.push((label, winner, action, None));
            }
        }
        Ok(self.pick_best_candidate(candidates, schema))
    }

    #[stacksafe::stacksafe]
    fn search_join(
        &mut self,
        logical: &LogicalPlan,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            schema,
        } = logical
        else {
            unreachable!("search_join requires LogicalPlan::Join")
        };
        let condition = condition.as_ref();
        let NodeSearchReq {
            req,
            cte_env,
            lprops,
            ..
        } = node_req;
        let (mut on, filter) = self.sizes.split_join_condition(condition, left, right);
        if let goose_ir::JoinKind::Asof(asof) = kind {
            let ctx = node_req.operator_ctx(self.workers, &[]);
            let (raw, cost) = self.planner.plan_asof_join(
                crate::planner::join::AsofJoinNode {
                    left,
                    right,
                    asof,
                    on: &on,
                    schema,
                },
                self,
                ctx,
            )?;
            let cte_map = self.cte_envs.to_delivered_map(cte_env);
            let raw_del = derive_delivered(&raw, self.workers, &cte_map, Some(lprops));
            return self.finish_single_candidate(
                "AsofJoin",
                RawCandidate {
                    plan: raw,
                    delivered: raw_del,
                    base_cost: cost,
                },
                logical,
                schema,
                node_req,
            );
        }

        let join_type = match kind {
            goose_ir::JoinKind::Regular(jt) => *jt,
            goose_ir::JoinKind::MarkIn(spec) => {
                on.push((spec.left_expr.clone(), spec.right_expr.clone()));
                goose_ir::JoinType::LeftMarkIn
            }
            goose_ir::JoinKind::Asof(_) => unreachable!("asof handled above"),
        };

        let required_keys = req_to_preferred_exprs(req, schema);
        let ctx = node_req.operator_ctx(self.workers, &required_keys);
        let raw_candidates = self.planner.generate_join_candidates(
            crate::planner::join::JoinNode {
                logical,
                left,
                right,
                join_type,
                on: &on,
                filter: &filter,
                schema,
            },
            self,
            ctx,
            req,
            lprops,
        )?;
        if let Some(preference) = node_req.preferred {
            return self
                .pick_preferred_join(raw_candidates, logical, schema, preference, node_req)
                .map(Some);
        }
        Ok(self.select_operator(raw_candidates, logical, schema, node_req))
    }

    /// A preferred distribution only affects ranking. Charge the winning
    /// subtree its own cost, leaving any actual exchange to its parent.
    fn pick_preferred_join(
        &mut self,
        mut candidates: Vec<OperatorCandidate>,
        logical: &LogicalPlan,
        schema: &Schema,
        preference: HashPreference<'_>,
        node: NodeSearchReq<'_>,
    ) -> exn::Result<PhysWinner, ExecError> {
        let pref_req = RequiredProps::grouped(preference.keys, schema, self.workers);
        let bytes = self.demanded_size(logical, node.scope).est_bytes;
        let parent_bytes = preference.saved_bytes(bytes);
        let config = self.planner.config;
        let penalty = PhysicalCost::exchange(config.cost_profile.repartition_net(
            parent_bytes,
            config.effective_broadcast_threshold_bytes(self.workers),
            self.workers,
        ));
        let best = candidates
            .iter()
            .enumerate()
            .min_by_key(|(_, cand)| {
                if cand
                    .raw
                    .delivered
                    .satisfies(&pref_req, schema, Some(node.lprops))
                {
                    cand.raw.base_cost
                } else {
                    cand.raw.base_cost.saturating_add(penalty)
                }
            })
            .map(|(i, _)| i)
            .ok_or_else(|| ExecError::internal("Join candidate generation produced no plan"))?;
        self.record_candidates_trace(&candidates, best, schema);
        Ok(candidates.swap_remove(best).raw.into_winner())
    }

    #[stacksafe::stacksafe]
    fn search_aggregate(
        &mut self,
        logical: &LogicalPlan,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let LogicalPlan::Aggregate {
            default_groups,
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema,
        } = logical
        else {
            unreachable!("search_aggregate requires LogicalPlan::Aggregate")
        };
        let required_keys = req_to_preferred_exprs(node_req.req, schema);
        let ctx = node_req.operator_ctx(self.workers, &required_keys);
        let node = crate::planner::aggregate::AggNode {
            logical,
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        };
        let primary = self
            .planner
            .aggregate_candidate(node, self, ctx, node_req.lprops)?;
        // With a soft preference the parent already compares against the natural plan.
        if node_req.preferred.is_some() {
            return Ok(Some(primary.raw.into_winner()));
        }

        let mut raw_candidates = vec![primary];
        if !self.in_greedy_fallback
            && ctx.workers > 1
            && !ctx.preferred.keys.is_empty()
            && grouping_sets.is_empty()
            && default_groups.is_empty()
            && group_exprs.len() > 1
        {
            let natural_ctx = SearchCtx {
                preferred: HashPreference::default(),
                ..ctx
            };
            let mut natural =
                self.planner
                    .aggregate_candidate(node, self, natural_ctx, node_req.lprops)?;
            natural.strategy.push_str("[Natural]");
            raw_candidates.push(natural);
        }

        // Compete costed M:N dual-side split pre-aggregation directly against the standard
        // aggregate candidates using weighted scalar `PhysicalCost`.
        if !self.in_greedy_fallback
            && grouping_sets.is_empty()
            && !aggr_exprs.is_empty()
            && self
                .planner
                .config
                .fast_paths
                .enabled(crate::FastPath::AggEager)
            && let Some(split_cand) =
                self.try_dual_side_split_candidate(logical, ctx.workers, node_req)?
        {
            raw_candidates.push(split_cand);
        }

        Ok(self.select_operator(raw_candidates, logical, schema, node_req))
    }

    fn select_operator(
        &mut self,
        candidates: Vec<OperatorCandidate>,
        logical: &LogicalPlan,
        schema: &Schema,
        node: NodeSearchReq<'_>,
    ) -> Option<PhysWinner> {
        let mut enforced = Vec::with_capacity(candidates.len());
        let mut bound = node.upper_bound;
        for cand in candidates {
            let OperatorCandidate {
                raw,
                strategy,
                note,
            } = cand;
            if let Some((winner, action)) = self.try_enforce_candidate(raw, logical, node, bound) {
                bound = winner.cost;
                enforced.push((strategy, winner, action, note));
            }
        }
        self.pick_best_candidate(enforced, schema)
    }

    fn try_dual_side_split_candidate(
        &mut self,
        logical: &LogicalPlan,
        plan_workers: usize,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<OperatorCandidate>, ExecError> {
        let LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            default_groups,
            schema,
            ..
        } = logical
        else {
            return Ok(None);
        };
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            lprops,
            upper_bound,
            ..
        } = node_req;
        let mut groups = group_exprs.to_vec();
        let mut args = aggr_exprs.to_vec();
        let mut cur: &LogicalPlan = input;
        while let LogicalPlan::Project {
            input: child,
            exprs,
            schema: proj_schema,
        } = cur
        {
            let consumers = groups.iter_mut().chain(&mut args);
            if !inline_infallible_project(child, proj_schema, exprs, consumers) {
                return Ok(None);
            }
            cur = child;
        }

        let LogicalPlan::Join {
            left,
            right,
            kind:
                goose_ir::JoinKind::Regular(
                    jt @ (goose_ir::JoinType::Inner
                    | goose_ir::JoinType::Left
                    | goose_ir::JoinType::Right),
                ),
            condition,
            ..
        } = cur
        else {
            return Ok(None);
        };

        let (on, residual) = goose_ir::split_join_condition(
            condition.as_ref(),
            &left.schema_ref(),
            &right.schema_ref(),
        );
        if on.is_empty() || residual.is_some() {
            return Ok(None);
        }

        let any_req = RequiredProps::any(plan_workers).with_local_only(req.local_only);
        let Some(left_w) = self.optimize(left, scope, &any_req, cte_env, upper_bound)? else {
            return Ok(None);
        };
        let Some(rem) = left_w.cost.remaining_budget(upper_bound) else {
            return Ok(None);
        };
        let Some(right_w) = self.optimize(right, scope, &any_req, cte_env, rem)? else {
            return Ok(None);
        };

        let profile = self.planner.config.cost_profile;
        let mem_limit = self.planner.config.memory_limit_bytes;
        let broadcast_threshold = self
            .planner
            .config
            .effective_broadcast_threshold_bytes(plan_workers);

        let Some((plan, cost, note)) = crate::planner::aggregate::eager::try_dual_side_split(
            crate::planner::aggregate::eager::DualSplitJoin {
                left: (*left_w.plan).clone(),
                right: (*right_w.plan).clone(),
                left_cost: left_w.cost,
                right_cost: right_w.cost,
                join_type: *jt,
                on: &on,
            },
            crate::planner::aggregate::eager::DualSplitAgg {
                groups: &groups,
                args: &args,
                out_schema: schema,
                default_groups,
                workers: plan_workers,
                broadcast_threshold,
            },
            crate::planner::aggregate::eager::EagerCostCtx {
                catalog: self.planner.catalog,
                stats: self.planner.stats,
                profile,
                memory_limit: mem_limit,
            },
        )?
        else {
            return Ok(None);
        };

        let cte_map = self.cte_envs.to_delivered_map(cte_env);
        let delivered = derive_delivered(&plan, plan_workers, &cte_map, Some(lprops));
        Ok(Some(OperatorCandidate {
            strategy: "HashAgg(DualSideSplit)".to_owned(),
            raw: RawCandidate {
                plan,
                delivered,
                base_cost: cost,
            },
            note: Some(note),
        }))
    }

    /// A union sums costs over all branches. Stop as soon as a branch
    /// cannot meet the remaining budget, before constructing the union.
    fn union_candidate(
        &mut self,
        inputs: &[LogicalPlan],
        schema: &Schema,
        node: NodeSearchReq<'_>,
        mut plan_branch: impl FnMut(
            &mut Self,
            usize,
            &LogicalPlan,
            PhysicalCost,
        ) -> exn::Result<Option<PhysWinner>, ExecError>,
    ) -> exn::Result<Option<RawCandidate>, ExecError> {
        let mut plans = Vec::with_capacity(inputs.len());
        let mut children = Vec::with_capacity(inputs.len());
        let mut base_cost = PhysicalCost::ZERO;
        for (i, branch) in inputs.iter().enumerate() {
            let Some(remaining) = base_cost.remaining_budget(node.upper_bound) else {
                return Ok(None);
            };
            let Some(winner) = plan_branch(self, i, branch, remaining)? else {
                return Ok(None);
            };
            base_cost = base_cost.saturating_add(winner.cost);
            children.push(winner.delivered);
            plans.push((*winner.plan).clone());
        }
        let plan = PhysicalPlan::Union {
            inputs: plans,
            schema: schema.clone(),
        };
        let delivered = derive_delivered_from_children(
            &plan,
            &children,
            self.workers,
            &self.cte_envs.to_delivered_map(node.cte_env),
            Some(node.lprops),
        );
        Ok(Some(RawCandidate {
            plan,
            delivered,
            base_cost,
        }))
    }

    #[stacksafe::stacksafe]
    fn search_union(
        &mut self,
        logical: &LogicalPlan,
        inputs: &[LogicalPlan],
        schema: &Schema,
        mut node: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            ..
        } = node;
        if let Some(preference) = node.preferred {
            let preferred = preference.keys;
            let candidate =
                self.union_candidate(inputs, schema, node, |engine, _, branch, _| {
                    let child = branch.schema_ref();
                    let keys = remap_preference(preferred, schema, |slot| {
                        let field = child.fields.get(slot)?;
                        (field.data_type == schema.field(slot).data_type).then(|| col_ref(field))
                    });
                    engine
                        .plan_soft_pref_winner(
                            branch,
                            scope,
                            cte_env,
                            HashPreference {
                                keys: &keys,
                                ..preference
                            },
                        )
                        .map(Some)
                })?;
            return Ok(candidate.map(RawCandidate::into_winner));
        }

        // First enforce once above the union, then try pushing the mapped
        // distribution into every branch under the winning cost bound.
        let mut candidates = Vec::with_capacity(2);
        let any = RequiredProps::any(self.workers).with_local_only(req.local_only);
        if let Some(raw) =
            self.union_candidate(inputs, schema, node, |engine, _, branch, rem| {
                engine.optimize(branch, scope, &any, cte_env, rem)
            })?
            && let Some((winner, action)) =
                self.try_enforce_candidate(raw, logical, node, node.upper_bound)
        {
            node.upper_bound = winner.cost;
            candidates.push(("Union(LocalOptimal)".to_owned(), winner, action, None));
        }

        if !self.in_greedy_fallback
            && self.workers > 1
            && !inputs.is_empty()
            && matches!(
                req.dist,
                DistributionReq::HashExact { .. } | DistributionReq::HashSubset { .. }
            )
        {
            let mapped: Option<Vec<_>> = inputs
                .iter()
                .map(|branch| {
                    let dist = remap_dist_by_position(&req.dist, schema, &branch.schema_ref())?;
                    Some(RequiredProps {
                        dist,
                        ..any.clone()
                    })
                })
                .collect();
            if let Some(mapped) = mapped {
                let raw =
                    self.union_candidate(inputs, schema, node, |engine, i, branch, rem| {
                        engine.optimize(branch, scope, &mapped[i], cte_env, rem)
                    })?;
                if let Some(raw) = raw {
                    if let Some((winner, action)) =
                        self.try_enforce_candidate(raw, logical, node, node.upper_bound)
                    {
                        let note = action
                            .is_none()
                            .then(|| "aligned branches elide post-union Exchange".to_owned());
                        candidates.push((
                            "Union(AlignedBranches)".to_owned(),
                            winner,
                            action,
                            note,
                        ));
                    }
                } else if let Some(trace) = &mut self.trace {
                    trace.record_candidate(PhysicalCandidateTrace {
                        strategy: "Union(AlignedBranches)".to_owned(),
                        delivered: None,
                        enforcer: EnforceAction::None,
                        cost: None,
                        status: CandidateStatus::PrunedByBound {
                            bound: node.upper_bound,
                        },
                        note: None,
                    });
                }
            }
        }
        Ok(self.pick_best_candidate(candidates, schema))
    }
}
