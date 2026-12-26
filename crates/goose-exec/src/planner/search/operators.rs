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

use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::SortExpr;

use super::NodeSearchReq;
use super::OperatorCandidate;
use super::PhysWinner;
use super::PhysicalSearchEngine;
use super::RawCandidate;
use super::SearchCtx;
use super::remap::remap_dist_by_position;
use super::remap::remap_req_through_project;
use super::remap::remap_req_through_unnest;
use super::remap::req_to_preferred_exprs;
use super::remap::window_input_presorted;
use crate::error::ExecError;
use crate::planner::PhysicalPlan;
use crate::planner::PropKey;
use crate::planner::prop_model::DeliveredDist;
use crate::planner::prop_model::DeliveredProps;
use crate::planner::prop_model::DistributionReq;
use crate::planner::prop_model::EnforceAction;
use crate::planner::prop_model::OrderKeyProp;
use crate::planner::prop_model::OrderReq;
use crate::planner::prop_model::PhysicalCost;
use crate::planner::prop_model::RequiredProps;
use crate::planner::prop_model::derive_delivered;
use crate::planner::prop_model::derive_delivered_from_children;
use crate::planner::prop_model::order_satisfies;
use crate::planner::prune;
use crate::planner::trace::CandidateStatus;
use crate::planner::trace::PhysicalCandidateTrace;

impl PhysicalSearchEngine<'_, '_> {
    #[stacksafe::stacksafe]
    pub(super) fn search_node(
        &mut self,
        logical: &LogicalPlan,
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            lprops,
            upper_bound,
        } = node_req;
        match logical {
            LogicalPlan::TableScan(spec) => {
                let raw = PhysicalPlan::Scan { spec: spec.clone() };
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
                let self_cost = self.leaf_work_cost(logical);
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
                let self_cost = self.leaf_work_cost(logical);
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
            LogicalPlan::Filter { input, predicate } => {
                let mut candidates: Vec<(String, PhysWinner, EnforceAction, Option<String>)> =
                    Vec::new();
                let mut bound = upper_bound;

                // Evaluate filter-before-exchange first so `elide_exact_scan_filters` sees bare
                // `PhysicalPlan::Scan` and ties never shuffle unfiltered rows.
                let any_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
                if let Some(child) = self.optimize(input, scope, &any_req, cte_env, bound)? {
                    let filtered = self
                        .planner
                        .elide_exact_scan_filters((*child.plan).clone(), predicate);
                    let del = derive_delivered_from_children(
                        &filtered,
                        &[child.delivered],
                        self.workers,
                        &self.cte_envs.to_delivered_map(cte_env),
                        Some(lprops),
                    );
                    let base_cost = child.cost.saturating_add(self.filter_cost(logical));
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        RawCandidate {
                            plan: filtered,
                            delivered: del,
                            base_cost,
                        },
                        logical,
                        node_req,
                        bound,
                    ) {
                        bound = winner.cost;
                        candidates.push(("Filter(Enforce)".to_owned(), winner, action, None));
                    }
                }

                // Native pushdown path: only keep when child delivers `req` without inserting a
                // root `Exchange` below `Filter` (shuffling unfiltered rows is strictly dominated).
                // Also run when `candidates` is empty (e.g. `Broadcast` CTE below `Filter`).
                if (!self.in_greedy_fallback || candidates.is_empty())
                    && !req.is_any()
                    && let Some(child) = self.optimize(input, scope, req, cte_env, bound)?
                    && !matches!(*child.plan, PhysicalPlan::Exchange { .. })
                {
                    let filtered = self
                        .planner
                        .elide_exact_scan_filters((*child.plan).clone(), predicate);
                    let del = derive_delivered_from_children(
                        &filtered,
                        &[child.delivered],
                        self.workers,
                        &self.cte_envs.to_delivered_map(cte_env),
                        Some(lprops),
                    );
                    let base_cost = child.cost.saturating_add(self.filter_cost(logical));
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        RawCandidate {
                            plan: filtered,
                            delivered: del,
                            base_cost,
                        },
                        logical,
                        node_req,
                        bound,
                    ) {
                        candidates.push(("Filter(PushReq)".to_owned(), winner, action, None));
                    }
                }

                Ok(self.pick_best_candidate(candidates, schema))
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema: proj_schema,
            } => {
                let in_schema = input.schema();
                let mapped_req = remap_req_through_project(req, exprs, &in_schema, proj_schema);
                let mut candidates: Vec<(String, PhysWinner, EnforceAction, Option<String>)> =
                    Vec::new();
                let mut bound = upper_bound;

                let any_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
                if let Some(child) = self.optimize(input, scope, &any_req, cte_env, bound)? {
                    let projected = PhysicalPlan::Project {
                        input: Box::new((*child.plan).clone()),
                        exprs: exprs.clone(),
                        schema: proj_schema.clone(),
                    };
                    let del = derive_delivered_from_children(
                        &projected,
                        &[child.delivered],
                        self.workers,
                        &self.cte_envs.to_delivered_map(cte_env),
                        Some(lprops),
                    );
                    let base_cost = child.cost.saturating_add(self.project_cost(logical));
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        RawCandidate {
                            plan: projected,
                            delivered: del,
                            base_cost,
                        },
                        logical,
                        node_req,
                        bound,
                    ) {
                        bound = winner.cost;
                        candidates.push(("Project(Enforce)".to_owned(), winner, action, None));
                    }
                }

                if (!self.in_greedy_fallback || candidates.is_empty())
                    && mapped_req != any_req
                    && let Some(child) = self.optimize(input, scope, &mapped_req, cte_env, bound)?
                {
                    let projected = PhysicalPlan::Project {
                        input: Box::new((*child.plan).clone()),
                        exprs: exprs.clone(),
                        schema: proj_schema.clone(),
                    };
                    let del = derive_delivered_from_children(
                        &projected,
                        &[child.delivered],
                        self.workers,
                        &self.cte_envs.to_delivered_map(cte_env),
                        Some(lprops),
                    );
                    let base_cost = child.cost.saturating_add(self.project_cost(logical));
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        RawCandidate {
                            plan: projected,
                            delivered: del,
                            base_cost,
                        },
                        logical,
                        node_req,
                        bound,
                    ) {
                        candidates.push(("Project(PushReq)".to_owned(), winner, action, None));
                    }
                }

                Ok(self.pick_best_candidate(candidates, schema))
            }
            LogicalPlan::Sort { input, exprs } => {
                self.search_sort(logical, input, exprs, schema, node_req)
            }
            LogicalPlan::Limit { input, skip, fetch } => {
                self.search_limit(logical, input, *skip, *fetch, schema, node_req)
            }
            LogicalPlan::Union {
                inputs,
                schema: union_schema,
            } => self.search_union(logical, inputs, union_schema, node_req),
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
            LogicalPlan::Unnest {
                mode,
                outer_on,
                input,
                exprs,
                fields,
            } => {
                let input_schema = input.schema();
                let child_req = remap_req_through_unnest(req, &input_schema);
                let Some(child) = self.optimize(input, scope, &child_req, cte_env, upper_bound)?
                else {
                    return Ok(None);
                };
                goose_ir::plan::validate_unnest(
                    &child.plan.schema(),
                    exprs,
                    fields,
                    outer_on.as_ref(),
                    *mode,
                )
                .map_err(ExecError::from)?;
                let raw = PhysicalPlan::Unnest {
                    mode: *mode,
                    outer_on: outer_on.clone(),
                    input: Box::new((*child.plan).clone()),
                    exprs: exprs.clone(),
                    fields: fields.clone(),
                };
                let raw_del = derive_delivered_from_children(
                    &raw,
                    &[child.delivered],
                    self.workers,
                    &self.cte_envs.to_delivered_map(cte_env),
                    Some(lprops),
                );
                let cost = child.cost.saturating_add(self.leaf_work_cost(logical));
                self.finish_single_candidate(
                    "Unnest",
                    RawCandidate {
                        plan: raw,
                        delivered: raw_del,
                        base_cost: cost,
                    },
                    logical,
                    schema,
                    node_req,
                )
            }
            LogicalPlan::Join { .. } => self.search_join(logical, node_req),
            LogicalPlan::Aggregate { .. } => self.search_aggregate(logical, node_req),
        }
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
            scope,
            req,
            cte_env,
            lprops,
            upper_bound,
        } = node_req;
        let plan_workers = if req.local_only { 1 } else { self.workers };
        let (mut on, filter) = self.sizes.split_join_condition(condition, left, right);
        if let goose_ir::JoinKind::Asof(asof) = kind {
            let (raw, cost) = self.planner.plan_asof_join(
                crate::planner::join::AsofJoinNode {
                    left,
                    right,
                    asof,
                    on: &on,
                    schema,
                },
                self,
                SearchCtx {
                    workers: plan_workers,
                    scope,
                    cte_env,
                    preferred: &[],
                },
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

        let preferred = req_to_preferred_exprs(req, schema);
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
            SearchCtx {
                workers: plan_workers,
                scope,
                cte_env,
                preferred: &preferred,
            },
            req,
            lprops,
        )?;
        let mut enforced = Vec::with_capacity(raw_candidates.len());
        let mut bound = upper_bound;
        for cand in raw_candidates {
            if let Some((winner, action)) = self.try_enforce_candidate(
                RawCandidate {
                    plan: cand.plan,
                    delivered: cand.delivered,
                    base_cost: cand.cost,
                },
                logical,
                node_req,
                bound,
            ) {
                bound = winner.cost;
                enforced.push((cand.strategy, winner, action, cand.note));
            }
        }
        Ok(self.pick_best_candidate(enforced, schema))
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
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            lprops,
            upper_bound,
        } = node_req;
        let plan_workers = if req.local_only { 1 } else { self.workers };
        let preferred = req_to_preferred_exprs(req, schema);
        let mut raw_candidates = self.planner.generate_aggregate_candidates(
            crate::planner::aggregate::AggNode {
                logical,
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema,
            },
            self,
            SearchCtx {
                workers: plan_workers,
                scope,
                cte_env,
                preferred: &preferred,
            },
            lprops,
        )?;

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
                self.try_dual_side_split_candidate(logical, plan_workers, node_req)?
        {
            raw_candidates.push(split_cand);
        }

        let mut enforced = Vec::with_capacity(raw_candidates.len());
        let mut bound = upper_bound;
        for cand in raw_candidates {
            if let Some((winner, action)) = self.try_enforce_candidate(
                RawCandidate {
                    plan: cand.plan,
                    delivered: cand.delivered,
                    base_cost: cand.cost,
                },
                logical,
                node_req,
                bound,
            ) {
                bound = winner.cost;
                enforced.push((cand.strategy, winner, action, cand.note));
            }
        }
        Ok(self.pick_best_candidate(enforced, schema))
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
            let child_schema = child.schema_ref();
            if !exprs
                .iter()
                .all(|e| goose_function::expr_is_infallible(e, Some(&child_schema)))
            {
                return Ok(None);
            }
            for expr in groups.iter_mut().chain(&mut args) {
                let Some(inlined) = prune::inline_projection(expr.take(), proj_schema, exprs)
                else {
                    return Ok(None);
                };
                *expr = inlined;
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

        let Some((plan, cost, note)) = crate::planner::eager::try_dual_side_split(
            crate::planner::eager::DualSplitJoin {
                left: (*left_w.plan).clone(),
                right: (*right_w.plan).clone(),
                left_cost: left_w.cost,
                right_cost: right_w.cost,
                join_type: *jt,
                on: &on,
            },
            crate::planner::eager::DualSplitAgg {
                groups: &groups,
                args: &args,
                out_schema: schema,
                default_groups,
                workers: plan_workers,
                broadcast_threshold,
            },
            crate::planner::eager::EagerCostCtx {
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
            plan,
            delivered,
            cost,
            note: Some(note),
        }))
    }

    #[stacksafe::stacksafe]
    fn search_sort(
        &mut self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        exprs: &[SortExpr],
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            lprops,
            upper_bound,
        } = node_req;
        let sort_order: Vec<OrderKeyProp> = exprs
            .iter()
            .map(|e| OrderKeyProp::from_sort_expr(e, schema))
            .collect();
        let child_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
        let Some(child) = self.optimize(input, scope, &child_req, cte_env, upper_bound)? else {
            return Ok(None);
        };

        let single_ok = self.workers == 1 || matches!(child.delivered.dist, DeliveredDist::Single);
        let req_order = OrderReq::Prefix(sort_order.clone());
        let already_ordered_by_stream = !child.delivered.order.is_empty()
            && order_satisfies(&child.delivered.order, &req_order, schema, Some(lprops));
        let single_row_infallible = lprops.max_rows.is_some_and(|n| n <= 1)
            && exprs
                .iter()
                .all(|s| goose_function::expr_is_infallible(&s.expr, Some(schema)));

        let (raw, raw_del, base_cost, strategy, note) =
            if single_ok && (already_ordered_by_stream || single_row_infallible) {
                let note = if already_ordered_by_stream {
                    "elided SortExec (child already satisfies OrderReq)"
                } else {
                    "elided SortExec (max_rows <= 1 with infallible keys)"
                };
                (
                    (*child.plan).clone(),
                    child.delivered.clone(),
                    child.cost,
                    "Sort(Elided)",
                    Some(note.to_owned()),
                )
            } else {
                // Enforce Single (if distributed) + SortExec.
                let mut plan = (*child.plan).clone();
                let mut cost = child.cost;
                let profile = self.planner.config.cost_profile;
                let mem_limit = self.planner.config.memory_limit_bytes;
                if self.workers > 1 && !matches!(child.delivered.dist, DeliveredDist::Single) {
                    let est = self.sizes.size(input);
                    cost = cost.saturating_add(profile.exchange_cost(est.est_bytes));
                    plan = crate::planner::properties::exchange(plan, Partitioning::Single);
                }
                let sort_est = self.sizes.size(input);
                cost = cost.saturating_add(profile.sort_cost(sort_est.est_bytes, mem_limit));
                plan = PhysicalPlan::Sort {
                    input: Box::new(plan),
                    exprs: exprs.to_vec(),
                };
                let del = DeliveredProps {
                    workers: self.workers,
                    dist: if self.workers > 1 {
                        DeliveredDist::Single
                    } else {
                        child.delivered.dist.clone()
                    },
                    order: sort_order,
                    local_only: child.delivered.local_only,
                };
                (plan, del, cost, "SortExec", None)
            };

        let mut candidates = Vec::new();
        if let Some((winner, action)) = self.try_enforce_candidate(
            RawCandidate {
                plan: raw,
                delivered: raw_del,
                base_cost,
            },
            logical,
            node_req,
            upper_bound,
        ) {
            candidates.push((strategy.to_owned(), winner, action, note));
        }
        Ok(self.pick_best_candidate(candidates, schema))
    }

    #[stacksafe::stacksafe]
    fn search_limit(
        &mut self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        skip: usize,
        fetch: Option<usize>,
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            lprops,
            upper_bound,
        } = node_req;
        if let (
            Some(fetch_n),
            LogicalPlan::Sort {
                input: source,
                exprs,
            },
        ) = (fetch, input)
        {
            let bound_k = skip.saturating_add(fetch_n);
            let source_schema = source.schema_ref();
            let can_topn = bound_k > 0
                || exprs
                    .iter()
                    .all(|s| goose_function::expr_is_infallible(&s.expr, Some(&source_schema)));
            if can_topn {
                let child_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
                let Some(child) = self.optimize(source, scope, &child_req, cte_env, upper_bound)?
                else {
                    return Ok(None);
                };
                let topn = self.planner.plan_ordered_limit(
                    (*child.plan).clone(),
                    &child.delivered.dist,
                    source,
                    crate::planner::order::OrderedLimitSpec {
                        keys: exprs,
                        fetch: bound_k,
                        workers: self.workers,
                    },
                    self.sizes,
                );
                let raw = if skip == 0 {
                    topn
                } else if let PhysicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch: Some(prefix),
                } = topn
                {
                    let remaining = prefix.saturating_sub(skip);
                    PhysicalPlan::Limit {
                        input,
                        skip,
                        fetch: Some(remaining.min(fetch_n)),
                    }
                } else {
                    PhysicalPlan::Limit {
                        input: Box::new(topn),
                        skip,
                        fetch: Some(fetch_n),
                    }
                };
                let cte_map = self.cte_envs.to_delivered_map(cte_env);
                let raw_del = derive_delivered(&raw, self.workers, &cte_map, Some(lprops));
                let cost = self.estimate_ordered_limit_cost(source, &raw, child.cost, bound_k);
                return self.finish_single_candidate(
                    "OrderedLimit/TopN",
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
        }

        let any_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
        let Some(child) = self.optimize(input, scope, &any_req, cte_env, upper_bound)? else {
            return Ok(None);
        };
        let mut inp = (*child.plan).clone();
        let mut extra_exchange = 0u64;
        let mut child_del = child.delivered;
        if self.workers > 1 && !matches!(child_del.dist, DeliveredDist::Single) {
            let local_lim = PhysicalPlan::Limit {
                input: Box::new(inp),
                skip: 0,
                fetch: fetch.map(|f| skip.saturating_add(f)),
            };
            let est = self.sizes.size(input);
            let moved_bytes = fetch.map_or(est.est_bytes, |f| {
                let total_rows = (skip.saturating_add(f).saturating_mul(self.workers)) as f64;
                let ratio = (total_rows / est.est_rows.max(1.0)).min(1.0);
                (est.est_bytes as f64 * ratio).ceil() as u64
            });
            extra_exchange = moved_bytes;
            inp = crate::planner::properties::exchange(local_lim, Partitioning::Single);
            child_del = DeliveredProps::single(self.workers);
        }
        let raw = if let PhysicalPlan::Limit {
            input,
            skip: 0,
            fetch: Some(prefix),
        } = inp
        {
            let remaining = prefix.saturating_sub(skip);
            PhysicalPlan::Limit {
                input,
                skip,
                fetch: Some(fetch.map_or(remaining, |n| remaining.min(n))),
            }
        } else {
            PhysicalPlan::Limit {
                input: Box::new(inp),
                skip,
                fetch,
            }
        };
        let cte_map = self.cte_envs.to_delivered_map(cte_env);
        let raw_del = derive_delivered_from_children(
            &raw,
            &[child_del],
            self.workers,
            &cte_map,
            Some(lprops),
        );
        let cost = child.cost.saturating_add(
            self.planner
                .config
                .cost_profile
                .exchange_cost(extra_exchange),
        );
        self.finish_single_candidate(
            "Limit",
            RawCandidate {
                plan: raw,
                delivered: raw_del,
                base_cost: cost,
            },
            logical,
            schema,
            node_req,
        )
    }

    #[stacksafe::stacksafe]
    fn search_union(
        &mut self,
        logical: &LogicalPlan,
        inputs: &[LogicalPlan],
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            lprops,
            upper_bound,
        } = node_req;
        let mut candidates: Vec<(String, PhysWinner, EnforceAction, Option<String>)> = Vec::new();
        let mut bound = upper_bound;

        // Candidate 1 (LocalOptimalThenExchange): optimize every branch with Any, then
        // enforce the parent's distribution once above Union.
        let any_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
        let mut local_plans = Vec::with_capacity(inputs.len());
        let mut local_dels = Vec::with_capacity(inputs.len());
        let mut local_cost = PhysicalCost::ZERO;
        let mut local_ok = true;
        for branch in inputs {
            let Some(rem) = local_cost.remaining_budget(bound) else {
                local_ok = false;
                break;
            };
            let Some(w) = self.optimize(branch, scope, &any_req, cte_env, rem)? else {
                local_ok = false;
                break;
            };
            local_cost = local_cost.saturating_add(w.cost);
            local_dels.push(w.delivered);
            local_plans.push((*w.plan).clone());
        }
        if local_ok {
            let union_plan = PhysicalPlan::Union {
                inputs: local_plans,
                schema: schema.clone(),
            };
            let cte_map = self.cte_envs.to_delivered_map(cte_env);
            let del = derive_delivered_from_children(
                &union_plan,
                &local_dels,
                self.workers,
                &cte_map,
                Some(lprops),
            );
            if let Some((winner, action)) = self.try_enforce_candidate(
                RawCandidate {
                    plan: union_plan,
                    delivered: del,
                    base_cost: local_cost,
                },
                logical,
                node_req,
                bound,
            ) {
                bound = winner.cost;
                candidates.push(("Union(LocalOptimal)".to_owned(), winner, action, None));
            }
        }

        // Candidate 2 (AlignedBranches): when workers > 1 and parent wants HashExact or
        // HashSubset, push slot-mapped hash requirements into EVERY branch so Union
        // delivers aligned hash partitioning without a post-union shuffle.
        if !self.in_greedy_fallback
            && self.workers > 1
            && matches!(
                req.dist,
                DistributionReq::HashExact { .. } | DistributionReq::HashSubset { .. }
            )
            && !inputs.is_empty()
        {
            let mapped_reqs: Option<Vec<RequiredProps>> = inputs
                .iter()
                .map(|branch| {
                    let b_schema = branch.schema();
                    let dist = remap_dist_by_position(&req.dist, schema, &b_schema)?;
                    Some(RequiredProps {
                        workers: self.workers,
                        dist,
                        order: OrderReq::Any,
                        local_only: req.local_only,
                    })
                })
                .collect();

            if let Some(branch_reqs) = mapped_reqs {
                let mut aligned_plans = Vec::with_capacity(inputs.len());
                let mut aligned_dels = Vec::with_capacity(inputs.len());
                let mut aligned_cost = PhysicalCost::ZERO;
                let mut aligned_ok = true;
                for (branch, b_req) in inputs.iter().zip(&branch_reqs) {
                    let Some(rem) = aligned_cost.remaining_budget(bound) else {
                        aligned_ok = false;
                        break;
                    };
                    let Some(w) = self.optimize(branch, scope, b_req, cte_env, rem)? else {
                        aligned_ok = false;
                        break;
                    };
                    aligned_cost = aligned_cost.saturating_add(w.cost);
                    aligned_dels.push(w.delivered);
                    aligned_plans.push((*w.plan).clone());
                }
                if aligned_ok {
                    let union_plan = PhysicalPlan::Union {
                        inputs: aligned_plans,
                        schema: schema.clone(),
                    };
                    let cte_map = self.cte_envs.to_delivered_map(cte_env);
                    let del = derive_delivered_from_children(
                        &union_plan,
                        &aligned_dels,
                        self.workers,
                        &cte_map,
                        Some(lprops),
                    );
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        RawCandidate {
                            plan: union_plan,
                            delivered: del,
                            base_cost: aligned_cost,
                        },
                        logical,
                        node_req,
                        bound,
                    ) {
                        let note = matches!(action, EnforceAction::None)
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
                        status: CandidateStatus::PrunedByBound { bound },
                        note: None,
                    });
                }
            }
        }

        Ok(self.pick_best_candidate(candidates, schema))
    }

    #[stacksafe::stacksafe]
    fn search_window(
        &mut self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        window_exprs: &[goose_ir::WindowExpr],
        partition_limit: Option<usize>,
        schema: &Schema,
        node_req: NodeSearchReq<'_>,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let NodeSearchReq {
            scope,
            req,
            cte_env,
            lprops,
            upper_bound,
        } = node_req;
        let first = window_exprs
            .first()
            .ok_or_else(|| ExecError::internal("Empty window stage"))?;
        let in_schema = input.schema();

        let cte_map = self.cte_envs.to_delivered_map(cte_env);
        let win_est = self.sizes.size(logical);
        let full_win_cost = self
            .planner
            .config
            .cost_profile
            .window_cost(win_est.est_bytes, self.planner.config.memory_limit_bytes);
        let input_sort_cost = self.planner.config.cost_profile.sort_cost(
            self.sizes.size(input).est_bytes,
            self.planner.config.memory_limit_bytes,
        );
        let workers = self.workers;

        let build_window_candidate = |child_plan: PhysicalPlan,
                                      child_del: DeliveredProps,
                                      child_cost: PhysicalCost,
                                      added_exchange: bool|
         -> exn::Result<
            (PhysicalPlan, DeliveredProps, PhysicalCost, Option<String>),
            ExecError,
        > {
            let mut child_plan = child_plan;
            let mut child_cost = child_cost;
            let mut note = None;

            // When an unpartitioned Window sits directly over a Sort with identical
            // `(expr, asc, nulls_first)` keys on a single worker, WindowExec performs
            // the same sort and delivers the same order; elide the duplicate SortExec.
            let mut presorted = !added_exchange
                && window_input_presorted(&child_plan, &child_del, first, &in_schema, Some(lprops));
            if workers == 1
                && !added_exchange
                && partition_limit.is_none()
                && first.partition_by.is_empty()
                && !first.order_by.is_empty()
                && let PhysicalPlan::Sort {
                    input: sort_in,
                    exprs,
                } = &child_plan
                && exprs.as_slice() == first.order_by.as_slice()
            {
                child_plan = (**sort_in).clone();
                child_cost = PhysicalCost::new(
                    child_cost
                        .exchange_bytes
                        .saturating_sub(input_sort_cost.exchange_bytes),
                    child_cost
                        .work_bytes
                        .saturating_sub(input_sort_cost.work_bytes),
                    child_cost
                        .state_bytes
                        .saturating_sub(input_sort_cost.state_bytes),
                );
                presorted = false;
                note = Some("elided redundant SortExec below identical Window".to_owned());
            }

            let child_schema = child_plan.schema();
            let orig_win_start = schema.len().saturating_sub(window_exprs.len());
            let win_names: Vec<&str> = schema.fields[orig_win_start..]
                .iter()
                .map(|f| f.name.as_str())
                .collect();
            let mut phys_schema = goose_ir::WindowExpr::stage_schema(
                window_exprs,
                &win_names,
                partition_limit,
                &child_schema,
            )
            .map_err(ExecError::from)?;
            let base_len = child_schema.len();
            for (pf, orig_f) in phys_schema.fields[base_len..]
                .iter_mut()
                .zip(&schema.fields[orig_win_start..])
            {
                pf.id = orig_f.id;
            }
            let raw = PhysicalPlan::Window {
                input: Box::new(child_plan),
                window_exprs: window_exprs.to_vec(),
                partition_limit,
                partial: false,
                schema: phys_schema,
            };
            let raw_del = derive_delivered(&raw, workers, &cte_map, Some(lprops));
            let op_cost = if presorted {
                if note.is_none() {
                    note = Some("reuses upstream ordering (no re-sort)".to_owned());
                }
                PhysicalCost::new(0, (full_win_cost.work_bytes / 4).max(1), 0)
            } else {
                full_win_cost
            };
            let total_cost = child_cost.saturating_add(op_cost);
            Ok((raw, raw_del, total_cost, note))
        };

        let (mut child_plan, mut child_del, mut child_cost, can_try_ordered) =
            if let Some((rollup_planned, rollup_cost)) =
                self.with_preference_benefit(None, |engine| {
                    let workers = engine.workers;
                    engine.planner.try_plan_window_rollup_input(
                        input,
                        window_exprs,
                        partition_limit,
                        engine,
                        SearchCtx {
                            workers,
                            scope,
                            cte_env,
                            preferred: &[],
                        },
                    )
                })?
            {
                let del = derive_delivered(&rollup_planned, self.workers, &cte_map, None);
                (rollup_planned, del, rollup_cost, false)
            } else if self.workers > 1
                && let Some(limit_k) = partition_limit.filter(|&k| k > 0)
                && goose_ir::WindowExpr::prefix_function(window_exprs).is_some()
            {
                // Keep unpartitioned inputs unexchanged so `push_local_window_prefix` can place
                // `WindowExec (Partial)` before the shuffle. Price the soft preference benefit
                // using the post-partial-window top-K row estimate so upstream broadcast joins
                // never trade a tiny broadcast + tiny partial-window shuffle for a full-table
                // repartition.
                let est = self.demanded_size(input, scope);
                let est_parts: f64 = if first.partition_by.is_empty() {
                    1.0
                } else {
                    let mut prod = 1.0f64;
                    let mut known = true;
                    for e in &first.partition_by {
                        if let Some(ndv) = self.sizes.ndv(input, e) {
                            prod = (prod * (ndv.max(1) as f64)).min(est.est_rows.max(1.0));
                        } else {
                            known = false;
                            break;
                        }
                    }
                    if known {
                        prod
                    } else {
                        est.est_rows.max(1.0).sqrt()
                    }
                };
                let kept_rows = (est_parts * (limit_k as f64) * (self.workers as f64))
                    .min(est.est_rows.max(1.0));
                let partial_window_bytes =
                    ((est.est_bytes as f64) * (kept_rows / est.est_rows.max(1.0))).ceil() as u64;
                let winner =
                    self.with_preference_benefit(Some(partial_window_bytes), |engine| {
                        engine.plan_soft_pref_winner(input, scope, cte_env, &first.partition_by)
                    })?;
                ((*winner.plan).clone(), winner.delivered, winner.cost, false)
            } else {
                let part_req = if self.workers > 1 {
                    if first.partition_by.is_empty() {
                        RequiredProps::single(self.workers).with_local_only(req.local_only)
                    } else {
                        let keys: Vec<PropKey> = first
                            .partition_by
                            .iter()
                            .map(|e| PropKey::from_expr(e, &in_schema))
                            .collect();
                        RequiredProps::hash_subset(keys, self.workers)
                            .with_local_only(req.local_only)
                    }
                } else {
                    RequiredProps::any(1).with_local_only(req.local_only)
                };
                // Optimize child under partition preference; if child prefers natural + exchange,
                // Stage 2 / Union coordination evaluates both inside `optimize`.
                let Some(child) = self.optimize(input, scope, &part_req, cte_env, upper_bound)?
                else {
                    return Ok(None);
                };
                (
                    (*child.plan).clone(),
                    child.delivered,
                    child.cost,
                    !self.in_greedy_fallback
                        && self.workers == 1
                        && partition_limit.is_none()
                        && first.partition_by.is_empty()
                        && !first.order_by.is_empty(),
                )
            };

        let mut added_exchange = false;
        if self.workers > 1 {
            let partitioning = if first.partition_by.is_empty() {
                Partitioning::Single
            } else {
                Partitioning::Hash(first.partition_by.clone(), self.workers)
            };
            let legacy_req =
                crate::planner::properties::Required::partition(partitioning, self.workers, true);
            if legacy_req.needs_exchange(&child_plan) {
                added_exchange = true;
                child_plan = crate::planner::push_local_window_prefix(
                    child_plan,
                    window_exprs,
                    partition_limit,
                )?;
                let est = self.sizes.size(input);
                child_cost = child_cost.saturating_add(
                    self.planner
                        .config
                        .cost_profile
                        .exchange_cost(est.est_bytes),
                );
            }
            child_plan = legacy_req.enforce(child_plan);
            if added_exchange {
                child_del = derive_delivered(&child_plan, self.workers, &cte_map, None);
            }
        }

        let mut candidates = Vec::with_capacity(2);
        let mut bound = upper_bound;

        let primary_presorted = !added_exchange
            && window_input_presorted(&child_plan, &child_del, first, &in_schema, Some(lprops));
        let (raw, raw_del, total_cost, note) =
            build_window_candidate(child_plan, child_del, child_cost, added_exchange)?;
        if let Some((winner, action)) = self.try_enforce_candidate(
            RawCandidate {
                plan: raw,
                delivered: raw_del,
                base_cost: total_cost,
            },
            logical,
            node_req,
            bound,
        ) {
            bound = winner.cost;
            candidates.push(("WindowExec".to_owned(), winner, action, note));
        }

        // Propagate `OrderReq::Prefix` into the child when an unpartitioned ordered window did
        // not already receive a presorted stream, letting naturally ordered children avoid a sort.
        if can_try_ordered && !primary_presorted {
            let order_keys: Vec<OrderKeyProp> = first
                .order_by
                .iter()
                .map(|s| OrderKeyProp::from_sort_expr(s, &in_schema))
                .collect();
            let ordered_req = RequiredProps::any(1)
                .with_order(order_keys)
                .with_local_only(req.local_only);
            if let Some(ordered_child) =
                self.optimize(input, scope, &ordered_req, cte_env, bound)?
                && !matches!(ordered_child.plan.as_ref(), PhysicalPlan::Sort { .. })
            {
                let (ord_raw, ord_del, ord_cost, ord_note) = build_window_candidate(
                    (*ordered_child.plan).clone(),
                    ordered_child.delivered,
                    ordered_child.cost,
                    false,
                )?;
                if let Some((winner, action)) = self.try_enforce_candidate(
                    RawCandidate {
                        plan: ord_raw,
                        delivered: ord_del,
                        base_cost: ord_cost,
                    },
                    logical,
                    node_req,
                    bound,
                ) {
                    candidates.push(("WindowExec(Presorted)".to_owned(), winner, action, ord_note));
                }
            }
        }

        Ok(self.pick_best_candidate(candidates, schema))
    }
}
