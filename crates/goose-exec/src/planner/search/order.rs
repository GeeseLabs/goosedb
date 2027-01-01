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

//! Sort, limit and Top-N planning.

use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col_ref;
use goose_ir::properties::column_slot;

use crate::config::ExecutionConfig;
use crate::error::ExecError;
use crate::planner::DeliveredDist;
use crate::planner::DistributionReq;
use crate::planner::PhysicalCost;
use crate::planner::PhysicalPlan;
use crate::planner::PhysicalPlanner;
use crate::planner::properties;
use crate::planner::properties::DeliveredProps;
use crate::planner::properties::OrderKeyProp;
use crate::planner::properties::OrderReq;
use crate::planner::properties::RequiredProps;
use crate::planner::properties::derive_delivered;
use crate::planner::properties::derive_delivered_from_children;
use crate::planner::properties::order_satisfies;
use crate::planner::search::NodeSearchReq;
use crate::planner::search::PhysWinner;
use crate::planner::search::PhysicalSearchEngine;
use crate::planner::search::RawCandidate;
use crate::planner::size;

#[derive(Clone, Copy)]
struct OrderedLimitSpec<'a> {
    keys: &'a [SortExpr],
    fetch: usize,
    workers: usize,
}

impl PhysicalPlanner<'_> {
    fn plan_ordered_limit(
        &self,
        child: PhysicalPlan,
        child_dist: &DeliveredDist,
        input: &LogicalPlan,
        spec: OrderedLimitSpec<'_>,
        sizes: &mut size::PlanSizer,
    ) -> PhysicalPlan {
        let OrderedLimitSpec {
            keys,
            fetch,
            workers,
        } = spec;
        let gather = workers > 1
            && !child_dist.satisfies(&DistributionReq::Single, workers, &child.schema_ref(), None);
        let partial = if gather {
            let estimate = sizes.size(input);
            // Local K bounds transmitted rows without assuming any particular key distribution.
            // Estimates rank implementations but cannot admit an unbounded in-memory sort.
            let partial_cap = fetch.saturating_mul(workers) as f64;
            let partial_bytes = if estimate.est_rows <= partial_cap {
                estimate.est_bytes
            } else {
                (estimate.est_bytes as f64 * partial_cap / estimate.est_rows).ceil() as u64
            };
            let gather_safe = self
                .config
                .memory_limit_bytes
                .is_none_or(|m| m == usize::MAX)
                || sizes
                    .row_bound(input)
                    .is_some_and(|rows| rows <= fetch as u64);
            sizes.choose_cost(
                "global ordered LIMIT",
                &[
                    (
                        size::Strategy::GatherThenLimit,
                        gather_safe.then_some(PhysicalCost::movement(
                            estimate.est_bytes,
                            estimate.est_bytes,
                        )),
                    ),
                    (
                        size::Strategy::PartialThenGather,
                        Some(PhysicalCost::movement(
                            partial_bytes,
                            estimate.est_bytes.saturating_add(partial_bytes),
                        )),
                    ),
                ],
            ) == Some(size::Strategy::PartialThenGather)
        } else {
            gather
        };
        let bounded = |child: PhysicalPlan, sizes: &mut size::PlanSizer| {
            let strategy = sizes.ordered_limit_strategy(
                input,
                &child.schema(),
                keys,
                fetch,
                self.config,
                child.ordered_on(keys),
            );
            match strategy {
                size::Strategy::OrderedLimit => PhysicalPlan::Limit {
                    input: Box::new(child),
                    skip: 0,
                    fetch: Some(fetch),
                },
                size::Strategy::ColumnarSort => PhysicalPlan::Limit {
                    input: Box::new(child.require_order(keys)),
                    skip: 0,
                    fetch: Some(fetch),
                },
                _ => PhysicalPlan::TopN {
                    input: Box::new(if workers == 1 {
                        trim_union(child, input, keys, fetch, self.config, sizes)
                    } else {
                        child
                    }),
                    exprs: keys.to_vec(),
                    fetch,
                },
            }
        };
        let input = if partial {
            bounded(child, sizes)
        } else {
            child
        };
        let gathered = if gather {
            properties::exchange(input, Partitioning::Single)
        } else {
            input
        };
        bounded(gathered, sizes)
    }
}

/// A row outside a branch's first K already has K peers ahead of it or
/// tied with it. Keep the final heap to order candidates across branches.
fn trim_union(
    mut child: PhysicalPlan,
    mut logical: &LogicalPlan,
    keys: &[SortExpr],
    fetch: usize,
    config: &ExecutionConfig,
    sizes: &mut size::PlanSizer,
) -> PhysicalPlan {
    // This local fallback budgets concurrent heaps against a finite pool.
    // Logical branch bounds already participate in distributed planning,
    // including the worker-local heap and gather required by each branch.
    let Some(limit) = config.memory_limit_bytes.filter(|&b| b != usize::MAX) else {
        return child;
    };
    if fetch == 0 || fetch > config.batch_size || keys.is_empty() {
        return child;
    }
    let mut node = &mut child;
    let mut slots = Vec::new();
    loop {
        // Only cross projections made entirely of references so no fallible expression can be
        // skipped.
        if !matches!(
            node,
            PhysicalPlan::Project { .. } | PhysicalPlan::Union { .. }
        ) {
            return child;
        }
        if slots.is_empty() {
            let schema = node.schema();
            for key in keys {
                let Some(slot) = column_slot(&key.expr, &schema) else {
                    return child;
                };
                slots.push(slot);
            }
        }
        if matches!(node, PhysicalPlan::Union { .. }) {
            break;
        }
        let (
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            },
            LogicalPlan::Project { input: inner, .. },
        ) = (node, logical)
        else {
            return child;
        };
        let source = input.schema();
        let Some(mapping) = exprs
            .iter()
            .map(|e| column_slot(e, &source))
            .collect::<Option<Vec<_>>>()
        else {
            return child;
        };
        if mapping.len() != schema.len()
            || mapping
                .iter()
                .zip(&schema.fields)
                .any(|(&i, f)| source.field(i).data_type != f.data_type)
        {
            return child;
        }
        for slot in &mut slots {
            *slot = mapping[*slot];
        }
        node = input;
        logical = inner;
    }
    let (PhysicalPlan::Union { inputs, schema }, LogicalPlan::Union { inputs: plans, .. }) =
        (node, logical)
    else {
        return child;
    };
    let heap = crate::operators::sort::heap_candidate_bytes(schema.len(), keys.len())
        .saturating_mul(fetch)
        .saturating_mul(config.num_drivers.max(1));
    if inputs.len() != plans.len() || heap.saturating_mul(inputs.len()) > limit / 4 {
        return child;
    }
    'branches: for (branch, plan) in inputs.iter_mut().zip(plans) {
        if sizes.row_bound(plan).is_some_and(|n| n <= fetch as u64) {
            continue;
        }
        let estimate = sizes.size(plan);
        if estimate.est_rows <= fetch as f64 || estimate.est_bytes <= heap as u64 {
            continue;
        }
        let local = branch.schema();
        if local.len() != schema.len()
            || local
                .fields
                .iter()
                .zip(&schema.fields)
                .any(|(l, r)| l.data_type != r.data_type)
        {
            continue;
        }
        let mut exprs = Vec::with_capacity(keys.len());
        for (key, &slot) in keys.iter().zip(&slots) {
            let expr = col_ref(local.field(slot));
            if column_slot(&expr, &local) != Some(slot) {
                continue 'branches;
            }
            exprs.push(SortExpr::new(expr, key.asc, key.nulls_first));
        }
        *branch = PhysicalPlan::TopN {
            input: Box::new(branch.take()),
            exprs,
            fetch,
        };
    }
    child
}

impl PhysicalSearchEngine<'_, '_> {
    #[stacksafe::stacksafe]
    pub(crate) fn search_sort(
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
            ..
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
        let req_order = OrderReq::Prefix(sort_order);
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
                    child.delivered,
                    child.cost,
                    "Sort(Elided)",
                    Some(note.to_owned()),
                )
            } else {
                // An explicit SQL sort must still evaluate fallible keys on
                // single-row inputs, even when the order is vacuously true.
                let mut cost = child.cost;
                let profile = self.planner.config.cost_profile;
                let mem_limit = self.planner.config.memory_limit_bytes;
                let bytes = self.sizes.size(input).est_bytes;
                if !single_ok {
                    cost = cost.saturating_add(profile.exchange_cost(bytes));
                }
                cost = cost.saturating_add(profile.sort_cost(bytes, mem_limit));
                let action = properties::EnforceAction::from_steps(
                    (!single_ok).then_some(Partitioning::Single),
                    Some(exprs.to_vec()),
                );
                let (plan, del) = properties::apply_enforcer(
                    (*child.plan).clone(),
                    child.delivered,
                    action,
                    Some(lprops),
                )?;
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
    pub(crate) fn search_limit(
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
            ..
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
                    OrderedLimitSpec {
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
            inp = properties::exchange(local_lim, Partitioning::Single);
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
}
