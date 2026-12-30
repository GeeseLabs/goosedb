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

//! Window prefix pruning and its pushdown into distributed rollup.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;

use crate::error::ExecError;
use crate::planner::PhysicalCost;
use crate::planner::PhysicalPlan;
use crate::planner::PhysicalPlanner;
use crate::planner::PropKey;
use crate::planner::aggregate;
use crate::planner::properties::DeliveredProps;
use crate::planner::properties::OrderKeyProp;
use crate::planner::properties::OrderReq;
use crate::planner::properties::OutputLayout;
use crate::planner::properties::RequiredProps;
use crate::planner::properties::derive_delivered;
use crate::planner::properties::exchange;
use crate::planner::properties::order_satisfies;
use crate::planner::search;
use crate::planner::search::HashPreference;
use crate::planner::search::NodeSearchReq;
use crate::planner::search::PhysWinner;
use crate::planner::search::PhysicalSearchEngine;
use crate::planner::search::RawCandidate;
use crate::planner::search::SearchCtx;
use crate::planner::search::remap::inline_infallible_project;

impl PhysicalPlanner<'_> {
    /// When a distributed pure ranking `Window` with `partition_limit` sits directly
    /// over a prefix-chain `ROLLUP` (through optional `Project`),
    /// pass the remapped prefix window into `plan_aggregate` so
    /// complete lower rollup levels prune in-place without a `SharedCte` or full
    /// `RollupOutput` materialization.
    fn try_plan_window_rollup_input(
        &self,
        input: &LogicalPlan,
        window_exprs: &[goose_ir::WindowExpr],
        partition_limit: Option<usize>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: search::SearchCtx<'_>,
    ) -> exn::Result<Option<(PhysicalPlan, PhysicalCost)>, ExecError> {
        if ctx.workers <= 1 {
            return Ok(None);
        }
        let Some((first, prefix_func, limit)) = ranking_prefix_spec(window_exprs, partition_limit)
        else {
            return Ok(None);
        };

        let mut part_exprs = first.partition_by.clone();
        let mut order_exprs = first.order_by.clone();
        let (cur, project_wrap) = if let LogicalPlan::Project {
            input: inner,
            exprs,
            schema,
        } = input
        {
            let keys = part_exprs
                .iter_mut()
                .chain(order_exprs.iter_mut().map(|s| &mut s.expr));
            if !inline_infallible_project(inner, schema, exprs, keys) {
                return Ok(None);
            }
            (inner.as_ref(), Some((exprs, schema)))
        } else {
            (input, None)
        };

        let LogicalPlan::Aggregate {
            input: agg_input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema: agg_schema,
        } = cur
        else {
            return Ok(None);
        };
        if grouping_sets.is_empty() {
            return Ok(None);
        }
        // Every window expression evaluated inside `RollupPrunedPartial` must be
        // infallible, deterministic, and resolve unambiguously against the finalized
        // aggregate schema.
        let expr_ok = |e: &Expr| -> bool {
            if !goose_function::expr_is_infallible(e, Some(agg_schema)) {
                return false;
            }
            !e.any_expr(&mut |node| {
                matches!(
                    node,
                    Expr::ScalarFunction {
                        func: goose_ir::ScalarFunc::SamplePriority,
                        ..
                    }
                ) || (matches!(node, Expr::Column { .. })
                    && goose_ir::properties::column_slot(node, agg_schema).is_none())
            })
        };
        if !part_exprs.iter().all(expr_ok) || !order_exprs.iter().all(|s| expr_ok(&s.expr)) {
            return Ok(None);
        }

        let local_win = goose_ir::WindowExpr {
            func: prefix_func,
            args: Vec::new(),
            partition_by: part_exprs.clone(),
            order_by: order_exprs,
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        };
        let hint = aggregate::RollupWindowHint { local_win, limit };
        let (agg_plan, agg_cost) = self.plan_aggregate(
            aggregate::AggNode {
                logical: cur,
                input: agg_input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema: agg_schema,
            },
            engine,
            search::SearchCtx {
                preferred: HashPreference::new(&part_exprs),
                ..ctx
            },
            Some(&hint),
        )?;
        let (wrapped, total_cost) = match project_wrap {
            Some((exprs, schema)) => (
                PhysicalPlan::Project {
                    input: Box::new(agg_plan),
                    exprs: exprs.to_vec(),
                    schema: schema.clone(),
                },
                agg_cost.saturating_add(engine.project_cost(input)),
            ),
            None => (agg_plan, agg_cost),
        };
        Ok(Some((wrapped, total_cost)))
    }
}

fn ranking_prefix_spec(
    window_exprs: &[goose_ir::WindowExpr],
    partition_limit: Option<usize>,
) -> Option<(&goose_ir::WindowExpr, goose_ir::WindowFunc, usize)> {
    let limit = partition_limit.filter(|&k| k > 0)?;
    let first = window_exprs.first()?;
    if first.order_by.is_empty()
        || !window_exprs.iter().all(|w| {
            w.func.is_rank()
                && w.filter.is_none()
                && w.partition_by == first.partition_by
                && w.order_by == first.order_by
        })
    {
        return None;
    }
    let prefix_func = goose_ir::WindowExpr::prefix_function(window_exprs)?;
    Some((first, prefix_func, limit))
}

/// Before shuffling rows into a partitioned or gathered ranking `Window` with a
/// `partition_limit`, prune each worker shard locally with the stage's inclusive
/// prefix ranking function (`DenseRank > Rank > RowNumber`) and project away the
/// temporary rank column. Any row whose local rank exceeds `limit` cannot enter
/// the global prefix (the prefix of a union is contained in the union of its
/// prefixes), preserving all ties and NULL sort keys while cutting shuffle
/// volume to at most `workers * partitions * limit` rows.
fn push_local_window_prefix(
    child: PhysicalPlan,
    window_exprs: &[goose_ir::WindowExpr],
    partition_limit: Option<usize>,
) -> exn::Result<PhysicalPlan, ExecError> {
    let Some((first, prefix_func, limit)) = ranking_prefix_spec(window_exprs, partition_limit)
    else {
        return Ok(child);
    };
    let local_schema = child.schema();
    if !local_schema.fields.iter().enumerate().all(|(i, f)| {
        local_schema.resolve_column(f.column_id(), f.qualifier.as_deref(), &f.name) == Some(i)
    }) {
        return Ok(child);
    }
    let local_win = goose_ir::WindowExpr {
        func: prefix_func,
        args: Vec::new(),
        partition_by: first.partition_by.clone(),
        order_by: first.order_by.clone(),
        frame: None,
        filter: None,
        ignore_nulls: false,
        data_type: DataType::Int64,
    };
    let local_exprs = vec![local_win];
    let win_schema = goose_ir::WindowExpr::stage_schema(
        &local_exprs,
        &["__local_window_rank"],
        Some(limit),
        &local_schema,
    )
    .map_err(ExecError::from)?;
    let passthrough = local_schema.fields.iter().map(col_ref).collect();
    let local_window = PhysicalPlan::Window {
        input: Box::new(child),
        window_exprs: local_exprs,
        partition_limit: Some(limit),
        partial: true,
        schema: win_schema,
    };
    Ok(PhysicalPlan::Project {
        input: Box::new(local_window),
        exprs: passthrough,
        schema: local_schema,
    })
}

/// True iff `child_plan` / `child_del` already delivers rows grouped by `first.partition_by`
/// and sorted by `first.order_by` with exact `ASC/DESC` and `NULLS FIRST/LAST` compatibility.
fn window_input_presorted(
    child_plan: &PhysicalPlan,
    child_del: &DeliveredProps,
    first: &goose_ir::WindowExpr,
    in_schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> bool {
    let order_keys: Vec<OrderKeyProp> = first
        .order_by
        .iter()
        .map(|s| OrderKeyProp::from_sort_expr(s, in_schema))
        .collect();

    if first.partition_by.is_empty() {
        if order_keys.is_empty() {
            return true;
        }
        return !child_del.order.is_empty()
            && order_satisfies(
                &child_del.order,
                &OrderReq::Prefix(order_keys),
                in_schema,
                lprops,
            );
    }

    // Case 1: Upstream global ordering starts with a permutation of `partition_by` (any
    // direction/nulls order groups equal keys contiguously) followed immediately by exact
    // `order_by` (strict `asc` and `nulls_first`).
    let part_keys: Vec<PropKey> = first
        .partition_by
        .iter()
        .map(|e| PropKey::from_expr(e, in_schema))
        .collect();
    let p_len = part_keys.len();
    if child_del.order.len() >= p_len + order_keys.len() {
        let mut matched = vec![false; p_len];
        let mut all_part_matched = true;
        for d_key in &child_del.order[..p_len] {
            if let Some(pos) = part_keys
                .iter()
                .enumerate()
                .position(|(i, pk)| !matched[i] && *pk == d_key.key)
            {
                matched[pos] = true;
            } else {
                all_part_matched = false;
                break;
            }
        }
        if all_part_matched
            && (order_keys.is_empty()
                || order_satisfies(
                    &child_del.order[p_len..],
                    &OrderReq::Prefix(order_keys.clone()),
                    in_schema,
                    lprops,
                ))
        {
            return true;
        }
    }

    // Case 2: Immediately preceding non-partial Window stage with identical `partition_by`
    // whose `order_by` has `first.order_by` as an exact prefix (`expr`, `asc`, `nulls_first`).
    if let PhysicalPlan::Window {
        window_exprs: prev,
        partial: false,
        ..
    } = child_plan
        && let Some(prev_first) = prev.first()
        && prev_first.partition_by == first.partition_by
        && first.order_by.len() <= prev_first.order_by.len()
        && first.order_by.as_slice() == &prev_first.order_by[..first.order_by.len()]
    {
        return true;
    }

    false
}

impl PhysicalSearchEngine<'_, '_> {
    #[stacksafe::stacksafe]
    pub(crate) fn search_window(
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
            ..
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
            if let Some((rollup_planned, rollup_cost)) = self.planner.try_plan_window_rollup_input(
                input,
                window_exprs,
                partition_limit,
                self,
                SearchCtx {
                    workers,
                    scope,
                    cte_env,
                    preferred: HashPreference::default(),
                },
            )? {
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
                let winner = self.plan_soft_pref_winner(
                    input,
                    scope,
                    cte_env,
                    HashPreference::capped(&first.partition_by, partial_window_bytes),
                )?;
                ((*winner.plan).clone(), winner.delivered, winner.cost, false)
            } else {
                let part_req = if self.workers > 1 {
                    RequiredProps::grouped(&first.partition_by, &in_schema, self.workers)
                } else {
                    RequiredProps::any(1)
                }
                .with_local_only(req.local_only);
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
            let layout = OutputLayout::partition(partitioning, self.workers, true);
            if let Some(part) = layout.required_exchange(&child_plan) {
                added_exchange = true;
                child_plan = push_local_window_prefix(child_plan, window_exprs, partition_limit)?;
                let est = self.sizes.size(input);
                child_cost = child_cost.saturating_add(
                    self.planner
                        .config
                        .cost_profile
                        .exchange_cost(est.est_bytes),
                );
                child_plan = exchange(child_plan, part);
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
