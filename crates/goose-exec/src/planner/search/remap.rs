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

//! Property remapping, CTE ID rebinding, and ordering/exchange inspection helpers.

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::column_slot;

use crate::planner::PhysicalPlan;
use crate::planner::prop_model::DeliveredProps;
use crate::planner::prop_model::DistributionReq;
use crate::planner::prop_model::OrderKeyProp;
use crate::planner::prop_model::OrderReq;
use crate::planner::prop_model::PropKey;
use crate::planner::prop_model::RequiredProps;
use crate::planner::prop_model::hash_types_compatible;
use crate::planner::prop_model::order_satisfies;

#[stacksafe::stacksafe]
pub(super) fn max_cte_id_in_plan(plan: &LogicalPlan) -> Option<u64> {
    let mut best = None;
    let _ = plan.try_visit(&mut |node| -> Result<(), std::convert::Infallible> {
        match node {
            LogicalPlan::CteRef { id, .. } => {
                best = Some(best.map_or(*id, |prev: u64| prev.max(*id)));
            }
            LogicalPlan::WithCtes { ctes, .. } => {
                for cte in ctes {
                    best = Some(best.map_or(cte.id, |prev: u64| prev.max(cte.id)));
                }
            }
            _ => {}
        }
        Ok(())
    });
    best
}

#[stacksafe::stacksafe]
pub(super) fn remap_logical_cte_ids(plan: &LogicalPlan, map: &HashMap<u64, u64>) -> LogicalPlan {
    if map.is_empty() {
        return plan.clone();
    }
    match plan {
        LogicalPlan::CteRef { id, schema } => LogicalPlan::CteRef {
            id: map.get(id).copied().unwrap_or(*id),
            schema: schema.clone(),
        },
        LogicalPlan::WithCtes { ctes, body } => {
            let mut active = map.clone();
            let mut new_ctes = Vec::with_capacity(ctes.len());
            for cte in ctes {
                new_ctes.push(goose_ir::CteDef {
                    id: cte.id,
                    plan: remap_logical_cte_ids(&cte.plan, &active),
                    materialized: cte.materialized,
                });
                active.remove(&cte.id);
            }
            LogicalPlan::WithCtes {
                ctes: new_ctes,
                body: Box::new(remap_logical_cte_ids(body, &active)),
            }
        }
        other => {
            let new_children: Vec<LogicalPlan> = other
                .children()
                .into_iter()
                .map(|child| remap_logical_cte_ids(child, map))
                .collect();
            other
                .clone()
                .with_new_children(new_children)
                .expect("child count unchanged")
        }
    }
}

pub(super) fn remap_cte_partitioning_for_consumer(
    producer_schema: &Schema,
    part: &Partitioning,
    consumer_schema: &Schema,
) -> Option<Partitioning> {
    match part {
        Partitioning::Hash(keys, n) => {
            if producer_schema == consumer_schema {
                return Some(Partitioning::Hash(keys.clone(), *n));
            }
            let slots = goose_ir::properties::cte_replay_slots(producer_schema, consumer_schema);
            let mut producer_to_consumer = vec![None; producer_schema.len()];
            for (consumer_idx, src) in slots.into_iter().enumerate() {
                if let Some(producer_idx) = src {
                    producer_to_consumer[producer_idx] = Some(consumer_idx);
                }
            }
            let remapped: Option<Vec<Expr>> = keys
                .iter()
                .map(|key| {
                    goose_ir::transform_expr_up_opt(key.clone(), &mut |e| {
                        if matches!(e, Expr::Column { .. }) {
                            let p_slot = goose_ir::properties::column_slot(&e, producer_schema)?;
                            let c_slot = producer_to_consumer.get(p_slot).copied().flatten()?;
                            Some(goose_ir::Transformed::yes(col_ref(
                                consumer_schema.field(c_slot),
                            )))
                        } else {
                            Some(goose_ir::Transformed::no(e))
                        }
                    })
                    .map(|t| t.data)
                })
                .collect();
            remapped.map(|keys| Partitioning::Hash(keys, *n))
        }
        other => Some(other.clone()),
    }
}

#[stacksafe::stacksafe]
pub(super) fn collect_free_ctes(plan: &LogicalPlan, bound: &mut HashSet<u64>, out: &mut Vec<u64>) {
    match plan {
        LogicalPlan::CteRef { id, .. } => {
            if !bound.contains(id) {
                out.push(*id);
            }
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut newly_bound = Vec::new();
            for cte in ctes {
                collect_free_ctes(&cte.plan, bound, out);
                if bound.insert(cte.id) {
                    newly_bound.push(cte.id);
                }
            }
            collect_free_ctes(body, bound, out);
            for id in newly_bound {
                bound.remove(&id);
            }
        }
        other => {
            for child in other.children() {
                collect_free_ctes(child, bound, out);
            }
        }
    }
}

pub(super) fn logical_op_name(plan: &LogicalPlan) -> &'static str {
    match plan {
        LogicalPlan::TableScan(_) => "Scan",
        LogicalPlan::Values { .. } => "Values",
        LogicalPlan::Filter { .. } => "Filter",
        LogicalPlan::Project { .. } => "Project",
        LogicalPlan::Aggregate { .. } => "Aggregate",
        LogicalPlan::Join { .. } => "Join",
        LogicalPlan::Sort { .. } => "Sort",
        LogicalPlan::Limit { .. } => "Limit",
        LogicalPlan::Union { .. } => "Union",
        LogicalPlan::Window { .. } => "Window",
        LogicalPlan::Unnest { .. } => "Unnest",
        LogicalPlan::WithCtes { .. } => "WithCtes",
        LogicalPlan::CteRef { .. } => "CteRef",
    }
}

fn map_prop_key_through_project(
    key: &PropKey,
    exprs: &[Expr],
    input_schema: &Schema,
    output_schema: &Schema,
) -> Option<PropKey> {
    let out_slot = key.to_slot(output_schema)?;
    let expr = exprs.get(out_slot)?;
    if column_slot(expr, input_schema).is_some() {
        Some(PropKey::from_expr(expr, input_schema))
    } else {
        None
    }
}

pub(super) fn remap_req_through_project(
    req: &RequiredProps,
    exprs: &[Expr],
    input_schema: &Schema,
    output_schema: &Schema,
) -> RequiredProps {
    let dist = match &req.dist {
        DistributionReq::Any => DistributionReq::Any,
        DistributionReq::Single => DistributionReq::Single,
        DistributionReq::Broadcast => DistributionReq::Broadcast,
        DistributionReq::HashExact { keys, workers } => {
            let mapped: Option<Vec<PropKey>> = keys
                .iter()
                .map(|k| map_prop_key_through_project(k, exprs, input_schema, output_schema))
                .collect();
            mapped.map_or(DistributionReq::Any, |keys| DistributionReq::HashExact {
                keys,
                workers: *workers,
            })
        }
        DistributionReq::HashSubset { keys, workers } => {
            let mapped: Vec<PropKey> = keys
                .iter()
                .filter_map(|k| map_prop_key_through_project(k, exprs, input_schema, output_schema))
                .collect();
            if mapped.is_empty() {
                DistributionReq::Any
            } else {
                DistributionReq::HashSubset {
                    keys: mapped,
                    workers: *workers,
                }
            }
        }
    };
    let order = match &req.order {
        OrderReq::Any => OrderReq::Any,
        OrderReq::Prefix(keys) => {
            let mapped: Option<Vec<OrderKeyProp>> = keys
                .iter()
                .map(|k| {
                    let mapped_key =
                        map_prop_key_through_project(&k.key, exprs, input_schema, output_schema)?;
                    Some(OrderKeyProp::new(mapped_key, k.asc, k.nulls_first))
                })
                .collect();
            mapped.map_or(OrderReq::Any, OrderReq::Prefix)
        }
    };
    RequiredProps {
        workers: req.workers,
        dist,
        order,
        local_only: req.local_only,
    }
}

pub(super) fn remap_req_through_unnest(
    req: &RequiredProps,
    input_schema: &Schema,
) -> RequiredProps {
    let dist = match &req.dist {
        DistributionReq::HashExact { keys, workers } => {
            let all_in_input = keys.iter().all(|k| k.to_slot(input_schema).is_some());
            if all_in_input {
                DistributionReq::HashExact {
                    keys: keys.clone(),
                    workers: *workers,
                }
            } else {
                DistributionReq::Any
            }
        }
        DistributionReq::HashSubset { keys, workers } => {
            let kept: Vec<PropKey> = keys
                .iter()
                .filter(|k| k.to_slot(input_schema).is_some())
                .cloned()
                .collect();
            if kept.is_empty() {
                DistributionReq::Any
            } else {
                DistributionReq::HashSubset {
                    keys: kept,
                    workers: *workers,
                }
            }
        }
        DistributionReq::Single => DistributionReq::Single,
        DistributionReq::Any | DistributionReq::Broadcast => DistributionReq::Any,
    };
    RequiredProps {
        workers: req.workers,
        dist,
        order: OrderReq::Any,
        local_only: req.local_only,
    }
}

pub(super) fn remap_dist_by_position(
    dist: &DistributionReq,
    union_schema: &Schema,
    branch_schema: &Schema,
) -> Option<DistributionReq> {
    let map_keys = |keys: &[PropKey]| -> Option<Vec<PropKey>> {
        keys.iter()
            .map(|k| {
                let slot = k.to_slot(union_schema)?;
                let u_field = union_schema.fields.get(slot)?;
                let b_field = branch_schema.fields.get(slot)?;
                if !hash_types_compatible(&u_field.data_type, &b_field.data_type) {
                    return None;
                }
                if b_field.data_type != u_field.data_type {
                    return None;
                }
                Some(PropKey::from_expr(&col_ref(b_field), branch_schema))
            })
            .collect()
    };
    match dist {
        DistributionReq::HashExact { keys, workers } => Some(DistributionReq::HashExact {
            keys: map_keys(keys)?,
            workers: *workers,
        }),
        DistributionReq::HashSubset { keys, workers } => {
            let mapped = map_keys(keys)?;
            (!mapped.is_empty()).then_some(DistributionReq::HashSubset {
                keys: mapped,
                workers: *workers,
            })
        }
        _ => None,
    }
}

pub(super) fn req_to_preferred_exprs(req: &RequiredProps, schema: &Schema) -> Vec<Expr> {
    match &req.dist {
        DistributionReq::HashExact { keys, .. } | DistributionReq::HashSubset { keys, .. } => {
            keys.iter().filter_map(|k| k.to_expr(schema)).collect()
        }
        _ => Vec::new(),
    }
}

/// True iff `child_plan` / `child_del` already delivers rows grouped by `first.partition_by`
/// and sorted by `first.order_by` with exact `ASC/DESC` and `NULLS FIRST/LAST` compatibility.
pub(super) fn window_input_presorted(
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

pub(super) fn plan_contains_exchange(plan: &PhysicalPlan) -> bool {
    let mut found = false;
    plan.visit(&mut |p| {
        if matches!(p, PhysicalPlan::Exchange { .. }) {
            found = true;
        }
    });
    found
}

pub(super) fn plan_contains_sort_or_exchange(plan: &PhysicalPlan) -> bool {
    let mut found = false;
    plan.visit(&mut |p| {
        if matches!(
            p,
            PhysicalPlan::Sort { .. } | PhysicalPlan::TopN { .. } | PhysicalPlan::Exchange { .. }
        ) {
            found = true;
        }
    });
    found
}
