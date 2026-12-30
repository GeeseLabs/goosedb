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
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::properties::column_slot;

use crate::planner::PhysicalPlan;
use crate::planner::properties::DistributionReq;
use crate::planner::properties::OrderKeyProp;
use crate::planner::properties::OrderReq;
use crate::planner::properties::PropKey;
use crate::planner::properties::RequiredProps;
use crate::planner::properties::hash_types_compatible;
use crate::planner::properties::inline_projection;
use crate::planner::properties::remap_columns;

#[stacksafe::stacksafe]
pub(crate) fn max_cte_id_in_plan(plan: &LogicalPlan) -> Option<u64> {
    let mut best = None;
    let mut record = |id: u64| {
        if let Some(base) = goose_ir::ordinary_cte_id(id) {
            best = Some(best.map_or(base, |prev: u64| prev.max(base)));
        }
    };
    let _ = plan.try_visit(&mut |node| -> Result<(), std::convert::Infallible> {
        match node {
            LogicalPlan::CteRef { id, .. } => record(*id),
            LogicalPlan::WithCtes { ctes, .. } => {
                for cte in ctes {
                    record(cte.id);
                }
            }
            _ => {}
        }
        Ok(())
    });
    best
}

#[stacksafe::stacksafe]
pub(crate) fn remap_logical_cte_ids(plan: &LogicalPlan, map: &HashMap<u64, u64>) -> LogicalPlan {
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

#[stacksafe::stacksafe]
pub(crate) fn collect_free_ctes(plan: &LogicalPlan, bound: &mut HashSet<u64>, out: &mut Vec<u64>) {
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

pub(crate) fn logical_op_name(plan: &LogicalPlan) -> &'static str {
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

/// Moving aggregation or row pruning below a projection can suppress errors
/// even in unused outputs. Rewrite only a candidate's private expressions,
/// which the caller discards if any binding fails.
pub(crate) fn inline_infallible_project<'a>(
    input: &LogicalPlan,
    output: &Schema,
    columns: &[Expr],
    consumers: impl Iterator<Item = &'a mut Expr>,
) -> bool {
    let source = input.schema_ref();
    if !columns
        .iter()
        .all(|e| goose_function::expr_is_infallible(e, Some(&source)))
    {
        return false;
    }
    for expr in consumers {
        let Some(inlined) = inline_projection(expr.take(), output, columns) else {
            return false;
        };
        *expr = inlined;
    }
    true
}

/// A hash preference follows expressions through direct aliases only. Losing
/// any referenced column drops the preference for the whole key list.
pub(crate) fn remap_preference(
    preferred: &[Expr],
    output: &Schema,
    source: impl Fn(usize) -> Option<Expr>,
) -> Vec<Expr> {
    preferred
        .iter()
        .map(|key| remap_columns(key.clone(), output, &source))
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default()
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

pub(crate) fn remap_req_through_project(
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

pub(crate) fn remap_req_through_unnest(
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

pub(crate) fn remap_dist_by_position(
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

pub(crate) fn req_to_preferred_exprs(req: &RequiredProps, schema: &Schema) -> Vec<Expr> {
    match &req.dist {
        DistributionReq::HashExact { keys, .. } | DistributionReq::HashSubset { keys, .. } => {
            keys.iter().filter_map(|k| k.to_expr(schema)).collect()
        }
        _ => Vec::new(),
    }
}

pub(crate) fn plan_contains_exchange(plan: &PhysicalPlan) -> bool {
    let mut found = false;
    plan.visit(&mut |p| {
        if matches!(p, PhysicalPlan::Exchange { .. }) {
            found = true;
        }
    });
    found
}

pub(crate) fn plan_contains_sort_or_exchange(plan: &PhysicalPlan) -> bool {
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
