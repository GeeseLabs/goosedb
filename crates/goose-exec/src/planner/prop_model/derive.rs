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

//! Bottom-up delivered property derivation and ordering satisfaction checks.

use std::collections::HashMap;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::column_slot;

use super::DeliveredDist;
use super::DeliveredProps;
use super::OrderKeyProp;
use super::OrderReq;
use super::PropKey;
use super::expand_equiv_class;
use super::fd_closure_safe;
use super::hash_types_compatible;
use super::keys_equivalent;
use crate::planner::PhysicalPlan as P;
use crate::planner::PhysicalPlan;

/// Checks whether `delivered` ordering satisfies `req` using proven constants,
/// equivalence classes, functional dependencies, and `max_rows <= 1`.
pub fn order_satisfies(
    delivered: &[OrderKeyProp],
    req: &OrderReq,
    schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> bool {
    let OrderReq::Prefix(req_keys) = req else {
        return true;
    };
    if req_keys.is_empty() {
        return true;
    }
    if lprops.is_some_and(|p| p.max_rows.is_some_and(|n| n <= 1)) {
        return true;
    }

    let mut d_idx = 0usize;
    let mut matched_prefix_slots: Vec<usize> = Vec::new();
    for r_key in req_keys {
        if let Some(r_slot) = r_key.key.to_slot(schema) {
            // Proven constant columns never affect ordering.
            if lprops.is_some_and(|p| p.constants.contains_key(&r_slot)) {
                continue;
            }
            // If `r_slot` is functionally determined by the already-matched prefix,
            // it cannot introduce any tie-breaking order difference.
            if !matched_prefix_slots.is_empty()
                && lprops
                    .is_some_and(|p| fd_closure_safe(p, &matched_prefix_slots).contains(&r_slot))
            {
                continue;
            }
        }
        // Skip any proven-constant delivered keys so they don't block matching.
        while d_idx < delivered.len() {
            if let Some(d_slot) = delivered[d_idx].key.to_slot(schema)
                && lprops.is_some_and(|p| p.constants.contains_key(&d_slot))
            {
                d_idx += 1;
                continue;
            }
            break;
        }
        let Some(d_key) = delivered.get(d_idx) else {
            return false;
        };
        if d_key.asc != r_key.asc || d_key.nulls_first != r_key.nulls_first {
            return false;
        }
        if !keys_equivalent(&d_key.key, &r_key.key, schema, lprops) {
            return false;
        }
        if let Some(d_slot) = d_key.key.to_slot(schema) {
            matched_prefix_slots.push(d_slot);
        }
        if let Some(r_slot) = r_key.key.to_slot(schema)
            && !matched_prefix_slots.contains(&r_slot)
        {
            matched_prefix_slots.push(r_slot);
        }
        d_idx += 1;
    }
    true
}

/// Mapping from `cte_id` to `(cte_def_schema, delivered_props)` for CTE property propagation.
pub type CteDeliveredMap = HashMap<u64, (Schema, DeliveredProps)>;

/// Remap a [`DeliveredProps`] from `src_schema` to `dst_schema` across a `Project` expression list.
pub fn remap_delivered_project(
    input: &DeliveredProps,
    input_schema: &Schema,
    exprs: &[Expr],
    output_schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    // Map each source PropKey -> all matching output PropKeys.
    let mut forward: HashMap<PropKey, Vec<PropKey>> = HashMap::new();
    for (out_slot, expr) in exprs.iter().enumerate() {
        let Some(out_field) = output_schema.fields.get(out_slot) else {
            continue;
        };
        let out_key = if out_field.column_id().is_bound() {
            PropKey::Column(out_field.column_id())
        } else {
            PropKey::from_expr(&col_ref(out_field), output_schema)
        };
        let src_key = PropKey::from_expr(expr, input_schema);
        // Only preserve key mapping when data type is unchanged (or direct slot reference).
        let type_ok = column_slot(expr, input_schema)
            .is_some_and(|s| input_schema.field(s).data_type == out_field.data_type)
            || expr
                .data_type(input_schema)
                .ok()
                .is_some_and(|t| t == out_field.data_type);
        if type_ok {
            forward.entry(src_key).or_default().push(out_key);
        }
    }

    let dist = match &input.dist {
        DeliveredDist::Hash { keys, workers } => {
            let mut mapped_keys = Vec::with_capacity(keys.len());
            let mut all_mapped = true;
            for class in keys {
                let mut out_class = Vec::new();
                for k in class {
                    if let Some(targets) = forward.get(k) {
                        for t in targets {
                            for expanded in expand_equiv_class(t.clone(), output_schema, lprops) {
                                if !out_class.contains(&expanded) {
                                    out_class.push(expanded);
                                }
                            }
                        }
                    }
                }
                if out_class.is_empty() {
                    all_mapped = false;
                    break;
                }
                mapped_keys.push(out_class);
            }
            if all_mapped {
                DeliveredDist::Hash {
                    keys: mapped_keys,
                    workers: *workers,
                }
            } else {
                DeliveredDist::Any
            }
        }
        other => other.clone(),
    };

    // Keep the longest surviving prefix of the input ordering.
    let mut order = Vec::new();
    for ord_key in &input.order {
        if let Some(targets) = forward.get(&ord_key.key)
            && let Some(first) = targets.first()
        {
            order.push(OrderKeyProp::new(
                first.clone(),
                ord_key.asc,
                ord_key.nulls_first,
            ));
        } else {
            break;
        }
    }

    DeliveredProps {
        workers: input.workers,
        dist,
        order,
        local_only: input.local_only,
    }
}

/// Remap a [`DeliveredProps`] from a `PhysicalCteDef` schema to a `CteRef` consumer schema
/// by positional column correspondence (since consumer schemas may carry fresh `ColumnId`s).
pub fn remap_delivered_by_position(
    delivered: &DeliveredProps,
    def_schema: &Schema,
    consumer_schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    let map_key = |k: &PropKey| -> Option<PropKey> {
        let slot = k.to_slot(def_schema)?;
        let field = consumer_schema.fields.get(slot)?;
        if field.column_id().is_bound() {
            Some(PropKey::Column(field.column_id()))
        } else {
            Some(PropKey::from_expr(&col_ref(field), consumer_schema))
        }
    };

    let dist = match &delivered.dist {
        DeliveredDist::Hash { keys, workers } => {
            let mapped: Option<Vec<Vec<PropKey>>> = keys
                .iter()
                .map(|class| {
                    let mut out_class = Vec::new();
                    for k in class {
                        if let Some(mk) = map_key(k) {
                            for expanded in expand_equiv_class(mk, consumer_schema, lprops) {
                                if !out_class.contains(&expanded) {
                                    out_class.push(expanded);
                                }
                            }
                        }
                    }
                    (!out_class.is_empty()).then_some(out_class)
                })
                .collect();
            mapped.map_or(DeliveredDist::Any, |keys| DeliveredDist::Hash {
                keys,
                workers: *workers,
            })
        }
        other => other.clone(),
    };

    let mut order = Vec::new();
    for ord_key in &delivered.order {
        if let Some(mk) = map_key(&ord_key.key) {
            order.push(OrderKeyProp::new(mk, ord_key.asc, ord_key.nulls_first));
        } else {
            break;
        }
    }

    DeliveredProps {
        workers: delivered.workers,
        dist,
        order,
        local_only: delivered.local_only,
    }
}

fn enrich_join_inner_dist(
    base: &DeliveredDist,
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    base_is_left: bool,
    join_schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> DeliveredDist {
    let DeliveredDist::Hash { keys, workers } = base else {
        return base.clone();
    };
    let mut pairs: Vec<(PropKey, PropKey)> = Vec::new();
    for (le, re) in on {
        if let (Ok(lt), Ok(rt)) = (le.data_type(left_schema), re.data_type(right_schema))
            && hash_types_compatible(&lt, &rt)
        {
            let lk = PropKey::from_expr(le, left_schema);
            let rk = PropKey::from_expr(re, right_schema);
            if base_is_left {
                pairs.push((lk, rk));
            } else {
                pairs.push((rk, lk));
            }
        }
    }
    let enriched = keys
        .iter()
        .map(|class| {
            let mut out = Vec::with_capacity(class.len());
            for k in class {
                for exp in expand_equiv_class(k.clone(), join_schema, lprops) {
                    if !out.contains(&exp) {
                        out.push(exp);
                    }
                }
                for (src, dst) in &pairs {
                    if src == k {
                        for exp in expand_equiv_class(dst.clone(), join_schema, lprops) {
                            if !out.contains(&exp) {
                                out.push(exp);
                            }
                        }
                    }
                }
            }
            out
        })
        .collect();
    DeliveredDist::Hash {
        keys: enriched,
        workers: *workers,
    }
}

fn prop_key_in_schema(key: &PropKey, schema: &Schema) -> bool {
    let all_fields_bound = !schema.is_empty() && schema.fields.iter().all(|f| f.id.is_bound());
    match key {
        PropKey::Column(_) => key.to_slot(schema).is_some(),
        PropKey::Expr(ce) => !ce.expr().any_expr(&mut |e| match e {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => {
                let strict_id_missing =
                    id.is_bound() && all_fields_bound && !schema.fields.iter().any(|f| f.id == *id);
                strict_id_missing
                    || schema
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .is_none()
            }
            _ => false,
        }),
    }
}

fn retain_dist_in_schema(dist: DeliveredDist, schema: &Schema) -> DeliveredDist {
    let DeliveredDist::Hash { keys, workers } = dist else {
        return dist;
    };
    let mut kept = Vec::with_capacity(keys.len());
    for class in keys {
        let filtered: Vec<PropKey> = class
            .into_iter()
            .filter(|k| prop_key_in_schema(k, schema))
            .collect();
        if filtered.is_empty() {
            return DeliveredDist::Any;
        }
        kept.push(filtered);
    }
    DeliveredDist::Hash {
        keys: kept,
        workers,
    }
}

/// Derive bottom-up [`DeliveredProps`] for a [`PhysicalPlan`] node given its already-derived
/// child properties and enclosing CTE delivered properties.
pub fn derive_delivered_from_children(
    plan: &PhysicalPlan,
    children: &[DeliveredProps],
    workers: usize,
    cte_env: &CteDeliveredMap,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    let workers = workers.max(1);
    if workers == 1 {
        let mut props = derive_delivered_core(plan, children, 1, cte_env, lprops);
        props.dist = DeliveredDist::Single;
        props.local_only = true;
        return props;
    }
    derive_delivered_core(plan, children, workers, cte_env, lprops)
}

fn derive_delivered_core(
    plan: &PhysicalPlan,
    children: &[DeliveredProps],
    workers: usize,
    cte_env: &CteDeliveredMap,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    let schema = plan.schema_ref();
    match plan {
        P::Scan { .. } | P::ExchangeSource { .. } | P::Values { .. } | P::EmptyRelation { .. } => {
            DeliveredProps::any(workers)
        }
        P::RecursiveUnion { .. } => DeliveredProps::single(workers),
        P::OrderedProducer { .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::single(workers));
            DeliveredProps {
                workers,
                dist: DeliveredDist::Single,
                order: child.order,
                local_only: true,
            }
        }
        P::Exchange { partitioning, .. } => DeliveredProps {
            workers,
            dist: DeliveredDist::from_partitioning(partitioning, &schema, lprops),
            order: Vec::new(),
            local_only: false,
        },
        P::Filter { .. } | P::Limit { .. } | P::Sink { .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            // Enrich Hash equivalence classes if current node added equalities (e.g. Filter).
            let dist = match child.dist {
                DeliveredDist::Hash { keys, workers: w } if lprops.is_some() => {
                    let enriched = keys
                        .into_iter()
                        .map(|class| {
                            let mut out = Vec::new();
                            for k in class {
                                for exp in expand_equiv_class(k, &schema, lprops) {
                                    if !out.contains(&exp) {
                                        out.push(exp);
                                    }
                                }
                            }
                            out
                        })
                        .collect();
                    DeliveredDist::Hash {
                        keys: enriched,
                        workers: w,
                    }
                }
                other => other,
            };
            DeliveredProps {
                workers,
                dist,
                order: child.order,
                local_only: child.local_only,
            }
        }
        P::Project { input, exprs, .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            remap_delivered_project(&child, &input.schema_ref(), exprs, &schema, lprops)
        }
        P::Sort { exprs, .. } | P::TopN { exprs, .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::single(workers));
            let order = exprs
                .iter()
                .map(|e| OrderKeyProp::from_sort_expr(e, &schema))
                .collect();
            DeliveredProps {
                workers,
                dist: child.dist,
                order,
                local_only: child.local_only,
            }
        }
        P::Window {
            window_exprs,
            partial,
            ..
        } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            // WindowExec hash-groups non-empty PARTITION BY keys rather than globally sorting
            // across partitions; only unpartitioned, non-partial single-stream windows deliver
            // global order matching `order_by`.
            let order = if !*partial
                && (workers == 1 || matches!(child.dist, DeliveredDist::Single))
                && !window_exprs.is_empty()
                && window_exprs[0].partition_by.is_empty()
                && !window_exprs[0].order_by.is_empty()
            {
                window_exprs[0]
                    .order_by
                    .iter()
                    .map(|e| OrderKeyProp::from_sort_expr(e, &schema))
                    .collect()
            } else {
                Vec::new()
            };
            DeliveredProps {
                workers,
                dist: child.dist,
                order,
                local_only: child.local_only,
            }
        }
        P::HashAgg {
            input,
            group_exprs,
            mode,
            ..
        } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            let dist = if matches!(child.dist, DeliveredDist::Single) {
                DeliveredDist::Single
            } else if matches!(
                mode,
                crate::planner::HashAggMode::RollupPartial(_)
                    | crate::planner::HashAggMode::RollupPrunedPartial(_)
                    | crate::planner::HashAggMode::Rollup
            ) {
                DeliveredDist::Any
            } else {
                // Remap input hash distribution through group key expressions.
                remap_delivered_project(
                    &DeliveredProps {
                        order: Vec::new(),
                        ..child
                    },
                    &input.schema_ref(),
                    group_exprs,
                    &schema,
                    lprops,
                )
                .dist
            };
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only: child.local_only,
            }
        }
        P::Distinct { .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            DeliveredProps {
                workers,
                dist: child.dist,
                order: Vec::new(),
                local_only: child.local_only,
            }
        }
        P::Unnest { .. } | P::Expand { .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            let dist = if matches!(child.dist, DeliveredDist::Broadcast) {
                DeliveredDist::Any
            } else {
                child.dist
            };
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only: child.local_only,
            }
        }
        P::HashJoin {
            left,
            right,
            join_type,
            on,
            schema: join_schema,
            ..
        } => {
            let (Some(l), Some(r)) = (children.first(), children.get(1)) else {
                return DeliveredProps::any(workers);
            };
            let local_only = l.local_only && r.local_only;
            let raw_dist = if matches!(l.dist, DeliveredDist::Single)
                && matches!(r.dist, DeliveredDist::Single)
            {
                DeliveredDist::Single
            } else if matches!(r.dist, DeliveredDist::Broadcast) {
                if matches!(join_type, JoinType::Inner) {
                    enrich_join_inner_dist(
                        &l.dist,
                        on,
                        &left.schema_ref(),
                        &right.schema_ref(),
                        true,
                        join_schema,
                        lprops,
                    )
                } else {
                    l.dist.clone()
                }
            } else if matches!(l.dist, DeliveredDist::Broadcast) {
                if matches!(join_type, JoinType::Inner) {
                    enrich_join_inner_dist(
                        &r.dist,
                        on,
                        &left.schema_ref(),
                        &right.schema_ref(),
                        false,
                        join_schema,
                        lprops,
                    )
                } else {
                    r.dist.clone()
                }
            } else if matches!(join_type, JoinType::Full) {
                // Unmatched rows from either side null out the opposite key, so
                // neither side's key alone represents the output partition hash.
                DeliveredDist::Any
            } else if matches!(join_type, JoinType::Inner) {
                match (&l.dist, &r.dist) {
                    (
                        DeliveredDist::Hash {
                            keys: l_keys,
                            workers: lw,
                        },
                        DeliveredDist::Hash {
                            keys: r_keys,
                            workers: rw,
                        },
                    ) if lw == rw && l_keys.len() == r_keys.len() => {
                        let merged = l_keys
                            .iter()
                            .zip(r_keys)
                            .map(|(lc, rc)| {
                                let mut out = Vec::with_capacity(lc.len() + rc.len());
                                for k in lc.iter().chain(rc.iter()) {
                                    for exp in expand_equiv_class(k.clone(), join_schema, lprops) {
                                        if !out.contains(&exp) {
                                            out.push(exp);
                                        }
                                    }
                                }
                                out
                            })
                            .collect();
                        DeliveredDist::Hash {
                            keys: merged,
                            workers: *lw,
                        }
                    }
                    _ => enrich_join_inner_dist(
                        &l.dist,
                        on,
                        &left.schema_ref(),
                        &right.schema_ref(),
                        true,
                        join_schema,
                        lprops,
                    ),
                }
            } else if matches!(join_type, JoinType::Right | JoinType::RightSemi) {
                r.dist.clone()
            } else {
                l.dist.clone()
            };
            let dist = retain_dist_in_schema(raw_dist, join_schema);
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only,
            }
        }
        P::AsofJoin { .. } => {
            let (Some(l), Some(r)) = (children.first(), children.get(1)) else {
                return DeliveredProps::any(workers);
            };
            let dist = if matches!(l.dist, DeliveredDist::Single)
                && matches!(r.dist, DeliveredDist::Single)
            {
                DeliveredDist::Single
            } else {
                // AsofJoin always streams from left (right is either broadcast or
                // co-partitioned with left).
                l.dist.clone()
            };
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only: l.local_only && r.local_only,
            }
        }
        P::Union { inputs, schema } => {
            let local_only = !children.is_empty() && children.iter().all(|c| c.local_only);
            let dist = if !children.is_empty() && children.len() == inputs.len() {
                let remapped: Vec<DeliveredProps> = inputs
                    .iter()
                    .zip(children)
                    .map(|(inp, props)| {
                        remap_delivered_by_position(props, &inp.schema_ref(), schema, lprops)
                    })
                    .collect();
                if remapped
                    .iter()
                    .all(|c| matches!(c.dist, DeliveredDist::Single))
                {
                    DeliveredDist::Single
                } else if let Some(DeliveredDist::Hash {
                    keys: first_keys,
                    workers: first_w,
                }) = remapped.first().map(|c| &c.dist)
                {
                    let all_hash_same_arity = remapped[1..].iter().all(|c| {
                        matches!(
                            &c.dist,
                            DeliveredDist::Hash { keys, workers: w }
                                if *w == *first_w && keys.len() == first_keys.len()
                        )
                    });
                    if all_hash_same_arity {
                        let intersected: Option<Vec<Vec<PropKey>>> = first_keys
                            .iter()
                            .enumerate()
                            .map(|(pos, class)| {
                                let common: Vec<PropKey> = class
                                    .iter()
                                    .filter(|k| {
                                        remapped[1..].iter().all(|c| match &c.dist {
                                            DeliveredDist::Hash { keys, .. } => {
                                                keys[pos].contains(k)
                                            }
                                            _ => false,
                                        })
                                    })
                                    .cloned()
                                    .collect();
                                (!common.is_empty()).then_some(common)
                            })
                            .collect();
                        intersected.map_or(DeliveredDist::Any, |keys| DeliveredDist::Hash {
                            keys,
                            workers: *first_w,
                        })
                    } else {
                        DeliveredDist::Any
                    }
                } else {
                    DeliveredDist::Any
                }
            } else {
                DeliveredDist::Any
            };
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only,
            }
        }
        P::WithCtes { .. } => children
            .last()
            .cloned()
            .unwrap_or_else(|| DeliveredProps::any(workers)),
        P::CteRef {
            id,
            schema: ref_schema,
            partitioning,
        } => {
            if let Some((def_schema, def_props)) = cte_env.get(id) {
                return remap_delivered_by_position(def_props, def_schema, ref_schema, lprops);
            }
            let dist = partitioning.as_ref().map_or(DeliveredDist::Any, |part| {
                DeliveredDist::from_partitioning(part, ref_schema, lprops)
            });
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only: workers == 1,
            }
        }
    }
}

/// Recursively derive [`DeliveredProps`] for an entire [`PhysicalPlan`] subtree.
#[stacksafe::stacksafe]
pub fn derive_delivered(
    plan: &PhysicalPlan,
    workers: usize,
    cte_env: &CteDeliveredMap,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    match plan {
        PhysicalPlan::WithCtes { ctes, body } => {
            let mut scoped = cte_env.clone();
            let mut child_props = Vec::with_capacity(ctes.len() + 1);
            for def in ctes {
                let def_props = derive_delivered(&def.plan, workers, &scoped, None);
                scoped.insert(def.id, (def.plan.schema(), def_props.clone()));
                child_props.push(def_props);
            }
            let body_props = derive_delivered(body, workers, &scoped, lprops);
            child_props.push(body_props);
            derive_delivered_from_children(plan, &child_props, workers, &scoped, lprops)
        }
        other => {
            let mut child_props = Vec::new();
            other.for_each_child(|c| {
                child_props.push(derive_delivered(c, workers, cte_env, None));
            });
            derive_delivered_from_children(other, &child_props, workers, cte_env, lprops)
        }
    }
}
