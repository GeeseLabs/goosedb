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

//! Bottom-up derivation of search properties for each physical operator.

use std::collections::HashMap;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::column_slot;

use crate::planner::PhysicalPlan as P;
use crate::planner::PhysicalPlan;
use crate::planner::properties::DeliveredDist;
use crate::planner::properties::DeliveredProps;
use crate::planner::properties::OrderKeyProp;
use crate::planner::properties::PropKey;
use crate::planner::properties::expand_equiv_class;
use crate::planner::properties::hash_types_compatible;
use crate::planner::properties::layout::CteReplay;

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

    let dist = input.dist.clone().remap(|key, out| {
        if let Some(targets) = forward.get(&key) {
            for target in targets {
                add_equivalents(out, target.clone(), output_schema, lprops);
            }
        }
    });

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

/// Set operations align branch columns by position, independently of their IDs.
pub fn remap_delivered_by_position(
    delivered: &DeliveredProps,
    def_schema: &Schema,
    consumer_schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    remap_delivered(delivered, consumer_schema, lprops, |k| {
        let slot = k.to_slot(def_schema)?;
        let field = consumer_schema.fields.get(slot)?;
        if field.data_type != def_schema.field(slot).data_type {
            return None;
        }
        let expr = goose_ir::properties::resolved_col_ref(consumer_schema, slot)?;
        Some(PropKey::from_expr(&expr, consumer_schema))
    })
}

/// The memo and the verifier must follow the same columns as a materialized read.
pub(crate) fn remap_cte_delivered(
    delivered: &DeliveredProps,
    producer: &Schema,
    consumer: &Schema,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    if !matches!(delivered.dist, DeliveredDist::Hash { .. }) && delivered.order.is_empty() {
        return delivered.clone();
    }
    let replay = CteReplay::new(producer, consumer);
    remap_delivered(delivered, consumer, lprops, |k| {
        let expr = replay.key(k.to_expr(producer)?)?;
        Some(PropKey::from_expr(&expr, consumer))
    })
}

fn remap_delivered(
    delivered: &DeliveredProps,
    consumer_schema: &Schema,
    lprops: Option<&LogicalProperties>,
    map_key: impl Fn(&PropKey) -> Option<PropKey>,
) -> DeliveredProps {
    let dist = delivered.dist.clone().remap(|key, out| {
        if let Some(target) = map_key(&key) {
            add_equivalents(out, target, consumer_schema, lprops);
        }
    });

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

fn add_equivalents(
    out: &mut Vec<PropKey>,
    key: PropKey,
    schema: &Schema,
    lprops: Option<&LogicalProperties>,
) {
    for alias in expand_equiv_class(key, schema, lprops) {
        if !out.contains(&alias) {
            out.push(alias);
        }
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
    let DeliveredDist::Hash { .. } = base else {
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
    base.clone().remap(|key, out| {
        add_equivalents(out, key.clone(), join_schema, lprops);
        for (src, dst) in &pairs {
            if src == &key {
                add_equivalents(out, dst.clone(), join_schema, lprops);
            }
        }
    })
}

fn prop_key_in_schema(key: &PropKey, schema: &Schema) -> bool {
    match key {
        PropKey::Column(_) => key.to_slot(schema).is_some(),
        PropKey::Expr(ce) => !ce.expr().any_expr(&mut |e| match e {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_none(),
            _ => false,
        }),
    }
}

fn retain_dist_in_schema(dist: DeliveredDist, schema: &Schema) -> DeliveredDist {
    dist.remap(|key, out| {
        if prop_key_in_schema(&key, schema) {
            out.push(key);
        }
    })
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
            let dist = if lprops.is_some() {
                child
                    .dist
                    .remap(|key, out| add_equivalents(out, key, &schema, lprops))
            } else {
                child.dist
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
            input,
            window_exprs,
            partial,
            ..
        } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            let single = workers == 1 || matches!(child.dist, DeliveredDist::Single);
            let input_schema = input.schema_ref();
            let order =
                crate::planner::properties::ordering::window_order(window_exprs, *partial, single)
                    .unwrap_or_default()
                    .iter()
                    .map(|e| OrderKeyProp::from_sort_expr(e, &input_schema))
                    .collect();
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
                        let ls = left.schema_ref();
                        let rs = right.schema_ref();
                        let aligned = l_keys.iter().zip(r_keys).all(|(lc, rc)| {
                            on.iter().any(|(le, re)| {
                                lc.contains(&PropKey::from_expr(le, &ls))
                                    && rc.contains(&PropKey::from_expr(re, &rs))
                                    && matches!((le.data_type(&ls), re.data_type(&rs)),
                                        (Ok(lt), Ok(rt)) if hash_types_compatible(&lt, &rt))
                            })
                        });
                        if !aligned {
                            return DeliveredProps {
                                workers,
                                dist: DeliveredDist::Any,
                                order: Vec::new(),
                                local_only,
                            };
                        }
                        let merged = l_keys
                            .iter()
                            .zip(r_keys)
                            .map(|(lc, rc)| {
                                let mut out = Vec::with_capacity(lc.len() + rc.len());
                                for k in lc.iter().chain(rc.iter()) {
                                    add_equivalents(&mut out, k.clone(), join_schema, lprops);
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
                DeliveredDist::common(inputs.iter().zip(children).map(|(input, props)| {
                    remap_delivered_by_position(props, &input.schema_ref(), schema, lprops).dist
                }))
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
                return remap_cte_delivered(def_props, def_schema, ref_schema, lprops);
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
