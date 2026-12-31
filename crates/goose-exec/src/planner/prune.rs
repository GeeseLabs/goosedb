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

//! Column demand and output layout after physical join selection.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_vector::TableSource;

use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::planner::all_field_keys;
use crate::planner::properties::inline_projection;
use crate::planner::properties::remap_columns;

/// Join reordering can insert a projection that only swaps column positions.
/// Compose references through it after pruning, retaining the outer names and IDs.
fn merge_column_project(input: &mut Box<PhysicalPlan>, exprs: &mut Vec<Expr>) {
    let PhysicalPlan::Project {
        input: child,
        exprs: columns,
        schema,
    } = input.as_mut()
    else {
        return;
    };
    if !columns.iter().all(|c| matches!(c, Expr::Column { .. }))
        || exprs.iter().any(Expr::contains_subquery)
    {
        return;
    }
    let merged: Option<Vec<_>> = exprs
        .iter()
        .map(|expr| inline_projection(expr.clone(), schema, columns))
        .collect();
    if let Some(merged) = merged {
        *exprs = merged;
        **input = child.take();
    }
}

fn qualifier_compatible(
    src: &goose_ir::Field,
    dst: &goose_ir::Field,
    output: &Schema,
    idx: usize,
) -> bool {
    if dst.qualifier == src.qualifier {
        return true;
    }
    let (None, Some(q)) = (&dst.qualifier, &src.qualifier) else {
        return false;
    };
    !output.fields.iter().enumerate().any(|(j, other)| {
        j != idx && other.qualifier.as_deref() == Some(q.as_str()) && other.name == dst.name
    })
}

/// Use the child's actual layout after pruning. Only a scan can change
/// its output order here. A residual filter still needs its input columns.
pub fn absorb_project(input: &mut PhysicalPlan, exprs: &[Expr], output: &Schema) -> bool {
    let source = input.schema_ref();
    if exprs.len() != output.len() || output.len() > source.len() {
        return false;
    }
    let mut slots = Vec::new();
    for (out_idx, (expr, field)) in exprs.iter().zip(&output.fields).enumerate() {
        let Some(i) = goose_ir::properties::column_slot(expr, &source) else {
            return false;
        };
        let src = source.field(i);
        if src != field || !qualifier_compatible(src, field, output, out_idx) || slots.contains(&i)
        {
            return false;
        }
        slots.push(i);
    }
    let same_width = slots.len() == source.len();
    if same_width && slots.iter().copied().eq(0..source.len()) {
        return true;
    }
    let PhysicalPlan::Scan { spec } = input else {
        return false;
    };
    if !same_width && !spec.filters.is_empty() {
        return false;
    }
    if spec.has_scan_fields() {
        let mut reordered = Vec::with_capacity(slots.len());
        for slot in slots {
            reordered.push(spec.scan_fields[slot].clone());
        }
        spec.scan_fields = reordered;
        if spec.scan_fields.is_empty() {
            spec.projection = Some(Vec::new());
        }
        return true;
    }
    if let Some(projection) = &spec.projection {
        for slot in &mut slots {
            *slot = projection[*slot];
        }
    }
    spec.projection = Some(slots);
    true
}

struct CteDemand {
    producer: Schema,
    demand: HashSet<ColumnId>,
    consumer_slots: HashMap<ColumnId, usize>,
    slot_conflict: bool,
}

#[derive(Clone)]
pub struct RestoredCteLayout {
    pub original: Schema,
    pub shared: Schema,
    pub consumer_slots: HashMap<ColumnId, usize>,
}

struct Pruning<'a> {
    catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    ctes: HashMap<u64, CteDemand>,
}

pub fn prune_join_outputs(
    plan: &mut PhysicalPlan,
    required: &HashSet<ColumnId>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) {
    prune(
        plan,
        required,
        &mut Pruning {
            catalog,
            ctes: HashMap::new(),
        },
    );
}

fn narrowest_slot(schema: &Schema) -> Option<usize> {
    (0..schema.len()).min_by_key(|&i| schema.field(i).data_type.nominal_byte_width())
}

fn project_layout(plan: &mut PhysicalPlan, schema: Schema) {
    if *plan.schema_ref() != schema {
        *plan = PhysicalPlan::Project {
            exprs: schema.fields.iter().map(col_ref).collect(),
            input: Box::new(plan.take()),
            schema,
        };
    }
}

/// Bypass a column projection only when every reference in the consumer
/// binds to the same source slot with and without the projection.
fn bypass_column_project<'a>(
    input: &mut PhysicalPlan,
    mut consumers: impl Iterator<Item = &'a Expr>,
    eligible: impl FnOnce(&PhysicalPlan) -> bool,
) {
    let PhysicalPlan::Project {
        input: child,
        exprs,
        schema,
    } = input
    else {
        return;
    };
    if !eligible(child) {
        return;
    }
    let source = child.schema_ref();
    let slot = goose_ir::properties::column_slot;
    if exprs.iter().all(|e| slot(e, &source).is_some())
        && consumers.all(|expr| {
            !expr.any_expr(&mut |e| {
                matches!(e, Expr::Column { .. })
                    && !slot(e, schema)
                        .is_some_and(|i| slot(&exprs[i], &source) == slot(e, &source))
            })
        })
    {
        *input = child.take();
    }
}

/// Move a consumer's partitioning back onto the shared input of a restored projection.
fn restore_cte_partitioning(
    partitioning: &mut Option<Partitioning>,
    local: &Schema,
    shared: &Schema,
    slots: Option<&[usize]>,
) {
    let Some(Partitioning::Hash(keys, _)) = partitioning.as_mut() else {
        return;
    };
    let remapped: Option<Vec<Expr>> = keys
        .iter()
        .map(|key| {
            remap_columns(key.clone(), local, |i| {
                let field = local.field(i);
                let slot = match slots {
                    Some(map) => *map.get(i)?,
                    None => goose_ir::properties::column_slot(&col_ref(field), shared)?,
                };
                if shared.field(slot).data_type != field.data_type {
                    return None;
                }
                goose_ir::properties::resolved_col_ref(shared, slot)
            })
        })
        .collect();
    match remapped {
        Some(new_keys) => *keys = new_keys,
        None => *partitioning = None,
    }
}

#[stacksafe::stacksafe]
pub fn restore_cte_layouts(plan: &mut PhysicalPlan, layouts: &HashMap<u64, RestoredCteLayout>) {
    match plan {
        PhysicalPlan::CteRef {
            id,
            schema,
            partitioning,
        } => {
            if let Some(layout) = layouts.get(id)
                && layout.shared != *schema
            {
                let shared = &layout.shared;
                let slots: Option<Vec<usize>> = schema
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(i, field)| {
                        let direct = col_ref(field);
                        if let Some(slot) = goose_ir::properties::column_slot(&direct, shared) {
                            return Some(slot);
                        }
                        let orig_i = layout
                            .consumer_slots
                            .get(&field.column_id())
                            .copied()
                            .or_else(|| (schema.len() == layout.original.len()).then_some(i))?;
                        let orig_field = layout.original.fields.get(orig_i)?;
                        goose_ir::properties::column_slot(&col_ref(orig_field), shared)
                    })
                    .collect();
                if let Some(slots) = slots {
                    let positional_identity = slots.len() == shared.len()
                        && slots.iter().copied().eq(0..shared.len())
                        && schema
                            .fields
                            .iter()
                            .zip(&shared.fields)
                            .all(|(l, s)| l.data_type == s.data_type);
                    if positional_identity {
                        return;
                    }
                    let local = std::mem::replace(schema, shared.clone());
                    restore_cte_partitioning(partitioning, &local, shared, Some(&slots));
                    let exprs = slots
                        .into_iter()
                        .map(|slot| col_ref(shared.field(slot)))
                        .collect();
                    *plan = PhysicalPlan::Project {
                        input: Box::new(plan.take()),
                        exprs,
                        schema: local,
                    };
                } else {
                    let local = std::mem::replace(schema, shared.clone());
                    restore_cte_partitioning(partitioning, &local, shared, None);
                    project_layout(plan, local);
                }
            }
        }
        PhysicalPlan::WithCtes { ctes, .. } => {
            let mut visible = layouts.clone();
            for cte in ctes {
                visible.remove(&cte.id);
            }
            if !visible.is_empty() {
                plan.for_each_child_mut(|p| restore_cte_layouts(p, &visible));
            }
        }
        PhysicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            restore_cte_layouts(input, layouts);
            merge_column_project(input, exprs);
            if absorb_project(input, exprs, schema) {
                *plan = input.take();
            }
        }
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Single | HashAggMode::Partial,
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            restore_cte_layouts(input, layouts);
            bypass_column_project(input, group_exprs.iter().chain(aggr_exprs.iter()), |p| {
                matches!(p, PhysicalPlan::CteRef { .. })
            });
        }
        PhysicalPlan::Expand {
            input, projections, ..
        } => {
            restore_cte_layouts(input, layouts);
            bypass_column_project(input, projections.iter().flatten(), |p| {
                matches!(p, PhysicalPlan::CteRef { .. })
            });
        }
        _ => plan.for_each_child_mut(|p| restore_cte_layouts(p, layouts)),
    }
}

fn prune_with<'a>(
    input: &mut PhysicalPlan,
    mut required: HashSet<ColumnId>,
    expressions: impl IntoIterator<Item = &'a Expr>,
    state: &mut Pruning<'_>,
) {
    let schema = input.schema();
    for expr in expressions {
        expr.referenced_ids_in(&schema, &mut required);
    }
    prune(input, &required, state);
}

fn prune(plan: &mut PhysicalPlan, required: &HashSet<ColumnId>, state: &mut Pruning<'_>) {
    let mut prune_all = |input: &mut PhysicalPlan| {
        prune(input, &all_field_keys(&input.schema_ref()), state);
    };
    match plan {
        PhysicalPlan::Scan { spec } => {
            if state
                .catalog
                .get(&spec.table_name)
                .is_some_and(|ts| ts.supports_unprojected_filters())
            {
                if spec.has_scan_fields() {
                    let can_split_filter_sub_cols = state
                        .catalog
                        .get(&spec.table_name)
                        .is_some_and(|ts| ts.supports_native_sub_column_scan());
                    let mut filter_ids = HashSet::new();
                    if let Ok(fs) = spec.filter_schema() {
                        for filter in &spec.filters {
                            filter.referenced_ids_in(&fs, &mut filter_ids);
                        }
                    }
                    let mut kept_output = Vec::with_capacity(spec.scan_fields.len());
                    for sf in std::mem::take(&mut spec.scan_fields) {
                        let id = if sf.projection == goose_ir::ColumnProjection::Full
                            && !sf.id.is_bound()
                        {
                            spec.schema
                                .fields
                                .get(sf.col)
                                .map_or(sf.id, Field::column_id)
                        } else {
                            sf.id
                        };
                        if required.contains(&id) {
                            kept_output.push(sf);
                        } else if filter_ids.contains(&id)
                            && sf.projection != goose_ir::ColumnProjection::Full
                        {
                            if can_split_filter_sub_cols {
                                if !spec
                                    .filter_scan_fields
                                    .iter()
                                    .any(|existing| existing.id == sf.id)
                                {
                                    spec.filter_scan_fields.push(sf);
                                }
                            } else {
                                kept_output.push(sf);
                            }
                        }
                    }
                    spec.scan_fields = kept_output;
                    if spec.scan_fields.is_empty() {
                        spec.projection = Some(Vec::new());
                    }
                } else if let Some(indices) = &mut spec.projection {
                    indices.retain(|&i| {
                        spec.schema
                            .fields
                            .get(i)
                            .is_some_and(|f| required.contains(&f.column_id()))
                    });
                } else {
                    let indices = spec.schema.required_indices(required);
                    if indices.len() < spec.schema.len() {
                        spec.projection = Some(indices);
                    }
                }
            }
        }
        PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. } => {}
        PhysicalPlan::CteRef {
            id,
            schema,
            partitioning,
        } => {
            if let Some(entry) = state.ctes.get_mut(id) {
                let mut keys = required.clone();
                if let Some(Partitioning::Hash(exprs, _)) = partitioning {
                    for key in exprs {
                        key.referenced_ids_in(schema, &mut keys);
                    }
                }
                let all_match_by_key = schema.fields.iter().all(|f| {
                    goose_ir::properties::column_slot(&col_ref(f), &entry.producer).is_some()
                });
                if all_match_by_key {
                    // Plan the parent against the consumer's own layout. Once all
                    // uses are known, adapt the shared layout to these slots.
                    schema.fields.retain(|f| keys.contains(&f.column_id()));
                    entry
                        .demand
                        .extend(schema.fields.iter().map(Field::column_id));
                } else if schema.len() == entry.producer.len() {
                    let mut retained = Vec::with_capacity(schema.len());
                    for (i, f) in schema.fields.iter().enumerate() {
                        if keys.contains(&f.column_id()) {
                            let key = f.column_id();
                            if let Some(&prev) = entry.consumer_slots.get(&key)
                                && prev != i
                            {
                                entry.slot_conflict = true;
                            } else {
                                entry.consumer_slots.insert(key, i);
                            }
                            entry.demand.insert(entry.producer.field(i).column_id());
                            retained.push(f.clone());
                        }
                    }
                    if !entry.slot_conflict {
                        *schema.fields = retained;
                    } else {
                        entry
                            .demand
                            .extend(entry.producer.fields.iter().map(Field::column_id));
                    }
                } else {
                    entry
                        .demand
                        .extend(entry.producer.fields.iter().map(Field::column_id));
                }
            }
        }
        PhysicalPlan::OrderedProducer { input } => prune(input, required, state),
        // Both branches were pruned as separate plans. Every column feeds the next iteration.
        PhysicalPlan::RecursiveUnion { .. } => {}
        PhysicalPlan::Filter { input, predicate } => {
            prune_with(input, required.clone(), [&*predicate], state);
        }
        PhysicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let in_schema = input.schema();
            let mut child_req = HashSet::new();
            let mut fields = std::mem::take(&mut schema.fields).into_iter();
            exprs.retain(|expr| {
                let field = fields.next().expect("project field per expression");
                if required.contains(&field.column_id())
                    || !goose_function::expr_is_infallible(expr, Some(&in_schema))
                {
                    expr.referenced_ids_in(&in_schema, &mut child_req);
                    schema.fields.push(field);
                    true
                } else {
                    false
                }
            });
            prune(input, &child_req, state);
            merge_column_project(input, exprs);
            if absorb_project(input, exprs, schema) {
                *plan = input.take();
            }
        }
        PhysicalPlan::HashAgg {
            input,
            mode:
                HashAggMode::Final
                | HashAggMode::Rollup
                | HashAggMode::RollupPartial(_)
                | HashAggMode::RollupPrunedPartial(_),
            ..
        } => {
            // Final-stage state columns are consumed by position.
            prune_all(input);
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            prune_with(
                input,
                HashSet::new(),
                group_exprs.iter().chain(aggr_exprs.iter()),
                state,
            );
            // Raw aggregation binds columns by identity. A reorder between the join and
            // aggregate otherwise hides runtime-verified build keys from grouping.
            bypass_column_project(input, group_exprs.iter().chain(aggr_exprs.iter()), |p| {
                matches!(p, PhysicalPlan::HashJoin { .. })
            });
        }
        PhysicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => {
            prune_with(
                input,
                required.clone(),
                exprs.iter().chain(outer_on.iter()),
                state,
            );
        }
        PhysicalPlan::Expand {
            input, projections, ..
        } => {
            prune_with(input, HashSet::new(), projections.iter().flatten(), state);
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            schema,
            ..
        } => {
            let split_at = schema.fields.len() - window_exprs.len();
            let fields = schema.fields.split_off(split_at);
            prune_with(
                input,
                required.clone(),
                window_exprs.iter().flat_map(|w| w.expressions()),
                state,
            );
            *schema = input.schema();
            schema.fields.extend(fields);
        }
        PhysicalPlan::Sort { input, exprs } | PhysicalPlan::TopN { input, exprs, .. } => {
            prune_with(
                input,
                required.clone(),
                exprs.iter().map(|s| &s.expr),
                state,
            );
        }
        PhysicalPlan::Limit { input, .. } => prune(input, required, state),
        PhysicalPlan::WithCtes { ctes, body } => {
            let mut saved = Vec::new();
            for cte in ctes.iter() {
                saved.push((
                    cte.id,
                    state.ctes.insert(
                        cte.id,
                        CteDemand {
                            producer: cte.plan.schema(),
                            demand: HashSet::new(),
                            consumer_slots: HashMap::new(),
                            slot_conflict: false,
                        },
                    ),
                ));
            }
            prune(body, required, state);
            let mut layouts = HashMap::new();
            // A later definition may consume any earlier one.
            for cte in ctes.iter_mut().rev() {
                let CteDemand {
                    producer,
                    mut demand,
                    consumer_slots,
                    slot_conflict,
                } = state.ctes.remove(&cte.id).expect("CTE in scope");
                if slot_conflict {
                    demand.extend(producer.fields.iter().map(Field::column_id));
                } else if demand.is_empty() {
                    let schema = cte.plan.schema_ref();
                    demand.extend(narrowest_slot(&schema).map(|i| schema.field(i).column_id()));
                }
                prune(&mut cte.plan, &demand, state);
                layouts.insert(
                    cte.id,
                    RestoredCteLayout {
                        original: producer,
                        shared: cte.plan.schema(),
                        consumer_slots,
                    },
                );
            }
            for (id, previous) in saved {
                if let Some(previous) = previous {
                    state.ctes.insert(id, previous);
                }
            }
            plan.for_each_child_mut(|p| restore_cte_layouts(p, &layouts));
        }
        PhysicalPlan::Distinct { input, .. } | PhysicalPlan::Sink { input, .. } => {
            prune_all(input);
        }
        PhysicalPlan::Exchange {
            input,
            partitioning,
        } => match partitioning {
            Partitioning::Hash(keys, _) => prune_with(input, required.clone(), keys.iter(), state),
            _ => prune(input, required, state),
        },
        PhysicalPlan::Union { inputs, schema } => {
            // UNION DISTINCT is already protected by its Distinct parent.
            let mut slots = schema.required_indices(required);
            if slots.is_empty() {
                slots.extend(narrowest_slot(schema));
            }
            if slots.len() == schema.len()
                || inputs.iter().any(|p| {
                    let local = p.schema_ref();
                    local.len() != schema.len()
                        || slots.iter().any(|&i| {
                            goose_ir::properties::column_slot(&col_ref(local.field(i)), &local)
                                != Some(i)
                        })
                })
            {
                for branch in inputs {
                    prune_all(branch);
                }
                return;
            }
            *schema = schema.project(&slots).expect("union output slots");
            for branch in inputs {
                let local = branch
                    .schema_ref()
                    .project(&slots)
                    .expect("union branch slots");
                prune(branch, &all_field_keys(&local), state);
                // A residual filter or a sort can still need hidden columns.
                project_layout(branch, local);
            }
        }
        PhysicalPlan::HashJoin { .. } | PhysicalPlan::AsofJoin { .. } => {
            prune_join_node_outputs(plan, required, state);
        }
    }
}

fn prune_join_node_outputs(
    join: &mut PhysicalPlan,
    required: &HashSet<ColumnId>,
    state: &mut Pruning<'_>,
) {
    let (left, right, join_type, on, filter, times, schema, output_projection) = match join {
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            filter,
            schema,
            output_projection,
            ..
        } => (
            left.as_mut(),
            right.as_mut(),
            *join_type,
            on.as_slice(),
            filter.as_ref(),
            None,
            schema,
            output_projection,
        ),
        PhysicalPlan::AsofJoin {
            left,
            right,
            join_type,
            on,
            left_time,
            right_time,
            schema,
            output_projection,
            ..
        } => (
            left.as_mut(),
            right.as_mut(),
            JoinType::from(*join_type),
            on.as_slice(),
            None,
            Some((&*left_time, &*right_time)),
            schema,
            output_projection,
        ),
        _ => return,
    };
    // The dedicated subquery probe appends to the complete probe row and
    // Single reads build slot zero. It does not consume output_projection.
    if join_type.appends_subquery_value() {
        let left_req = all_field_keys(&left.schema_ref());
        let right_req = all_field_keys(&right.schema_ref());
        prune(left, &left_req, state);
        prune(right, &right_req, state);
        return;
    }
    let old_ls_len = left.schema_ref().len();
    let old_rs_len = right.schema_ref().len();
    let (old_left_fields, old_right_fields): (Vec<Field>, Vec<Field>) = match join_type {
        JoinType::RightSemi if schema.len() == old_rs_len => (Vec::new(), schema.fields.to_vec()),
        JoinType::LeftSemi | JoinType::LeftAnti if schema.len() == old_ls_len => {
            (schema.fields.to_vec(), Vec::new())
        }
        _ if schema.len() == old_ls_len + old_rs_len => {
            let (l, r) = schema.fields.split_at(old_ls_len);
            (l.to_vec(), r.to_vec())
        }
        _ => (Vec::new(), Vec::new()),
    };
    let preserve_qualifier = |mut field: Field, i: usize, post_len: usize, old_side: &[Field]| {
        if field.qualifier.is_none() && !old_side.is_empty() {
            field.qualifier = if post_len == old_side.len() && old_side[i].name == field.name {
                old_side[i].qualifier.clone()
            } else if field.id.is_bound() {
                old_side
                    .iter()
                    .find(|f| f.id == field.id)
                    .and_then(|f| f.qualifier.clone())
            } else {
                let mut matches = old_side
                    .iter()
                    .filter(|f| f.name == field.name)
                    .map(|f| &f.qualifier);
                match matches.next() {
                    Some(first) if matches.all(|q| q == first) => first.clone(),
                    _ => None,
                }
            };
        }
        field
    };

    let (left_req, right_req) = join_type.input_columns(
        (&left.schema_ref(), &right.schema_ref()),
        on,
        filter,
        times,
        required,
    );
    prune(left, &left_req, state);
    prune(right, &right_req, state);

    let ls = left.schema();
    let rs = right.schema();
    if join_type == JoinType::RightSemi {
        // Output slots always name build columns, so lineage never resolves them to the probe.
        let mut r_idxs = rs.required_indices(required);
        if r_idxs.is_empty() && !rs.fields.is_empty() {
            r_idxs.push(0);
        }
        *schema = Schema::new(
            r_idxs
                .iter()
                .map(|&i| preserve_qualifier(rs.field(i).clone(), i, rs.len(), &old_right_fields))
                .collect::<Vec<_>>(),
        );
        *output_projection = Some((Vec::new(), r_idxs));
        return;
    }
    let mut l_idxs = ls.required_indices(required);
    let r_idxs = if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
        Vec::new()
    } else {
        rs.required_indices(required)
    };
    // Guard against 0-column output (e.g. COUNT(*) directly over HashJoin)
    if l_idxs.is_empty() && r_idxs.is_empty() && !ls.fields.is_empty() {
        l_idxs.push(0);
    }

    let fields = join_type.output_columns(
        l_idxs
            .iter()
            .map(|&i| preserve_qualifier(ls.field(i).clone(), i, ls.len(), &old_left_fields))
            .collect::<Vec<_>>(),
        r_idxs
            .iter()
            .map(|&i| preserve_qualifier(rs.field(i).clone(), i, rs.len(), &old_right_fields)),
        |f| f.nullable = true,
    );
    *schema = Schema::new(fields);

    let keeps_all_left = l_idxs.len() == ls.len();
    let keeps_all_right =
        matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) || r_idxs.len() == rs.len();
    *output_projection = if keeps_all_left && keeps_all_right {
        None
    } else {
        Some((l_idxs, r_idxs))
    };
}
