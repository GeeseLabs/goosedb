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

//! Algebraic functional-dependency group-key deferral planning pass over [`PhysicalPlan`].

use std::collections::HashSet;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::properties::column_slot;

use crate::planner::PhysicalPlan;
use crate::planner::grouping::lineage::Hop;
use crate::planner::grouping::lineage::single_integer_inner_plan_keys;
use crate::planner::grouping::lineage::slots;
use crate::planner::grouping::lineage::trace;

/// Expected runtime pipeline step kind in the suffix above a deferred join candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferredSuffixStep {
    Project {
        output_schema: Schema,
    },
    HashJoinProbe {
        probe_schema: Schema,
        output_schema: Schema,
    },
}

/// Complete planner-computed FD key-deferral rewrite for one single-integer inner join in
/// a `HashAgg(Single)` input spine. At execution time the engine verifies runtime retention
/// budget and integer key uniqueness, then applies this pre-computed rewrite directly.
#[derive(Debug, Clone)]
pub struct DeferredKeyPlan {
    /// Distance from the top of the `HashAgg` input spine (`steps.len() - suffix_len`).
    pub suffix_len: usize,
    pub probe_schema: Schema,
    pub join_output_schema: Schema,
    pub orig_build_key_col: usize,
    pub left_idxs: Vec<usize>,
    pub new_right_idxs: Vec<usize>,
    pub new_join_out_schema: Schema,
    pub restore_exprs: Option<Vec<Expr>>,
    pub kept_group_exprs: Vec<Expr>,
    pub effective_input: Schema,
    pub reduced_agg_schema: Schema,
    pub anchor_reduced_idx: usize,
    /// For each original group position `0..orig_group_len`:
    /// `Ok(reduced_idx)` for kept group keys, or `Err(orig_right_col)` for deferred FD keys.
    pub group_slots: Vec<Result<usize, usize>>,
    pub reduced_group_len: usize,
    /// Offsets within `steps[join_idx + 1 ..]` whose join tables must be verified unique.
    pub suffix_join_offsets: Vec<usize>,
    /// Expected step sequence in `steps[join_idx + 1 ..]` for O(depth) runtime binding checks.
    pub suffix_steps: Vec<DeferredSuffixStep>,
}

/// Trace a direct `ORDER BY` back through pure projections above a `HashAgg`.
pub(crate) fn order_slots_through_projects(
    projects_bottom_up: &[(&[Expr], &Schema)],
    agg_schema: &Schema,
    order: &[SortExpr],
) -> Option<Vec<usize>> {
    let (output, columns) = trace(
        projects_bottom_up.iter().copied(),
        agg_schema,
        slots(agg_schema),
        |(exprs, output), _, _| {
            Some(Hop::Project {
                exprs,
                output,
                allow_computed: false,
            })
        },
    )?;
    order
        .iter()
        .map(|s| columns[column_slot(&s.expr, output)?])
        .collect()
}

struct PlanBuildLineage<'a> {
    group_input: &'a Schema,
    columns: Vec<Option<usize>>,
    protected: HashSet<usize>,
    suffix_join_offsets: Vec<usize>,
    suffix_steps: Vec<DeferredSuffixStep>,
}

fn through_single_int_plan_probes<'a>(
    suffix: &'a [&'a PhysicalPlan],
    schema: &'a Schema,
) -> Option<PlanBuildLineage<'a>> {
    let mut protected = HashSet::new();
    let mut suffix_join_offsets = Vec::new();
    let mut suffix_steps = Vec::with_capacity(suffix.len());
    let (group_input, columns) = trace(
        suffix.iter().copied().enumerate(),
        schema,
        slots(schema),
        |(offset, node), cur_schema, columns| match node {
            PhysicalPlan::Project {
                exprs,
                schema: out_schema,
                ..
            } => {
                suffix_steps.push(DeferredSuffixStep::Project {
                    output_schema: out_schema.clone(),
                });
                Some(Hop::Project {
                    exprs,
                    output: out_schema,
                    allow_computed: false,
                })
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                on,
                null_equals_null,
                filter: None,
                schema: out_schema,
                output_projection,
                ..
            } => {
                let probe_schema = left.schema();
                if &probe_schema != cur_schema {
                    return None;
                }
                let build_schema = right.schema();
                let (_, probe) = single_integer_inner_plan_keys(
                    *join_type,
                    on,
                    null_equals_null,
                    cur_schema,
                    &build_schema,
                )?;
                suffix_join_offsets.push(offset);
                suffix_steps.push(DeferredSuffixStep::HashJoinProbe {
                    probe_schema,
                    output_schema: out_schema.clone(),
                });
                protected.extend(columns[probe?]);
                Some(Hop::Probe {
                    probe: cur_schema,
                    projection: output_projection.as_ref(),
                    output: out_schema,
                    build: Vec::new(),
                })
            }
            _ => None,
        },
    )?;
    Some(PlanBuildLineage {
        group_input,
        columns,
        protected,
        suffix_join_offsets,
        suffix_steps,
    })
}

/// Collect the suffix spine above each candidate single-integer inner `HashJoin` below `input`.
/// Stops at the first operator that `through_single_int_plan_probes` cannot traverse (`Project`
/// and `HashJoin(Inner, filter: None)` only).
fn collect_defer_spine(mut plan: &PhysicalPlan) -> Vec<&PhysicalPlan> {
    let mut rev = Vec::new();
    loop {
        match plan {
            PhysicalPlan::Project { input, .. } => {
                rev.push(plan);
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                join_type: goose_ir::JoinType::Inner,
                filter: None,
                ..
            } => {
                rev.push(plan);
                plan = left;
            }
            _ => break,
        }
    }
    rev.reverse();
    rev
}

/// Formal planning pass: computes candidate FD key-deferral rewrites (ordered topmost join first)
/// for a `HashAgg(Single)` node with `default_groups.is_empty()` and `group_exprs.len() >= 2`.
pub fn plan_deferred_keys(
    input: &PhysicalPlan,
    group_exprs: &[Expr],
    aggr_exprs: &[Expr],
    schema: &Schema,
    rank_slots: &[usize],
) -> Vec<DeferredKeyPlan> {
    if group_exprs.len() < 2 {
        return Vec::new();
    }
    let spine = collect_defer_spine(input);
    (0..spine.len())
        .rev()
        .filter_map(|i| {
            plan_one_deferred_join(&spine, i, group_exprs, aggr_exprs, schema, rank_slots)
        })
        .collect()
}

fn plan_one_deferred_join(
    spine: &[&PhysicalPlan],
    index: usize,
    group_exprs: &[Expr],
    aggr_exprs: &[Expr],
    schema: &Schema,
    rank_slots: &[usize],
) -> Option<DeferredKeyPlan> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter: None,
        schema: join_out_schema,
        output_projection,
        ..
    } = spine[index]
    else {
        return None;
    };
    let probe_schema = left.schema();
    let build_schema = right.schema();
    let (orig_build_key_col, probe_key_col) = single_integer_inner_plan_keys(
        *join_type,
        on,
        null_equals_null,
        &probe_schema,
        &build_schema,
    )?;
    let (left_idxs, right_idxs): (Vec<usize>, Vec<usize>) = match output_projection {
        Some((l, r)) => (l.clone(), r.clone()),
        None => (
            (0..probe_schema.len()).collect(),
            (0..build_schema.len()).collect(),
        ),
    };
    if left_idxs.len() + right_idxs.len() != join_out_schema.len() {
        return None;
    }
    let suffix = &spine[index + 1..];
    let PlanBuildLineage {
        group_input,
        columns,
        mut protected,
        suffix_join_offsets,
        suffix_steps,
    } = through_single_int_plan_probes(suffix, join_out_schema)?;
    let mut referenced = HashSet::new();
    for expr in aggr_exprs.iter().chain(
        group_exprs
            .iter()
            .filter(|e| column_slot(e, group_input).is_none()),
    ) {
        expr.referenced_ids_in(group_input, &mut referenced);
    }
    for key in referenced {
        group_input.index_of_id(key)?;
        for (field, &slot) in group_input.fields.iter().zip(&columns) {
            if field.column_id() == key {
                protected.extend(slot);
            }
        }
    }
    let group_join_cols: Vec<_> = group_exprs
        .iter()
        .map(|e| column_slot(e, group_input).and_then(|i| columns[i]))
        .collect();
    let anchor_group_idx = group_join_cols.iter().position(|slot| {
        slot.is_some_and(|i| {
            left_idxs.get(i).map_or_else(
                || right_idxs[i - left_idxs.len()] == orig_build_key_col,
                |&left_col| Some(left_col) == probe_key_col,
            )
        })
    })?;

    // Keep secondary sort keys if another payload can still be recovered. When
    // every dependent field participates in ordering, favor narrow aggregation.
    let order_columns: HashSet<_> = rank_slots
        .iter()
        .filter_map(|&i| *group_join_cols.get(i)?)
        .collect();
    if group_join_cols.iter().flatten().any(|i| {
        let right_col = i
            .checked_sub(left_idxs.len())
            .and_then(|r| right_idxs.get(r));
        right_col.is_some_and(|&r| r != orig_build_key_col)
            && !protected.contains(i)
            && !order_columns.contains(i)
    }) {
        protected.extend(order_columns);
    }

    let mut kept_group_exprs = Vec::with_capacity(group_exprs.len());
    let mut kept_agg_fields = Vec::with_capacity(schema.len());
    let mut group_slots = Vec::with_capacity(group_exprs.len());
    let mut deferred_join_outs = HashSet::new();
    for (gi, (g, slot)) in group_exprs.iter().zip(group_join_cols).enumerate() {
        let deferred = slot.and_then(|i| {
            let right_col = *right_idxs.get(i.checked_sub(left_idxs.len())?)?;
            (right_col != orig_build_key_col && !protected.contains(&i)).then_some((i, right_col))
        });
        if let Some((i, right_col)) = deferred {
            deferred_join_outs.insert(i);
            group_slots.push(Err(right_col));
        } else {
            group_slots.push(Ok(kept_group_exprs.len()));
            kept_group_exprs.push(g.clone());
            kept_agg_fields.push(schema.field(gi).clone());
        }
    }
    if deferred_join_outs.is_empty() {
        return None;
    }
    let anchor_reduced_idx = group_slots[anchor_group_idx].ok()?;

    let new_right_idxs = right_idxs
        .into_iter()
        .enumerate()
        .filter_map(|(i, right_col)| {
            (!deferred_join_outs.contains(&(left_idxs.len() + i))).then_some(right_col)
        })
        .collect();
    let new_join_out_schema = Schema::new(
        join_out_schema
            .fields
            .iter()
            .enumerate()
            .filter(|(i, _)| !deferred_join_outs.contains(i))
            .map(|(_, field)| field.clone())
            .collect(),
    );
    let restore_exprs = if suffix.is_empty() {
        None
    } else {
        let exprs = join_out_schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                if deferred_join_outs.contains(&i) {
                    Some(goose_ir::lit(ScalarValue::Null(f.data_type.clone())))
                } else {
                    let e = goose_ir::col_ref(f);
                    column_slot(&e, &new_join_out_schema)?;
                    Some(e)
                }
            })
            .collect::<Option<Vec<_>>>()?;
        Some(exprs)
    };
    let effective_input = if restore_exprs.is_some() {
        group_input.clone()
    } else {
        new_join_out_schema.clone()
    };
    let reduced_group_len = kept_group_exprs.len();
    kept_agg_fields.extend_from_slice(&schema.fields[group_exprs.len()..]);
    let reduced_agg_schema = Schema::new(kept_agg_fields);

    Some(DeferredKeyPlan {
        suffix_len: spine.len() - index,
        probe_schema,
        join_output_schema: join_out_schema.clone(),
        orig_build_key_col,
        left_idxs,
        new_right_idxs,
        new_join_out_schema,
        restore_exprs,
        kept_group_exprs,
        effective_input,
        reduced_agg_schema,
        anchor_reduced_idx,
        group_slots,
        reduced_group_len,
        suffix_join_offsets,
        suffix_steps,
    })
}
