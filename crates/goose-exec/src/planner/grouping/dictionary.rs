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

//! Algebraic and cardinality-costed unique-join Utf8 dictionary propagation planning pass,
//! plus static rollup dictionary passthrough eligibility.

use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::properties::column_slot;

use crate::planner::PhysicalPlan;
use crate::planner::cardinality::Catalog;
use crate::planner::filter_lineage::FusedNotInPlan;
use crate::planner::grouping::lineage::Hop;
use crate::planner::grouping::lineage::integer_probe_slot;
use crate::planner::grouping::lineage::is_single_int_key_type;
use crate::planner::grouping::lineage::slots;
use crate::planner::grouping::lineage::trace;
use crate::planner::properties::join_input_slots;

// Price one pass over the build, then require reuse on both sides of the join.
pub(crate) const MIN_PROBE_ROWS_PER_BUILD_ROW: usize = 4;
pub(crate) const MIN_INLINE_PROBE_ROWS_PER_BUILD_ROW: usize = 8;
pub(crate) const MIN_BUILD_ROWS_PER_LABEL: usize = 4;
pub(crate) const SMALL_BUILD_LABEL_CAP: usize = 4096;
pub(crate) const MIN_PROBE_ROWS_PER_LABEL: usize = 64;
// A unique or high-cardinality dimension string column (e.g. item.i_product_name) still
// pays off once every build row is probed many times: encoding once replaces repeated
// string hashing/cloning across the probe and aggregation with a fixed u32 code.
pub(crate) const MIN_PROBE_ROWS_PER_UNIQUE_BUILD_ROW: usize = 32;
pub(crate) const MAX_UNIQUE_BUILD_DICT_ROWS: usize = 512_000;

/// Expected step kind in the suffix above a dictionary-eligible join.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DictSuffixStep {
    Filter,
    NotIn {
        probe_slot: usize,
        output_len: usize,
    },
    Project {
        output_schema: Schema,
    },
    HashJoinProbe {
        probe_schema: Schema,
        output_schema: Schema,
    },
}

/// One Utf8 build column planned for dictionary encoding through a unique inner join spine.
#[derive(Debug, Clone)]
pub struct DictColumnPlan {
    pub join_slot: usize,
    pub input_slot: usize,
    pub group_slot: usize,
    pub right_col: usize,
    /// Column slot path `[join_slot, after_step_0, ..., input_slot]`.
    pub route: Vec<usize>,
    pub estimate: usize,
    pub inline_estimate: usize,
}

/// Planner-computed dictionary encoding opportunities for one integer-keyed inner join
/// along a `HashAgg(Single | Partial)` spine.
#[derive(Debug, Clone)]
pub struct DictJoinPlan {
    /// Distance from the top of the `HashAgg` input spine (`steps.len() - suffix_len`).
    pub suffix_len: usize,
    pub probe_schema: Schema,
    pub join_output_schema: Schema,
    pub has_output_projection: bool,
    pub suffix_steps: Vec<DictSuffixStep>,
    pub candidates: Vec<DictColumnPlan>,
}

/// Whether `expr` may read `slot`. Any reference by the field's name also counts, so an
/// unresolved or ambiguous column conservatively keeps the payload in its SQL type.
fn reads_slot(expr: &Expr, schema: &Schema, slot: usize) -> bool {
    let field = schema.field(slot);
    let mut keys = HashSet::new();
    expr.referenced_column_ids(&mut keys);
    keys.contains(&field.column_id())
        || expr.any_expr(&mut |e| matches!(e, Expr::Column { name, .. } if *name == field.name))
}

enum SpinePlanStep<'a> {
    Filter(&'a Expr),
    NotIn(FusedNotInPlan<'a>),
    Project(&'a [Expr], &'a Schema),
    HashJoin(&'a PhysicalPlan),
}

/// Collect the suffix spine of operators that `payload_route` can traverse below `input`.
fn collect_dict_spine(mut plan: &PhysicalPlan) -> Vec<SpinePlanStep<'_>> {
    let mut rev = Vec::new();
    loop {
        if let Some(not_in) = FusedNotInPlan::match_plan(plan) {
            let next = not_in.left;
            rev.push(SpinePlanStep::NotIn(not_in));
            plan = next;
            continue;
        }
        match plan {
            PhysicalPlan::Filter { input, predicate } => {
                rev.push(SpinePlanStep::Filter(predicate));
                plan = input;
            }
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                rev.push(SpinePlanStep::Project(exprs, schema));
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::Inner,
                filter: None,
                ..
            } => {
                rev.push(SpinePlanStep::HashJoin(plan));
                plan = left;
            }
            _ => break,
        }
    }
    rev.reverse();
    rev
}

/// A build key must be independent of the encoded UTF-8 field. On later
/// probes the carried label may not participate in any equality comparison.
fn integer_join(
    join_type: JoinType,
    on: &[(Expr, Expr)],
    null_equals_null: &[bool],
    build: &Schema,
    carried: Option<(&Schema, usize)>,
) -> bool {
    join_type == JoinType::Inner
        && !on.is_empty()
        && !null_equals_null.iter().any(|&v| v)
        && on.iter().all(|(probe, key)| {
            let Some(i) = column_slot(key, build) else {
                return false;
            };
            let ty = &build.field(i).data_type;
            is_single_int_key_type(ty)
                && carried.is_none_or(|(schema, slot)| {
                    integer_probe_slot(probe, schema, ty).is_some_and(|i| i != slot)
                })
        })
}

fn payload_route<'a>(
    suffix: &'a [SpinePlanStep<'a>],
    mut schema: &'a Schema,
    mut slot: usize,
) -> Option<(Vec<usize>, Vec<DictSuffixStep>)> {
    let mut route_slots = vec![slot];
    let mut suffix_steps = Vec::with_capacity(suffix.len());
    for step in suffix {
        match step {
            SpinePlanStep::Filter(predicate) => {
                if reads_slot(predicate, schema, slot) {
                    return None;
                }
                suffix_steps.push(DictSuffixStep::Filter);
                route_slots.push(slot);
            }
            SpinePlanStep::NotIn(not_in) => {
                if not_in.probe == slot || not_in.schema.len() != schema.len() + 1 {
                    return None;
                }
                suffix_steps.push(DictSuffixStep::NotIn {
                    probe_slot: not_in.probe,
                    output_len: not_in.schema.len(),
                });
                schema = not_in.schema;
                route_slots.push(slot);
            }
            SpinePlanStep::Project(exprs, out_schema) => {
                let (next_schema, columns) = trace(
                    std::iter::once((exprs, out_schema)),
                    schema,
                    slots(schema),
                    |(exprs, output), _, _| {
                        Some(Hop::Project {
                            exprs,
                            output,
                            allow_computed: true,
                        })
                    },
                )?;
                let mut outputs = columns
                    .iter()
                    .enumerate()
                    .filter(|(_, origin)| **origin == Some(slot));
                let next = outputs.next()?.0;
                if outputs.next().is_some() {
                    return None;
                }
                if exprs
                    .iter()
                    .enumerate()
                    .any(|(i, expr)| i != next && reads_slot(expr, schema, slot))
                {
                    return None;
                }
                if column_slot(&goose_ir::col_ref(schema.field(slot)), schema) != Some(slot) {
                    return None;
                }
                suffix_steps.push(DictSuffixStep::Project {
                    output_schema: (*out_schema).clone(),
                });
                schema = next_schema;
                slot = next;
                route_slots.push(slot);
            }
            SpinePlanStep::HashJoin(node) => {
                let PhysicalPlan::HashJoin {
                    left,
                    right,
                    join_type,
                    on,
                    null_equals_null,
                    filter: None,
                    schema: out_schema,
                    output_projection,
                    ..
                } = node
                else {
                    return None;
                };
                let probe_schema = left.schema();
                if &probe_schema != schema {
                    return None;
                }
                let build_schema = right.schema();
                if !integer_join(
                    *join_type,
                    on,
                    null_equals_null,
                    &build_schema,
                    Some((schema, slot)),
                ) {
                    return None;
                }
                let (next_schema, columns) = trace(
                    std::iter::once(()),
                    schema,
                    slots(schema),
                    |(), cur_schema, _| {
                        Some(Hop::Probe {
                            probe: cur_schema,
                            projection: output_projection.as_ref(),
                            output: out_schema,
                            build: Vec::new(),
                        })
                    },
                )?;
                let mut outputs = columns
                    .iter()
                    .enumerate()
                    .filter(|(_, origin)| **origin == Some(slot));
                let next = outputs.next()?.0;
                if outputs.next().is_some() {
                    return None;
                }
                suffix_steps.push(DictSuffixStep::HashJoinProbe {
                    probe_schema,
                    output_schema: out_schema.clone(),
                });
                schema = next_schema;
                slot = next;
                route_slots.push(slot);
            }
        }
    }
    Some((route_slots, suffix_steps))
}

/// Estimate uses of the payload at its originating hash probe, before later joins.
/// Returns `(estimate, inline_estimate)`, where `inline_estimate` additionally
/// tightens inner-join selectivity via column NDV so inline (`<= 12B`) string
/// keys only encode when genuine probe reuse clears the higher inline threshold.
fn probe_rows(
    mut plan: &PhysicalPlan,
    mut slot: usize,
    catalog: &Catalog,
) -> Option<(usize, usize)> {
    loop {
        match plan {
            PhysicalPlan::Project { input, exprs, .. } => {
                slot = column_slot(exprs.get(slot)?, &input.schema_ref())?;
                plan = input;
            }
            PhysicalPlan::Filter { input, .. } => plan = input,
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMarkIn,
                output_projection,
                ..
            } => {
                let (probe, _) =
                    join_input_slots(slot, left.schema_ref().len(), output_projection.as_ref());
                slot = probe?;
                plan = left;
            }
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::Inner,
                output_projection,
                ..
            } => {
                let (probe, build) =
                    join_input_slots(slot, left.schema_ref().len(), output_projection.as_ref());
                if build.is_some() {
                    let filter_est =
                        crate::planner::cardinality::estimated_filter_rows(left, catalog)?;
                    let refined = crate::planner::cardinality::fact_rows(left, catalog)
                        .map(|base| {
                            base as f64
                                * crate::planner::cardinality::selectivity(left, catalog, None)
                        })
                        .map_or(filter_est, |sel_est| filter_est.min(sel_est));
                    return Some((filter_est.max(0.0) as usize, refined.max(0.0) as usize));
                }
                slot = probe?;
                plan = left;
            }
            _ => return None,
        }
    }
}

/// Formal planning pass: analyzes integer-keyed inner joins in `input` to identify all Utf8
/// build payload columns eligible for dictionary-encoded grouping and pre-computes catalog
/// probe-row estimates.
pub fn plan_dictionary_joins(
    input: &PhysicalPlan,
    group_exprs: &[Expr],
    aggr_exprs: &[Expr],
    schema: &Schema,
    catalog: &Catalog,
) -> Vec<DictJoinPlan> {
    if !schema
        .fields
        .iter()
        .take(group_exprs.len())
        .any(|f| f.data_type == DataType::Utf8)
    {
        return Vec::new();
    }
    let input_schema = input.schema();
    let mut referenced = HashSet::new();
    for expr in aggr_exprs.iter().chain(
        group_exprs
            .iter()
            .filter(|e| column_slot(e, &input_schema).is_none()),
    ) {
        expr.referenced_column_ids(&mut referenced);
    }
    for &key in &referenced {
        if input_schema.index_of_id(key).is_none() {
            return Vec::new();
        }
    }

    let spine = collect_dict_spine(input);
    let mut plans = Vec::new();
    let mut claimed_groups = HashSet::new();
    for (step_idx, step) in spine.iter().enumerate() {
        let SpinePlanStep::HashJoin(node) = step else {
            continue;
        };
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
        } = node
        else {
            continue;
        };
        let probe_schema = left.schema();
        let build_schema = right.schema();
        if !integer_join(*join_type, on, null_equals_null, &build_schema, None) {
            continue;
        }
        let suffix = &spine[step_idx + 1..];
        let mut candidates = Vec::new();
        let mut suffix_steps: Option<Vec<DictSuffixStep>> = None;
        let mut planned_groups = HashSet::new();
        for join_slot in 0..join_out_schema.len() {
            if join_out_schema.field(join_slot).data_type != DataType::Utf8 {
                continue;
            }
            let Some(right_col) =
                join_input_slots(join_slot, probe_schema.len(), output_projection.as_ref()).1
            else {
                continue;
            };
            if output_projection
                .as_ref()
                .is_some_and(|(_, cols)| cols.iter().filter(|&&r| r == right_col).count() != 1)
            {
                continue;
            }
            let Some((route, steps_desc)) = payload_route(suffix, join_out_schema, join_slot)
            else {
                continue;
            };
            let Some(&input_slot) = route.last() else {
                continue;
            };
            let field = input_schema.field(input_slot);
            if referenced.contains(&field.column_id())
                || column_slot(&goose_ir::col_ref(field), &input_schema) != Some(input_slot)
            {
                continue;
            }
            let mut uses = group_exprs
                .iter()
                .enumerate()
                .filter(|(_, e)| column_slot(e, &input_schema) == Some(input_slot));
            let Some((group_slot, _)) = uses.next() else {
                continue;
            };
            if uses.next().is_some()
                || claimed_groups.contains(&group_slot)
                || planned_groups.contains(&group_slot)
            {
                continue;
            }
            let Some((estimate, inline_estimate)) = probe_rows(input, input_slot, catalog) else {
                continue;
            };
            if suffix_steps.is_none() {
                suffix_steps = Some(steps_desc);
            }
            planned_groups.insert(group_slot);
            candidates.push(DictColumnPlan {
                join_slot,
                input_slot,
                group_slot,
                right_col,
                route,
                estimate,
                inline_estimate,
            });
        }
        if !candidates.is_empty() {
            claimed_groups.extend(planned_groups);
            plans.push(DictJoinPlan {
                suffix_len: spine.len() - step_idx,
                probe_schema,
                join_output_schema: join_out_schema.clone(),
                has_output_projection: output_projection.is_some(),
                suffix_steps: suffix_steps.unwrap_or_default(),
                candidates,
            });
        }
    }
    plans
}

/// Static algebraic check for `CascadingRollup`: for each child group slot `0..child_schema.len()`,
/// returns `Some(rollup_slot)` if a dictionary-encoded child column can pass straight through the
/// `Expand` rollup projections without decoding before the rollup stage.
pub(crate) fn plan_rollup_dict_passthrough(
    projections: &[Vec<Expr>],
    group_len: usize,
    default_groups: &[Vec<ScalarValue>],
    child_schema: &Schema,
) -> Vec<Option<usize>> {
    if projections.is_empty() || projections[0].len() < group_len {
        return Vec::new();
    }
    (0..child_schema.len())
        .map(|child_slot| {
            let mut matching = projections[0][..group_len]
                .iter()
                .enumerate()
                .filter(|(_, e)| column_slot(e, child_schema) == Some(child_slot))
                .map(|(j, _)| j);
            let slot = matching.next().filter(|_| matching.next().is_none())?;
            let used_in_states = projections[0][group_len..]
                .iter()
                .any(|e| column_slot(e, child_schema) == Some(child_slot));
            let passthrough_ok = !used_in_states
                && projections.iter().all(|set| {
                    column_slot(&set[slot], child_schema) == Some(child_slot)
                        || matches!(&set[slot], Expr::Literal(v) if v.is_null())
                })
                && default_groups.iter().all(|row| row[slot].is_null());
            passthrough_ok.then_some(slot)
        })
        .collect()
}
