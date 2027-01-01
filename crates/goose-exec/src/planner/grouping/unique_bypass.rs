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

//! Algebraic unique-key final aggregation bypass eligibility and speculative dead-key
//! `PhysicalPlan` pruning pass.

use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::properties::column_slot;

use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality::Catalog;
use crate::planner::grouping::lineage::Hop;
use crate::planner::grouping::lineage::integer_probe_slot;
use crate::planner::grouping::lineage::trace;

/// Pre-planned speculative dead-key pruning for a `HashAgg(Final)` eligible for unique bypass.
#[derive(Debug, Clone)]
pub struct SpeculativeUniquePrune {
    pub pruned_input: Box<PhysicalPlan>,
    pub saved_cols: usize,
    /// Input column names nulled out in the speculative top `Project`; if a dynamic runtime
    /// filter targets any of these columns at execution time, the engine falls back cleanly to
    /// the unpruned input.
    pub pruned_col_names: Vec<String>,
}

/// Planner-certified static eligibility for skipping final hash grouping when the input
/// descends from a local `HashAgg(Partial)` through filters, projections, and single-integer
/// inner joins.
#[derive(Debug, Clone)]
pub struct UniqueBypassPlan {
    pub partial_k: usize,
    pub speculative_prune: Option<SpeculativeUniquePrune>,
}

/// The input whose rows `plan` forwards, possibly dropping some or adding build columns.
fn forwarded_input(plan: &PhysicalPlan) -> Option<&PhysicalPlan> {
    match plan {
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::HashJoin {
            left: input,
            join_type: JoinType::Inner,
            filter: None,
            ..
        } => Some(input),
        _ => None,
    }
}

/// `plan` and the inputs it forwards, ending at the first node that forwards none.
fn forwarding_chain(plan: &PhysicalPlan) -> impl Iterator<Item = &PhysicalPlan> {
    std::iter::successors(Some(plan), |plan| forwarded_input(plan))
}

pub(crate) fn partial_agg_group_count(plan: &PhysicalPlan) -> Option<usize> {
    match forwarding_chain(plan).last()? {
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Partial,
            group_exprs,
            ..
        } if !group_exprs.is_empty() => Some(group_exprs.len()),
        _ => None,
    }
}

/// What a column above a partial aggregate proves about the partial's group keys.
#[derive(Clone, Copy)]
pub(crate) enum KeyOrigin<B> {
    /// Column is provably equal to this partial group key.
    Direct(usize),
    /// Column `B` comes from a runtime-verified unique Inner join's build side whose join key is
    /// equal to this partial group key. Proving the build column unique (all distinct,
    /// `<= 1` NULL) makes it injective onto the build row and therefore determines the key.
    Build(usize, B),
}

impl<B: Copy> KeyOrigin<B> {
    /// Each of the first `keys` columns is a partial group key.
    pub(crate) fn partial_keys(schema: &Schema, keys: usize) -> Vec<Option<Self>> {
        (0..schema.len())
            .map(|slot| (slot < keys).then_some(Self::Direct(slot)))
            .collect()
    }

    /// Origins of `width` build columns when the probe key carries `probe`. The build join key
    /// at `key` equals it. `column` describes another column, or declines it.
    pub(crate) fn build_columns(
        probe: Option<Self>,
        key: usize,
        width: usize,
        column: impl Fn(usize) -> Option<B>,
    ) -> Vec<Option<Self>> {
        let Some(Self::Direct(origin)) = probe else {
            return Vec::new();
        };
        (0..width)
            .map(|slot| {
                if slot == key {
                    Some(Self::Direct(origin))
                } else {
                    column(slot).map(|column| Self::Build(origin, column))
                }
            })
            .collect()
    }
}

fn is_build_unique_supported_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8
            | DataType::Binary
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::TimestampMicros
    )
}

/// Counts projected scan columns and right-side join output columns along the
/// `Filter`/`Project`/`HashJoin(Inner)` chain above `HashAgg(Partial)`.
fn unique_chain_right_cols(plan: &PhysicalPlan) -> usize {
    forwarding_chain(plan)
        .filter(|node| forwarded_input(node).is_some())
        .map(|node| {
            let PhysicalPlan::HashJoin {
                right,
                output_projection,
                ..
            } = node
            else {
                return 0;
            };
            let joined = output_projection
                .as_ref()
                .map_or_else(|| right.schema().len(), |(_, r)| r.len());
            let scanned = match right.as_ref() {
                PhysicalPlan::Scan { spec } => spec
                    .projection
                    .as_ref()
                    .map_or_else(|| spec.schema.len(), Vec::len),
                _ => 0,
            };
            joined + scanned
        })
        .sum()
}

/// O(depth) static pre-check: confirms that every partial group key `0..partial_k` has at least
/// one `Direct` or runtime-verifiable `Build` candidate in `0..final_group_len`.
pub(crate) fn static_unique_pipeline_eligible(
    plan: &PhysicalPlan,
    partial_k: usize,
    final_group_len: usize,
) -> bool {
    let chain: Vec<_> = forwarding_chain(plan).collect();
    let Some((
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Partial,
            group_exprs,
            schema,
            ..
        },
        nodes,
    )) = chain.split_last()
    else {
        return false;
    };
    if group_exprs.len() != partial_k || schema.len() < partial_k {
        return false;
    }
    let traced = trace(
        nodes.iter().rev(),
        schema,
        KeyOrigin::partial_keys(schema, partial_k),
        |node, probe_schema, origins| match node {
            PhysicalPlan::Filter { .. } => Some(Hop::Keep),
            PhysicalPlan::Project { exprs, schema, .. } => Some(Hop::Project {
                exprs,
                output: schema,
                allow_computed: true,
            }),
            PhysicalPlan::HashJoin {
                right,
                on,
                schema,
                output_projection,
                ..
            } => {
                let [(probe, build)] = on.as_slice() else {
                    return None;
                };
                let right = right.schema();
                let key = column_slot(build, &right)?;
                let key_type = &right.field(key).data_type;
                if !matches!(key_type, DataType::Int32 | DataType::Int64) {
                    return None;
                }
                let probe = integer_probe_slot(probe, probe_schema, key_type);
                let build = KeyOrigin::build_columns(
                    probe.and_then(|slot| origins[slot]),
                    key,
                    right.len(),
                    |slot| {
                        is_build_unique_supported_type(&right.field(slot).data_type).then_some(())
                    },
                );
                Some(Hop::Probe {
                    probe: probe_schema,
                    projection: output_projection.as_ref(),
                    output: schema,
                    build,
                })
            }
            _ => None,
        },
    );
    let Some((_, origins)) = traced else {
        return false;
    };
    let mut covered = vec![false; partial_k];
    for origin in origins.into_iter().take(final_group_len).flatten() {
        match origin {
            KeyOrigin::Direct(o) | KeyOrigin::Build(o, ()) => covered[o] = true,
        }
    }
    covered.into_iter().all(|ok| ok)
}

/// Formal planning pass for `HashAgg(Final)` unique-key bypass and speculative dead-key
/// pruning over `input`.
pub(crate) fn plan_unique_bypass(
    input: &PhysicalPlan,
    group_exprs: &[Expr],
    aggr_exprs: &[Expr],
    needed_output_cols: Option<&[bool]>,
    catalog: &Catalog,
) -> Option<UniqueBypassPlan> {
    let partial_k = partial_agg_group_count(input)?;
    let final_group_len = group_exprs.len();
    if !static_unique_pipeline_eligible(input, partial_k, final_group_len) {
        return None;
    }
    let speculative_prune = build_speculative_pruned_unique_input(
        input,
        group_exprs,
        aggr_exprs,
        partial_k,
        final_group_len,
        needed_output_cols,
        catalog,
    );
    Some(UniqueBypassPlan {
        partial_k,
        speculative_prune,
    })
}

/// Speculatively prunes dead (parent-unused) group-key columns from the build scans and
/// join outputs feeding a `HashAgg(Final)` that is statically eligible for unique bypass.
fn build_speculative_pruned_unique_input(
    input_plan: &PhysicalPlan,
    group_exprs: &[Expr],
    aggr_exprs: &[Expr],
    partial_k: usize,
    final_group_len: usize,
    needed_output_cols: Option<&[bool]>,
    catalog: &Catalog,
) -> Option<SpeculativeUniquePrune> {
    let needed = needed_output_cols?;
    if !needed.iter().take(final_group_len).any(|&need| !need) {
        return None;
    }
    let raw_input_schema = input_plan.schema();
    let mut live_slots = vec![false; raw_input_schema.len()];
    // HashAggMode::Final consumes partial aggregate state columns positionally
    // after the `final_group_len` group-key slots, so every trailing state slot
    // must remain live.
    for slot in live_slots.iter_mut().skip(final_group_len) {
        *slot = true;
    }
    let mut mark_expr = |expr: &Expr| {
        let mut keys = HashSet::new();
        expr.referenced_ids_in(&raw_input_schema, &mut keys);
        for k in keys {
            if let Some(idx) = raw_input_schema.index_of_id(k) {
                live_slots[idx] = true;
            }
        }
    };
    for expr in aggr_exprs {
        mark_expr(expr);
    }
    for (gi, expr) in group_exprs.iter().enumerate() {
        if needed.get(gi).copied().unwrap_or(true) {
            mark_expr(expr);
        }
    }
    if live_slots.iter().all(|&live| live) {
        return None;
    }

    let before_cols = unique_chain_right_cols(input_plan);
    let mut pruned = input_plan.clone();
    let mut pruned_col_names = Vec::new();
    let mut cur = &mut pruned;
    loop {
        match cur {
            PhysicalPlan::Filter { input, predicate } => {
                let s = input.schema();
                let mut keys = HashSet::new();
                predicate.referenced_ids_in(&s, &mut keys);
                for k in keys {
                    if let Some(idx) = s.index_of_id(k)
                        && let Some(slot) = live_slots.get_mut(idx)
                    {
                        *slot = true;
                    }
                }
                cur = input;
            }
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let in_schema = input.schema();
                let mut replaced_any = false;
                for (i, expr) in exprs.iter_mut().enumerate() {
                    if !live_slots.get(i).copied().unwrap_or(true)
                        && goose_function::expr_is_infallible(expr, Some(&in_schema))
                    {
                        pruned_col_names.push(schema.field(i).name.clone());
                        *expr = Expr::Literal(ScalarValue::Null(schema.field(i).data_type.clone()));
                        replaced_any = true;
                    }
                }
                if !replaced_any {
                    return None;
                }
                let mut required = HashSet::new();
                for expr in exprs.iter() {
                    expr.referenced_ids_in(&in_schema, &mut required);
                }
                crate::planner::prune_join_outputs(input, &required, catalog);
                break;
            }
            _ => return None,
        }
    }

    let after_cols = unique_chain_right_cols(&pruned);
    if after_cols >= before_cols {
        return None;
    }
    if !static_unique_pipeline_eligible(&pruned, partial_k, final_group_len) {
        return None;
    }
    Some(SpeculativeUniquePrune {
        pruned_input: Box::new(pruned),
        saved_cols: before_cols - after_cols,
        pruned_col_names,
    })
}
