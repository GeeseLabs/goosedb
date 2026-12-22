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

//! Final aggregation bypass: prove that a partial aggregate's group key stays unique
//! through the final input pipeline, and prune dead group keys before checking.

use std::collections::HashSet;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use super::GroupingRequest;
use super::bare_column_index;
use super::deferred_keys::single_integer_inner_keys;
use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::engine::ExecutionContext;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::HashJoinTable;
use crate::planner::PhysicalPlan;

pub(in crate::engine) fn partial_agg_group_count(mut plan: &PhysicalPlan) -> Option<usize> {
    loop {
        match plan {
            PhysicalPlan::Filter { input, .. } | PhysicalPlan::Project { input, .. } => {
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::Inner,
                filter: None,
                ..
            } => {
                plan = left;
            }
            PhysicalPlan::HashAgg {
                mode: HashAggMode::Partial,
                group_exprs,
                ..
            } if !group_exprs.is_empty() => return Some(group_exprs.len()),
            _ => return None,
        }
    }
}

#[derive(Clone, Copy)]
enum PartialOrigin<'a> {
    /// Column is provably equal to partial group key `origin`.
    Direct(usize),
    /// Column comes from a runtime-verified unique Inner join's build batch whose join key is
    /// equal to partial group key `origin`. Proving this build column unique (all distinct,
    /// `<= 1` NULL) makes it injective onto the build row and therefore determines `origin`.
    BuildCol {
        origin: usize,
        table: &'a HashJoinTable,
        phys_col: usize,
        col_name: &'a str,
    },
}

pub(super) enum FinalAggUniqueBypass {
    Direct,
    BuildColProved {
        cols: Vec<(String, usize)>,
        check_ms: f64,
    },
    BuildColFallback {
        reason: &'static str,
        check_ms: f64,
    },
    NotEligible,
}

/// Checks whether the pipeline feeding `HashAgg(Final)` starts from a local
/// `HashAgg(Partial)` whose group key remains a proven unique key of the final group columns
/// after passing only through filters, projections, and runtime-verified unique inner joins
/// (optionally proving uniqueness of a build-side natural key on `table.build_batch`).
pub(super) fn check_unique_final_agg_pipeline(
    input: &PhysicalPlan,
    source: &PipelineSource,
    steps: &[StreamStep],
    final_group_len: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<FinalAggUniqueBypass, ExecError> {
    let Some(partial_k) = partial_agg_group_count(input) else {
        return Ok(FinalAggUniqueBypass::NotEligible);
    };
    let PipelineSource::Materialized {
        profile_kind,
        schema,
        ..
    } = source
    else {
        return Ok(FinalAggUniqueBypass::NotEligible);
    };
    if *profile_kind != Kind::HashAgg(AggProfile::Partial) || schema.len() < partial_k {
        return Ok(FinalAggUniqueBypass::NotEligible);
    }
    let mut cur_schema = schema;
    // Track every alias for each partial group key. A verified one-to-one inner join exposes
    // the build join key directly and any other build column as a runtime-verifiable key.
    let mut origins: Vec<Option<PartialOrigin<'_>>> = (0..schema.len())
        .map(|i| (i < partial_k).then_some(PartialOrigin::Direct(i)))
        .collect();
    let mut join_tables: Vec<&HashJoinTable> = Vec::new();
    for step in steps {
        match step {
            StreamStep::Filter { .. }
            | StreamStep::RuntimeFilter { .. }
            | StreamStep::UnionSemiFilter { .. } => {}
            StreamStep::Project { op, .. } => {
                origins = op
                    .exprs
                    .iter()
                    .map(|e| bare_column_index(e, cur_schema).and_then(|i| origins[i]))
                    .collect();
                cur_schema = &op.output_schema;
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter: None,
                probe_schema,
                output_schema,
                output_projection,
                ..
            } => {
                let Some((build, probe)) =
                    single_integer_inner_keys(table, probe_keys, probe_schema)
                else {
                    return Ok(FinalAggUniqueBypass::NotEligible);
                };
                if output_projection.is_none() && table.right_col_map.is_some() {
                    return Ok(FinalAggUniqueBypass::NotEligible);
                }
                join_tables.push(table.as_ref());
                let equivalent = probe.and_then(|i| match origins[i] {
                    Some(PartialOrigin::Direct(o)) => Some(o),
                    _ => None,
                });
                let build_selectable = table.build_batch.selection.is_none();
                origins = (0..output_schema.len())
                    .map(|slot| {
                        let (left, right) = crate::planner::properties::join_input_slots(
                            slot,
                            probe_schema.len(),
                            output_projection.as_ref(),
                        );
                        match left {
                            Some(i) => origins[i],
                            None if right == Some(build) => equivalent.map(PartialOrigin::Direct),
                            None => {
                                let origin = equivalent?;
                                if !build_selectable {
                                    return None;
                                }
                                let orig_right = right?;
                                let phys_col = match &table.right_col_map {
                                    Some(map) => *map.get(orig_right)?,
                                    None => orig_right,
                                };
                                let field = table.build_batch.schema.fields.get(phys_col)?;
                                table.build_batch.columns.get(phys_col)?;
                                Some(PartialOrigin::BuildCol {
                                    origin,
                                    table: table.as_ref(),
                                    phys_col,
                                    col_name: field.name.as_str(),
                                })
                            }
                        }
                    })
                    .collect();
                cur_schema = output_schema;
            }
            _ => return Ok(FinalAggUniqueBypass::NotEligible),
        }
    }
    let mut seen = vec![false; partial_k];
    let mut build_candidates: Vec<Vec<(&HashJoinTable, usize, &str)>> = vec![Vec::new(); partial_k];
    for origin in origins.into_iter().take(final_group_len).flatten() {
        match origin {
            PartialOrigin::Direct(o) => seen[o] = true,
            PartialOrigin::BuildCol {
                origin,
                table,
                phys_col,
                col_name,
            } => {
                let list = &mut build_candidates[origin];
                if !list
                    .iter()
                    .any(|&(t, c, _)| std::ptr::eq(t, table) && c == phys_col)
                {
                    list.push((table, phys_col, col_name));
                }
            }
        }
    }
    for o in 0..partial_k {
        if !seen[o] && build_candidates[o].is_empty() {
            return Ok(FinalAggUniqueBypass::NotEligible);
        }
    }
    // Verify integer join-key uniqueness only after confirming output lineage covers all keys.
    join_tables.sort_unstable_by_key(|t| t.build_batch.num_rows);
    for t in join_tables {
        if t.unique_integer_key_col().is_none() {
            return Ok(FinalAggUniqueBypass::NotEligible);
        }
    }
    if seen.iter().all(|&present| present) {
        return Ok(FinalAggUniqueBypass::Direct);
    }
    let t0 = Instant::now();
    let mut proved_cols = Vec::new();
    let mut checked_any = false;
    let mut last_fail = super::unique::BuildColUniqueCheck::Unsupported;
    for o in 0..partial_k {
        if seen[o] {
            continue;
        }
        let mut proved = false;
        for &(table, phys_col, col_name) in &build_candidates[o] {
            let gathered;
            let col = if table.has_tuple_store() {
                let within_budget = ctx.memory_pool.as_ref().is_none_or(|p| {
                    !p.is_bounded()
                        || table.build_batch.num_rows.saturating_mul(16) <= p.available_bytes() / 2
                });
                let Some(v) = within_budget
                    .then(|| table.gather_tuple_store_column(phys_col))
                    .flatten()
                else {
                    continue;
                };
                gathered = v;
                &gathered
            } else {
                &table.build_batch.columns[phys_col]
            };
            let status =
                super::unique::verify_build_column_unique(col, table.build_batch.num_rows, ctx)?;
            checked_any = true;
            if status == super::unique::BuildColUniqueCheck::Unique {
                proved_cols.push((col_name.to_string(), table.build_batch.num_rows));
                proved = true;
                break;
            }
            if status != super::unique::BuildColUniqueCheck::Unsupported
                || last_fail == super::unique::BuildColUniqueCheck::Unsupported
            {
                last_fail = status;
            }
        }
        if !proved {
            let check_ms = t0.elapsed().as_secs_f64() * 1000.0;
            if !checked_any {
                return Ok(FinalAggUniqueBypass::NotEligible);
            }
            return Ok(FinalAggUniqueBypass::BuildColFallback {
                reason: last_fail.fallback_reason(),
                check_ms,
            });
        }
    }
    let check_ms = t0.elapsed().as_secs_f64() * 1000.0;
    Ok(FinalAggUniqueBypass::BuildColProved {
        cols: proved_cols,
        check_ms,
    })
}

#[derive(Clone, Copy)]
enum StaticPartialOrigin {
    Direct(usize),
    BuildCol(usize),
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
fn unique_chain_right_cols(mut plan: &PhysicalPlan) -> usize {
    let mut total = 0usize;
    loop {
        match plan {
            PhysicalPlan::Filter { input, .. } | PhysicalPlan::Project { input, .. } => {
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type: JoinType::Inner,
                filter: None,
                output_projection,
                ..
            } => {
                total += output_projection
                    .as_ref()
                    .map_or_else(|| right.schema().len(), |(_, r)| r.len());
                if let PhysicalPlan::Scan { spec } = right.as_ref() {
                    total += spec
                        .projection
                        .as_ref()
                        .map_or_else(|| spec.schema.len(), Vec::len);
                }
                plan = left;
            }
            _ => return total,
        }
    }
}

/// O(depth) static pre-check mirroring `check_unique_final_agg_pipeline`: confirms
/// that every partial group key `0..partial_k` still has at least one `Direct` or
/// runtime-verifiable `BuildCol` candidate in `0..final_group_len` after dead-key pruning.
fn static_unique_pipeline_eligible(
    plan: &PhysicalPlan,
    partial_k: usize,
    final_group_len: usize,
) -> bool {
    let mut chain = Vec::new();
    let mut cur = plan;
    let partial_schema = loop {
        match cur {
            PhysicalPlan::Filter { input, .. } | PhysicalPlan::Project { input, .. } => {
                chain.push(cur);
                cur = input;
            }
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::Inner,
                filter: None,
                on,
                ..
            } if on.len() == 1 => {
                chain.push(cur);
                cur = left;
            }
            PhysicalPlan::HashAgg {
                mode: HashAggMode::Partial,
                group_exprs,
                schema,
                ..
            } if group_exprs.len() == partial_k && schema.len() >= partial_k => break schema,
            _ => return false,
        }
    };
    let mut cur_schema = partial_schema.clone();
    let mut origins: Vec<Option<StaticPartialOrigin>> = (0..cur_schema.len())
        .map(|i| (i < partial_k).then_some(StaticPartialOrigin::Direct(i)))
        .collect();
    for node in chain.into_iter().rev() {
        match node {
            PhysicalPlan::Filter { .. } => {}
            PhysicalPlan::Project { exprs, schema, .. } => {
                origins = exprs
                    .iter()
                    .map(|e| bare_column_index(e, &cur_schema).and_then(|i| origins[i]))
                    .collect();
                cur_schema = schema.clone();
            }
            PhysicalPlan::HashJoin {
                right,
                on,
                schema,
                output_projection,
                ..
            } => {
                let [(probe_expr, build_expr)] = on.as_slice() else {
                    return false;
                };
                let r_schema = right.schema();
                let Some(build) = bare_column_index(build_expr, &r_schema) else {
                    return false;
                };
                let build_dt = &r_schema.field(build).data_type;
                if !matches!(build_dt, DataType::Int32 | DataType::Int64) {
                    return false;
                }
                let probe = bare_column_index(probe_expr, &cur_schema).filter(|&i| {
                    let ty = &cur_schema.field(i).data_type;
                    *ty == *build_dt
                        || matches!(
                            (ty, build_dt),
                            (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32)
                        )
                });
                let equivalent = probe.and_then(|i| match origins[i] {
                    Some(StaticPartialOrigin::Direct(o)) => Some(o),
                    _ => None,
                });
                origins = (0..schema.len())
                    .map(|slot| {
                        let (l, r) = crate::planner::properties::join_input_slots(
                            slot,
                            cur_schema.len(),
                            output_projection.as_ref(),
                        );
                        match l {
                            Some(i) => origins[i],
                            None if r == Some(build) => equivalent.map(StaticPartialOrigin::Direct),
                            None => {
                                let origin = equivalent?;
                                let orig_right = r?;
                                let field = r_schema.fields.get(orig_right)?;
                                is_build_unique_supported_type(&field.data_type)
                                    .then_some(StaticPartialOrigin::BuildCol(origin))
                            }
                        }
                    })
                    .collect();
                cur_schema = schema.clone();
            }
            _ => return false,
        }
    }
    let mut covered = vec![false; partial_k];
    for origin in origins.into_iter().take(final_group_len).flatten() {
        match origin {
            StaticPartialOrigin::Direct(o) | StaticPartialOrigin::BuildCol(o) => covered[o] = true,
        }
    }
    covered.into_iter().all(|ok| ok)
}

/// Speculatively prunes dead (parent-unused) group-key columns from the build scans and
/// join outputs feeding a `HashAgg(Final)` that is eligible for `unique_bypass`.
///
/// The pruned top `Project` preserves the exact input schema by filling dead slots with
/// typed `NULL` literals (which parent operators never read, as guaranteed by
/// `needed_output_cols`). If runtime uniqueness verification fails or falls back, the
/// caller drops the speculative pipeline and runs the original unpruned `req.input`.
pub(super) fn build_speculative_pruned_unique_input(
    req: &GroupingRequest<'_, '_>,
    raw_input_schema: &Schema,
    final_group_len: usize,
    filters: &[goose_vector::RuntimeFilter],
    ctx: &ExecutionContext<'_>,
) -> Option<(PhysicalPlan, usize)> {
    // Never risk consuming a one-shot distributed exchange stream twice on fallback.
    if ctx.exchange_stream_override.is_some() || ctx.exchange_override.is_some() {
        return None;
    }
    let needed = req.needed_output_cols?;
    if !needed.iter().take(final_group_len).any(|&need| !need) {
        return None;
    }
    let partial_k = partial_agg_group_count(req.input)?;

    let mut live_slots = vec![false; raw_input_schema.len()];
    // HashAggMode::Final consumes partial aggregate state columns positionally
    // after the `final_group_len` group-key slots, so every trailing state slot
    // must remain live.
    for slot in live_slots.iter_mut().skip(final_group_len) {
        *slot = true;
    }
    let mut mark_expr = |expr: &Expr| {
        let mut keys = HashSet::new();
        expr.referenced_ids_in(raw_input_schema, &mut keys);
        for k in keys {
            if let Some(idx) = raw_input_schema.index_of_id(k) {
                live_slots[idx] = true;
            }
        }
    };
    for expr in req.aggr_exprs {
        mark_expr(expr);
    }
    for (gi, expr) in req.group_exprs.iter().enumerate() {
        if needed.get(gi).copied().unwrap_or(true) {
            mark_expr(expr);
        }
    }
    for rf in filters {
        if let Some(idx) = raw_input_schema.index_of(&rf.column_name) {
            live_slots[idx] = true;
        }
    }
    if live_slots.iter().all(|&live| live) {
        return None;
    }

    let before_cols = unique_chain_right_cols(req.input);
    let mut pruned = req.input.clone();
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
                crate::planner::prune_join_outputs(input, &required, ctx.catalog);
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
    Some((pruned, before_cols - after_cols))
}
