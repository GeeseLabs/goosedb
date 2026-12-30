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

//! Split a physical plan into a pipeline source and streaming steps, building every
//! join table the steps probe.

use std::sync::Arc;

use goose_ir::JoinType;
use goose_vector::RuntimeFilter;

use super::Rank;
use super::join_build::BuiltJoin;
use super::join_build::attach_built_join;
use super::join_build::build_one_join;
use super::join_build::elided_join_step;
use super::join_build::execute_grace_join_step;
use super::join_build::full_join_step;
use super::join_filters::sibling_filters;
use super::plan_is_simple_single_stage;
use super::scheduling::run_driver_tasks;
use super::source::build_pipeline_source;
use super::stage::seal_pipeline_output;
use crate::config::FastPath;
use crate::engine::ExecutionContext;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::try_push_simple_step;
use crate::error::ExecError;
use crate::operators::hash_join::RF_MAX_SELECTIVITY;
use crate::planner::LeftBuild;
use crate::planner::PhysicalPlan;
use crate::planner::SortedJoinPlan;
use crate::planner::cardinality::plan_base_rows;
use crate::planner::filter_lineage;

pub fn decompose_pipeline<'plan>(
    plan: &'plan PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    runtime_filters: Vec<RuntimeFilter>,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    decompose_for_sink(plan, ctx, runtime_filters, None, false)
}

#[stacksafe::stacksafe]
pub(super) fn decompose_for_sink<'plan>(
    plan: &'plan PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    runtime_filters: Vec<RuntimeFilter>,
    rank: Option<Rank<'_>>,
    table_sink: bool,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    let mut plan = plan;
    let mut rev_nodes: Vec<&PhysicalPlan> = Vec::new();
    let mut rev_set_ops: Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>> = Vec::new();
    let mut preserved_build = None;
    let mut sorted_join = None;
    let mut crossed_mark = false;
    loop {
        // A reversed semi join materializes its own probe side. Keep incoming
        // scan filters on the ordinary pipeline, including mandatory elisions.
        if runtime_filters.is_empty()
            && !crossed_mark
            && !ctx.require_merge_join_order
            && let PhysicalPlan::HashJoin {
                build_side: crate::planner::BuildSide::Left(build),
                join_type,
                ..
            } = plan
            && plan.sorted_join_plan().is_none()
        {
            let path = match build {
                LeftBuild::Witness(_) => FastPath::JoinWitness,
                LeftBuild::Membership { .. } => FastPath::JoinReversedMembership,
            };
            let admitted = ctx.config.fast_paths.enabled(path)
                && match build {
                    LeftBuild::Witness(spec) => crate::engine::witness::admitted(spec, ctx),
                    LeftBuild::Membership { replay_bytes, .. } => {
                        ctx.spill_runtime.is_none()
                            || ctx
                                .memory_pool
                                .as_ref()
                                .is_none_or(|p| *replay_bytes <= p.available_bytes() / 2)
                    }
                };
            if !admitted {
                let _event =
                    goose_ir::timeline::phase("candidate build fallback: insufficient headroom");
            }
            // An enclosing join that may itself publish selective filters while
            // its build runs below stays on the ordinary grouped pipeline. Plain
            // unfiltered dimension lookups (e.g. `nation` in TPC-H Q10) or
            // left outer joins do not emit selective filters onto the probe side
            // and should not block a grouped-probe membership filter.
            let nested_grouped = *join_type == JoinType::Inner
                && rev_nodes.iter().any(|node| enclosing_join_may_filter(node));
            if admitted && !nested_grouped {
                ctx.config.fast_paths.record(path);
                preserved_build = Some(build);
                break;
            }
        }
        if crate::engine::ordered_range(plan) {
            break;
        }
        if ctx.config.fast_paths.enabled(FastPath::JoinNotInFused)
            && let Some(spec) = crate::engine::subquery_join::NotInSpec::new(plan)
            && spec.admitted(ctx)
        {
            // Collect the membership subtree before an enclosing LIMIT can stop
            // reading it: the historical mark evaluates the whole probe input.
            if !runtime_filters.is_empty()
                || rev_nodes
                    .iter()
                    .any(|node| matches!(node, PhysicalPlan::Limit { .. }))
            {
                break;
            }
            // Keep the subquery mark on its original side of materialization.
            crossed_mark = true;
            rev_nodes.push(plan);
            rev_set_ops.push(None);
            plan = spec.left;
            continue;
        }
        if runtime_filters.is_empty()
            && !crossed_mark
            && !set_op_dedup_needs_empty_probe_guard(plan, ctx.catalog)
            && let Some((left_plan, fused)) =
                crate::engine::set_op_dedup::SetOpDedup::try_build(plan, ctx)?
        {
            rev_nodes.push(plan);
            rev_set_ops.push(Some(Box::new(fused)));
            plan = left_plan;
            continue;
        }
        match plan {
            PhysicalPlan::Window { input, .. }
                if crate::engine::steps::streams_row_numbers(plan) =>
            {
                rev_nodes.push(plan);
                rev_set_ops.push(None);
                plan = input;
            }
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Unnest { input, .. }
            | PhysicalPlan::Expand { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Limit { input, .. } => {
                rev_nodes.push(plan);
                rev_set_ops.push(None);
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left, join_type, ..
            } if !join_type.appends_subquery_value() => {
                // Keep a row-preserving outer/right-semi join as its own sub-pipeline source when
                // an upper join in this spine guards a fallible right subtree. That preserves the
                // invariant that no `!empty_left_means_empty_output` join sits below a guarded join
                // in the same spine, so arbitrary stacked `EXISTS -> FULL/RIGHT -> EXISTS` chains
                // short-circuit inductively without re-opening one-shot exchanges.
                if !empty_left_means_empty_output(*join_type)
                    && rev_nodes
                        .iter()
                        .any(|n| left_input_guarding_fallible_right(n, ctx.cte_results).is_some())
                {
                    break;
                }
                if runtime_filters.is_empty()
                    && !crossed_mark
                    && let Some(candidate) = plan.sorted_join_plan()
                    && candidate.needs_source(
                        plan,
                        ctx,
                        rev_nodes
                            .iter()
                            .any(|n| matches!(n, PhysicalPlan::Limit { .. })),
                    )
                {
                    sorted_join = Some(candidate);
                    break;
                }
                rev_nodes.push(plan);
                rev_set_ops.push(None);
                plan = left;
            }
            _ => break,
        }
    }

    rev_nodes.reverse();
    rev_set_ops.reverse();

    // Physical SSOT zero-materialization empty-probe guard:
    // When any empty-preserving join (`Inner`, `Cross`, `Left`, `LeftSemi`, `LeftAnti`, `NotIn`)
    // in the spine has a potentially-fallible right subtree (`plan_may_error(right)`), verify its
    // actual left input `left_k` has at least one row before evaluating `right`. `left_k` may
    // itself contain joins that emit rows for an empty input (`Right`, `Full`, `RightSemi`):
    //   1. Statically empty (`EmptyRelation` / empty `Values` / `limit=0`) -> O(1) short-circuit.
    //   2. Unfiltered non-empty base `Scan` without deletes (`base_rows > 0`, no filters/RFs) ->
    //      O(1) proven non-empty, 0 pre-reads, 100% normal RF pushdown + streaming scan.
    //   3. General pure `left_k` -> 1-row `Limit(1)` existence probe (reads at most 1 morsel); if
    //      empty -> short-circuit; if non-empty -> discard probe and run full normal streaming
    //      pipeline with Runtime Filters intact (ZERO full-probe materialization!).
    //   4. Volatile/one-shot `left_k` -> evaluate it once and reuse its stream as the source.
    let mut pre_materialized_source: Option<PipelineSource<'plan>> = None;
    let mut deferred_boundaries: Vec<usize> = Vec::new();
    let shift_boundaries = |boundaries: &mut Vec<usize>, drained: usize| {
        boundaries.retain_mut(|b| {
            if *b < drained {
                false
            } else {
                *b -= drained;
                true
            }
        });
    };
    let mut probe_cte_profiles: std::collections::HashMap<
        u64,
        crate::metrics::ExecutionProfileNode,
    > = std::collections::HashMap::new();
    let mut restored_cte_profiles: std::collections::HashSet<u64> =
        std::collections::HashSet::new();
    if preserved_build.is_none() {
        // Check enclosing upper `JoinEmptySide::Right` error-guard joins (e.g. `RIGHT JOIN
        // empty_scan` above a fallible left subtree) BEFORE running lower `Limit(1, left_k)`
        // probes so an empty upper build short-circuits before any lower fallible probe can run.
        let mut upper_empty_right: Option<(usize, crate::metrics::ExecutionProfileNode)> = None;
        for (hi, (node, fused)) in rev_nodes.iter().zip(&rev_set_ops).enumerate().rev() {
            if fused.is_some() {
                continue;
            }
            let PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                ..
            } = node
            else {
                continue;
            };
            if !join_empty_side_needs_error_guard_with_ctes(
                *join_type,
                JoinEmptySide::Right,
                left,
                ctx.cte_results,
            ) || plan_may_error_with_ctes(right, ctx.cte_results)
            {
                continue;
            }
            if plan_is_statically_empty(right) {
                let profile = crate::metrics::ExecutionProfileNode {
                    kind: crate::ProfileOperatorKind::Other,
                    rf_meta: Default::default(),
                    operator: "EmptyBuildShortCircuit".into(),
                    metrics: Default::default(),
                    children: vec![],
                };
                upper_empty_right = Some((hi, profile));
                break;
            }
            if runtime_filters.is_empty() && scan_is_statically_non_empty(right, ctx.catalog) {
                continue;
            }
            if !plan_is_volatile_or_oneshot(right) {
                let probe_one = PhysicalPlan::Limit {
                    input: Box::new(right.as_ref().clone()),
                    skip: 0,
                    fetch: Some(1),
                };
                let (mut one_stream, rp) =
                    crate::engine::execute_node_stream(&probe_one, ctx, &mut None)?;
                if !one_stream.has_any_rows(&|| ctx.check_cancelled())? {
                    upper_empty_right = Some((hi, rp));
                    break;
                }
                collect_probe_cte_profiles(&rp, &mut probe_cte_profiles);
            } else {
                // Volatile/one-shot upper build cannot be pre-probed without consuming it; defer
                // strictly lower `left_k` probes (`0..hi`) until `rev_nodes[hi]` runs in
                // `built_joins`.
                deferred_boundaries.push(hi);
            }
        }
        deferred_boundaries.reverse();
        if let Some((hi, empty_profile)) = upper_empty_right {
            let empty_end = empty_run_end(&rev_nodes, &rev_set_ops, hi + 1);
            let empty_schema = rev_nodes[empty_end - 1].schema();
            let mut empty_source = PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                empty_schema,
                empty_profile,
            );
            if empty_end == rev_nodes.len() {
                restore_probe_cte_profiles_in_source(
                    &mut empty_source,
                    &mut probe_cte_profiles,
                    &mut restored_cte_profiles,
                );
                return Ok((empty_source, vec![]));
            }
            rev_nodes.drain(..empty_end);
            rev_set_ops.drain(..empty_end);
            shift_boundaries(&mut deferred_boundaries, empty_end);
            pre_materialized_source = Some(empty_source);
        }

        let mut empty_probe: Option<(usize, crate::metrics::ExecutionProfileNode)> = None;
        let mut materialized_prefix: Option<(usize, PipelineSource<'plan>)> = None;
        let max_deferred = deferred_boundaries.last().copied().unwrap_or(0);
        for (join_idx, (node, fused)) in rev_nodes.iter().zip(&rev_set_ops).enumerate() {
            if fused.is_some() {
                continue;
            }
            let Some(left_k) = left_input_guarding_fallible_right(node, ctx.cte_results) else {
                continue;
            };
            if join_idx < max_deferred && plan_may_error_with_ctes(left_k, ctx.cte_results) {
                continue;
            }
            if plan_is_statically_empty(left_k) {
                let profile = crate::metrics::ExecutionProfileNode {
                    kind: crate::ProfileOperatorKind::Other,
                    rf_meta: Default::default(),
                    operator: "EmptyProbeShortCircuit".into(),
                    metrics: Default::default(),
                    children: vec![],
                };
                empty_probe = Some((join_idx, profile));
                break;
            }
            if runtime_filters.is_empty() && scan_is_statically_non_empty(left_k, ctx.catalog) {
                continue;
            }
            if !plan_is_volatile_or_oneshot(left_k) {
                let probe_one = PhysicalPlan::Limit {
                    input: Box::new(left_k.clone()),
                    skip: 0,
                    fetch: Some(1),
                };
                let (mut one_stream, lp) =
                    crate::engine::execute_node_stream(&probe_one, ctx, &mut None)?;
                if !one_stream.has_any_rows(&|| ctx.check_cancelled())? {
                    empty_probe = Some((join_idx, lp));
                    break;
                }
                collect_probe_cte_profiles(&lp, &mut probe_cte_profiles);
                // Non-empty: drop the 1-row probe so the full pipeline runs normally with
                // Runtime Filter pushdown and multi-driver streaming intact.
                continue;
            }
            if materialized_prefix.is_none() {
                let (mut probe_stream, lp) =
                    crate::engine::execute_node_stream(left_k, ctx, &mut None)?;
                if !probe_stream.has_any_rows(&|| ctx.check_cancelled())? {
                    empty_probe = Some((join_idx, lp));
                    break;
                }
                materialized_prefix = Some((
                    join_idx,
                    PipelineSource::replay(probe_stream, left_k.schema(), lp),
                ));
                // Do not re-execute a volatile/one-shot prefix for later joins in the same spine.
                break;
            }
        }
        if let Some((join_idx, empty_profile)) = empty_probe {
            let empty_end = empty_run_end(&rev_nodes, &rev_set_ops, join_idx);
            let empty_schema = rev_nodes[empty_end - 1].schema();
            let mut empty_source = PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                empty_schema,
                empty_profile,
            );
            if empty_end == rev_nodes.len() {
                restore_probe_cte_profiles_in_source(
                    &mut empty_source,
                    &mut probe_cte_profiles,
                    &mut restored_cte_profiles,
                );
                return Ok((empty_source, vec![]));
            }
            rev_nodes.drain(..empty_end);
            rev_set_ops.drain(..empty_end);
            shift_boundaries(&mut deferred_boundaries, empty_end);
            pre_materialized_source = Some(empty_source);
        } else if let Some((drain_upto, source)) = materialized_prefix {
            if drain_upto > 0 {
                rev_nodes.drain(..drain_upto);
                rev_set_ops.drain(..drain_upto);
                shift_boundaries(&mut deferred_boundaries, drain_upto);
            }
            // Continue evaluating any higher fallible join guards over the replayed volatile
            // prefix (stopping before the lowest deferred volatile build boundary) so a lower
            // semi-join returning 0 rows still short-circuits higher fallible joins without
            // re-executing the volatile leaf.
            let before_len = rev_nodes.len();
            let prefix_limit = deferred_boundaries.first().copied().unwrap_or(before_len);
            let mut prefix_source = Some(source);
            if let Some(early) = advance_materialized_prefix_guards(
                plan,
                &mut prefix_source,
                &mut rev_nodes,
                &mut rev_set_ops,
                None,
                None,
                prefix_limit,
                !deferred_boundaries.is_empty(),
                &mut probe_cte_profiles,
                &mut restored_cte_profiles,
                ctx,
            )? {
                return Ok((early, vec![]));
            }
            shift_boundaries(&mut deferred_boundaries, before_len - rev_nodes.len());
            pre_materialized_source = prefix_source;
        }
    }

    let has_join = rev_nodes
        .iter()
        .any(|node| matches!(node, PhysicalPlan::HashJoin { .. }));
    let mut grouped = (pre_materialized_source.is_none()
        && (has_join || !runtime_filters.is_empty()))
    .then(|| filter_lineage::grouped_columns(plan, ctx.catalog))
    .flatten();
    let (mut scan_proj_schema, mut scan_table_source) = if pre_materialized_source.is_some() {
        (None, None)
    } else {
        match plan {
            PhysicalPlan::Scan { spec } => (
                Some(spec.projected_schema()),
                ctx.catalog.get(&spec.table_name),
            ),
            PhysicalPlan::Union { schema, .. } => (Some(schema.clone()), None),
            _ if grouped.is_some() => (Some(plan.schema()), None),
            _ => (None, None),
        }
    };
    let mut join_specs = if has_join {
        filter_lineage::keys(plan, &rev_nodes, grouped.as_ref())
    } else {
        Vec::new()
    };

    let mut built_joins: Vec<Option<BuiltJoin>> = (0..rev_nodes.len()).map(|_| None).collect();
    let keep_keys_for_preceding = |nodes: &[&PhysicalPlan], rev_idx: usize| {
        rev_idx > 0
            && filter_lineage::preceding_build_key(nodes[rev_idx - 1], nodes[rev_idx], ctx.catalog)
                .is_some()
    };
    // When an upper join on the left spine guards a fallible lower subtree (which itself
    // contains another join in this spine), build that upper join first so an empty right
    // side short-circuits before any fallible lower join build can raise an error.
    if preserved_build.is_none() {
        let has_deferred = !deferred_boundaries.is_empty();
        let max_deferred = deferred_boundaries.last().copied().unwrap_or(0);
        let mut upper_empty_build: Option<(usize, usize)> = None;
        for spec in join_specs.iter().rev() {
            let is_deferred_boundary = deferred_boundaries.binary_search(&spec.rev_idx).is_ok();
            if !is_deferred_boundary && spec.rev_idx < max_deferred {
                continue;
            }
            let PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                ..
            } = rev_nodes[spec.rev_idx]
            else {
                continue;
            };
            if !join_empty_side_needs_error_guard_with_ctes(
                *join_type,
                JoinEmptySide::Right,
                left,
                ctx.cte_results,
            ) || ((pre_materialized_source.is_some() || has_deferred)
                && plan_may_error_with_ctes(right, ctx.cte_results))
                || (!has_deferred && !join_specs.iter().any(|other| other.rev_idx < spec.rev_idx))
            {
                continue;
            }
            let filters = sibling_filters(
                &rev_nodes,
                &built_joins,
                spec,
                scan_proj_schema.as_ref(),
                &runtime_filters,
                ctx,
            );
            // When lower `left_k` probes are deferred (`has_deferred`), forbid
            // `BuiltJoin::ElidedExactRf` on upper pre-built joins so a subsequent volatile
            // `deferred_materialized` replay cannot bypass scan-enforced filters.
            let prebuild_table_source = (!has_deferred).then_some(scan_table_source).flatten();
            let built = build_one_join(
                rev_nodes[spec.rev_idx],
                spec,
                scan_proj_schema.as_ref(),
                prebuild_table_source,
                filters,
                !keep_keys_for_preceding(&rev_nodes, spec.rev_idx),
                ctx,
            )?;
            let is_empty = empty_build_short_circuits_left(
                rev_nodes[spec.rev_idx],
                Some(&built),
                ctx.cte_results,
            );
            built_joins[spec.rev_idx] = Some(built);
            if is_empty {
                let empty_end = empty_run_end(&rev_nodes, &rev_set_ops, spec.rev_idx + 1);
                upper_empty_build = Some((spec.rev_idx, empty_end));
                break;
            }
        }
        if let Some((empty_idx, empty_end)) = upper_empty_build {
            let empty_profile = match built_joins[empty_idx].take() {
                Some(
                    BuiltJoin::Full { right_profile, .. }
                    | BuiltJoin::ElidedExactRf { right_profile, .. },
                ) => right_profile,
                _ => crate::metrics::ExecutionProfileNode {
                    kind: crate::ProfileOperatorKind::Other,
                    rf_meta: Default::default(),
                    operator: "EmptyBuildShortCircuit".into(),
                    metrics: Default::default(),
                    children: vec![],
                },
            };
            let empty_schema = rev_nodes[empty_end - 1].schema();
            let mut empty_source = PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                empty_schema,
                empty_profile,
            );
            if empty_end == rev_nodes.len() {
                restore_probe_cte_profiles_in_source(
                    &mut empty_source,
                    &mut probe_cte_profiles,
                    &mut restored_cte_profiles,
                );
                return Ok((empty_source, vec![]));
            }
            rev_nodes.drain(..empty_end);
            rev_set_ops.drain(..empty_end);
            built_joins.drain(..empty_end);
            join_specs.retain(|spec| spec.rev_idx >= empty_end);
            for spec in &mut join_specs {
                spec.rev_idx -= empty_end;
            }
            shift_boundaries(&mut deferred_boundaries, empty_end);
            grouped = None;
            scan_proj_schema = None;
            scan_table_source = None;
            pre_materialized_source = Some(empty_source);
        }
        // If upper volatile/one-shot builds deferred lower fallible `left_k` probes (or paused
        // materialized prefix advancement) and turned out non-empty, resume prefix guard
        // evaluation across the full remaining spine before building lower/higher fallible joins.
        let max_deferred = deferred_boundaries.last().copied().unwrap_or(0);
        if has_deferred {
            let has_lower_prebuilt = built_joins
                .iter()
                .take(max_deferred.min(built_joins.len()))
                .any(Option::is_some);
            if pre_materialized_source.is_some() || has_lower_prebuilt {
                let full_limit = rev_nodes.len();
                if let Some(early) = advance_materialized_prefix_guards(
                    plan,
                    &mut pre_materialized_source,
                    &mut rev_nodes,
                    &mut rev_set_ops,
                    Some(&mut built_joins),
                    Some(&mut join_specs),
                    full_limit,
                    false,
                    &mut probe_cte_profiles,
                    &mut restored_cte_profiles,
                    ctx,
                )? {
                    return Ok((early, vec![]));
                }
                if pre_materialized_source.is_some() {
                    grouped = None;
                    scan_proj_schema = None;
                    scan_table_source = None;
                }
            } else {
                let mut deferred_empty: Option<(usize, crate::metrics::ExecutionProfileNode)> =
                    None;
                let mut deferred_materialized: Option<(usize, PipelineSource<'plan>)> = None;
                for (join_idx, (node, fused)) in rev_nodes.iter().zip(&rev_set_ops).enumerate() {
                    if join_idx >= max_deferred || fused.is_some() {
                        continue;
                    }
                    let Some(left_k) = left_input_guarding_fallible_right(node, ctx.cte_results)
                    else {
                        continue;
                    };
                    if !plan_may_error_with_ctes(left_k, ctx.cte_results) {
                        continue;
                    }
                    if plan_is_statically_empty(left_k) {
                        let profile = crate::metrics::ExecutionProfileNode {
                            kind: crate::ProfileOperatorKind::Other,
                            rf_meta: Default::default(),
                            operator: "EmptyProbeShortCircuit".into(),
                            metrics: Default::default(),
                            children: vec![],
                        };
                        deferred_empty = Some((join_idx, profile));
                        break;
                    }
                    if runtime_filters.is_empty()
                        && scan_is_statically_non_empty(left_k, ctx.catalog)
                    {
                        continue;
                    }
                    if !plan_is_volatile_or_oneshot(left_k) {
                        let probe_one = PhysicalPlan::Limit {
                            input: Box::new(left_k.clone()),
                            skip: 0,
                            fetch: Some(1),
                        };
                        let (mut one_stream, lp) =
                            crate::engine::execute_node_stream(&probe_one, ctx, &mut None)?;
                        if !one_stream.has_any_rows(&|| ctx.check_cancelled())? {
                            deferred_empty = Some((join_idx, lp));
                            break;
                        }
                        collect_probe_cte_profiles(&lp, &mut probe_cte_profiles);
                        continue;
                    }
                    let (mut probe_stream, lp) =
                        crate::engine::execute_node_stream(left_k, ctx, &mut None)?;
                    if !probe_stream.has_any_rows(&|| ctx.check_cancelled())? {
                        deferred_empty = Some((join_idx, lp));
                        break;
                    }
                    deferred_materialized = Some((
                        join_idx,
                        PipelineSource::replay(probe_stream, left_k.schema(), lp),
                    ));
                    // Do not re-execute a volatile/one-shot prefix for later joins in the same
                    // spine.
                    break;
                }
                if let Some((join_idx, empty_profile)) = deferred_empty {
                    let empty_end = empty_run_end(&rev_nodes, &rev_set_ops, join_idx);
                    let empty_schema = rev_nodes[empty_end - 1].schema();
                    let mut empty_source = PipelineSource::replay(
                        crate::spill_buffer::BatchStream::default(),
                        empty_schema,
                        empty_profile,
                    );
                    if empty_end == rev_nodes.len() {
                        restore_probe_cte_profiles_in_source(
                            &mut empty_source,
                            &mut probe_cte_profiles,
                            &mut restored_cte_profiles,
                        );
                        return Ok((empty_source, vec![]));
                    }
                    rev_nodes.drain(..empty_end);
                    rev_set_ops.drain(..empty_end);
                    built_joins.drain(..empty_end);
                    join_specs.retain(|spec| spec.rev_idx >= empty_end);
                    for spec in &mut join_specs {
                        spec.rev_idx -= empty_end;
                    }
                    grouped = None;
                    scan_proj_schema = None;
                    scan_table_source = None;
                    pre_materialized_source = Some(empty_source);
                } else if let Some((drain_upto, source)) = deferred_materialized {
                    if drain_upto > 0 {
                        rev_nodes.drain(..drain_upto);
                        rev_set_ops.drain(..drain_upto);
                        built_joins.drain(..drain_upto);
                        join_specs.retain(|spec| spec.rev_idx >= drain_upto);
                        for spec in &mut join_specs {
                            spec.rev_idx -= drain_upto;
                        }
                    }
                    let full_limit = rev_nodes.len();
                    let mut prefix_source = Some(source);
                    if let Some(early) = advance_materialized_prefix_guards(
                        plan,
                        &mut prefix_source,
                        &mut rev_nodes,
                        &mut rev_set_ops,
                        Some(&mut built_joins),
                        Some(&mut join_specs),
                        full_limit,
                        false,
                        &mut probe_cte_profiles,
                        &mut restored_cte_profiles,
                        ctx,
                    )? {
                        return Ok((early, vec![]));
                    }
                    grouped = None;
                    scan_proj_schema = None;
                    scan_table_source = None;
                    pre_materialized_source = prefix_source;
                }
            }
        }
    }
    let build_morsel_size = ctx.config.morsel_size as u64;
    let mut small_joins: Vec<&filter_lineage::JoinFilterSpec> = Vec::new();
    let mut large_joins: Vec<&filter_lineage::JoinFilterSpec> = Vec::new();
    for spec in &join_specs {
        if built_joins[spec.rev_idx].is_some() {
            continue;
        }
        let PhysicalPlan::HashJoin { right, .. } = rev_nodes[spec.rev_idx] else {
            unreachable!()
        };
        let is_small = plan_is_simple_single_stage(right)
            && plan_base_rows(right, ctx.catalog).is_some_and(|rows| rows <= build_morsel_size);
        if is_small {
            small_joins.push(spec);
        } else {
            large_joins.push(spec);
        }
    }
    if !small_joins.is_empty() {
        let built = run_driver_tasks(
            small_joins.len(),
            "Missing parallel join build outcome",
            |j| {
                let spec = small_joins[j];
                let filters = sibling_filters(
                    &rev_nodes,
                    &built_joins,
                    spec,
                    scan_proj_schema.as_ref(),
                    &runtime_filters,
                    ctx,
                );
                build_one_join(
                    rev_nodes[spec.rev_idx],
                    spec,
                    scan_proj_schema.as_ref(),
                    scan_table_source,
                    filters,
                    !keep_keys_for_preceding(&rev_nodes, spec.rev_idx),
                    ctx,
                )
            },
        )?;
        for (spec, join) in small_joins.iter().zip(built) {
            built_joins[spec.rev_idx] = Some(join);
        }
    }
    if preserved_build.is_none()
        && let Some(empty_hi) = rev_nodes.iter().enumerate().rposition(|(rev_idx, node)| {
            empty_build_short_circuits_left(node, built_joins[rev_idx].as_ref(), ctx.cte_results)
        })
    {
        large_joins.retain(|spec| spec.rev_idx > empty_hi);
    }

    // Large multi-morsel builds saturate the persistent global pool internally without nesting.
    let build = |spec: &filter_lineage::JoinFilterSpec,
                 completed: &[Option<BuiltJoin>],
                 extra: Option<RuntimeFilter>| {
        let mut filters = sibling_filters(
            &rev_nodes,
            completed,
            spec,
            scan_proj_schema.as_ref(),
            &runtime_filters,
            ctx,
        );
        filters.extend(extra);
        build_one_join(
            rev_nodes[spec.rev_idx],
            spec,
            scan_proj_schema.as_ref(),
            scan_table_source,
            filters,
            !keep_keys_for_preceding(&rev_nodes, spec.rev_idx),
            ctx,
        )
    };
    let mut preceding_rf_used = vec![false; rev_nodes.len()];
    let mut pending = large_joins.into_iter().peekable();
    while let Some(spec) = pending.next() {
        let mut incoming = None;
        // Under Grace spill, only reuse an upper build's membership when that
        // exact BuiltJoin will be retained (not dropped and rebuilt) if this
        // join spills, preserving soundness even for volatile or one-shot inputs.
        let next_idx = spec.rev_idx + 1;
        let target = rev_nodes.get(next_idx).and_then(|next| {
            filter_lineage::preceding_build_key(rev_nodes[spec.rev_idx], next, ctx.catalog)
        });
        if let Some((field, source)) = target {
            // The early build still receives compatible filters from completed
            // siblings. A filter from the current unbuilt join is advisory.
            if let Some(next) = pending.next_if(|next| next.rev_idx == next_idx) {
                built_joins[next_idx] = Some(build(next, &built_joins, None)?);
            }
            match &built_joins[next_idx] {
                Some(BuiltJoin::Full { table, .. })
                    if ctx.spill_runtime.is_none()
                        || ctx
                            .memory_pool
                            .as_ref()
                            .is_none_or(|p| table.pool_charge() <= p.limit_bytes() / 8) =>
                {
                    let selectivity = plan_base_rows(source, ctx.catalog)
                        .map_or(1.0, |n| table.build_batch.num_rows as f64 / n.max(1) as f64);
                    if selectivity < RF_MAX_SELECTIVITY {
                        incoming = table
                            .build_runtime_filter_at(0, &field.name, &field.data_type, selectivity)
                            .map(|f| f.with_producer_join_id(table.metrics.join_id).advisory());
                    }
                }
                Some(BuiltJoin::ElidedExactRf { rf, .. })
                    if ctx.spill_runtime.is_none()
                        && scan_proj_schema
                            .as_ref()
                            .and_then(|schema| schema.field_by_name(&rf.column_name))
                            .is_some_and(|source| source.data_type == field.data_type) =>
                {
                    // A widened probe can have a narrower exact bitset at its source scan.
                    let mut filter = rf.clone().advisory();
                    filter.column_name = field.name;
                    incoming = Some(filter);
                }
                _ => {}
            }
        }
        preceding_rf_used[spec.rev_idx] = incoming.is_some();
        built_joins[spec.rev_idx] = Some(build(spec, &built_joins, incoming)?);
    }
    for (rev_idx, built) in built_joins.iter_mut().enumerate() {
        if let Some(BuiltJoin::Full {
            table, probe_keys, ..
        }) = built
            && let Some(ht) = Arc::get_mut(table)
            && let PhysicalPlan::HashJoin { left, .. } = rev_nodes[rev_idx]
        {
            let left_schema = left.schema();
            if let Ok(probe_types) = probe_keys
                .iter()
                .map(|key| key.data_type(&left_schema))
                .collect::<Result<Vec<_>, _>>()
            {
                ht.release_redundant_keys(&probe_types);
            }
        }
    }

    let (mut source, mut steps) = assemble_pipeline(
        PipelineSpine {
            leaf: plan,
            sorted_join,
            preserved_build,
            materialized: pre_materialized_source,
            grouped,
            nodes: rev_nodes,
            set_ops: rev_set_ops,
            joins: built_joins,
            preceding_rf_used,
        },
        runtime_filters,
        rank,
        table_sink,
        ctx,
    )?;
    if !probe_cte_profiles.is_empty() {
        restore_probe_cte_profiles_in_source(
            &mut source,
            &mut probe_cte_profiles,
            &mut restored_cte_profiles,
        );
        for step in &mut steps {
            restore_probe_cte_profiles_in_step(
                step,
                &mut probe_cte_profiles,
                &mut restored_cte_profiles,
            );
        }
    }
    Ok((source, steps))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Prefix guard advancement updates decomposed spine vectors and optional deferred build indices in lockstep."
)]
fn advance_materialized_prefix_guards<'plan>(
    leaf: &'plan PhysicalPlan,
    source: &mut Option<PipelineSource<'plan>>,
    rev_nodes: &mut Vec<&'plan PhysicalPlan>,
    rev_set_ops: &mut Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>>,
    mut built_joins: Option<&mut Vec<Option<BuiltJoin>>>,
    mut join_specs: Option<&mut Vec<filter_lineage::JoinFilterSpec>>,
    mut limit: usize,
    defer_fallible_prefix: bool,
    probe_cte_profiles: &mut std::collections::HashMap<u64, crate::metrics::ExecutionProfileNode>,
    restored_cte_profiles: &mut std::collections::HashSet<u64>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<PipelineSource<'plan>>, ExecError> {
    loop {
        let bound = limit.min(rev_nodes.len());
        let start_idx = usize::from(source.is_some());
        let next_j = (start_idx..bound).find(|&j| {
            if rev_set_ops[j].is_some() {
                return false;
            }
            let Some(left_k) = left_input_guarding_fallible_right(rev_nodes[j], ctx.cte_results)
            else {
                return false;
            };
            !(defer_fallible_prefix && plan_may_error_with_ctes(left_k, ctx.cte_results))
        });
        let Some(next_j) = next_j else {
            return Ok(None);
        };
        let prefix_nodes: Vec<&'plan PhysicalPlan> = rev_nodes.drain(..next_j).collect();
        let prefix_set_ops: Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>> =
            rev_set_ops.drain(..next_j).collect();
        let mut prefix_joins: Vec<Option<BuiltJoin>> = match built_joins.as_deref_mut() {
            Some(joins) => joins.drain(..next_j).collect(),
            None => (0..next_j).map(|_| None).collect(),
        };
        if let Some(specs) = join_specs.as_deref_mut() {
            specs.retain(|spec| spec.rev_idx >= next_j);
            for spec in specs.iter_mut() {
                spec.rev_idx -= next_j;
            }
        }
        limit = limit.saturating_sub(next_j);
        for k in 0..next_j {
            if prefix_set_ops[k].is_none()
                && prefix_joins[k].is_none()
                && matches!(prefix_nodes[k], PhysicalPlan::HashJoin { .. })
            {
                let spec = filter_lineage::JoinFilterSpec {
                    grouped: false,
                    rev_idx: k,
                    keys: Vec::new(),
                    build_only: Vec::new(),
                    residual_bounds: Vec::new(),
                };
                prefix_joins[k] = Some(build_one_join(
                    prefix_nodes[k],
                    &spec,
                    None,
                    None,
                    Vec::new(),
                    true,
                    ctx,
                )?);
            }
        }
        let prefix_schema = if next_j == 0 {
            leaf.schema()
        } else {
            prefix_nodes[next_j - 1].schema()
        };
        let cur_source = source.take();
        let (prefix_source, prefix_steps) = assemble_pipeline(
            PipelineSpine {
                leaf,
                sorted_join: None,
                preserved_build: None,
                materialized: cur_source,
                grouped: None,
                nodes: prefix_nodes,
                set_ops: prefix_set_ops,
                joins: prefix_joins,
                preceding_rf_used: vec![false; next_j],
            },
            Vec::new(),
            None,
            false,
            ctx,
        )?;
        let run = super::stage::run_decomposed_pipeline_in_stage(
            prefix_source,
            prefix_steps,
            false,
            super::PipelineSinkKind::SpillBoundary,
            ctx,
        )?;
        let crate::engine::steps::GlobalSinkResult::Batches(mut batches) = run.sink_result else {
            unreachable!()
        };
        if !batches.has_any_rows(&|| ctx.check_cancelled())? {
            let empty_end = empty_run_end(rev_nodes, rev_set_ops, 0);
            let empty_schema = rev_nodes[empty_end - 1].schema();
            let mut empty_source = PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                empty_schema,
                run.profile,
            );
            if empty_end == rev_nodes.len() {
                restore_probe_cte_profiles_in_source(
                    &mut empty_source,
                    probe_cte_profiles,
                    restored_cte_profiles,
                );
                return Ok(Some(empty_source));
            }
            rev_nodes.drain(..empty_end);
            rev_set_ops.drain(..empty_end);
            if let Some(joins) = built_joins.as_deref_mut() {
                joins.drain(..empty_end);
            }
            if let Some(specs) = join_specs.as_deref_mut() {
                specs.retain(|spec| spec.rev_idx >= empty_end);
                for spec in specs.iter_mut() {
                    spec.rev_idx -= empty_end;
                }
            }
            limit = limit.saturating_sub(empty_end);
            *source = Some(empty_source);
            continue;
        }
        *source = Some(PipelineSource::replay(batches, prefix_schema, run.profile));
    }
}

fn collect_probe_cte_profiles(
    node: &crate::metrics::ExecutionProfileNode,
    out: &mut std::collections::HashMap<u64, crate::metrics::ExecutionProfileNode>,
) {
    if let crate::ProfileOperatorKind::MaterializeCte { id: Some(id) } = node.kind {
        out.entry(id).or_insert_with(|| node.clone());
    }
    for child in &node.children {
        collect_probe_cte_profiles(child, out);
    }
}

fn dedup_restored_cte_profiles(
    node: &mut crate::metrics::ExecutionProfileNode,
    captured: &mut std::collections::HashMap<u64, crate::metrics::ExecutionProfileNode>,
    restored: &mut std::collections::HashSet<u64>,
) {
    if let crate::ProfileOperatorKind::MaterializeCte { id: Some(id) } = node.kind {
        captured.remove(&id);
        if !restored.insert(id) {
            *node = crate::metrics::ExecutionProfileNode {
                kind: crate::ProfileOperatorKind::CteScan { id: Some(id) },
                rf_meta: Default::default(),
                operator: format!("CteScan({id})"),
                metrics: Default::default(),
                children: Vec::new(),
            };
            return;
        }
    }
    for child in &mut node.children {
        dedup_restored_cte_profiles(child, captured, restored);
    }
}

fn restore_probe_cte_profiles_in_node(
    node: &mut crate::metrics::ExecutionProfileNode,
    captured: &mut std::collections::HashMap<u64, crate::metrics::ExecutionProfileNode>,
    restored: &mut std::collections::HashSet<u64>,
) {
    if captured.is_empty() {
        return;
    }
    if let crate::ProfileOperatorKind::CteScan { id: Some(id) } = node.kind
        && let Some(mut mat) = captured.remove(&id)
    {
        if restored.insert(id) {
            for child in &mut mat.children {
                dedup_restored_cte_profiles(child, captured, restored);
            }
            *node = mat;
        }
        return;
    }
    for child in &mut node.children {
        restore_probe_cte_profiles_in_node(child, captured, restored);
    }
}

fn restore_probe_cte_profiles_in_source(
    source: &mut PipelineSource<'_>,
    captured: &mut std::collections::HashMap<u64, crate::metrics::ExecutionProfileNode>,
    restored: &mut std::collections::HashSet<u64>,
) {
    if captured.is_empty() {
        return;
    }
    match source {
        PipelineSource::Materialized {
            profile_kind,
            rf_meta,
            name,
            preserved_metrics,
            children_profiles,
            ..
        } => {
            if let crate::ProfileOperatorKind::CteScan { id: Some(id) } = *profile_kind
                && let Some(mut mat) = captured.remove(&id)
            {
                if restored.insert(id) {
                    for child in &mut mat.children {
                        dedup_restored_cte_profiles(child, captured, restored);
                    }
                    *profile_kind = mat.kind;
                    *rf_meta = mat.rf_meta;
                    *name = mat.operator;
                    *preserved_metrics = Some(Box::new(mat.metrics));
                    *children_profiles = mat.children;
                }
                return;
            }
            for child in children_profiles {
                restore_probe_cte_profiles_in_node(child, captured, restored);
            }
        }
        PipelineSource::Grace { profile, .. } => {
            restore_probe_cte_profiles_in_node(profile, captured, restored);
        }
        PipelineSource::Table { .. }
        | PipelineSource::ExchangeStream { .. }
        | PipelineSource::Union(..) => {}
    }
}

fn restore_probe_cte_profiles_in_step(
    step: &mut StreamStep,
    captured: &mut std::collections::HashMap<u64, crate::metrics::ExecutionProfileNode>,
    restored: &mut std::collections::HashSet<u64>,
) {
    if captured.is_empty() {
        return;
    }
    match step {
        StreamStep::HashJoinProbe { right_profile, .. } => {
            restore_probe_cte_profiles_in_node(right_profile, captured, restored);
        }
        StreamStep::ElidedJoinProject { right_profile, .. } => {
            restore_probe_cte_profiles_in_node(right_profile, captured, restored);
        }
        _ => {}
    }
}

/// A decomposed probe spine, leaf first, with every join build completed.
struct PipelineSpine<'plan> {
    leaf: &'plan PhysicalPlan,
    /// An eligible sorted join that ended the probe spine. The resource
    /// decision is rechecked after builds, without re-deriving key orders.
    sorted_join: Option<SortedJoinPlan>,
    preserved_build: Option<&'plan LeftBuild>,
    /// Rows already read from the leaf, or from a prefix that replaced it.
    materialized: Option<PipelineSource<'plan>>,
    grouped: Option<filter_lineage::GroupedColumns>,
    nodes: Vec<&'plan PhysicalPlan>,
    set_ops: Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>>,
    joins: Vec<Option<BuiltJoin>>,
    /// Joins whose build was pruned by the membership of the join above.
    preceding_rf_used: Vec<bool>,
}

/// Opens the leaf and attaches each built join to it.
///
/// A build may have drained a one-shot input such as an exchange, which has no rows left
/// for a second read. Completed builds are therefore probed as they are. Only a build above
/// a spilled join, and only one whose input can be read again, is dropped and rebuilt.
#[stacksafe::stacksafe]
fn assemble_pipeline<'plan>(
    mut spine: PipelineSpine<'plan>,
    mut runtime_filters: Vec<RuntimeFilter>,
    rank: Option<Rank<'_>>,
    table_sink: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    // If any join in the spine overflowed into Grace Hash Join, partition the probe of the highest
    // spilled join through the joins built below it, then continue the remaining upper pipeline
    // steps from its output.
    if let Some(spill_idx) = spine
        .joins
        .iter()
        .rposition(|j| matches!(j, Some(BuiltJoin::GraceSpilled(_))))
    {
        let mut tail_joins = spine.joins.split_off(spill_idx + 1);
        let mut tail_set_ops = spine.set_ops.split_off(spill_idx + 1);
        let tail_nodes = spine.nodes.split_off(spill_idx + 1);
        let Some(Some(BuiltJoin::GraceSpilled(mut spilled))) = spine.joins.pop() else {
            unreachable!()
        };
        spine.set_ops.pop();
        let spilled_node = spine.nodes.pop().expect("spilled join node");
        // A small dimension can still filter the probe before it reaches disk.
        // Reuse the same build at probe time so its filter and joined rows refer
        // to the same evaluation, even for a one-shot build input.
        let mut budget = ctx
            .memory_pool
            .as_ref()
            .map_or(0, |p| p.available_bytes() / 8);
        let mut must_retain = spine.preceding_rf_used[spill_idx];
        for (tail_offset, (node, join)) in tail_nodes.iter().zip(&mut tail_joins).enumerate() {
            let rev_idx = spill_idx + 1 + tail_offset;
            match join {
                Some(BuiltJoin::Full { table, filters, .. }) => {
                    let bytes = table.pool_charge();
                    let PhysicalPlan::HashJoin { right, .. } = node else {
                        unreachable!()
                    };
                    // Retain any upper build whose membership filter pruned a retained
                    // (or spilled) lower join, propagating through multi-hop chains so
                    // the exact same build checks the final join even for volatile or
                    // one-shot inputs.
                    if must_retain
                        || (!filters.is_empty() && bytes <= budget)
                        || plan_is_volatile_or_oneshot(right)
                    {
                        budget = budget.saturating_sub(bytes);
                        runtime_filters.append(filters);
                        must_retain = spine.preceding_rf_used[rev_idx];
                        continue;
                    }
                }
                // The leaf scan enforces this join, so nothing remains to rebuild.
                Some(BuiltJoin::ElidedExactRf { rf, .. }) => {
                    runtime_filters.push(rf.clone());
                    must_retain = spine.preceding_rf_used[rev_idx];
                    continue;
                }
                Some(BuiltJoin::GraceSpilled(_)) => unreachable!("highest spilled join"),
                None => {}
            }
            must_retain = false;
            *join = None;
        }
        runtime_filters.extend(spilled.take_filter());
        let (source, steps) = assemble_pipeline(spine, runtime_filters, None, false, ctx)?;
        let mut source = execute_grace_join_step(spilled_node, source, steps, spilled, ctx)?;
        let mut tail_steps = Vec::new();
        for ((node, retained), fused) in tail_nodes.iter().zip(tail_joins).zip(&mut tail_set_ops) {
            if let Some(fused) = fused.take() {
                tail_steps.push(StreamStep::SetOpDedup(fused));
                continue;
            }
            if retained.is_none()
                && matches!(node, PhysicalPlan::HashJoin { .. })
                && matches!(source, PipelineSource::Grace { .. })
            {
                // Partition probes must finish before an upper build can pin the pool.
                source = seal_pipeline_output(source, ctx)?;
            }
            if try_push_simple_step(&mut tail_steps, node, ctx)? {
                continue;
            }
            let built = match retained {
                Some(join) => join,
                None => build_one_join(node, &Default::default(), None, None, vec![], true, ctx)?,
            };
            let (next, step) = attach_built_join(node, built, source, &mut tail_steps, None, ctx)?;
            source = next;
            tail_steps.extend(step);
        }
        return Ok((source, tail_steps));
    }

    let PipelineSpine {
        leaf: plan,
        sorted_join,
        preserved_build,
        materialized: mut pre_materialized_source,
        grouped,
        nodes: mut rev_nodes,
        set_ops: mut rev_set_ops,
        joins: mut built_joins,
        ..
    } = spine;

    // Physical SSOT empty-build guard: when a built join has 0 build rows and its join type
    // guarantees 0 output rows on an empty right side (`Inner`, `Cross`, `LeftSemi`, `Right`,
    // `RightSemi`), skip scanning `left` whenever EITHER:
    //   1. `left` may error and has no optimizer-attached 3VL permission CTE
    //      (`join_empty_side_needs_error_guard`), OR
    //   2. `on` is empty (so no `RuntimeFilterKind::Empty` can prune `left`) and `left` is pure and
    //      infallible (so skipping cannot suppress errors or volatile/one-shot side effects).
    // Keyed infallible probes keep `RuntimeFilterKind::Empty` so `EXPLAIN ANALYZE` trees stay
    // intact.
    if preserved_build.is_none()
        && let Some(empty_build_idx) = rev_nodes.iter().enumerate().rposition(|(rev_idx, node)| {
            empty_build_short_circuits_left(node, built_joins[rev_idx].as_ref(), ctx.cte_results)
        })
    {
        let empty_profile = match built_joins[empty_build_idx].take() {
            Some(BuiltJoin::Full { right_profile, .. })
            | Some(BuiltJoin::ElidedExactRf { right_profile, .. }) => right_profile,
            _ => unreachable!(),
        };
        let empty_schema = rev_nodes[empty_build_idx].schema();
        let empty_source = PipelineSource::replay(
            crate::spill_buffer::BatchStream::default(),
            empty_schema,
            empty_profile,
        );
        if empty_build_idx + 1 == rev_nodes.len() {
            return Ok((empty_source, vec![]));
        }
        let tail_end = empty_run_end(&rev_nodes, &rev_set_ops, empty_build_idx + 1);
        if tail_end == rev_nodes.len() {
            let final_schema = rev_nodes[rev_nodes.len() - 1].schema();
            return Ok((
                PipelineSource::replay(
                    crate::spill_buffer::BatchStream::default(),
                    final_schema,
                    crate::metrics::ExecutionProfileNode {
                        kind: crate::ProfileOperatorKind::Other,
                        rf_meta: Default::default(),
                        operator: "EmptyBuildShortCircuit".into(),
                        metrics: Default::default(),
                        children: vec![],
                    },
                ),
                vec![],
            ));
        }
        rev_nodes.drain(..=empty_build_idx);
        rev_set_ops.drain(..=empty_build_idx);
        built_joins.drain(..=empty_build_idx);
        pre_materialized_source = Some(empty_source);
    }

    let mut steps = Vec::with_capacity(rev_nodes.len());
    for (rev_idx, node) in rev_nodes.into_iter().enumerate() {
        if let Some(fused) = rev_set_ops[rev_idx].take() {
            steps.push(StreamStep::SetOpDedup(fused));
            continue;
        }
        if try_push_simple_step(&mut steps, node, ctx)? {
            continue;
        }
        match node {
            PhysicalPlan::HashJoin { .. } => {
                match built_joins[rev_idx].take().expect("Missing HashJoinTable") {
                    BuiltJoin::Full {
                        table: ht,
                        probe_keys,
                        right_profile: right_prof,
                        filters,
                        ..
                    } => {
                        runtime_filters.extend(filters);
                        steps.push(full_join_step(node, ht, probe_keys, right_prof, ctx, None));
                    }
                    BuiltJoin::ElidedExactRf {
                        charge,
                        rf,
                        metrics,
                        right_profile,
                    } => {
                        runtime_filters.push(rf);
                        steps.push(elided_join_step(node, charge, metrics, right_profile));
                    }
                    BuiltJoin::GraceSpilled(_) => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    if let Some(build) = preserved_build {
        let (source, step) = match build {
            crate::planner::LeftBuild::Witness(spec) => {
                crate::engine::witness::build(plan, *spec, ctx)?
            }
            crate::planner::LeftBuild::Membership { keys, base, .. } => {
                super::join_filters::build_semi_probe_filter(plan, keys, *base, ctx)?
            }
        };
        if let Some(step) = step {
            steps.insert(0, step);
        }
        clear_ordered_limit_after_unordered_join(&mut steps);
        return Ok((source, steps));
    }
    // A table sink consumes the sort exactly once, including through projections, provided no
    // earlier guard already materialized a filtered prefix over the spine.
    if table_sink
        && pre_materialized_source.is_none()
        && matches!(plan, PhysicalPlan::Sort { .. })
        && runtime_filters.is_empty()
    {
        let root = crate::engine::RootBatches::open(plan, ctx, &mut None)?;
        let profile = root.profile;
        let source = if let Some(metrics) = root.sort_metrics {
            PipelineSource::Materialized {
                batches: root.rows,
                schema: plan.schema(),
                metrics,
                preserved_metrics: None,
                profile_kind: profile.kind,
                rf_meta: profile.rf_meta,
                name: profile.operator,
                children_profiles: profile.children,
            }
        } else {
            PipelineSource::replay(root.rows, plan.schema(), profile)
        };
        clear_ordered_limit_after_unordered_join(&mut steps);
        return Ok((source, steps));
    }
    clear_ordered_limit_after_unordered_join(&mut steps);
    let source = if let Some(source) = pre_materialized_source {
        source
    } else if matches!(plan, PhysicalPlan::HashJoin { .. })
        // An empty-input guard can also end the spine before join selection.
        && let Some(candidate) = sorted_join.or_else(|| plan.sorted_join_plan())
        && candidate.can_open(
            plan,
            ctx,
            steps.iter().any(|s| matches!(s, StreamStep::Limit { .. })),
        )
    {
        candidate.open(plan, ctx)?
    } else {
        build_pipeline_source(
            plan,
            &mut steps,
            runtime_filters,
            grouped.as_ref().map(|g| &g.names),
            rank,
            ctx,
        )?
    };
    Ok((source, steps))
}

/// Side of a join whose emptiness is tested to decide whether the opposite (potentially
/// fallible) side can be skipped without evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JoinEmptySide {
    Left,
    Right,
}

/// Whether a join with 0 left (probe) rows is guaranteed to produce 0 output rows.
#[inline]
pub(in crate::engine) fn empty_left_means_empty_output(join_type: JoinType) -> bool {
    !matches!(
        join_type,
        JoinType::Right | JoinType::Full | JoinType::RightSemi
    )
}

/// Whether a join with 0 right (build) rows is guaranteed to produce 0 output rows.
#[inline]
pub(crate) fn empty_right_means_empty_output(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Cross
            | JoinType::LeftSemi
            | JoinType::Right
            | JoinType::RightSemi
    )
}

/// End of the run of spine nodes starting at `from` that all produce 0 rows when the first one
/// receives 0 rows.
fn empty_run_end(
    rev_nodes: &[&PhysicalPlan],
    rev_set_ops: &[Option<Box<crate::engine::set_op_dedup::SetOpDedup>>],
    from: usize,
) -> usize {
    let run = rev_nodes[from..].iter().zip(&rev_set_ops[from..]);
    from + run
        .take_while(|(node, fused)| {
            fused.is_some()
                || match node {
                    PhysicalPlan::HashJoin { join_type, .. } => {
                        empty_left_means_empty_output(*join_type)
                    }
                    PhysicalPlan::Filter { .. }
                    | PhysicalPlan::Project { .. }
                    | PhysicalPlan::Limit { .. }
                    | PhysicalPlan::Unnest { .. }
                    | PhysicalPlan::Expand { .. }
                    | PhysicalPlan::Window { .. } => true,
                    _ => false,
                }
        })
        .count()
}

/// Left input whose emptiness must be checked before the node's fallible right input may run.
fn left_input_guarding_fallible_right<'a>(
    node: &'a PhysicalPlan,
    ctes: Option<&crate::engine::CteResults>,
) -> Option<&'a PhysicalPlan> {
    let (left, right, join_type) = match node {
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } => (left.as_ref(), right.as_ref(), *join_type),
        PhysicalPlan::Filter { .. } => {
            let spec = crate::engine::subquery_join::NotInSpec::new(node)?;
            (spec.left, spec.right, JoinType::LeftMark)
        }
        _ => return None,
    };
    join_empty_side_needs_error_guard_with_ctes(join_type, JoinEmptySide::Left, right, ctes)
        .then_some(left)
}

/// Returns `true` when `built` is empty for `node` and that empty right side must short-circuit
/// `left` (either because `left` is fallible without a 3VL permission CTE, or because `node` is a
/// keyless join over a pure infallible `left`).
fn empty_build_short_circuits_left(
    node: &PhysicalPlan,
    built: Option<&BuiltJoin>,
    ctes: Option<&crate::engine::CteResults>,
) -> bool {
    let PhysicalPlan::HashJoin {
        left,
        join_type,
        on,
        filter,
        ..
    } = node
    else {
        return false;
    };
    let keyless_infallible_skip = on.is_empty()
        && filter.is_none()
        && empty_right_means_empty_output(*join_type)
        && !plan_may_error_with_ctes(left, ctes)
        && !plan_is_volatile_or_oneshot(left);
    if !keyless_infallible_skip
        && !join_empty_side_needs_error_guard_with_ctes(
            *join_type,
            JoinEmptySide::Right,
            left,
            ctes,
        )
    {
        return false;
    }
    match built {
        Some(BuiltJoin::Full { table, .. }) => table.is_build_empty(),
        Some(BuiltJoin::ElidedExactRf { rf, .. }) => {
            matches!(rf.kind, goose_vector::RuntimeFilterKind::Empty)
        }
        _ => false,
    }
}

/// Centralized SSOT predicate: returns `true` when an empty `empty_side` guarantees 0 output
/// rows, `skipped_plan` may raise an execution error, AND `skipped_plan` does not carry an
/// optimizer-attached 3VL permission `CteRef` guard (which decides `EMPTY/FALSE` vs `UNKNOWN`
/// semantics). A `JoinReductions`-hoisted `Single(one_row, sub)` has no permission guard on its
/// left input and must still short-circuit even if `sub` references a user or outer CTE.
/// Infallible opposite sides keep normal execution to preserve profile trees.
#[inline]
pub(crate) fn join_empty_side_needs_error_guard(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
) -> bool {
    join_empty_side_needs_error_guard_with_ctes(join_type, empty_side, skipped_plan, None)
}

pub(crate) enum ResolvedCteGuard {
    Plan(std::sync::Arc<PhysicalPlan>),
    Known(bool),
}

#[inline]
pub(crate) fn join_empty_side_needs_error_guard_for_fallible_with<F, M>(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
    may_error: bool,
    resolve_cte: &F,
    plan_may_error_fn: &M,
) -> bool
where
    F: Fn(u64) -> Option<ResolvedCteGuard>,
    M: Fn(&PhysicalPlan) -> bool,
{
    let guarantees_empty = match empty_side {
        JoinEmptySide::Left => empty_left_means_empty_output(join_type),
        JoinEmptySide::Right => empty_right_means_empty_output(join_type),
    };
    let allow_infallible_sibling = matches!(join_type, JoinType::Inner | JoinType::Cross);
    guarantees_empty
        && may_error
        && (is_hoisted_one_row_single(skipped_plan)
            || !plan_has_external_permission_cte_guard_with(
                skipped_plan,
                allow_infallible_sibling,
                resolve_cte,
                plan_may_error_fn,
            ))
}

#[inline]
fn join_empty_side_needs_error_guard_with_ctes(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
    ctes: Option<&crate::engine::CteResults>,
) -> bool {
    let resolve_cte = |id: u64| {
        let def = ctes.and_then(|c| c.defs.lock().get(&id).cloned());
        def.map(ResolvedCteGuard::Plan)
    };
    let may_error_fn = |p: &PhysicalPlan| plan_may_error_with_ctes(p, ctes);
    join_empty_side_needs_error_guard_for_fallible_with(
        join_type,
        empty_side,
        skipped_plan,
        may_error_fn(skipped_plan),
        &resolve_cte,
        &may_error_fn,
    )
}

fn plan_may_error_with_ctes(plan: &PhysicalPlan, ctes: Option<&crate::engine::CteResults>) -> bool {
    fn check(
        plan: &PhysicalPlan,
        ctes: Option<&crate::engine::CteResults>,
        visited: &mut std::collections::HashSet<u64>,
    ) -> bool {
        if plan_may_error(plan) {
            return true;
        }
        let Some(ctes) = ctes else {
            return false;
        };
        let mut found = false;
        plan.visit(&mut |node| {
            if found {
                return;
            }
            if let PhysicalPlan::CteRef { id, .. } = node
                && visited.insert(*id)
            {
                let def = ctes.defs.lock().get(id).cloned();
                if let Some(def) = def
                    && check(&def, Some(ctes), visited)
                {
                    found = true;
                }
            }
        });
        found
    }
    check(plan, ctes, &mut std::collections::HashSet::new())
}

/// Returns `true` when `plan` (peeling transparent `Project`/`Limit`/`Exchange` wrappers) is a
/// `JoinReductions`-hoisted scalar join `Single(one_row, sub)`. Unlike a 3VL permission-guarded
/// `Single(CteRef(perm), ...)`, its left input is a literal one-row source with no independent
/// permission semantics, so an empty opposite join side must always short-circuit it.
pub(crate) fn is_hoisted_one_row_single(mut plan: &PhysicalPlan) -> bool {
    fn peel_transparent(mut node: &PhysicalPlan) -> &PhysicalPlan {
        loop {
            match node {
                PhysicalPlan::Project { input, .. }
                | PhysicalPlan::Limit { input, .. }
                | PhysicalPlan::Exchange { input, .. } => node = input,
                _ => return node,
            }
        }
    }
    plan = peel_transparent(plan);
    let PhysicalPlan::HashJoin {
        join_type: JoinType::Single,
        left,
        ..
    } = plan
    else {
        return false;
    };
    matches!(
        peel_transparent(left),
        PhysicalPlan::EmptyRelation {
            produce_one_row: true,
            ..
        }
    ) || matches!(
        peel_transparent(left),
        PhysicalPlan::Values { rows, .. } if rows.len() == 1
    )
}

/// Returns `true` when `plan` contains an optimizer-attached 3VL permission guard referencing a
/// `CteRef` defined outside `plan` (either on the left input of a `JoinType::Single`, on the
/// right/left input of a keyless `LeftSemi`/`RightSemi`, or as a direct `__subquery_*` Boolean
/// guard on a keyless `Cross`/`Inner` join).
///
/// Ordinary user `WITH ... AS MATERIALIZED` CTEs and local `WithCtes` blocks nested inside
/// `plan` return `false`, so an empty outer join side still short-circuits them cleanly.
pub(crate) fn plan_has_external_permission_cte_guard_with<F, M>(
    plan: &PhysicalPlan,
    allow_infallible_sibling: bool,
    resolve_cte: &F,
    plan_may_error_fn: &M,
) -> bool
where
    F: Fn(u64) -> Option<ResolvedCteGuard>,
    M: Fn(&PhysicalPlan) -> bool,
{
    let mut local_ctes = std::collections::HashSet::new();
    let mut visited_ctes = std::collections::HashSet::new();
    plan_has_external_permission_cte_guard_inner(
        plan,
        allow_infallible_sibling,
        &mut local_ctes,
        &mut visited_ctes,
        resolve_cte,
        plan_may_error_fn,
    )
}

#[stacksafe::stacksafe]
fn plan_has_external_permission_cte_ref(
    plan: &PhysicalPlan,
    local_ctes: &mut std::collections::HashSet<u64>,
) -> bool {
    match plan {
        PhysicalPlan::CteRef { id, .. } => {
            !local_ctes.contains(id) && goose_ir::is_permission_cte_id(*id)
        }
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. } => false,
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::HashAgg { input, .. }
        | PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Window { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => {
            plan_has_external_permission_cte_ref(input, local_ctes)
        }
        PhysicalPlan::HashJoin { left, right, .. } | PhysicalPlan::AsofJoin { left, right, .. } => {
            plan_has_external_permission_cte_ref(left, local_ctes)
                || plan_has_external_permission_cte_ref(right, local_ctes)
        }
        PhysicalPlan::Union { inputs, .. } => inputs
            .iter()
            .any(|input| plan_has_external_permission_cte_ref(input, local_ctes)),
        PhysicalPlan::WithCtes { ctes, body } => {
            let mut added = Vec::with_capacity(ctes.len());
            let mut found = false;
            for cte in ctes {
                if plan_has_external_permission_cte_ref(&cte.plan, local_ctes) {
                    found = true;
                    break;
                }
                if local_ctes.insert(cte.id) {
                    added.push(cte.id);
                }
            }
            if !found {
                found = plan_has_external_permission_cte_ref(body, local_ctes);
            }
            for id in added {
                local_ctes.remove(&id);
            }
            found
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            plan_has_external_permission_cte_ref(base, local_ctes)
                || plan_has_external_permission_cte_ref(step, local_ctes)
        }
    }
}

#[stacksafe::stacksafe]
fn plan_has_external_permission_cte_guard_inner<F, M>(
    plan: &PhysicalPlan,
    allow_infallible_sibling: bool,
    local_ctes: &mut std::collections::HashSet<u64>,
    visited_ctes: &mut std::collections::HashSet<u64>,
    resolve_cte: &F,
    plan_may_error_fn: &M,
) -> bool
where
    F: Fn(u64) -> Option<ResolvedCteGuard>,
    M: Fn(&PhysicalPlan) -> bool,
{
    match plan {
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } => {
            // Form 1: top-level keyless `Single(P, sub)` permission-guarded scalar subquery
            // emitted by `guard_tree`, carrying explicit `PERMISSION_CTE_ID_BIT` provenance.
            if *join_type == JoinType::Single
                && on.is_empty()
                && filter.is_none()
                && !plan_may_error(left)
                && plan_has_external_permission_cte_ref(left, local_ctes)
            {
                return true;
            }
            // Form 2: top-level keyless `LeftSemi(sub, P)` (or planner-flipped `RightSemi(P, sub)`)
            // permission-guarded leaf/subquery emitted by `guard_tree`.
            if on.is_empty()
                && filter.is_none()
                && ((*join_type == JoinType::LeftSemi
                    && !plan_may_error(right)
                    && plan_has_external_permission_cte_ref(right, local_ctes))
                    || (*join_type == JoinType::RightSemi
                        && !plan_may_error(left)
                        && plan_has_external_permission_cte_ref(left, local_ctes)))
            {
                return true;
            }
            // Form 2b: `guard_evaluation_with_permission` wraps fallible filters inside `EXISTS` /
            // `NOT EXISTS` / `IN` with keyless `Cross(input, CteRef(P))` (which `FilterIntoJoin`
            // may fold into keyless `Inner { on: [], filter: Some(...) }`), where `P` carries
            // explicit `PERMISSION_CTE_ID_BIT` provenance.
            let is_direct_external_perm_cte = |mut node: &PhysicalPlan| {
                if plan_may_error(node) {
                    return false;
                }
                loop {
                    match node {
                        PhysicalPlan::Project { input, .. }
                        | PhysicalPlan::Limit { input, .. }
                        | PhysicalPlan::Exchange { input, .. }
                        | PhysicalPlan::OrderedProducer { input } => node = input,
                        PhysicalPlan::CteRef { id, .. } => {
                            return !local_ctes.contains(id) && goose_ir::is_permission_cte_id(*id);
                        }
                        _ => return false,
                    }
                }
            };
            if matches!(join_type, JoinType::Cross | JoinType::Inner)
                && on.is_empty()
                && (is_direct_external_perm_cte(left) || is_direct_external_perm_cte(right))
            {
                return true;
            }
            // Form 3:
            // - Only when the enclosing join is `Inner | Cross` (`allow_infallible_sibling`) and
            //   this join is an infallible `Inner | Cross | Semi | Anti` join (e.g. `join_reorder`
            //   placed an infallible base table beside a permission-guarded `Single(P, sub)` or
            //   pushed a permission-guarded `IN`/`EXISTS` `LeftSemi`/`LeftAnti` onto an infallible
            //   table within the same outer `WHERE` conjunction) may an infallible sibling skip the
            //   permission check.
            // - For every other join (including `LeftMark`/`Single` or a join with fallible
            //   predicates, or when nested under an outer semi/anti join), BOTH sides must be
            //   permission-guarded so nested 2-table `IN` / `EXISTS` subqueries remain
            //   short-circuited by an empty outer input.
            let ls = left.schema();
            let rs = right.schema();
            let combined = ls.merge(&rs);
            let join_itself_may_error = *join_type == JoinType::Single
                || on.iter().any(|(l, r)| {
                    !goose_function::expr_is_infallible(l, Some(&ls))
                        || !goose_function::expr_is_infallible(r, Some(&rs))
                })
                || filter
                    .as_ref()
                    .is_some_and(|expr| !goose_function::expr_is_infallible(expr, Some(&combined)));
            let can_exempt_infallible = allow_infallible_sibling
                && matches!(
                    join_type,
                    JoinType::Inner
                        | JoinType::Cross
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti
                        | JoinType::RightSemi
                )
                && !join_itself_may_error;
            if !can_exempt_infallible {
                plan_has_external_permission_cte_guard_inner(
                    left,
                    false,
                    local_ctes,
                    visited_ctes,
                    resolve_cte,
                    plan_may_error_fn,
                ) && plan_has_external_permission_cte_guard_inner(
                    right,
                    false,
                    local_ctes,
                    visited_ctes,
                    resolve_cte,
                    plan_may_error_fn,
                )
            } else {
                let left_fallible = plan_may_error_fn(left);
                let right_fallible = plan_may_error_fn(right);
                (left_fallible || right_fallible)
                    && (!left_fallible
                        || plan_has_external_permission_cte_guard_inner(
                            left,
                            true,
                            local_ctes,
                            visited_ctes,
                            resolve_cte,
                            plan_may_error_fn,
                        ))
                    && (!right_fallible
                        || plan_has_external_permission_cte_guard_inner(
                            right,
                            true,
                            local_ctes,
                            visited_ctes,
                            resolve_cte,
                            plan_may_error_fn,
                        ))
            }
        }
        PhysicalPlan::AsofJoin { left, right, .. } => {
            plan_has_external_permission_cte_guard_inner(
                left,
                false,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            ) && plan_has_external_permission_cte_guard_inner(
                right,
                false,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            )
        }
        PhysicalPlan::CteRef { id, .. } => {
            if local_ctes.contains(id) || !visited_ctes.insert(*id) {
                return false;
            }
            let result = match resolve_cte(*id) {
                Some(ResolvedCteGuard::Known(val)) => val,
                Some(ResolvedCteGuard::Plan(def)) => plan_has_external_permission_cte_guard_inner(
                    &def,
                    false,
                    local_ctes,
                    visited_ctes,
                    resolve_cte,
                    plan_may_error_fn,
                ),
                None => false,
            };
            visited_ctes.remove(id);
            result
        }
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. } => false,
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => plan_has_external_permission_cte_guard_inner(
            input,
            allow_infallible_sibling,
            local_ctes,
            visited_ctes,
            resolve_cte,
            plan_may_error_fn,
        ),
        PhysicalPlan::HashAgg { input, .. }
        | PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Window { input, .. } => plan_has_external_permission_cte_guard_inner(
            input,
            false,
            local_ctes,
            visited_ctes,
            resolve_cte,
            plan_may_error_fn,
        ),
        PhysicalPlan::Union { inputs, .. } => {
            !inputs.is_empty()
                && inputs.iter().all(|input| {
                    plan_has_external_permission_cte_guard_inner(
                        input,
                        false,
                        local_ctes,
                        visited_ctes,
                        resolve_cte,
                        plan_may_error_fn,
                    )
                })
        }
        PhysicalPlan::WithCtes { ctes, body } => {
            let mut added = Vec::with_capacity(ctes.len());
            for cte in ctes {
                if local_ctes.insert(cte.id) {
                    added.push(cte.id);
                }
            }
            let found = plan_has_external_permission_cte_guard_inner(
                body,
                allow_infallible_sibling,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            );
            for id in added {
                local_ctes.remove(&id);
            }
            found
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            plan_has_external_permission_cte_guard_inner(
                base,
                false,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            ) && plan_has_external_permission_cte_guard_inner(
                step,
                false,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            )
        }
    }
}

/// Centralized SSOT short-circuit decision for stream-based join entrypoints.
pub(in crate::engine) fn should_short_circuit_empty_join_side(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
    checked_stream: &mut crate::spill_buffer::BatchStream,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<bool, ExecError> {
    if !join_empty_side_needs_error_guard_with_ctes(
        join_type,
        empty_side,
        skipped_plan,
        ctx.cte_results,
    ) {
        return Ok(false);
    }
    Ok(!checked_stream.has_any_rows(&|| ctx.check_cancelled())?)
}

fn plan_is_statically_empty(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            ..
        } => true,
        PhysicalPlan::Values { rows, .. } => rows.is_empty(),
        PhysicalPlan::Scan { spec } => spec.limit == Some(0),
        _ => false,
    }
}

fn set_op_dedup_needs_empty_probe_guard(
    plan: &PhysicalPlan,
    _catalog: &crate::planner::cardinality::Catalog,
) -> bool {
    let PhysicalPlan::HashAgg { input, .. } = plan else {
        return false;
    };
    let PhysicalPlan::HashJoin {
        right, join_type, ..
    } = input.as_ref()
    else {
        return false;
    };
    join_empty_side_needs_error_guard(*join_type, JoinEmptySide::Left, right)
}

fn scan_is_statically_non_empty(
    plan: &PhysicalPlan,
    catalog: &crate::planner::cardinality::Catalog,
) -> bool {
    match plan {
        PhysicalPlan::Values { rows, .. } => !rows.is_empty(),
        PhysicalPlan::EmptyRelation {
            produce_one_row: true,
            ..
        } => true,
        PhysicalPlan::Scan { spec } => {
            spec.filters.is_empty()
                && spec.key_sets.is_empty()
                && spec.limit != Some(0)
                && catalog.get(&spec.table_name).is_some_and(|src| {
                    matches!(
                        src.estimated_row_count(),
                        Some(goose_ir::stats::Estimate::Exact { value, .. }) if value > 0
                    )
                })
        }
        _ => false,
    }
}

#[stacksafe::stacksafe]
pub(crate) fn plan_is_volatile_or_oneshot(plan: &PhysicalPlan) -> bool {
    let is_non_det = |e: &goose_ir::Expr| !e.is_deterministic();
    match plan {
        PhysicalPlan::ExchangeSource { .. } => true,
        PhysicalPlan::Scan { spec } => spec.filters.iter().any(is_non_det),
        PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::CteRef { .. } => false,
        PhysicalPlan::Filter { input, predicate } => {
            is_non_det(predicate) || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Project { input, exprs, .. } => {
            exprs.iter().any(is_non_det) || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            on,
            filter,
            ..
        } => {
            on.iter().any(|(l, r)| is_non_det(l) || is_non_det(r))
                || filter.as_ref().is_some_and(is_non_det)
                || plan_is_volatile_or_oneshot(left)
                || plan_is_volatile_or_oneshot(right)
        }
        PhysicalPlan::AsofJoin {
            left,
            right,
            on,
            left_time,
            right_time,
            ..
        } => {
            on.iter().any(|(l, r)| is_non_det(l) || is_non_det(r))
                || is_non_det(left_time)
                || is_non_det(right_time)
                || plan_is_volatile_or_oneshot(left)
                || plan_is_volatile_or_oneshot(right)
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            group_exprs.iter().any(is_non_det)
                || aggr_exprs.iter().any(is_non_det)
                || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => plan_is_volatile_or_oneshot(input),
        PhysicalPlan::Sort { input, exprs } | PhysicalPlan::TopN { input, exprs, .. } => {
            exprs.iter().any(|s| is_non_det(&s.expr)) || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Expand {
            input, projections, ..
        } => {
            projections.iter().any(|r| r.iter().any(is_non_det))
                || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => {
            exprs.iter().any(is_non_det)
                || outer_on.as_ref().is_some_and(is_non_det)
                || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            ..
        } => {
            window_exprs.iter().any(|w| {
                w.args.iter().any(is_non_det)
                    || w.partition_by.iter().any(is_non_det)
                    || w.order_by.iter().any(|s| is_non_det(&s.expr))
            }) || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Union { inputs, .. } => inputs.iter().any(plan_is_volatile_or_oneshot),
        PhysicalPlan::WithCtes { ctes, body } => {
            ctes.iter().any(|c| plan_is_volatile_or_oneshot(&c.plan))
                || plan_is_volatile_or_oneshot(body)
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            plan_is_volatile_or_oneshot(base) || plan_is_volatile_or_oneshot(step)
        }
    }
}

#[stacksafe::stacksafe]
pub(crate) fn plan_may_error(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan { spec } => {
            let schema = &spec.schema;
            spec.filters
                .iter()
                .any(|expr| !goose_function::expr_is_infallible(expr, Some(schema)))
        }
        PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::CteRef { .. }
        | PhysicalPlan::ExchangeSource { .. } => false,
        PhysicalPlan::Filter { input, predicate } => {
            let schema = input.schema();
            !goose_function::expr_is_infallible(predicate, Some(&schema)) || plan_may_error(input)
        }
        PhysicalPlan::Project { input, exprs, .. } => {
            let schema = input.schema();
            exprs
                .iter()
                .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
                || plan_may_error(input)
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } => {
            if *join_type == JoinType::Single {
                return true;
            }
            let ls = left.schema();
            let rs = right.schema();
            let combined = ls.merge(&rs);
            on.iter().any(|(l, r)| {
                !goose_function::expr_is_infallible(l, Some(&ls))
                    || !goose_function::expr_is_infallible(r, Some(&rs))
            }) || filter
                .as_ref()
                .is_some_and(|expr| !goose_function::expr_is_infallible(expr, Some(&combined)))
                || plan_may_error(left)
                || plan_may_error(right)
        }
        PhysicalPlan::AsofJoin {
            left,
            right,
            on,
            left_time,
            right_time,
            ..
        } => {
            let ls = left.schema();
            let rs = right.schema();
            on.iter().any(|(l, r)| {
                !goose_function::expr_is_infallible(l, Some(&ls))
                    || !goose_function::expr_is_infallible(r, Some(&rs))
            }) || !goose_function::expr_is_infallible(left_time, Some(&ls))
                || !goose_function::expr_is_infallible(right_time, Some(&rs))
                || plan_may_error(left)
                || plan_may_error(right)
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            let schema = input.schema();
            group_exprs
                .iter()
                .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
                || aggr_exprs
                    .iter()
                    .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
                || plan_may_error(input)
        }
        PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => plan_may_error(input),
        PhysicalPlan::Sort { input, exprs } | PhysicalPlan::TopN { input, exprs, .. } => {
            let schema = input.schema();
            exprs
                .iter()
                .any(|s| !goose_function::expr_is_infallible(&s.expr, Some(&schema)))
                || plan_may_error(input)
        }
        PhysicalPlan::Expand {
            input, projections, ..
        } => {
            let schema = input.schema();
            projections.iter().any(|row| {
                row.iter()
                    .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
            }) || plan_may_error(input)
        }
        PhysicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => {
            let schema = input.schema();
            exprs
                .iter()
                .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
                || outer_on.is_some()
                || plan_may_error(input)
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            ..
        } => {
            let schema = input.schema();
            window_exprs.iter().any(|w| {
                w.args
                    .iter()
                    .any(|e| !goose_function::expr_is_infallible(e, Some(&schema)))
                    || w.partition_by
                        .iter()
                        .any(|e| !goose_function::expr_is_infallible(e, Some(&schema)))
                    || w.order_by
                        .iter()
                        .any(|s| !goose_function::expr_is_infallible(&s.expr, Some(&schema)))
            }) || plan_may_error(input)
        }
        PhysicalPlan::Union { inputs, .. } => inputs.iter().any(plan_may_error),
        PhysicalPlan::WithCtes { ctes, body } => {
            ctes.iter().any(|c| plan_may_error(&c.plan)) || plan_may_error(body)
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            plan_may_error(base) || plan_may_error(step)
        }
    }
}

/// Clears `ordered_input` on any `StreamStep::Limit` positioned above an unordered parallel join
/// step (`HashJoinProbe` or `CandidateJoin`), preventing `stage.rs` from locking the pipeline to
/// `drivers = 1` when multi-core gating kept a parallel join probe.
fn clear_ordered_limit_after_unordered_join(steps: &mut [StreamStep]) {
    let mut saw_unordered_join = false;
    for step in steps {
        match step {
            StreamStep::HashJoinProbe { .. } | StreamStep::CandidateJoin(_) => {
                saw_unordered_join = true;
            }
            StreamStep::Limit { ordered_input, .. } if saw_unordered_join => {
                *ordered_input = false;
            }
            _ => {}
        }
    }
}

fn is_unfiltered_scan_side(mut plan: &PhysicalPlan) -> bool {
    loop {
        match plan {
            PhysicalPlan::Scan { spec } => {
                return spec.filters.is_empty() && spec.key_sets.is_empty() && spec.limit.is_none();
            }
            PhysicalPlan::ExchangeSource {
                has_filter_or_reduction,
                ..
            } => return !*has_filter_or_reduction,
            PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::Exchange { input, .. } => plan = input,
            _ => return false,
        }
    }
}

pub fn enclosing_join_may_filter(node: &PhysicalPlan) -> bool {
    let PhysicalPlan::HashJoin {
        right,
        join_type,
        filter,
        ..
    } = node
    else {
        return false;
    };
    if *join_type == JoinType::Left {
        return false;
    }
    *join_type != JoinType::Inner || filter.is_some() || !is_unfiltered_scan_side(right)
}
