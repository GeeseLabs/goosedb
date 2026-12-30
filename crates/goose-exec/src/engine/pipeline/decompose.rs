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

mod assemble;
mod empty_guard;
mod plan_props;
mod prefix_guards;

use std::sync::Arc;

use goose_ir::JoinType;
use goose_vector::RuntimeFilter;

use self::assemble::PipelineSpine;
use self::assemble::assemble_pipeline;
pub use self::assemble::enclosing_join_may_filter;
pub(crate) use self::empty_guard::JoinEmptySide;
pub(crate) use self::empty_guard::ResolvedCteGuard;
use self::empty_guard::empty_build_short_circuits_left;
pub(crate) use self::empty_guard::empty_left_means_empty_output;
pub(crate) use self::empty_guard::empty_right_means_empty_output;
pub(crate) use self::empty_guard::join_empty_side_needs_error_guard_for_fallible_with;
use self::empty_guard::left_input_guarding_fallible_right;
pub(crate) use self::empty_guard::plan_has_external_permission_cte_guard_with;
pub(crate) use self::empty_guard::should_short_circuit_empty_join_side;
pub(crate) use self::plan_props::plan_is_volatile_or_oneshot;
pub(crate) use self::plan_props::plan_may_error;
use self::plan_props::set_op_dedup_needs_empty_probe_guard;
use self::prefix_guards::DeferredBuildCtx;
use self::prefix_guards::SpineGuardState;
use crate::config::FastPath;
use crate::engine::ExecutionContext;
use crate::engine::pipeline::Rank;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::engine::pipeline::join_build::build_one_join;
use crate::engine::pipeline::join_filters::sibling_filters;
use crate::engine::pipeline::plan_is_simple_single_stage;
use crate::engine::pipeline::scheduling::run_driver_tasks;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::operators::hash_join::RF_MAX_SELECTIVITY;
use crate::planner::LeftBuild;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality::plan_base_rows;
use crate::planner::filter_lineage;

pub fn decompose_pipeline<'plan>(
    plan: &'plan PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    runtime_filters: Vec<RuntimeFilter>,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    decompose_for_sink(plan, ctx, runtime_filters, None, false)
}

pub(crate) fn keep_keys_for_preceding(
    nodes: &[&PhysicalPlan],
    rev_idx: usize,
    ctx: &ExecutionContext<'_>,
) -> bool {
    rev_idx > 0
        && filter_lineage::preceding_build_key(nodes[rev_idx - 1], nodes[rev_idx], ctx.catalog)
            .is_some()
}

#[stacksafe::stacksafe]
pub(crate) fn decompose_for_sink<'plan>(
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

    let mut guards = SpineGuardState::default();
    if preserved_build.is_none()
        && let Some(early) = guards.evaluate_initial_guards(
            plan,
            &mut rev_nodes,
            &mut rev_set_ops,
            &runtime_filters,
            ctx,
        )?
    {
        return Ok((early, vec![]));
    }

    let has_join = rev_nodes
        .iter()
        .any(|node| matches!(node, PhysicalPlan::HashJoin { .. }));
    let mut grouped = (guards.pre_materialized_source.is_none()
        && (has_join || !runtime_filters.is_empty()))
    .then(|| filter_lineage::grouped_columns(plan, ctx.catalog))
    .flatten();
    let (mut scan_proj_schema, mut scan_table_source) = if guards.pre_materialized_source.is_some()
    {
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
    if preserved_build.is_none()
        && let Some(early) = guards.evaluate_upper_builds_and_deferred_guards(
            DeferredBuildCtx {
                leaf: plan,
                rev_nodes: &mut rev_nodes,
                rev_set_ops: &mut rev_set_ops,
                built_joins: &mut built_joins,
                join_specs: &mut join_specs,
                grouped: &mut grouped,
                scan_proj_schema: &mut scan_proj_schema,
                scan_table_source: &mut scan_table_source,
            },
            &runtime_filters,
            ctx,
        )?
    {
        return Ok((early, vec![]));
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
                    !keep_keys_for_preceding(&rev_nodes, spec.rev_idx, ctx),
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
            !keep_keys_for_preceding(&rev_nodes, spec.rev_idx, ctx),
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
            materialized: guards.pre_materialized_source.take(),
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
    guards.restore_cte_profiles(&mut source, &mut steps);
    Ok((source, steps))
}
