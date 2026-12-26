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
use super::join_build::GraceProbeInput;
use super::join_build::attach_built_join;
use super::join_build::build_one_join;
use super::join_build::execute_grace_join_step;
use super::join_build::full_join_step;
use super::join_filters::detect_disjunctive_left_semi_filter;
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
use crate::planner::cardinality::plan_base_rows;
use crate::planner::filter_lineage;

pub fn decompose_pipeline<'plan>(
    plan: &'plan PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    runtime_filters: Vec<RuntimeFilter>,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    decompose_for_sink(plan, ctx, runtime_filters, None, false)
}

// Keep the spillable sweep for builds without a reliable in-memory bound.
fn use_external_sweep(plan: &PhysicalPlan, ctx: &ExecutionContext<'_>) -> bool {
    if plan.ie_join_plan().is_none() {
        return false;
    }
    if plan.range_spec().is_none() {
        return true;
    }
    let Some(pool) = ctx
        .memory_pool
        .as_ref()
        .filter(|p| p.is_bounded() && ctx.spill_runtime.is_some())
    else {
        return false;
    };
    let PhysicalPlan::HashJoin { right, .. } = plan else {
        unreachable!()
    };
    let schema = right.schema_ref();
    // Allow one input copy during compaction and leave half the pool for the probe.
    let width = schema
        .nominal_row_bytes()
        .saturating_add(size_of::<[u32; 2]>());
    !plan_is_simple_single_stage(right)
        || schema
            .fields
            .iter()
            .any(|f| f.data_type.is_variable_width())
        || plan_base_rows(right, ctx.catalog).is_none_or(|rows| {
            rows.saturating_mul(width as u64) > (pool.available_bytes() / 4) as u64
        })
}

pub(super) fn decompose_for_sink<'plan>(
    plan: &'plan PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    mut runtime_filters: Vec<RuntimeFilter>,
    rank: Option<Rank<'_>>,
    table_sink: bool,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    let mut plan = plan;
    let mut rev_nodes: Vec<&PhysicalPlan> = Vec::new();
    let mut rev_set_ops: Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>> = Vec::new();
    let mut preserved_build = None;
    let mut crossed_mark = false;
    let mut copartitioned_plan = None;
    loop {
        // A reversed semi join materializes its own probe side. Keep incoming
        // scan filters on the ordinary pipeline, including mandatory elisions.
        if runtime_filters.is_empty()
            && !crossed_mark
            && !ctx.require_merge_join_order
            && plan.ie_join_plan().is_none()
            && let PhysicalPlan::HashJoin {
                build_side: crate::planner::BuildSide::Left(build),
                join_type,
                ..
            } = plan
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
                let downstream_needs_order = rev_nodes
                    .iter()
                    .any(|n| matches!(n, PhysicalPlan::Limit { .. }))
                    && plan.merge_join_delivered_ordering().is_some();
                if runtime_filters.is_empty()
                    && !crossed_mark
                    && (use_external_sweep(plan, ctx)
                        || super::source::should_use_merge_join(plan, ctx, downstream_needs_order))
                {
                    break;
                }
                if runtime_filters.is_empty()
                    && rank.is_none()
                    && !crossed_mark
                    && !rev_nodes
                        .iter()
                        .any(|n| matches!(n, PhysicalPlan::HashJoin { .. }))
                    && let Some(prepared) = ctx
                        .config
                        .fast_paths
                        .try_attempt(FastPath::CopartitionAggJoin, || {
                            super::copartitioned_join::prepare_copartitioned_agg_join(plan, ctx)
                        })?
                {
                    copartitioned_plan = Some(prepared);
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
    let has_join = rev_nodes
        .iter()
        .any(|node| matches!(node, PhysicalPlan::HashJoin { .. }));
    let grouped = (has_join || !runtime_filters.is_empty())
        .then(|| filter_lineage::grouped_columns(plan, ctx.catalog))
        .flatten();
    let (scan_proj_schema, scan_table_source) = match plan {
        PhysicalPlan::Scan { spec } => (
            Some(spec.projected_schema()),
            ctx.catalog.get(&spec.table_name),
        ),
        PhysicalPlan::Union { schema, .. } => (Some(schema.clone()), None),
        _ if grouped.is_some() => (Some(plan.schema()), None),
        _ => (None, None),
    };
    let join_specs = if has_join {
        filter_lineage::keys(plan, &rev_nodes, grouped.as_ref())
    } else {
        Vec::new()
    };

    let mut built_joins: Vec<Option<BuiltJoin>> = (0..rev_nodes.len()).map(|_| None).collect();
    let build_morsel_size = ctx.config.morsel_size as u64;
    let mut small_joins: Vec<&filter_lineage::JoinFilterSpec> = Vec::new();
    let mut large_joins: Vec<&filter_lineage::JoinFilterSpec> = Vec::new();
    for spec in &join_specs {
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
    let keep_keys_for_preceding = |rev_idx: usize| {
        rev_idx > 0
            && filter_lineage::preceding_build_key(
                rev_nodes[rev_idx - 1],
                rev_nodes[rev_idx],
                ctx.catalog,
            )
            .is_some()
    };
    if !small_joins.is_empty() {
        let built = run_driver_tasks(
            small_joins.len(),
            "Missing parallel join build outcome",
            |j| {
                let spec = small_joins[j];
                let filters = sibling_filters(
                    &rev_nodes,
                    &[],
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
                    !keep_keys_for_preceding(spec.rev_idx),
                    ctx,
                )
            },
        )?;
        for (spec, join) in small_joins.iter().zip(built) {
            built_joins[spec.rev_idx] = Some(join);
        }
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
            !keep_keys_for_preceding(spec.rev_idx),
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

    // If any join in the spine overflowed into Grace Hash Join, execute the highest spilled join
    // via 16-way radix partitioning (releasing all other join hash tables first) and continue the
    // remaining upper pipeline steps from its materialized output.
    if let Some(spill_idx) = built_joins
        .iter()
        .rposition(|j| matches!(j, Some(BuiltJoin::GraceSpilled(_))))
    {
        let Some(BuiltJoin::GraceSpilled(spilled)) = built_joins[spill_idx].take() else {
            unreachable!()
        };
        let mut tail_joins = built_joins.split_off(spill_idx + 1);
        drop(built_joins);
        // The grace step re-executes the spilled join's whole probe subtree, so release
        // fused set operations built for nodes inside it before that subtree runs.
        rev_set_ops[..=spill_idx].fill_with(|| None);
        // A small dimension can still filter the probe before it reaches disk.
        // Reuse the same build at probe time so its filter and joined rows refer
        // to the same evaluation, even for a one-shot build input.
        let mut budget = ctx
            .memory_pool
            .as_ref()
            .map_or(0, |p| p.available_bytes() / 8);
        let mut must_retain = preceding_rf_used[spill_idx];
        for (tail_offset, join) in tail_joins.iter_mut().enumerate() {
            let rev_idx = spill_idx + 1 + tail_offset;
            if let Some(BuiltJoin::Full { table, filters, .. }) = join {
                let bytes = table.pool_charge();
                // Retain any upper build whose membership filter pruned a retained
                // (or spilled) lower join, propagating through multi-hop chains so
                // the exact same build checks the final join even for volatile or
                // one-shot inputs.
                if must_retain || (!filters.is_empty() && bytes <= budget) {
                    budget = budget.saturating_sub(bytes);
                    runtime_filters.append(filters);
                    must_retain = preceding_rf_used[rev_idx];
                    continue;
                }
            }
            must_retain = false;
            *join = None;
        }
        let PhysicalPlan::HashJoin { left, .. } = rev_nodes[spill_idx] else {
            unreachable!()
        };
        let mut source = execute_grace_join_step(
            rev_nodes[spill_idx],
            GraceProbeInput::Plan(left, runtime_filters),
            spilled,
            ctx,
        )?;
        let mut tail_steps = Vec::new();
        for (offset, (node, retained)) in rev_nodes[spill_idx + 1..]
            .iter()
            .zip(tail_joins)
            .enumerate()
        {
            if let Some(fused) = rev_set_ops[spill_idx + 1 + offset].take() {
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

    let semi_filter = if preserved_build.is_none() {
        detect_disjunctive_left_semi_filter(plan, &rev_nodes, &built_joins)
    } else {
        None
    };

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
            PhysicalPlan::HashJoin {
                join_type,
                schema,
                output_projection,
                ..
            } => match built_joins[rev_idx].take().expect("Missing HashJoinTable") {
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
                    let left_indices = output_projection.as_ref().map(|(l, _)| l.clone());
                    steps.push(StreamStep::ElidedJoinProject {
                        _filter_charge: charge,
                        left_indices,
                        output_schema: Arc::new(schema.clone()),
                        metrics,
                        name: format!("HashJoinExec ({join_type}, elided-exact-rf)"),
                        right_profile,
                    });
                }
                BuiltJoin::GraceSpilled(_) => unreachable!(),
            },
            _ => unreachable!(),
        }
    }

    if let Some(prepared) = copartitioned_plan {
        clear_ordered_limit_after_unordered_join(&mut steps);
        let source = super::copartitioned_join::build_copartitioned_agg_join(prepared, ctx)?;
        return Ok((source, steps));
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
    // A table sink consumes the sort exactly once, including through projections.
    if table_sink && matches!(plan, PhysicalPlan::Sort { .. }) && runtime_filters.is_empty() {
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
    let source = build_pipeline_source(
        plan,
        &mut steps,
        runtime_filters,
        grouped.as_ref().map(|g| &g.names),
        rank,
        semi_filter,
        ctx,
    )?;
    Ok((source, steps))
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
