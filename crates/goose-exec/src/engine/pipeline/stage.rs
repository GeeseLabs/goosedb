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

//! Run a decomposed pipeline within one stage: choose drivers, run the source, and
//! seal or collect the sink output.

use std::sync::Arc;

use fastant::Instant;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::config::FastPath;
use crate::config::FastPathSwitches;
use crate::engine::ExecutionContext;
use crate::engine::grouping::partial::PartialSink;
use crate::engine::pipeline::CrossJoinFanout;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::driver_source::DriverSourcePlan;
use crate::engine::pipeline::driver_source::emit_after_drivers;
use crate::engine::pipeline::driver_source::emit_unmatched_right_rows;
use crate::engine::pipeline::driver_source::prepare_driver_source;
use crate::engine::pipeline::driver_source::run_exchange_stream_source;
use crate::engine::pipeline::run_pipeline_with_filters;
use crate::engine::pipeline::scheduling::run_sink_driver_tasks_quanta;
use crate::engine::pipeline::sink::build_driver_sink;
use crate::engine::pipeline::sink::collect_global_sink_result;
use crate::engine::pipeline::sink::needs_ordered_numbering;
use crate::engine::pipeline::table_scan::TableScanRunOptions;
use crate::engine::pipeline::table_scan::TableSourceSpec;
use crate::engine::pipeline::table_scan::run_table_source;
use crate::engine::steps::DriverSink;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::apply_steps_and_feed;
use crate::engine::steps::apply_steps_and_feed_with_fanout;
use crate::engine::steps::pipeline_limit_exhausted;
use crate::engine::steps::step_profile_node;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::operators::hash_join::JoinProbeScratch;
use crate::planner::filter_lineage;

pub fn run_decomposed_pipeline(
    source: PipelineSource,
    steps: Vec<StreamStep>,
    ordered: bool,
    sink_kind: PipelineSinkKind,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineResult, ExecError> {
    let _stage = ctx
        .worker_shard
        .is_none()
        .then(|| ctx.config.scan_byte_budget.enter_stage());
    run_decomposed_pipeline_in_stage(source, steps, ordered, sink_kind, ctx)
}

// A downstream build or blocking sink can keep memory across partitions. Finish the join
// before admitting that state, so even a serial Grace retry has its full working budget.
pub(crate) fn seal_pipeline_output<'plan>(
    source: PipelineSource<'plan>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'plan>, ExecError> {
    let schema = match &source {
        PipelineSource::Grace { source, .. } => &source.output_schema,
        PipelineSource::Union(_, schema, ..) => schema,
        _ => return Ok(source),
    };
    if ctx
        .memory_pool
        .as_ref()
        .is_none_or(|pool| !pool.is_bounded())
    {
        return Ok(source);
    }
    let schema = schema.as_ref().clone();
    let run = run_decomposed_pipeline_in_stage(
        source,
        vec![],
        false,
        PipelineSinkKind::SpillBoundary,
        ctx,
    )?;
    let GlobalSinkResult::Batches(batches) = run.sink_result else {
        unreachable!()
    };
    Ok(PipelineSource::replay(batches, schema, run.profile))
}

/// Enables early probe termination for the first `RightSemi` join in `steps` when
/// the source and every preceding step are strictly infallible and non-build-emitting.
/// Once every matchable build row has been marked, no further probe row can affect
/// the output or raise an error from the checked SQL filters and pipeline expressions
/// (matching `LIMIT` early-stop semantics for unread source records).
fn enable_right_semi_early_stop(
    source: &PipelineSource<'_>,
    steps: &mut [StreamStep],
    fast_paths: &FastPathSwitches,
) {
    let mut cur_schema: &goose_ir::Schema = match source {
        PipelineSource::Table {
            infallible_filters: true,
            output_schema,
            ..
        } => output_schema.as_ref(),
        PipelineSource::Materialized { schema, .. } => schema,
        _ => return,
    };
    let mut target_idx = None;
    for (idx, step) in steps.iter().enumerate() {
        match step {
            StreamStep::RuntimeFilter { .. } => {}
            StreamStep::ElidedJoinProject { output_schema, .. } => {
                cur_schema = output_schema.as_ref();
            }
            StreamStep::Filter { op, .. } => {
                if !goose_function::expr_is_infallible(&op.predicate, Some(cur_schema)) {
                    return;
                }
            }
            StreamStep::Project { op, .. } => {
                if !op
                    .exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(cur_schema)))
                {
                    return;
                }
                cur_schema = op.output_schema.as_ref();
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter,
                probe_schema,
                output_schema,
                ..
            } => {
                if residual_filter.is_some()
                    || !probe_keys
                        .iter()
                        .all(|e| goose_function::expr_is_infallible(e, Some(probe_schema)))
                {
                    return;
                }
                if table.join_type == goose_ir::JoinType::RightSemi {
                    target_idx = Some(idx);
                    break;
                }
                if crate::operators::hash_join::emits_build_after_probe(table.join_type) {
                    return;
                }
                cur_schema = output_schema.as_ref();
            }
            _ => return,
        }
    }
    if let Some(idx) = target_idx
        && let StreamStep::HashJoinProbe { early_stop, .. } = &mut steps[idx]
        && fast_paths.select(FastPath::JoinRightSemiEarlyStop)
    {
        *early_stop = true;
    }
}

/// Returns `true` when `sink_kind` can release its resident state between `Union`
/// branches or before a serial `Grace` retry.
fn sink_can_flush_memory(sink_kind: &PipelineSinkKind<'_>, ctx: &ExecutionContext<'_>) -> bool {
    sink_kind.can_flush_memory()
        || (ctx.spill_runtime.is_some()
            && matches!(
                sink_kind.target(),
                PipelineSinkKind::SpillBoundary | PipelineSinkKind::Sort(..)
            ))
}

fn flush_driver_sink(
    sink: &mut DriverSink<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    match sink {
        DriverSink::HashAggStreamingPartial(agg) => agg.flush_groups(ctx),
        DriverSink::HashAgg(agg) => agg.flush_memory(&|| ctx.check_cancelled()),
        DriverSink::SpillableSort(_, state, _) => {
            let mut sort = state.lock();
            sort.check_spill_error()?;
            sort.flush_buffered_to_disk_with(ctx.effective_cancelled(), ctx.parent_cancelled)
        }
        DriverSink::Collect(buffer) => buffer.flush_boundary_to_disk(),
        _ => Ok(()),
    }
}

/// Seals a multi-branch `Union` only when its downstream sink cannot release state
/// between branches and may crowd a constrained pool. Streaming, spillable-flushable
/// (`HashAgg`, `Sort`), and comfortably fitting bounded `TopN` sinks stream directly.
fn union_sink_needs_seal(
    inputs: &[crate::planner::PhysicalPlan],
    sink_kind: &PipelineSinkKind<'_>,
    ordered: bool,
    ctx: &ExecutionContext<'_>,
) -> bool {
    if inputs.len() <= 1 || ctx.spill_runtime.is_none() {
        return false;
    }
    let Some(pool) = ctx
        .memory_pool
        .as_ref()
        .filter(|pool| pool.is_constrained())
    else {
        return false;
    };
    match sink_kind.target() {
        PipelineSinkKind::Pull(_)
        | PipelineSinkKind::Stream(_)
        | PipelineSinkKind::GracePartition(_)
        | PipelineSinkKind::SpillBoundary
        | PipelineSinkKind::HashAggStreamingPartial(..)
        | PipelineSinkKind::HashAgg { spill: Some(_), .. }
        | PipelineSinkKind::Sort(..) => false,
        PipelineSinkKind::TopN(fetch, schema, programs, ..) => {
            let drivers =
                if ordered || matches!(sink_kind, PipelineSinkKind::Branch { ordered: true, .. }) {
                    1
                } else {
                    ctx.config.num_drivers.max(1)
                };
            let per_row =
                crate::operators::sort::heap_candidate_bytes(schema.len(), programs.exprs.len())
                    .saturating_add(schema.nominal_row_bytes());
            let est_bytes = (*fetch as u64)
                .saturating_mul(per_row as u64)
                .saturating_mul(drivers as u64);
            !pool.has_headroom_for(est_bytes)
        }
        _ => true,
    }
}

pub(crate) fn run_decomposed_pipeline_in_stage(
    mut source: PipelineSource,
    mut steps: Vec<StreamStep>,
    ordered: bool,
    mut sink_kind: PipelineSinkKind,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineResult, ExecError> {
    let bounded = ctx
        .memory_pool
        .as_ref()
        .is_some_and(|pool| pool.is_bounded());
    if bounded {
        match (&source, &sink_kind) {
            (
                PipelineSource::Grace { .. } | PipelineSource::Union(..),
                PipelineSinkKind::Collect,
            ) => {
                sink_kind = PipelineSinkKind::SpillBoundary;
            }
            (
                PipelineSource::Grace { .. },
                PipelineSinkKind::Pull(_)
                | PipelineSinkKind::GracePartition(_)
                | PipelineSinkKind::SpillBoundary
                | PipelineSinkKind::HashAggStreamingPartial(..)
                | PipelineSinkKind::HashAgg { spill: Some(_), .. },
            ) => {}
            (PipelineSource::Grace { .. }, _) => source = seal_pipeline_output(source, ctx)?,
            (PipelineSource::Union(inputs, ..), _)
                if union_sink_needs_seal(inputs, &sink_kind, ordered, ctx) =>
            {
                source = seal_pipeline_output(source, ctx)?;
            }
            _ => {}
        }
    }
    crate::engine::variant_projection::apply(&mut source, &mut steps, &mut sink_kind);
    enable_right_semi_early_stop(&source, &mut steps, &ctx.config.fast_paths);
    let stage_host = ctx.host();
    let num_drivers = if matches!(sink_kind, PipelineSinkKind::Branch { ordered: true, .. })
        || needs_ordered_numbering(&steps, &sink_kind)
    {
        1
    } else {
        ctx.config.num_drivers.max(1)
    };
    // Leave half the pool for scans, row groups and the merge cursor.
    let num_drivers = match (sink_kind.target(), &ctx.memory_pool) {
        (
            PipelineSinkKind::TableSink {
                runtime,
                spec,
                shared_writer: None,
                ..
            },
            Some(pool),
        ) if pool.is_bounded() => runtime
            .upload_buffer_bytes(spec)
            .map_or(num_drivers, |bytes| {
                num_drivers.min((pool.limit_bytes() / 2 / bytes.max(1)).max(1))
            }),
        _ => num_drivers,
    };
    let has_limit = steps.iter().any(|s| matches!(s, StreamStep::Limit { .. }));
    // LIMIT/OFFSET consumes sorted batches in order even when its downstream
    // aggregate or join does not itself require ordered input.
    let ordered = ordered
        || steps.iter().any(|s| {
            matches!(
                s,
                StreamStep::Limit {
                    ordered_input: true,
                    ..
                }
            )
        });
    let split_cross = matches!(
        &source,
        PipelineSource::Table { .. } | PipelineSource::Materialized { .. }
    ) && CrossJoinFanout::enabled(&sink_kind, &steps, ordered, num_drivers, ctx);
    crate::primitives::tile::TileCompiler::install(
        &source,
        &mut steps,
        stage_host.as_ref(),
        ctx.config.max_fused_steps,
        split_cross,
    );
    let (driver_plan, source_metrics, preserved_source_metrics, mut source_profile) =
        prepare_driver_source(source)?;

    let mut sinks = match driver_plan {
        DriverSourcePlan::Union(inputs, schema, filters, id) => {
            let mut union = ctx.clone();
            union.position = union.position.zip(id).map(|(mut position, id)| {
                position.id = id;
                position
            });
            let ctx = &union;
            ctx.register_operator(&source_metrics);
            let drivers = if ordered { 1 } else { num_drivers };
            // Child pipelines reuse the same downstream driver states. Empty
            // branches require no extra hash tables, sort buffers or sink writers.
            let slots: Vec<_> = (0..drivers).map(|_| Mutex::new(None)).collect();
            let done = || sink_kind.branch_done() || pipeline_limit_exhausted(&steps);
            let can_flush = bounded && sink_can_flush_memory(&sink_kind, ctx);
            let flush = || {
                if let PipelineSinkKind::Branch { flush, .. } = &sink_kind {
                    return flush();
                }
                for slot in &slots {
                    if let Some((sink, _)) = slot.lock().as_mut() {
                        flush_driver_sink(sink, ctx)?;
                    }
                }
                Ok(())
            };
            let stride = (drivers / inputs.len().max(1)).max(1);
            let push_for_branch =
                |branch_idx: usize,
                 driver: usize,
                 mut batch: RowVector,
                 donor: Option<&mut MemoryReservation>| {
                    let preferred = (driver + branch_idx * stride) % drivers;
                    let mut acquired = slots[preferred].try_lock().map(|g| (preferred, g));
                    if acquired.is_none() {
                        for offset in 1..drivers {
                            let idx = (preferred + offset) % drivers;
                            if let Some(g) = slots[idx].try_lock() {
                                acquired = Some((idx, g));
                                break;
                            }
                        }
                    }
                    let (slot_idx, mut slot) =
                        acquired.unwrap_or_else(|| (preferred, slots[preferred].lock()));
                    if slot.is_none() {
                        *slot = Some((
                            build_driver_sink(&sink_kind, slot_idx, drivers, ctx, &source_metrics)?,
                            steps
                                .iter()
                                .map(|_| JoinProbeScratch::default())
                                .collect::<Vec<_>>(),
                        ));
                    }
                    let (sink, scratches) = slot.as_mut().expect("initialized union driver");
                    batch.schema = schema.clone();
                    source_metrics.add_rows_out(batch.active_rows() as u64);
                    source_metrics.add_batches_out(1);
                    if steps.is_empty() {
                        return crate::engine::steps::feed_sink(sink, batch, donor, ctx);
                    }
                    apply_steps_and_feed(batch, &steps, scratches, sink, ctx)
                };
            let parallel_sink_ok = !has_limit
                && !crate::engine::pipeline::union::tight_branch_budget(ctx)
                && !matches!(
                    sink_kind.target(),
                    PipelineSinkKind::Pull(_)
                        | PipelineSinkKind::GracePull(_)
                        | PipelineSinkKind::Stream(_)
                        | PipelineSinkKind::HashAggStreamingPartial(
                            _,
                            PartialSink::Pull(_) | PartialSink::Shuffle(_),
                            _
                        )
                );
            let parallel_schedule = if parallel_sink_ok {
                crate::engine::pipeline::union::plan_union_schedule(inputs, drivers, ctx)
            } else {
                None
            };
            let started = Instant::now();
            let children = if let Some(schedule) = parallel_schedule {
                crate::engine::pipeline::union::run_parallel_union_branches(
                    schedule,
                    can_flush,
                    ctx,
                    &done,
                    &flush,
                    &|idx, failed| {
                        let input = &inputs[idx];
                        let push =
                            |driver: usize,
                             batch: RowVector,
                             donor: Option<&mut MemoryReservation>| {
                                push_for_branch(idx, driver, batch, donor)
                            };
                        let branch_done =
                            || done() || failed.load(std::sync::atomic::Ordering::Acquire);
                        let branch = PipelineSinkKind::Branch {
                            push: &push,
                            target: &sink_kind,
                            done: &branch_done,
                            flush: &flush,
                            ordered: false,
                        };
                        let routed = filter_lineage::union_filters(input, &schema, &filters);
                        Ok(
                            run_pipeline_with_filters(input, branch, &ctx.child(idx), routed)?
                                .profile,
                        )
                    },
                )?
            } else {
                let mut children = Vec::with_capacity(inputs.len());
                for (idx, input) in inputs.iter().enumerate() {
                    if done() {
                        break;
                    }
                    ctx.check_cancelled()?;
                    let push =
                        |driver: usize, batch: RowVector, donor: Option<&mut MemoryReservation>| {
                            push_for_branch(idx, driver, batch, donor)
                        };
                    let branch = PipelineSinkKind::Branch {
                        push: &push,
                        target: &sink_kind,
                        done: &done,
                        flush: &flush,
                        ordered: drivers == 1,
                    };
                    let routed = filter_lineage::union_filters(input, &schema, &filters);
                    children.push(
                        run_pipeline_with_filters(input, branch, &ctx.child(idx), routed)?.profile,
                    );
                    if can_flush
                        && let Some(next) = inputs.get(idx + 1)
                        && crate::engine::pipeline::union::should_flush_before(next, drivers, ctx)
                    {
                        flush()?;
                    }
                }
                children
            };
            source_profile.children = children;
            source_metrics.add_wall_ns(started.elapsed().as_nanos() as u64);
            let mut sinks: Vec<_> = slots
                .into_iter()
                .filter_map(|slot| slot.into_inner().map(|(sink, _)| sink))
                .collect();
            if sinks.is_empty() {
                sinks.push(build_driver_sink(&sink_kind, 0, 1, ctx, &source_metrics)?);
            }
            sinks
        }
        DriverSourcePlan::Grace(mut source) => {
            // The serial retry uses driver zero's sink even when another driver
            // claimed every first-pass partition. Protect every sink at creation.
            if let PipelineSinkKind::Pull(pull) = sink_kind {
                sink_kind = PipelineSinkKind::GracePull(pull);
            }
            let drivers = source.drivers(
                if ordered { 1 } else { num_drivers },
                ctx.memory_pool.as_deref(),
            );
            let grace_ctx = crate::operators::hash_join::spill::GracePartitionContext {
                batch_size: ctx.config.batch_size,
                num_drivers: ctx.config.num_drivers,
                memory_pool: ctx.memory_pool.clone(),
                cancelled: ctx.effective_cancelled(),
                parent_cancelled: ctx.parent_cancelled,
                fast_paths: &ctx.config.fast_paths,
            };
            let parts = Mutex::new(std::mem::take(&mut source.partitions).into_iter());
            let retry = Mutex::new(Vec::new());
            let mut sinks = run_sink_driver_tasks_quanta(
                &sink_kind,
                drivers,
                &steps,
                ctx,
                &source_metrics,
                |_| (),
                |state| {
                    let Some(part) = parts.lock().next() else {
                        return Ok(false);
                    };
                    if let Some(part) =
                        source.push_partition(part, &grace_ctx, drivers > 1, &mut |batch| {
                            ctx.check_cancelled()?;
                            apply_steps_and_feed(
                                batch,
                                &steps,
                                &mut state.scratches,
                                &mut state.sink,
                                ctx,
                            )
                        })?
                    {
                        retry.lock().push(part);
                    }
                    Ok(true)
                },
            )?;
            let retry = retry.into_inner();
            if !retry.is_empty() {
                if bounded && sink_can_flush_memory(&sink_kind, ctx) {
                    for sink in &mut sinks {
                        flush_driver_sink(sink, ctx)?;
                    }
                }
                let sink = &mut sinks[0];
                emit_after_drivers(&sink_kind, || {
                    let mut scratches: Vec<_> =
                        steps.iter().map(|_| JoinProbeScratch::default()).collect();
                    for part in retry {
                        if pipeline_limit_exhausted(&steps) {
                            break;
                        }
                        // A parallel partition can give back its readers only before emitting
                        // its first row.
                        source.push_partition(part, &grace_ctx, false, &mut |batch| {
                            ctx.check_cancelled()?;
                            apply_steps_and_feed(batch, &steps, &mut scratches, sink, ctx)
                        })?;
                    }
                    Ok(())
                })?;
            }
            sinks
        }
        DriverSourcePlan::Materialized(batches, schema) => {
            let sort_sink = matches!(sink_kind, PipelineSinkKind::TableSink { .. })
                && matches!(source_profile.kind, crate::engine::Kind::Sort);
            let count = num_drivers.min(batches.num_batches()).max(1);
            let ranges = if ordered
                && !has_limit
                && matches!(
                    sink_kind,
                    PipelineSinkKind::Collect | PipelineSinkKind::WindowInput(..)
                ) {
                batches.into_ordered_ranges(count)
            } else {
                vec![batches]
            };
            let drivers = if ordered { ranges.len() } else { count };
            let cross_fanout = CrossJoinFanout::maybe_new(
                &sink_kind,
                &steps,
                ordered,
                drivers,
                num_drivers,
                &source_metrics,
                ctx,
            );
            let mut sinks = run_sink_driver_tasks_quanta(
                &sink_kind,
                drivers,
                &steps,
                ctx,
                &source_metrics,
                |driver| if ordered { driver } else { 0 },
                |state| {
                    let read = Instant::now();
                    let Some((mut batch, _charge)) = ranges[state.cursor]
                        .next_charged_batch_checking(
                            if sort_sink {
                                ctx.memory_pool.clone()
                            } else {
                                None
                            },
                            "Pipeline replay",
                            &|| ctx.check_cancelled(),
                        )?
                    else {
                        return Ok(false);
                    };
                    if !sort_sink {
                        source_metrics.add_wall_ns(read.elapsed().as_nanos() as u64);
                    }
                    if batch.columns.len() == schema.len()
                        && batch.schema.as_ref() != schema.as_ref()
                    {
                        batch.schema = Arc::clone(&schema);
                    }
                    if !sort_sink {
                        source_metrics.add_morsels(1);
                        source_metrics.add_rows_out(batch.active_rows() as u64);
                        source_metrics.add_batches_out(1);
                    }
                    apply_steps_and_feed_with_fanout(
                        batch,
                        None,
                        &steps,
                        &mut state.scratches,
                        &mut state.sink,
                        ctx,
                        cross_fanout.as_ref(),
                    )?;
                    Ok(true)
                },
            )?;
            if let Some(fanout) = cross_fanout {
                sinks.extend(fanout.take_sinks());
            }
            sinks
        }

        DriverSourcePlan::ExchangeStream {
            stream,
            output_schema,
        } => {
            // A shared exchange cursor hands each batch to its next caller. Several
            // callers can complete in a different order, including on equal ASOF times.
            let effective_drivers = if ordered { 1 } else { num_drivers };
            run_exchange_stream_source(
                stream,
                output_schema,
                &source_metrics,
                &steps,
                effective_drivers,
                &sink_kind,
                ctx,
            )?
        }
        DriverSourcePlan::Table {
            source,
            scan_pass,
            morsels,
            scan_schema_override,
            topn,
        } => run_table_source(
            TableSourceSpec {
                source,
                morsels,
                scan_schema_override,
                scan_pass,
                topn,
            },
            TableScanRunOptions {
                ordered,
                has_limit,
                num_drivers,
            },
            &source_metrics,
            &steps,
            &sink_kind,
            ctx,
        )?,
    };

    emit_unmatched_right_rows(&steps, &mut sinks, &sink_kind, ordered, ctx)?;
    let mut schedule = None;
    let sink_result = collect_global_sink_result(sink_kind, sinks, ordered, &mut schedule, ctx)?;

    let source_snapshot = source_metrics.snapshot();
    let metrics = if let Some(mut preserved) = preserved_source_metrics {
        preserved.merge_spills_from(&source_snapshot);
        preserved
    } else {
        source_snapshot
    };
    // Build nested ExecutionProfileNode chain bottom-up
    let mut current_prof = ExecutionProfileNode {
        kind: source_profile.kind,
        rf_meta: source_profile.rf_meta,
        operator: source_profile.operator,
        metrics,
        children: source_profile.children,
    };
    for step in &steps {
        current_prof = step_profile_node(step, current_prof);
    }

    if schedule.is_some() {
        current_prof.metrics.output_schedule = schedule;
    }
    Ok(PipelineResult {
        sink_result,
        profile: current_prof,
    })
}
