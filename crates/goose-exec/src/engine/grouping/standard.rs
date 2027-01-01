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

//! Hash grouping over a decomposed pipeline: parallel group sizing from certified key
//! domains, spill coordination, and finalization of per-driver states.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::engine::ExecutionContext;
use crate::engine::ProfileStart;
use crate::engine::grouping::bare_column_index;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::distinct::SetResources;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::operators::hash_agg::spill::DistinctAggregation;
use crate::operators::hash_agg::table::integral_group_key;
use crate::planner::grouping::lineage::Hop;
use crate::planner::grouping::lineage::slots;
use crate::planner::grouping::lineage::trace;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub(crate) fn execute_raw_spill_grouping(
    mut agg_exec_inner: HashAggExec,
    input_schema: Schema,
    source: PipelineSource,
    mut steps: Vec<StreamStep>,
    metrics: &Arc<OperatorMetrics>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(ExecutionProfileNode, BatchStream, Arc<HashAggExec>), ExecError> {
    let projected = OperatorMetrics::new_arc();
    steps.push(super::inputs::bind(
        &mut agg_exec_inner,
        input_schema,
        projected.clone(),
        ctx.memory_pool.as_ref(),
    ));
    let resources = SetResources {
        pool: ctx.memory_pool.clone(),
        spill: ctx.spill_runtime.clone(),
        metrics: metrics.clone(),
    };
    let result = run_decomposed_pipeline(source, steps, false, PipelineSinkKind::Collect, ctx)?;
    let GlobalSinkResult::Batches(input) = result.sink_result else {
        unreachable!()
    };
    let mut profile = result.profile;
    let profile = profile.children.pop().unwrap_or(profile);
    let out = if nonowner_global && input.num_rows() == 0 {
        BatchStream::default()
    } else {
        DistinctAggregation {
            exec: &agg_exec_inner,
            resources,
            batch_size: ctx.config.batch_size,
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
        }
        .evaluate(input, ctx.config.num_drivers)?
    };
    let raw = projected.snapshot();
    metrics.add_rows_in(raw.rows_in);
    metrics.add_batches_in(raw.batches_in);
    metrics.add_rows_out(out.num_rows() as u64);
    metrics.add_batches_out(out.num_batches() as u64);
    Ok((profile, out, Arc::new(agg_exec_inner)))
}

pub fn configure_parallel_groups_with_domain(
    exec: &mut HashAggExec,
    schema: &Schema,
    certified_max_groups: Option<usize>,
    ctx: &ExecutionContext<'_>,
) {
    let memory_limit = ctx
        .memory_pool
        .as_ref()
        .map(|pool| pool.limit_bytes())
        .or(ctx.config.memory_limit_bytes);
    if certified_max_groups.is_some_and(|max_groups| {
        exec.prefers_partitioned_for_bounded_domain(
            max_groups,
            ctx.config.num_drivers,
            memory_limit,
        )
    }) {
        return;
    }
    exec.enable_shared_partitions(
        schema,
        ctx.config.num_drivers,
        memory_limit,
        ctx.spill_runtime.is_some(),
    );
}

/// Certified upper bound `(max - min + 1) + 1(NULL)` on the distinct groups of one bare
/// integral group key, from the `TableSource::integer_bounds` of the column it reads.
pub fn certified_single_int_group_domain(
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    eff_input_schema: &Schema,
    group_exprs: &[Expr],
) -> Option<usize> {
    let [group] = group_exprs else { return None };
    let slot = bare_column_index(group, eff_input_schema)?;
    if matches!(
        eff_input_schema.field(slot).data_type,
        DataType::Date32 | DataType::TimestampMicros
    ) {
        return None;
    }
    let bounds = certified_multi_int_group_bounds(source, steps, eff_input_schema, group_exprs);
    let (lo, hi) = bounds.first().copied().flatten()?;
    // Non-null span `(hi - lo + 1)` plus `+ 1` for NULL (nullable scan or outer-join NULL pad).
    let max_groups = hi.checked_sub(lo)?.checked_add(2)?;
    usize::try_from(max_groups).ok()
}

/// Traces each bare group key column in `group_exprs` through strictly domain-preserving
/// pipeline steps (and join probe sides) from a base `TableSource`, returning optional
/// `(min, max)` integer bounds for multi-column perfect-hash domain sizing.
pub fn certified_multi_int_group_bounds(
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    eff_input_schema: &Schema,
    group_exprs: &[Expr],
) -> Vec<Option<(i128, i128)>> {
    let uncertified = || vec![None; group_exprs.len()];
    let PipelineSource::Table {
        source: table_source,
        output_schema: scan_schema,
        ..
    } = source
    else {
        return uncertified();
    };
    let traced = trace(steps, scan_schema, slots(scan_schema), |step, _, _| {
        Some(match step {
            StreamStep::RuntimeFilter { .. }
            | StreamStep::Filter { .. }
            | StreamStep::NotIn(_)
            | StreamStep::CandidateJoin(_) => Hop::Keep,
            StreamStep::Project { op, .. } => Hop::Project {
                exprs: &op.exprs,
                output: &op.output_schema,
                allow_computed: true,
            },
            StreamStep::ElidedJoinProject {
                left_indices,
                output_schema,
                ..
            } => Hop::Select {
                slots: left_indices.as_deref(),
                output: output_schema,
            },
            StreamStep::HashJoinProbe {
                table,
                probe_schema,
                output_schema,
                output_projection,
                ..
            } if matches!(
                table.join_type,
                JoinType::Inner
                    | JoinType::Left
                    | JoinType::Right
                    | JoinType::Full
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
            ) =>
            {
                Hop::Probe {
                    probe: probe_schema,
                    projection: output_projection.as_ref(),
                    output: output_schema,
                    build: Vec::new(),
                }
            }
            _ => return None,
        })
    });
    let Some((_, columns)) = traced.filter(|(schema, _)| schema.len() == eff_input_schema.len())
    else {
        return uncertified();
    };
    group_exprs
        .iter()
        .map(|expr| {
            let slot = bare_column_index(expr, eff_input_schema)?;
            let base = scan_schema.field(columns.get(slot).copied().flatten()?);
            if base.data_type != eff_input_schema.field(slot).data_type
                || !integral_group_key(&base.data_type)
            {
                return None;
            }
            table_source
                .integer_bounds(&base.name)
                .filter(|(lo, hi)| hi >= lo)
        })
        .collect()
}

fn aggregate_spill_coordinator(
    agg_exec: &Arc<HashAggExec>,
    ctx: &ExecutionContext<'_>,
) -> Option<Arc<AggSpillCoordinator>> {
    if agg_exec.can_spill() && !agg_exec.needs_raw_spill() {
        ctx.spill_runtime.as_ref().map(|rt| {
            Arc::new(AggSpillCoordinator::new(
                Arc::clone(agg_exec),
                Arc::clone(rt),
                ctx.config.batch_size,
                ctx.memory_pool.as_deref(),
                ctx.config.num_drivers,
            ))
        })
    } else {
        None
    }
}

pub(super) fn compile_terminal(
    agg_exec: &HashAggExec,
    source: &PipelineSource<'_>,
    steps: &mut Vec<StreamStep>,
    ctx: &ExecutionContext<'_>,
    streaming: bool,
) -> Option<Arc<crate::primitives::pipeline::FusedAggPlan>> {
    let tail_start = steps
        .iter()
        .rposition(|s| !crate::primitives::tile::TileCompiler::feeds_aggregate(s))
        .map_or(0, |i| i + 1)
        .max(
            steps
                .len()
                .saturating_sub(ctx.config.max_fused_steps.saturating_sub(1)),
        );
    // With no filter or projection to fuse, prefer the existing group kernels.
    let single_bare_int_key = matches!(agg_exec.group_exprs.as_slice(), [Expr::Column { .. }])
        && agg_exec.key_types.first().is_some_and(integral_group_key);
    let skip_primitives = !streaming
        && tail_start == steps.len()
        && !agg_exec.has_computed_decimal_agg()
        && (single_bare_int_key || agg_exec.allows_perfect_hash());
    if skip_primitives {
        None
    } else {
        crate::primitives::pipeline::pipeline_source_schema(source).and_then(|base| {
            // If a descriptor or register does not fit, keep the longest
            // compatible suffix. Failed attempts leave all operators intact.
            (tail_start..=steps.len()).find_map(|start| {
                let schema =
                    crate::primitives::pipeline::prefix_steps_schema(&base, &steps[..start])?;
                crate::primitives::pipeline::FusedAggPlan::try_compile(
                    agg_exec,
                    &schema,
                    steps,
                    start,
                    ctx.host(),
                )
            })
        })
    }
}

pub(crate) fn execute_standard_grouping(
    agg_exec: Arc<HashAggExec>,
    source: PipelineSource,
    mut steps: Vec<StreamStep>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(ExecutionProfileNode, BatchStream, Arc<HashAggExec>), ExecError> {
    let spill_coord = aggregate_spill_coordinator(&agg_exec, ctx);

    let fused_plan = compile_terminal(&agg_exec, &source, &mut steps, ctx, false);
    let pipe_res = run_decomposed_pipeline(
        source,
        steps,
        false,
        PipelineSinkKind::HashAgg {
            exec: Arc::clone(&agg_exec),
            spill: spill_coord.clone(),
            lanes: fused_plan.clone(),
        },
        ctx,
    )?;
    let GlobalSinkResult::AggStates(outcomes) = pipe_res.sink_result else {
        unreachable!()
    };
    let out_batches = crate::primitives::pipeline::finalize_aggregate(
        &agg_exec,
        fused_plan.as_deref(),
        spill_coord.as_ref(),
        outcomes,
        nonowner_global,
        ctx,
    )?;
    let profile = match fused_plan {
        Some(plan) => plan.tail_profile(pipe_res.profile),
        None => pipe_res.profile,
    };
    Ok((profile, out_batches, agg_exec))
}

pub(crate) fn finalize_standard_grouping_states(
    agg_exec: &Arc<HashAggExec>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    state_pairs: Vec<(DriverAggState, MemoryReservation)>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let _phase = agg_exec.metrics.phase(
        crate::metrics::phase::Phase::Finalize,
        ctx.config.host.as_ref(),
    );
    let coordinated = spill_coord.filter(|c| c.handles_finalization(&state_pairs));
    let out_batches = if let Some(coord) = coordinated {
        coord.finalize(
            state_pairs,
            None,
            ctx.memory_pool.clone(),
            ctx.effective_cancelled(),
            ctx.parent_cancelled,
        )?
    } else {
        let (states, driver_reservations): (Vec<DriverAggState>, Vec<MemoryReservation>) =
            state_pairs.into_iter().unzip();
        if nonowner_global
            && states.iter().all(|state| {
                matches!(
                    state,
                    DriverAggState::Global {
                        has_rows: false,
                        ..
                    }
                )
            })
        {
            return Ok(BatchStream::default());
        }
        let started = ProfileStart::now();
        let buffer = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            agg_exec.metrics.clone(),
            "HashAggOutput",
        );
        // Global finalization retires every driver before emitting its only row.
        let buffer = Mutex::new(if agg_exec.group_exprs.is_empty() {
            buffer.boundary()
        } else {
            buffer
        });
        let emit = |batch: RowVector| {
            ctx.check_cancelled()?;
            if crate::flow::is_active() {
                agg_exec
                    .metrics
                    .add_output_bytes(batch.decoded_bytes() as u64);
            }
            let charged = crate::spill_buffer::try_precharge_batch(
                batch,
                ctx.memory_pool.clone(),
                "HashAggOutput",
                ctx.spill_runtime.is_some(),
                None,
            )?;
            buffer.lock().push_precharged(charged)?;
            Ok(None)
        };
        agg_exec.finish_reserved_groups(
            (states, driver_reservations),
            ctx.config.num_drivers,
            ctx.config.batch_size,
            Some(&emit),
            ctx.memory_pool.as_ref(),
            None,
        )?;
        let output = buffer.into_inner().finish()?;
        agg_exec.metrics.add_rows_out(output.num_rows() as u64);
        agg_exec
            .metrics
            .add_batches_out(output.num_batches() as u64);
        agg_exec.metrics.add_wall_ns(started.elapsed_ns());
        output
    };
    Ok(out_batches)
}
