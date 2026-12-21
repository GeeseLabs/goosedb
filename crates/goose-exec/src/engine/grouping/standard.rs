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

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::RowVector;

use super::bare_column_index;
use crate::engine::ExecutionContext;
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
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::operators::hash_agg::spill::DistinctAggregation;
use crate::operators::project::ProjectOp;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub(super) fn execute_raw_spill_grouping(
    mut agg_exec_inner: HashAggExec,
    source: PipelineSource,
    steps: Vec<StreamStep>,
    metrics: &Arc<OperatorMetrics>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(ExecutionProfileNode, BatchStream, Arc<HashAggExec>), ExecError> {
    // Persist only group keys and aggregate arguments. Evaluate expressions once,
    // while the input selection still describes their SQL evaluation domain.
    let mut exprs = Vec::new();
    let mut fields = Vec::new();
    let mut bind = |expr: &mut Expr, dt: &DataType| {
        let field = goose_ir::Field::new(format!("value_{}", fields.len()), dt.clone(), true);
        exprs.push(std::mem::replace(expr, goose_ir::col_ref(&field)));
        fields.push(field);
    };
    for (expr, dt) in agg_exec_inner
        .group_exprs
        .iter_mut()
        .zip(&agg_exec_inner.key_types)
    {
        bind(expr, dt);
    }
    for spec in Arc::make_mut(&mut agg_exec_inner.agg_specs) {
        let predicate = spec.filter_expr.clone();
        if let Some(filter) = &mut spec.filter_expr {
            bind(filter, &DataType::Boolean);
        }
        let mut bind_arg = |arg: &mut Expr, dt: &DataType| {
            if let Some(pred) = &predicate {
                *arg = Expr::Case {
                    operand: None,
                    when_then: vec![(pred.clone(), arg.take())],
                    else_expr: None,
                    data_type: dt.clone(),
                };
            }
            bind(arg, dt);
        };
        if let Some(expr) = &mut spec.arg_expr {
            bind_arg(expr, &spec.input_type);
        }
        for sort in Arc::make_mut(&mut spec.order_by) {
            let dt = sort.expr.get_type();
            bind_arg(&mut sort.expr, &dt);
        }
        // The HLL accuracy argument is configuration read from a literal.
        if !spec.capabilities().config_extra_arg
            && let Some(expr) = &mut spec.extra_arg
        {
            bind_arg(expr, &spec.extra_type);
        }
    }
    let projected_schema = Arc::new(Schema::new(fields));
    agg_exec_inner.recompile_inputs(&projected_schema);
    let projected = OperatorMetrics::new_arc();
    let op = Arc::new(ProjectOp::new(exprs, projected_schema, projected.clone()));
    let resources = SetResources {
        pool: ctx.memory_pool.clone(),
        spill: ctx.spill_runtime.clone(),
        metrics: metrics.clone(),
    };
    let result = run_decomposed_pipeline(
        source,
        steps,
        false,
        PipelineSinkKind::SetInput(resources.clone(), Some(op)),
        ctx,
    )?;
    let GlobalSinkResult::SetInput(input) = result.sink_result else {
        unreachable!()
    };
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
    Ok((result.profile, out, Arc::new(agg_exec_inner)))
}

pub(in crate::engine) fn configure_parallel_groups(
    exec: &mut HashAggExec,
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
) {
    configure_parallel_groups_with_domain(exec, schema, None, ctx);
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

/// Traces a bare single-column integral group key backward through strictly domain-preserving
/// pipeline steps (and join probe sides) to a base `TableSource`, returning the certified upper
/// bound `(max - min + 1) + 1(NULL)` on distinct groups from `TableSource::integer_bounds`.
pub fn certified_single_int_group_domain(
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    eff_input_schema: &Schema,
    group_exprs: &[Expr],
) -> Option<usize> {
    if group_exprs.len() != 1 {
        return None;
    }
    let PipelineSource::Table {
        source: table_source,
        output_schema,
        ..
    } = source
    else {
        return None;
    };
    let final_slot = bare_column_index(&group_exprs[0], eff_input_schema)?;
    let mut schemas = Vec::with_capacity(steps.len() + 1);
    schemas.push(output_schema.as_ref().clone());
    for step in steps {
        let next = match step {
            StreamStep::RuntimeFilter { .. }
            | StreamStep::Filter { .. }
            | StreamStep::UnionSemiFilter { .. }
            | StreamStep::NotIn(_)
            | StreamStep::CandidateJoin(_) => schemas.last().unwrap().clone(),
            StreamStep::Project { op, .. } => op.output_schema.as_ref().clone(),
            StreamStep::ElidedJoinProject { output_schema, .. } => output_schema.as_ref().clone(),
            StreamStep::HashJoinProbe {
                table,
                output_schema,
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
                output_schema.as_ref().clone()
            }
            _ => return None,
        };
        schemas.push(next);
    }
    if schemas.last().unwrap().len() != eff_input_schema.len() {
        return None;
    }
    let mut slot = final_slot;
    for idx in (0..steps.len()).rev() {
        let prev_schema = &schemas[idx];
        slot = match &steps[idx] {
            StreamStep::RuntimeFilter { .. }
            | StreamStep::Filter { .. }
            | StreamStep::UnionSemiFilter { .. }
            | StreamStep::NotIn(_)
            | StreamStep::CandidateJoin(_) => slot,
            StreamStep::Project { op, .. } => bare_column_index(op.exprs.get(slot)?, prev_schema)?,
            StreamStep::ElidedJoinProject { left_indices, .. } => match left_indices {
                Some(indices) => *indices.get(slot)?,
                None => slot,
            },
            StreamStep::HashJoinProbe {
                probe_schema,
                output_projection,
                ..
            } => {
                crate::planner::properties::join_input_slots(
                    slot,
                    probe_schema.len(),
                    output_projection.as_ref(),
                )
                .0?
            }
            _ => return None,
        };
    }
    let base_field = output_schema.field(slot);
    if base_field.data_type != eff_input_schema.field(final_slot).data_type
        || !matches!(
            base_field.data_type,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    {
        return None;
    }
    let (lo, hi) = table_source.integer_bounds(&base_field.name)?;
    if hi < lo {
        return None;
    }
    // Non-null span `(hi - lo + 1)` plus `+ 1` for NULL (nullable scan or outer-join NULL pad).
    let max_groups = hi.checked_sub(lo)?.checked_add(2)?;
    usize::try_from(max_groups).ok()
}

/// Traces each bare group key column in `group_exprs` backward through strictly domain-preserving
/// pipeline steps to a base `TableSource`, returning optional `(min, max)` integer bounds for
/// multi-column perfect-hash domain sizing.
pub fn certified_multi_int_group_bounds(
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    eff_input_schema: &Schema,
    group_exprs: &[Expr],
) -> Vec<Option<(i128, i128)>> {
    let mut out = vec![None; group_exprs.len()];
    let PipelineSource::Table {
        source: table_source,
        output_schema,
        ..
    } = source
    else {
        return out;
    };
    let mut schemas = Vec::with_capacity(steps.len() + 1);
    schemas.push(output_schema.as_ref().clone());
    for step in steps {
        let next = match step {
            StreamStep::RuntimeFilter { .. }
            | StreamStep::Filter { .. }
            | StreamStep::UnionSemiFilter { .. }
            | StreamStep::NotIn(_)
            | StreamStep::CandidateJoin(_) => schemas.last().unwrap().clone(),
            StreamStep::Project { op, .. } => op.output_schema.as_ref().clone(),
            StreamStep::ElidedJoinProject { output_schema, .. } => output_schema.as_ref().clone(),
            StreamStep::HashJoinProbe {
                table,
                output_schema,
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
                output_schema.as_ref().clone()
            }
            _ => return out,
        };
        schemas.push(next);
    }
    if schemas.last().unwrap().len() != eff_input_schema.len() {
        return out;
    }
    for (gi, expr) in group_exprs.iter().enumerate() {
        let Some(final_slot) = bare_column_index(expr, eff_input_schema) else {
            continue;
        };
        let mut slot = Some(final_slot);
        for idx in (0..steps.len()).rev() {
            let Some(cur_slot) = slot else {
                break;
            };
            let prev_schema = &schemas[idx];
            slot = match &steps[idx] {
                StreamStep::RuntimeFilter { .. }
                | StreamStep::Filter { .. }
                | StreamStep::UnionSemiFilter { .. }
                | StreamStep::NotIn(_)
                | StreamStep::CandidateJoin(_) => Some(cur_slot),
                StreamStep::Project { op, .. } => op
                    .exprs
                    .get(cur_slot)
                    .and_then(|e| bare_column_index(e, prev_schema)),
                StreamStep::ElidedJoinProject { left_indices, .. } => match left_indices {
                    Some(indices) => indices.get(cur_slot).copied(),
                    None => Some(cur_slot),
                },
                StreamStep::HashJoinProbe {
                    probe_schema,
                    output_projection,
                    ..
                } => {
                    crate::planner::properties::join_input_slots(
                        cur_slot,
                        probe_schema.len(),
                        output_projection.as_ref(),
                    )
                    .0
                }
                _ => None,
            };
        }
        let Some(base_slot) = slot else {
            continue;
        };
        let base_field = output_schema.field(base_slot);
        if base_field.data_type != eff_input_schema.field(final_slot).data_type
            || !matches!(
                base_field.data_type,
                DataType::Int8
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
        {
            continue;
        }
        if let Some((lo, hi)) = table_source.integer_bounds(&base_field.name)
            && hi >= lo
        {
            out[gi] = Some((lo, hi));
        }
    }
    out
}

pub(in crate::engine) fn aggregate_spill_coordinator(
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

pub(super) fn execute_standard_grouping(
    agg_exec: Arc<HashAggExec>,
    source: PipelineSource,
    steps: Vec<StreamStep>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&super::ranges::Ownership<'_>>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(ExecutionProfileNode, BatchStream, Arc<HashAggExec>), ExecError> {
    let spill_coord = aggregate_spill_coordinator(&agg_exec, ctx);

    let run = if ownership.is_some() {
        crate::engine::pipeline::run_decomposed_pipeline_in_stage
    } else {
        run_decomposed_pipeline
    };

    // Attempt single-pipeline fused primitive execution (`Filter* -> Project* -> Aggregate`).
    // Skip when:
    // - `ownership.is_some()` (disjoint integer-range partitioning where baseline `I64KeyStore` has
    //   no cross-operator fusion work and a smaller memory footprint),
    // - `tail_steps` is empty and the group key is a single bare integer column, or
    // - `tail_steps` is empty and baseline `HashAggExec` has a compiled grouped fused-decimal fast
    //   path (until native CPU JIT lowers `LaneProgram`).
    let tail_start = steps
        .iter()
        .rposition(|s| !matches!(s, StreamStep::Filter { .. } | StreamStep::Project { .. }))
        .map_or(0, |i| i + 1);
    let tail_empty = tail_start == steps.len();
    let single_bare_int_key = agg_exec.group_exprs.len() == 1
        && matches!(agg_exec.group_exprs[0], goose_ir::Expr::Column { .. })
        && matches!(
            agg_exec.key_types.first(),
            Some(
                goose_ir::DataType::Int8
                    | goose_ir::DataType::Int16
                    | goose_ir::DataType::Int32
                    | goose_ir::DataType::Int64
                    | goose_ir::DataType::UInt8
                    | goose_ir::DataType::UInt16
                    | goose_ir::DataType::UInt32
                    | goose_ir::DataType::UInt64
                    | goose_ir::DataType::Date32
                    | goose_ir::DataType::TimestampMicros
            )
        );
    let skip_primitives = ownership.is_some()
        || (tail_empty && single_bare_int_key)
        || (tail_empty && agg_exec.allows_perfect_hash())
        || (tail_empty && agg_exec.has_grouped_fused_decimal_fast_path());
    let fused_plan = if skip_primitives {
        None
    } else {
        crate::primitives::pipeline::pipeline_source_schema(&source)
            .and_then(|base| {
                crate::primitives::pipeline::prefix_steps_schema(&base, &steps[..tail_start])
            })
            .and_then(|tail_schema| {
                crate::primitives::pipeline::FusedAggPlan::try_compile(
                    &agg_exec,
                    &tail_schema,
                    &steps[tail_start..],
                    ctx.config.num_drivers,
                )
            })
    };
    if let Some(plan) = fused_plan {
        let mut prefix_steps = steps;
        let tail_steps = prefix_steps.split_off(tail_start);
        let pipe_res = run(
            source,
            prefix_steps,
            false,
            PipelineSinkKind::FusedPrimitives(Arc::clone(&plan), spill_coord.clone()),
            ctx,
        )?;
        let GlobalSinkResult::FusedPrimitives(outcomes) = pipe_res.sink_result else {
            unreachable!()
        };
        let out_batches = crate::primitives::pipeline::finalize_fused_primitives(
            &plan,
            spill_coord.as_ref(),
            outcomes,
            final_filter,
            ownership,
            nonowner_global,
            ctx,
        )?;
        let mut profile = pipe_res.profile;
        for step in &tail_steps {
            profile = crate::engine::steps::step_profile_node(step, profile);
        }
        return Ok((profile, out_batches, agg_exec));
    }

    let pipe_res = run(
        source,
        steps,
        false,
        PipelineSinkKind::HashAgg(Arc::clone(&agg_exec), spill_coord.clone()),
        ctx,
    )?;
    let GlobalSinkResult::AggStates(state_pairs) = pipe_res.sink_result else {
        unreachable!()
    };
    let out_batches = finalize_standard_grouping_states(
        &agg_exec,
        spill_coord.as_ref(),
        state_pairs,
        final_filter,
        ownership,
        nonowner_global,
        ctx,
    )?;
    Ok((pipe_res.profile, out_batches, agg_exec))
}

pub(crate) fn finalize_standard_grouping_states(
    agg_exec: &Arc<HashAggExec>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    state_pairs: Vec<(DriverAggState, MemoryReservation)>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&super::ranges::Ownership<'_>>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let coordinated = spill_coord.filter(|c| c.handles_finalization(&state_pairs));
    let filter_batch = final_filter.map(|filter| {
        let metrics = &agg_exec.metrics;
        let in_memory = coordinated.is_none();
        move |batch: RowVector| {
            ctx.check_cancelled()?;
            if in_memory {
                metrics.add_rows_out(batch.num_rows as u64);
                metrics.add_batches_out(1);
            }
            if ownership.is_some_and(|range| !range.accepts(&batch)) {
                return Ok(None);
            }
            Ok(filter.process(batch)?.map(|batch| {
                if batch.selection.is_some() {
                    batch.compact()
                } else {
                    batch
                }
            }))
        }
    });
    let consume = filter_batch
        .as_ref()
        .map(|f| f as crate::operators::hash_agg::FinalGroupSink<'_>);
    let out_batches = if let Some(coord) = coordinated {
        coord.finalize(
            state_pairs,
            consume,
            ctx.memory_pool.clone(),
            ctx.effective_cancelled(),
            ctx.parent_cancelled,
        )?
    } else {
        let (states, driver_reservations): (Vec<DriverAggState>, Vec<MemoryReservation>) =
            state_pairs.into_iter().unzip();
        let out = if nonowner_global
            && states.iter().all(|state| {
                matches!(
                    state,
                    DriverAggState::Global {
                        has_rows: false,
                        ..
                    }
                )
            }) {
            Vec::new()
        } else if consume.is_some() {
            let start = Instant::now();
            let out = agg_exec.finalize_with_sink(
                states,
                ctx.config.num_drivers,
                ctx.config.batch_size,
                consume,
            )?;
            agg_exec
                .metrics
                .add_wall_ns(start.elapsed().as_nanos() as u64);
            out
        } else {
            agg_exec.finalize_parallel(states, ctx.config.num_drivers, ctx.config.batch_size)?
        };
        let num_drivers = ctx.config.num_drivers.max(1);
        if driver_reservations.len() > 1 && num_drivers > 1 {
            let _ = crate::operators::hash_agg::run_partition_merge_tasks(
                driver_reservations,
                num_drivers,
                |reservation| {
                    drop(reservation);
                    Ok(Vec::<()>::new())
                },
            );
        } else {
            drop(driver_reservations);
        }
        let mut buffer = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            agg_exec.metrics.clone(),
            "HashAggOutput",
        );
        if out.len() >= num_drivers && num_drivers > 1 && ctx.memory_pool.is_some() {
            let out_pool = buffer.pool();
            let out_label = buffer.label();
            let allow_spill = buffer.has_spill_runtime();
            let mut remaining = out.into_iter();
            while remaining.len() > 0 {
                if buffer.is_spilling() {
                    buffer.extend(remaining)?;
                    break;
                }
                let chunk_rows = num_drivers.saturating_mul(16).max(64);
                let chunk: Vec<RowVector> = remaining.by_ref().take(chunk_rows).collect();
                let headroom = buffer.soft_limit_headroom();
                let chunk_budget =
                    (headroom < usize::MAX).then(|| std::sync::atomic::AtomicUsize::new(headroom));
                let charged = crate::operators::hash_agg::run_partition_merge_tasks(
                    chunk,
                    num_drivers,
                    |batch| {
                        let precharged = if batch.active_rows() > 0 {
                            crate::spill_buffer::try_precharge_batch(
                                &batch,
                                out_pool.clone(),
                                out_label,
                                allow_spill,
                                chunk_budget.as_ref(),
                            )?
                        } else {
                            None
                        };
                        Ok(vec![(batch, precharged)])
                    },
                )?;
                for (batch, precharged) in charged {
                    buffer.push_precharged(batch, precharged)?;
                }
            }
        } else {
            buffer.extend(out)?;
        }
        buffer.finish()?
    };
    Ok(out_batches)
}
