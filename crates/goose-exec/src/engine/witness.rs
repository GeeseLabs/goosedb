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

//! Engine pipeline wiring for witness extrema joins.

use std::sync::Arc;

use goose_ir::JoinType;
use goose_vector::RuntimeFilter;

use crate::ProfileOperatorKind as Kind;
use crate::engine::ExecutionContext;
use crate::engine::ProfileStart;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::run_pipeline_with_filters;
use crate::engine::pipeline::run_streaming_pipeline;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
pub(crate) use crate::operators::witness::CandidateIndex;
pub(crate) use crate::operators::witness::CandidateJoin;
use crate::planner::PhysicalPlan;
use crate::planner::WitnessSpec as Spec;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub fn admitted(spec: &Spec, ctx: &ExecutionContext<'_>) -> bool {
    crate::operators::witness::admitted(spec, ctx.spill_runtime.is_some(), ctx.memory_pool.as_ref())
}

pub fn scan_filter_for_plan(
    index: &CandidateIndex,
    right: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    charge: &mut MemoryReservation,
) -> Option<RuntimeFilter> {
    if !index.spec.can_filter_scan || index.len() == 0 {
        return None;
    }
    let (PhysicalPlan::Scan { spec }, name) =
        crate::planner::filter_lineage::origin(right, index.spec.right_key)?
    else {
        return None;
    };
    let source = ctx.catalog.get(&spec.table_name)?;
    let domain = source
        .estimated_distinct_count(&name)
        .unwrap_or(index.spec.witness_rows);
    let schema = right.schema();
    let dt = &schema.field(index.spec.right_key).data_type;
    index.build_scan_filter(&name, dt, domain, ctx.memory_pool.as_ref(), charge)
}

/// Keep the collected probe reservations on ratio fallback unless the build needs room.
fn build_candidate_index_or_spill(
    spec: Spec,
    batches: BatchStream,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(Option<CandidateIndex>, BatchStream, usize, bool), ExecError> {
    let start = ProfileStart::now();
    let actual_rows = batches.num_rows();
    let within_ratio = actual_rows as u64 <= spec.witness_rows / 4;
    let index = if within_ratio {
        CandidateIndex::create(
            spec,
            &batches,
            ctx.memory_pool.as_ref(),
            &|| ctx.check_cancelled(),
            Arc::clone(metrics),
        )?
    } else {
        None
    };
    // The full hash build normally runs before any probe batches are held. Preserve
    // that headroom on fallback, without re-opening an exchange or one-shot scan.
    let batches = if index.is_none()
        && ctx.spill_runtime.is_some()
        && ctx
            .memory_pool
            .as_ref()
            .is_some_and(|pool| pool.under_pressure())
    {
        let buffer = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            Arc::clone(metrics),
            "Candidate join fallback",
        )
        .boundary();
        batches.into_buffer(buffer, &|| ctx.check_cancelled())?
    } else {
        batches
    };
    metrics.add_wall_ns(start.elapsed_ns());
    Ok((index, batches, actual_rows, within_ratio))
}

fn observe_witness_right(
    index: &CandidateIndex,
    right: &PhysicalPlan,
    metrics: &OperatorMetrics,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    let filter_start = ProfileStart::now();
    let mut filter_charge = MemoryReservation::new(ctx.memory_pool.clone(), "RuntimeFilter");
    let filters = scan_filter_for_plan(index, right, ctx, &mut filter_charge)
        .into_iter()
        .collect();
    metrics.add_wall_ns(filter_start.elapsed_ns());
    let right_result = run_pipeline_with_filters(
        right,
        PipelineSinkKind::Witness(index),
        &ctx.child(1),
        filters,
    )?;
    drop(filter_charge);
    Ok(right_result.profile)
}

pub fn build(
    plan: &PhysicalPlan,
    spec: Spec,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'static>, Option<StreamStep>), ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        output_projection,
        schema,
        ..
    } = plan
    else {
        unreachable!()
    };
    let left_result = run_streaming_pipeline(left, PipelineSinkKind::Collect, &ctx.child(0))?;
    let GlobalSinkResult::Batches(mut batches) = left_result.sink_result else {
        unreachable!()
    };
    if crate::engine::pipeline::decompose::should_short_circuit_empty_join_side(
        *join_type,
        crate::planner::guards::JoinEmptySide::Left,
        right,
        &mut batches,
        ctx,
    )? {
        return Ok((
            PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                schema.clone(),
                left_result.profile,
            ),
            None,
        ));
    }
    let metrics = OperatorMetrics::new_join();
    ctx.register_operator(&metrics);
    let ctx = &ctx.for_operator(&metrics);
    let (index, batches, actual_rows, within_ratio) =
        build_candidate_index_or_spill(spec, batches, &metrics, ctx)?;
    let profile = if index.is_none() {
        metrics.add_rows_out(batches.num_rows() as u64);
        metrics.add_batches_out(batches.num_batches() as u64);
        ExecutionProfileNode {
            kind: Kind::Other,
            rf_meta: Default::default(),
            operator: format!(
                "CandidateReplay (regular join fallback, reason={})",
                if within_ratio {
                    "index headroom"
                } else {
                    "observed row ratio"
                }
            ),
            metrics: metrics.snapshot(),
            children: vec![left_result.profile],
        }
    } else {
        left_result.profile
    };
    let source = PipelineSource::replay(batches, left.schema(), profile);
    let Some(index) = index else {
        return crate::engine::pipeline::join_materialized_probe(plan, source, None, ctx);
    };
    let right_profile = observe_witness_right(&index, right, &metrics, ctx)?;
    let name = format!(
        "HashJoinExec ({join_type}, candidate extrema, rows={actual_rows}, keys={})",
        index.len()
    );
    Ok((
        source,
        Some(StreamStep::CandidateJoin(Arc::new(CandidateJoin::new(
            crate::operators::witness::WitnessJoinSpec {
                index,
                semi: *join_type == JoinType::LeftSemi,
                output: Arc::new(schema.clone()),
                projection: output_projection.as_ref().map(|(left, _)| left.clone()),
                metrics,
                witness: right_profile,
                name,
            },
        )))),
    ))
}
