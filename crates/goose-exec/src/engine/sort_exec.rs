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

//! Sort and ordered TopN physical-plan execution helpers.

use std::sync::Arc;

use goose_ir::SortExpr;
use goose_vector::SinkCommitInfo;

use crate::ProfileOperatorKind as Kind;
use crate::engine::ExecutionContext;
use crate::engine::RootBatches;
use crate::engine::execute_node_stream;
use crate::engine::pipeline;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::run_streaming_pipeline;
use crate::engine::steps::GlobalSinkResult;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::sort::FinishSortParams;
use crate::operators::sort::SortOutput;
use crate::operators::sort::SortPrograms;
use crate::operators::sort::finish_sort_states_for_output;
use crate::operators::sort::merge_topn_states;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::BatchStream;

pub(crate) fn execute_sort_node(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    execute_ordered_sort(Some(plan), input, exprs, ctx, false, 0, None)
}

pub(crate) fn execute_sort_node_with_spill_output(
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    ctx: &ExecutionContext<'_>,
    spill_output: bool,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    execute_ordered_sort(None, input, exprs, ctx, spill_output, 0, None)
}

pub(crate) fn execute_ordered_sort(
    plan: Option<&PhysicalPlan>,
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    ctx: &ExecutionContext<'_>,
    spill_output: bool,
    skip: usize,
    fetch: Option<usize>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let output = if spill_output {
        SortOutput::Spill
    } else {
        SortOutput::Buffer
    };
    let metrics = OperatorMetrics::new_arc();
    let mut child = ctx.for_operator(&metrics);
    if plan.is_some() {
        ctx.register_operator(&metrics);
        child = child.child(0);
    }
    let ctx = &child;
    run_sort(
        input,
        exprs,
        ctx,
        output,
        false,
        skip..fetch.unwrap_or(usize::MAX),
        metrics,
    )
}

#[inline(never)]
pub(crate) fn open_ordered_sort_bypass(
    input: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<RootBatches, ExecError> {
    let ordered_ctx = ctx.with_require_merge_join_order(true);
    let (rows, profile) = execute_node_stream(input, &ordered_ctx, summary)?;
    Ok(RootBatches {
        rows,
        profile,
        sort_metrics: None,
    })
}

#[inline(never)]
pub(crate) fn execute_ordered_sort_bypass(
    input: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let ordered_ctx = ctx.with_require_merge_join_order(true);
    execute_node_stream(input, &ordered_ctx, &mut None)
}

pub(crate) fn run_sort(
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    ctx: &ExecutionContext<'_>,
    output: SortOutput,
    stable_ties: bool,
    rows: std::ops::Range<usize>,
    metrics: Arc<OperatorMetrics>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    if !stable_ties && rows.start == 0 && rows.end == usize::MAX && input.ordered_on(exprs) {
        return execute_ordered_sort_bypass(input, ctx);
    }
    let programs = SortPrograms::new(Arc::new(exprs.to_vec()));
    let schema = Arc::new(input.schema());
    let sink = PipelineSinkKind::Sort(Arc::clone(&schema), programs, Arc::clone(&metrics));
    let (source, steps) = pipeline::decompose_pipeline(input, ctx, vec![])?;
    let pipe_res = pipeline::run_decomposed_pipeline(source, steps, stable_ties, sink, ctx)?;
    let GlobalSinkResult::SortStates(states) = pipe_res.sink_result else {
        unreachable!()
    };
    let _flow_op = crate::flow::enter_op(&metrics);
    let merge = metrics.phase(
        crate::metrics::phase::Phase::Merge,
        ctx.config.host.as_ref(),
    );
    let out = finish_sort_states_for_output(
        states,
        FinishSortParams {
            schema,
            sort_exprs: exprs,
            batch_size: ctx.config.batch_size,
            drivers: ctx.config.num_drivers,
            fetch: (rows.end != usize::MAX).then_some(rows.end),
            skip: rows.start,
            memory_pool: ctx.memory_pool.clone(),
            spill_runtime: ctx.spill_runtime.clone(),
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
            metrics: &metrics,
        },
        output,
    )?;
    drop(merge);
    let node_prof = ExecutionProfileNode {
        kind: Kind::Sort,
        rf_meta: Default::default(),
        operator: "SortExec".to_string(),
        metrics: metrics.snapshot(),
        children: vec![pipe_res.profile],
    };
    Ok((out, node_prof))
}

pub(crate) fn execute_ordered_topn(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    fetch: usize,
    skip: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    // A heap that covers the entire scan cannot discard candidates. With
    // external sorting available, merge the requested page directly instead.
    if skip > 0
        && fetch > ctx.config.batch_size
        && ctx.spill_runtime.is_some()
        && matches!(input, PhysicalPlan::Scan { spec } if ctx.catalog.get(&spec.table_name)
            .and_then(|src| src.row_count_upper_bound()).is_some_and(|rows| rows <= fetch as u64))
    {
        return execute_ordered_sort(Some(plan), input, exprs, ctx, false, skip, Some(fetch));
    }
    let metrics = OperatorMetrics::new_arc();
    ctx.register_operator(&metrics);
    let ctx = &ctx.for_operator(&metrics).child(0);
    let programs = SortPrograms::new(Arc::new(exprs.to_vec()));
    let schema = Arc::new(input.schema());
    let cutoff = crate::operators::sort::TopNCutoff::new(exprs, fetch, ctx.memory_pool.clone());
    let pipe_res = run_streaming_pipeline(
        input,
        PipelineSinkKind::TopN(
            fetch,
            Arc::clone(&schema),
            programs,
            Arc::clone(&metrics),
            cutoff.clone(),
        ),
        ctx,
    )?;
    // Ingestion is over. Release the published cutoff before the merge, which may need its
    // memory; the drivers drop their own handles as the merge starts.
    if let Some(cutoff) = cutoff {
        metrics.record_topn(&crate::metrics::TopNCounters {
            pruned_splits: cutoff.pruned_splits(),
            ..Default::default()
        });
        cutoff.retire();
    }
    let GlobalSinkResult::TopNStates(states) = pipe_res.sink_result else {
        unreachable!()
    };
    let _flow_op = crate::flow::enter_op(&metrics);
    let merge = metrics.phase(
        crate::metrics::phase::Phase::Merge,
        ctx.config.host.as_ref(),
    );
    let out_batches = merge_topn_states(
        states,
        FinishSortParams {
            schema,
            sort_exprs: exprs,
            batch_size: ctx.config.batch_size,
            drivers: ctx.config.num_drivers,
            fetch: Some(fetch),
            skip,
            memory_pool: ctx.memory_pool.clone(),
            spill_runtime: ctx.spill_runtime.clone(),
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
            metrics: &metrics,
        },
    )?;
    drop(merge);
    let node_prof = ExecutionProfileNode {
        kind: Kind::TopN,
        rf_meta: Default::default(),
        operator: format!("TopNExec (fetch={fetch})"),
        metrics: metrics.snapshot(),
        children: vec![pipe_res.profile],
    };
    Ok((out_batches, node_prof))
}

pub(crate) fn ordered_range(plan: &PhysicalPlan) -> bool {
    let PhysicalPlan::Limit { input, skip, fetch } = plan else {
        return false;
    };
    match input.as_ref() {
        PhysicalPlan::Sort { .. } => *skip > 0 || fetch.is_some_and(|n| n > 0),
        PhysicalPlan::TopN { .. } if *skip > 0 => true,
        _ => false,
    }
}
