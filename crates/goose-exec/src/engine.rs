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

//! Drive a physical plan on one node. The local entry points and distributed
//! worker share the node dispatcher in `execute_node_stream`.
//!
//! Follow `pipeline/decompose.rs` to see where a pipeline stops, `steps.rs`
//! for streaming transformations, and `pipeline/stage.rs` for driver execution.
//! The implementations that process batches live in `operators/`.

pub mod affinity;
mod context;
pub(crate) mod grouping;
pub mod pipeline;
pub(crate) mod pull;
pub(crate) mod recursive_union;
pub mod result_worker;
pub(crate) mod set_op_dedup;
pub(crate) mod sort_exec;
pub(crate) mod steps;
pub(crate) mod subquery_join;
pub(crate) mod variant_projection;
pub(crate) mod witness;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

pub use context::CancelFlag;
pub(crate) use context::CteResults;
pub use context::ExchangeBatchStream;
pub use context::ExchangeStreamOverride;
pub use context::ExecutionContext;
pub(crate) use context::LocalFlowScope;
pub use context::ProfileStart;
pub use context::RemoteSinkAbortCleanup;
pub use context::SinkStagingCleanup;
pub use context::StagedSinkContext;
pub(crate) use context::ensure_tracked_flow_budget;
pub use context::sink_summary_to_batch;
use context::spill_guidance;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::WindowExpr;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkRuntime;
use goose_vector::Vector;
use grouping::GroupingRequest;
use grouping::bare_column_index;
use grouping::execute_grouping;
use grouping::partial::PartialSink;
use grouping::partial::try_streaming_partial;
use parking_lot::Mutex;
use pipeline::PipelineSinkKind;
use pipeline::decompose_pipeline;
use pipeline::run_decomposed_pipeline;
use pipeline::run_streaming_pipeline;
pub use pull::BoundedBatchCollector;
pub use pull::LocalStreamContext;
pub use pull::PhysicalPlanStream;
pub use pull::RootOutput;
pub use pull::StreamCancelHandle;
pub use pull::execute_physical_plan_stream;
pub use pull::execute_to_output;
use sort_exec::execute_ordered_sort;
use sort_exec::execute_ordered_topn;
use sort_exec::execute_sort_node;
use sort_exec::execute_sort_node_with_spill_output;
use sort_exec::open_ordered_sort_bypass;
use sort_exec::ordered_range;
pub(crate) use sort_exec::run_sort;
use steps::GlobalSinkResult;
use steps::StreamStep;

use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::config::FastPath;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::CompiledPartitioning;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::rollup;
use crate::operators::limit::LimitOp;
use crate::operators::sort::FinishSortParams;
use crate::operators::sort::SortOutput;
use crate::operators::sort::merge_topn_states;
use crate::operators::window;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::stage::StageShuffleSink;

pub fn execute_physical_plan(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(Vec<RowVector>, ExecutionProfile), ExecError> {
    let host = ctx.resolve_or_build_host();
    let _query = crate::pool::MorselThreadPool::enter_query_for_host(&host, &ctx.config.tenant);
    let started = ProfileStart::now();
    // The configured deadline covers the whole execution, merged with any tighter one
    // already active, so a driver parked on I/O still wakes when it expires.
    let _deadline = ctx.config.query_deadline.enter_for_host(host);
    let mut sink_summary = None;
    let cache = CteResults::default();
    let memory_pool =
        MemoryPool::for_execution(ctx.memory_pool.as_ref(), ctx.config.memory_limit_bytes);
    let mut flow = LocalFlowScope::start(plan, ctx, &memory_pool, true);
    let ctx = ExecutionContext {
        position: Some(crate::metrics::position::Position::root(plan)),
        cte_results: Some(&cache),
        memory_pool: Some(Arc::clone(&memory_pool)),
        flow_registry: flow.registry(),
        ..ctx.clone()
    };
    let (stream, profile_node) =
        execute_node_stream(plan, &ctx, &mut sink_summary).map_err(|e| spill_guidance(e, &ctx))?;
    let batches =
        BoundedBatchCollector::collect(&stream, &memory_pool, ctx.config.batch_size, &|| {
            ctx.check_cancelled()
        })
        .map_err(|e| spill_guidance(e, &ctx))?;
    let profile = finish_physical_profile(started, profile_node, sink_summary, &ctx, &memory_pool);
    flow.finish();
    Ok((batches, profile))
}

fn finish_physical_profile(
    started: ProfileStart,
    profile_node: ExecutionProfileNode,
    sink_summary: Option<SinkCommitInfo>,
    ctx: &ExecutionContext<'_>,
    memory_pool: &MemoryPool,
) -> ExecutionProfile {
    let (spilled_bytes, spill_files) = ctx
        .spill_runtime
        .as_ref()
        .map(|rt| (rt.bytes_spilled(), rt.files_created()))
        .unwrap_or((0, 0));
    let mut profile = ExecutionProfile {
        pipelines: Vec::new(),
        shuffle: None,
        task_tails: None,
        missing_shuffle_workers: Vec::new(),
        total_wall_ns: started.elapsed_ns(),
        query_timing: None,
        root: Some(profile_node),
        sink_summary,
        peak_memory_bytes: memory_pool.peak_bytes() as u64,
        spilled_bytes,
        spill_files,
        stage_telemetry: Vec::new(),
        exchange_profiles: HashMap::new(),
        aqe: Default::default(),
        speculation: Default::default(),
    };
    profile.collect_pipelines();
    profile.spilled_bytes = profile.aggregate_spilled_bytes();
    profile.spill_files = profile.aggregate_spill_files();
    profile
}

/// Direct pipeline morsels into per-driver writers. A blocking root keeps its
/// own result ordering and releases each finished batch to the shuffle.
pub fn execute_streaming_stage(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    stream: &dyn StageShuffleSink,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    let host = ctx.resolve_or_build_host();
    let _query = crate::pool::MorselThreadPool::enter_query_for_host(&host, &ctx.config.tenant);
    let root = ExecutionContext {
        position: Some(crate::metrics::position::Position::root(plan)),
        ..ctx.clone()
    };
    execute_streaming_stage_inner(plan, &root, stream).map_err(|err| spill_guidance(err, ctx))
}

fn execute_streaming_stage_inner(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    stream: &dyn StageShuffleSink,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    if let PhysicalPlan::OrderedProducer { input } = plan {
        return with_ordered_producer(&ctx.child(0), |ctx| {
            execute_streaming_stage_inner(input, ctx, stream)
        });
    }
    let cache = CteResults::default();
    let memory_pool =
        MemoryPool::for_execution(ctx.memory_pool.as_ref(), ctx.config.memory_limit_bytes);
    let ctx = ExecutionContext {
        cte_results: Some(&cache),
        memory_pool: Some(memory_pool),
        ..ctx.clone()
    };
    ctx.check_cancelled()?;
    if let Some(profile) = try_streaming_partial(plan, PartialSink::Shuffle(stream), &ctx)? {
        return Ok(profile);
    }
    if let Some(profile) = grouping::try_execute_partial_for_shuffle(plan, stream, &ctx)? {
        return Ok(profile);
    }
    if root_streams_through_pipeline(plan) {
        return Ok(run_streaming_pipeline(plan, PipelineSinkKind::Stream(stream), &ctx)?.profile);
    }
    let result = RootBatches::open(plan, &ctx, &mut None)?;
    let ordered = plan.produces_ordered_rows()
        && (!plan.order_depends_on_merge_join() || ctx.require_merge_join_order);
    let schedule = pipeline::output::drain(&result.rows, ordered, stream, &ctx)?;
    let mut profile = result.finish();
    profile.metrics.output_schedule = Some(Box::new(schedule));
    Ok(profile)
}

fn union_streams(plan: &PhysicalPlan) -> bool {
    let mut read_only = true;
    plan.visit(&mut |p| read_only &= !matches!(p, PhysicalPlan::Sink { .. }));
    read_only
}

fn root_streams_through_pipeline(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Union { .. } => union_streams(plan),
        PhysicalPlan::HashAgg {
            mode: crate::HashAggMode::Final,
            input,
            default_groups,
            ..
        } => default_groups.is_empty() && grouping::partial_agg_group_count(input).is_some(),
        PhysicalPlan::Window { .. } => steps::streams_row_numbers(plan),
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::Filter { .. }
        | PhysicalPlan::Unnest { .. }
        | PhysicalPlan::Expand { .. }
        | PhysicalPlan::Project { .. }
        | PhysicalPlan::Limit { .. }
        | PhysicalPlan::AsofJoin { .. } => true,
        PhysicalPlan::HashJoin { join_type, .. } => !join_type.appends_subquery_value(),
        _ => false,
    }
}

/// Convenience helper that executes a `PhysicalPlan::Sink` and returns the committed
/// [`SinkCommitInfo`] alongside [`ExecutionProfile`].
#[cfg(feature = "test-utils")]
pub fn execute_sink_plan(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(SinkCommitInfo, ExecutionProfile), ExecError> {
    let (_, profile) = execute_physical_plan(plan, ctx)?;
    let summary = profile
        .sink_summary
        .clone()
        .ok_or_else(|| ExecError::internal("PhysicalPlan did not produce a SinkCommitInfo"))?;
    Ok((summary, profile))
}

fn can_append_streaming_limit(plan: &PhysicalPlan) -> bool {
    if ordered_range(plan) {
        return false;
    }
    match plan {
        PhysicalPlan::Window { .. } => steps::streams_row_numbers(plan),
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::Filter { .. }
        | PhysicalPlan::Unnest { .. }
        | PhysicalPlan::Expand { .. }
        | PhysicalPlan::Project { .. }
        | PhysicalPlan::Limit { .. }
        | PhysicalPlan::AsofJoin { .. } => true,
        PhysicalPlan::HashJoin { join_type, .. } => !join_type.appends_subquery_value(),
        _ => false,
    }
}

pub(crate) fn execute_uncorrelated_single_build(
    right: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    if matches!(
        right,
        PhysicalPlan::Limit {
            skip: 0,
            fetch: Some(fetch),
            ..
        } if *fetch <= 2
    ) || !can_append_streaming_limit(right)
    {
        return execute_node_stream(right, ctx, sink_summary);
    }
    let (source, mut steps) = decompose_pipeline(right, ctx, vec![])?;
    let ordered = right.produces_ordered_rows()
        && !steps.iter().any(|s| {
            matches!(
                s,
                StreamStep::HashJoinProbe { .. } | StreamStep::CandidateJoin(_)
            )
        });
    steps.push(StreamStep::Limit {
        ordered_input: ordered,
        op: LimitOp::new(0, Some(2), OperatorMetrics::new_arc()),
        name: "LimitExec (skip=0, fetch=Some(2))".to_string(),
    });
    let pipe_res = run_decomposed_pipeline(source, steps, ordered, PipelineSinkKind::Collect, ctx)?;
    let GlobalSinkResult::Batches(batches) = pipe_res.sink_result else {
        unreachable!()
    };
    Ok((batches, pipe_res.profile))
}

fn execute_window(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    window_exprs: &[WindowExpr],
    partition_limit: Option<usize>,
    schema: &Schema,
    post_filter: Option<(crate::operators::filter::FilterOp, String)>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let metrics = OperatorMetrics::new_arc();
    ctx.register_operator(&metrics);
    let ctx = &ctx.for_operator(&metrics);
    let pipe = run_streaming_pipeline(
        input,
        PipelineSinkKind::WindowInput(
            Arc::clone(&metrics),
            window::RankPrefix::new(window_exprs, partition_limit),
        ),
        &ctx.child(0),
    )?;
    let GlobalSinkResult::Batches(batches) = pipe.sink_result else {
        return Err(ExecError::internal("Window input did not produce batches").into());
    };
    let start = ProfileStart::now();
    let check_cancel = || ctx.check_cancelled();
    let result = window::WindowStage {
        input_schema: Arc::new(input.schema()),
        exprs: window_exprs,
        limit: partition_limit,
        schema: Arc::new(schema.clone()),
        config: ctx.config,
        pool: ctx.memory_pool.clone(),
        runtime: ctx.spill_runtime.clone(),
        metrics: metrics.clone(),
        post_filter: post_filter.as_ref().map(|(op, _)| op),
        cancelled: ctx.effective_cancelled(),
        parent_cancelled: ctx.parent_cancelled,
        check_cancelled: &check_cancel,
    }
    .execute(batches)?;
    metrics.add_wall_ns(start.elapsed_ns());
    let operator = match plan {
        PhysicalPlan::Window { partial: true, .. } => "WindowExec (Partial)".into(),
        _ => "WindowExec".into(),
    };
    let window_profile = ExecutionProfileNode {
        kind: Kind::Window,
        rf_meta: Default::default(),
        operator,
        metrics: metrics.snapshot(),
        children: vec![pipe.profile],
    };
    let profile = match post_filter {
        Some((op, name)) => ExecutionProfileNode {
            kind: Kind::Filter,
            rf_meta: Default::default(),
            operator: name,
            metrics: op.metrics.snapshot(),
            children: vec![window_profile],
        },
        None => window_profile,
    };
    Ok((result, profile))
}

fn execute_cte_ref(
    id: u64,
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let cache = ctx
        .cte_results
        .ok_or_else(|| ExecError::internal("Missing query-scoped CTE cache"))?;
    let cell = cache.results.lock().entry(id).or_default().clone();
    let mut children = Vec::new();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_operator(&metrics);
    let ctx = &ctx.for_operator(&metrics);
    let batches = cell
        .rows
        .get_or_init(|| {
            let def = cache.defs.lock().get(&id).cloned();
            let def =
                def.ok_or_else(|| ExecError::internal(format!("Missing CTE definition {id}")))?;
            let (stream, profile) = execute_node_stream(
                &def,
                &ExecutionContext {
                    position: cell.position.clone(),
                    ..ctx.clone()
                },
                sink_summary,
            )
            .map_err(|error| (*error).clone())?;
            let start = ProfileStart::now();
            let buffer = SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                metrics.clone(),
                "MaterializeCte",
            )
            .coalesce(ctx.config.batch_size);
            let batches = stream
                .into_replayable(buffer, &|| ctx.check_cancelled())
                .map_err(|error| (*error).clone())?;
            metrics.add_wall_ns(start.elapsed_ns());
            children.push(profile);
            Ok(batches)
        })
        .as_ref()
        .map_err(|error| exn::Exn::new(error.clone()))?
        .reader(Arc::new(schema.clone()));
    ctx.check_cancelled()?;
    metrics.add_rows_out(batches.num_rows() as u64);
    metrics.add_batches_out(batches.num_batches() as u64);
    let (kind, operator) = if children.is_empty() {
        (Kind::CteScan { id: Some(id) }, format!("CteScan {id}"))
    } else {
        metrics.add_rows_in(batches.num_rows() as u64);
        metrics.add_batches_in(batches.num_batches() as u64);
        (
            Kind::MaterializeCte { id: Some(id) },
            format!("MaterializeCte {id}"),
        )
    };
    Ok((
        batches,
        ExecutionProfileNode {
            kind,
            rf_meta: Default::default(),
            operator,
            metrics: metrics.snapshot(),
            children,
        },
    ))
}

fn execute_cascading_rollup(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let PhysicalPlan::HashAgg {
        grouping_plan: rollup_grouping_plan,
        input: expand_input,
        group_exprs,
        aggr_exprs,
        mode,
        default_groups,
        schema,
        ..
    } = plan
    else {
        return Err(exn::Exn::new(ExecError::internal(
            "Cascading rollup requires a HashAgg plan",
        )));
    };
    let PhysicalPlan::Expand {
        input, projections, ..
    } = expand_input.as_ref()
    else {
        return Err(exn::Exn::new(ExecError::internal(
            "Cascading rollup needs an Expand layout",
        )));
    };
    let level0_grouped = match input.as_ref() {
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Partial | HashAggMode::Single | HashAggMode::Final,
            group_exprs: child_groups,
            default_groups: child_defaults,
            schema: child_schema,
            ..
        } if child_defaults.is_empty() && !projections.is_empty() => {
            let level0_keys: Vec<_> = projections[0][..group_exprs.len()]
                .iter()
                .filter(|e| matches!(e, Expr::Column { .. }))
                .collect();
            let mut seen = HashSet::new();
            level0_keys.len() == child_groups.len()
                && level0_keys.iter().all(|e| {
                    bare_column_index(e, child_schema)
                        .is_some_and(|idx| idx < child_groups.len() && seen.insert(idx))
                })
                && ctx
                    .config
                    .fast_paths
                    .select(FastPath::AggRollupGroupedInput)
        }
        _ => false,
    };
    let (mut source, profile, child_dicts) = match input.as_ref() {
        PhysicalPlan::HashAgg {
            grouping_plan: child_grouping_plan,
            default_key_positions,
            default_groups: child_defaults,
            input: child_in,
            group_exprs: child_groups,
            aggr_exprs: child_aggs,
            mode: child_mode @ (HashAggMode::Partial | HashAggMode::Single),
            schema: child_schema,
        } if level0_grouped && child_defaults.is_empty() => grouping::execute_grouping_keep_dicts(
            GroupingRequest {
                plan: Some(input.as_ref()),
                input: child_in,
                grouping_plan: Some(child_grouping_plan),
                group_exprs: child_groups.clone(),
                aggr_exprs: child_aggs,
                mode: child_mode.clone(),
                schema: child_schema,
                default_groups: child_defaults,
                default_key_positions,
                operator: format!("HashAggExec ({child_mode:?})"),
                needed_output_cols: None,
                positional_input: None,
            },
            &ctx.child(0),
        )?,
        _ => {
            let (s, p) = execute_node_stream(input, &ctx.child(0), sink_summary)?;
            (s, p, Vec::new())
        }
    };
    let metrics = OperatorMetrics::new_arc();
    ctx.register_operator(&metrics);
    let ctx = &ctx.for_operator(&metrics);
    let _flow_op = crate::flow::enter_op(&metrics);
    let start = ProfileStart::now();

    let mut rollup_input_schema = input.schema();
    let mut kept_dicts = Vec::new();
    let mut unified_reservations = Vec::new();
    let mut decode_slots: Vec<Option<Vector>> = vec![None; group_exprs.len()];
    let input = if !child_dicts.is_empty() {
        let mut decode_now = Vec::new();
        for mut dict in child_dicts {
            let child_slot = dict.group_slot;
            if let Some(slot) = rollup_grouping_plan
                .rollup_dict_passthrough
                .get(child_slot)
                .copied()
                .flatten()
            {
                rollup_input_schema.fields[child_slot].data_type = dict.code_type.clone();
                decode_slots[slot] = Some(dict.labels().clone());
                dict.group_slot = slot;
                kept_dicts.push(dict);
            } else {
                decode_now.push(dict);
            }
        }
        if !decode_now.is_empty() {
            source = grouping::dictionary::decode_all(
                &mut decode_now,
                source,
                &rollup_input_schema,
                ctx,
                &metrics,
            )?;
        }
        // Drain the child on this thread into a spillable buffer. Rollup drivers then claim
        // charged batches from it and release each one after ingestion.
        source.into_buffer(
            SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                metrics.clone(),
                "CascadingRollupInput",
            ),
            &|| ctx.check_cancelled(),
        )?
    } else {
        let unified = grouping::dictionary::drain_and_unify_rollup_input(
            source,
            &rollup_input_schema,
            projections,
            group_exprs.len(),
            default_groups,
            ctx,
            &metrics,
        )?;
        rollup_input_schema = unified.schema;
        decode_slots = unified.decode_slots;
        unified_reservations = unified.reservations;
        unified.stream
    };
    metrics.add_rows_in(input.num_rows() as u64);
    let mut output = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        metrics.clone(),
        "RollupOutput",
    );
    let (partial_types_buf, prune_spec) = match mode {
        HashAggMode::RollupPartial(types) => (Some(types.as_slice()), None),
        HashAggMode::RollupPrunedPartial(spec) => (None, Some(spec.as_ref())),
        _ => (None, None),
    };
    let pruned_types: Vec<DataType> = prune_spec
        .map(|s| {
            s.final_schema.fields[group_exprs.len().min(s.final_schema.len())..]
                .iter()
                .map(|f| f.data_type.clone())
                .collect()
        })
        .unwrap_or_default();
    let partial_result_types =
        partial_types_buf.or_else(|| prune_spec.map(|_| pruned_types.as_slice()));
    rollup::execute(
        input,
        rollup_input_schema,
        rollup::RollupPlan {
            sets: projections,
            groups: group_exprs,
            args: aggr_exprs,
            schema,
            defaults: default_groups,
            partial_result_types,
            prune: prune_spec,
            decode_slots: &decode_slots,
            level0_grouped,
        },
        rollup::RollupResources {
            config: ctx.config,
            shard: ctx.worker_shard,
            pool: ctx.memory_pool.as_ref(),
            spill_runtime: ctx.spill_runtime.as_ref(),
            cancel: rollup::RollupCancel {
                cancelled: ctx.effective_cancelled(),
                parent_cancelled: ctx.parent_cancelled,
            },
        },
        &mut output,
    )?;
    // Keep dictionary label reservations alive while `output` acquires shared slab leases.
    drop(kept_dicts);
    drop(unified_reservations);
    let out = output.finish()?;
    metrics.add_rows_out(out.num_rows() as u64);
    metrics.add_wall_ns(start.elapsed_ns());
    Ok((
        out,
        ExecutionProfileNode {
            kind: Kind::HashAgg(AggProfile::CascadingRollup),
            rf_meta: Default::default(),
            operator: "CascadingRollupExec".into(),
            metrics: metrics.snapshot(),
            children: vec![profile],
        },
    ))
}

fn execute_distinct(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    partial: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let schema = input.schema();
    let (rows, mut profile) = if schema.fields.is_empty() {
        let (source, mut steps) = decompose_pipeline(input, &ctx.child(0), vec![])?;
        let metrics = OperatorMetrics::new_arc();
        ctx.register_operator(&metrics);
        steps.push(StreamStep::Limit {
            ordered_input: false,
            op: LimitOp::new(0, Some(1), metrics),
            name: "DistinctExec".into(),
        });
        let pipe = run_decomposed_pipeline(source, steps, false, PipelineSinkKind::Collect, ctx)?;
        let GlobalSinkResult::Batches(rows) = pipe.sink_result else {
            unreachable!()
        };
        (rows, pipe.profile)
    } else {
        let positional = schema.with_global_ids();
        execute_grouping(
            GroupingRequest {
                plan: Some(plan),
                input,
                grouping_plan: None,
                group_exprs: positional.fields.iter().map(goose_ir::col_ref).collect(),
                aggr_exprs: &[],
                mode: HashAggMode::Single,
                schema: &schema,
                default_groups: &[],
                default_key_positions: &[],
                operator: "DistinctExec".into(),
                needed_output_cols: None,
                positional_input: Some(&positional),
            },
            ctx,
        )?
    };
    profile.kind = Kind::Distinct { partial };
    Ok((rows, profile))
}

/// A terminal sorted result can leave its final merge paused between batches. Interior
/// operators can require replay or retain memory and keep their spillable output.
pub(crate) struct RootBatches {
    pub(crate) rows: BatchStream,
    pub(crate) profile: ExecutionProfileNode,
    pub(crate) sort_metrics: Option<Arc<OperatorMetrics>>,
}

impl RootBatches {
    pub(crate) fn open(
        plan: &PhysicalPlan,
        ctx: &ExecutionContext<'_>,
        summary: &mut Option<SinkCommitInfo>,
    ) -> exn::Result<Self, ExecError> {
        if let PhysicalPlan::Sort { input, exprs } = plan {
            if input.ordered_on(exprs) {
                return open_ordered_sort_bypass(input, &ctx.child(0), summary);
            }
            let metrics = OperatorMetrics::new_arc();
            ctx.register_operator(&metrics);
            let (rows, profile) = run_sort(
                input,
                exprs,
                &ctx.for_operator(&metrics).child(0),
                SortOutput::Pull,
                false,
                0..usize::MAX,
                metrics.clone(),
            )?;
            Ok(Self {
                rows,
                profile,
                sort_metrics: Some(metrics),
            })
        } else {
            let (rows, profile) = execute_node_stream(plan, ctx, summary)?;
            Ok(Self {
                rows,
                profile,
                sort_metrics: None,
            })
        }
    }

    fn finish(mut self) -> ExecutionProfileNode {
        if let Some(metrics) = self.sort_metrics {
            self.profile.metrics = metrics.snapshot();
        }
        self.profile
    }
}

fn configure_sink_writer(
    writer: &mut dyn goose_vector::SinkDriverWriter,
    ctx: &ExecutionContext<'_>,
) {
    writer.set_cancelled(ctx.shared_cancelled());
    writer.set_io_wait(|signal, observed| {
        let block = crate::pool::DriverBlock::sink_io(Some(crate::pool::DriverTicket::from_io(
            signal, observed,
        )));
        if crate::pool::credit::in_continuation() {
            crate::pool::credit::checkpoint(Some(block)).map_err(|e| {
                let error = goose_vector::IoError::new(e.code, e.message.clone());
                e.raise(error)
            })
        } else {
            block.wait_local();
            Ok(())
        }
    });
    if let Some(pool) = ctx.memory_pool.as_ref().filter(|p| p.is_bounded()) {
        let pool = pool.clone();
        let target_work_bytes = (pool.limit_bytes() / ctx.config.num_drivers.max(1) / 4)
            .max((pool.limit_bytes() / 2).min(64 * 1024))
            .max(1);
        writer.set_memory_reservations(goose_vector::SinkMemoryReservations {
            target_work_bytes,
            create: Arc::new(move || {
                let mut reservation = MemoryReservation::new(Some(pool.clone()), "Parquet COPY");
                Box::new(move |bytes| {
                    reservation.try_resize(bytes).map_err(|e| {
                        let error = goose_vector::IoError::new(e.code, e.message.clone());
                        e.raise(error)
                    })
                })
            }),
        });
    }
}

fn execute_sink_node(
    input: &PhysicalPlan,
    spec: &SinkSpec,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(Vec<RowVector>, ExecutionProfileNode), ExecError> {
    let _deadline = ctx
        .config
        .query_deadline
        .enter_for_optional_host(ctx.host());
    ctx.check_cancelled()?;
    let runtime = ctx.sink_runtime.as_ref().ok_or_else(|| {
        ExecError::internal(
            "PhysicalPlan::Sink requires a SinkRuntime configured on ExecutionContext",
        )
    })?;
    let input_schema = Arc::new(input.schema());
    let spec_arc = Arc::new(spec.clone());
    let metrics = OperatorMetrics::new_arc();
    ctx.register_operator(&metrics);
    let worker_id = ctx.worker_shard.map_or(0, |(w, _)| w);
    let is_staged = ctx.staged_sink.is_some();
    if !is_staged {
        runtime
            .prepare_remote_sink(spec, &input_schema)
            .map_err(ExecError::from_io)?;
    }
    let run_id = ctx
        .staged_sink
        .as_ref()
        .map(|s| s.run_id.clone())
        .unwrap_or_else(|| runtime.new_run_id());
    let staging_dir = ctx
        .staged_sink
        .as_ref()
        .and_then(|stage| stage.attempt_dir.clone())
        .unwrap_or_else(|| runtime.staging_dir_for(&spec.target_path, &run_id));
    let _staging_cleanup = (!is_staged).then(|| SinkStagingCleanup {
        runtime: Arc::clone(runtime),
        staging_dir: staging_dir.clone(),
    });
    let mut remote_abort_cleanup =
        (!is_staged).then(|| RemoteSinkAbortCleanup::new(runtime.as_ref(), spec, &run_id));
    let shared_writer = if runtime.is_single_file_target(spec) {
        let mut w = runtime
            .open_driver_writer(spec, &input_schema, &staging_dir, worker_id, 0)
            .map_err(ExecError::from_io)?;
        configure_sink_writer(w.as_mut(), ctx);
        Some(Arc::new(Mutex::new(w)))
    } else {
        None
    };

    let pipe_res = run_streaming_pipeline(
        input,
        PipelineSinkKind::TableSink {
            runtime: Arc::clone(runtime),
            spec: Arc::clone(&spec_arc),
            input_schema: Arc::clone(&input_schema),
            staging_dir: staging_dir.clone(),
            worker_id,
            shared_writer,
            metrics: Arc::clone(&metrics),
        },
        &ctx.child(0),
    )?;
    let GlobalSinkResult::SinkOutcomes(outcomes) = pipe_res.sink_result else {
        unreachable!()
    };

    let op_name = format!(
        "SinkExec ({}, {}, {})",
        spec.format.as_str(),
        spec.write_mode.as_str(),
        spec.options.profile.as_str()
    );
    if let Some(staged) = &ctx.staged_sink {
        staged.outcomes.lock().extend(outcomes);
        return Ok((
            vec![],
            ExecutionProfileNode {
                kind: Kind::Sink,
                rf_meta: Default::default(),
                operator: op_name,
                metrics: metrics.snapshot(),
                children: vec![pipe_res.profile],
            },
        ));
    }

    ctx.check_cancelled()?;
    let t_commit = ProfileStart::now();
    let result = runtime.commit_sink_local(spec, &input_schema, &outcomes);
    if let Some(cleanup) = &mut remote_abort_cleanup {
        cleanup.observe_commit(&result);
    }
    let summary = result.map_err(ExecError::from_io)?;
    metrics.add_rows_out(1);
    metrics.add_batches_out(1);
    metrics.add_wall_ns(t_commit.elapsed_ns());

    let batch = sink_summary_to_batch(&summary)?;
    *sink_summary = Some(summary);

    Ok((
        vec![batch],
        ExecutionProfileNode {
            kind: Kind::Sink,
            rf_meta: Default::default(),
            operator: op_name,
            metrics: metrics.snapshot(),
            children: vec![pipe_res.profile],
        },
    ))
}

pub(crate) fn execute_node(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(Vec<RowVector>, ExecutionProfileNode), ExecError> {
    let (batches, profile) = execute_node_stream(plan, ctx, sink_summary)?;
    Ok((batches.into_batches()?, profile))
}

fn buffer_batches(
    batches: Vec<RowVector>,
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
    label: &'static str,
) -> exn::Result<BatchStream, ExecError> {
    let mut buffer = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(metrics),
        label,
    );
    buffer.extend(batches)?;
    buffer.finish()
}

fn buffer_profiled_batches(
    batches: Vec<RowVector>,
    mut profile: ExecutionProfileNode,
    ctx: &ExecutionContext<'_>,
    label: &'static str,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let metrics = OperatorMetrics::new_arc();
    let batches = buffer_batches(batches, ctx, &metrics, label)?;
    profile.metrics.merge_spills_from(&metrics.snapshot());
    Ok((batches, profile))
}

fn with_ordered_producer<T>(
    ctx: &ExecutionContext<'_>,
    run: impl FnOnce(&ExecutionContext<'_>) -> exn::Result<T, ExecError>,
) -> exn::Result<T, ExecError> {
    if ctx.worker_shard.is_some_and(|(_, n)| n != 1) {
        return Err(ExecError::internal("Ordered producer requires a single worker").into());
    }
    let config = ctx.config.clone().with_num_drivers(1);
    run(&ExecutionContext {
        config: &config,
        ..ctx.clone()
    })
}

pub(crate) fn execute_node_stream(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    ctx.check_cancelled()?;
    match plan {
        PhysicalPlan::OrderedProducer { input } => with_ordered_producer(&ctx.child(0), |ctx| {
            execute_node_stream(input, ctx, sink_summary)
        }),
        PhysicalPlan::HashJoin { join_type, .. } if join_type.appends_subquery_value() => {
            subquery_join::execute_subquery_join(plan, ctx, sink_summary)
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema,
            ..
        } if !steps::streams_row_numbers(plan) => execute_window(
            plan,
            input,
            window_exprs,
            *partition_limit,
            schema,
            None,
            ctx,
        ),
        PhysicalPlan::WithCtes { .. } => {
            let cache = ctx
                .cte_results
                .ok_or_else(|| ExecError::internal("Missing query-scoped CTE cache"))?;
            let (body, ctx) = cache.register_root_ctes(plan, ctx);
            execute_node_stream(body, &ctx, sink_summary)
        }
        PhysicalPlan::CteRef { id, schema, .. } => execute_cte_ref(*id, schema, ctx, sink_summary),
        PhysicalPlan::RecursiveUnion { .. } => recursive_union::execute(plan, ctx, sink_summary),
        PhysicalPlan::Limit { input, skip, fetch } if ordered_range(plan) => {
            let end = fetch.map(|n| skip.saturating_add(n));
            let (out, child) = match &**input {
                PhysicalPlan::Sort {
                    input: sort_in,
                    exprs,
                } => execute_ordered_sort(
                    Some(input),
                    sort_in,
                    exprs,
                    &ctx.child(0),
                    false,
                    *skip,
                    end,
                )?,
                PhysicalPlan::TopN {
                    input: topn_in,
                    exprs,
                    fetch: top,
                } => execute_ordered_topn(
                    input,
                    topn_in,
                    exprs,
                    (*top).min(end.unwrap_or(usize::MAX)),
                    *skip,
                    &ctx.child(0),
                )?,
                _ => unreachable!(),
            };
            let metrics = OperatorMetrics::new_arc();
            ctx.register_operator(&metrics);
            metrics.add_rows_out(out.num_rows() as u64);
            metrics.add_batches_out(out.num_batches() as u64);
            Ok((
                out,
                ExecutionProfileNode {
                    kind: Kind::Limit,
                    operator: format!("LimitExec (skip={skip}, fetch={fetch:?})"),
                    rf_meta: Default::default(),
                    metrics: metrics.snapshot(),
                    children: vec![child],
                },
            ))
        }
        // Streaming sink -> Collect
        PhysicalPlan::Window { .. }
        | PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::Filter { .. }
        | PhysicalPlan::Unnest { .. }
        | PhysicalPlan::Expand { .. }
        | PhysicalPlan::Project { .. }
        | PhysicalPlan::HashJoin { .. }
        | PhysicalPlan::AsofJoin { .. }
        | PhysicalPlan::Limit { .. } => {
            let pipe_res = run_streaming_pipeline(plan, PipelineSinkKind::Collect, ctx)?;
            let GlobalSinkResult::Batches(batches) = pipe_res.sink_result else {
                unreachable!()
            };
            Ok((batches, pipe_res.profile))
        }
        PhysicalPlan::HashAgg {
            mode:
                HashAggMode::Rollup
                | HashAggMode::RollupPartial(_)
                | HashAggMode::RollupPrunedPartial(_),
            ..
        } => execute_cascading_rollup(plan, ctx, sink_summary),
        PhysicalPlan::HashAgg {
            grouping_plan,
            default_key_positions,
            default_groups,
            input,
            group_exprs,
            aggr_exprs,
            mode,
            schema,
        } => {
            if let Some((left_plan, fused)) = set_op_dedup::SetOpDedup::try_build(plan, ctx)? {
                let (source, mut steps) = pipeline::decompose_pipeline(left_plan, ctx, vec![])?;
                steps.push(StreamStep::SetOpDedup(Box::new(fused)));
                let pipe_res = pipeline::run_decomposed_pipeline(
                    source,
                    steps,
                    false,
                    PipelineSinkKind::Collect,
                    ctx,
                )?;
                let GlobalSinkResult::Batches(batches) = pipe_res.sink_result else {
                    unreachable!()
                };
                return Ok((batches, pipe_res.profile));
            }
            execute_grouping(
                GroupingRequest {
                    plan: Some(plan),
                    input,
                    grouping_plan: Some(grouping_plan),
                    group_exprs: group_exprs.clone(),
                    aggr_exprs,
                    mode: mode.clone(),
                    schema,
                    default_groups,
                    default_key_positions,
                    operator: format!("HashAggExec ({mode:?})"),
                    needed_output_cols: None,
                    positional_input: None,
                },
                ctx,
            )
        }
        PhysicalPlan::TopN {
            input,
            exprs,
            fetch,
        } => execute_ordered_topn(plan, input, exprs, *fetch, 0, ctx),
        PhysicalPlan::Sort { input, exprs } => execute_sort_node(plan, input, exprs, ctx),
        PhysicalPlan::Distinct { input, partial } => execute_distinct(plan, input, *partial, ctx),
        PhysicalPlan::Union { inputs, schema } => {
            pipeline::execute_filtered_union(inputs, schema, &[], ctx, sink_summary)
        }
        PhysicalPlan::Exchange {
            input,
            partitioning,
        } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_operator(&metrics);
            let ctx = &ctx.for_operator(&metrics);
            let t0 = ProfileStart::now();
            let (in_batches, child_prof) = execute_node_stream(input, &ctx.child(0), sink_summary)?;
            let rr = AtomicUsize::new(0);
            let mut out = SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(&metrics),
                "ShuffleExchangeOutput",
            );
            let compiled =
                CompiledPartitioning::new(partitioning).with_pool(ctx.memory_pool.as_ref());
            let mut in_rows = 0u64;
            while let Some(b) = in_batches.next_batch()? {
                in_rows += b.active_rows() as u64;
                compiled.scatter_batch_compiled(
                    b,
                    ctx.config.hash_partitions,
                    &rr,
                    0,
                    &|| ctx.check_cancelled(),
                    |_, pb| out.push(pb),
                )?;
            }
            metrics.add_rows_in(in_rows);
            metrics.add_rows_out(in_rows);
            metrics.add_wall_ns(t0.elapsed_ns());
            Ok((
                out.finish()?,
                ExecutionProfileNode {
                    kind: Kind::ShuffleExchange,
                    rf_meta: Default::default(),
                    operator: format!("ShuffleExchangeExec ({partitioning})"),
                    metrics: metrics.snapshot(),
                    children: vec![child_prof],
                },
            ))
        }
        PhysicalPlan::Sink { input, spec } => {
            let (batches, profile) = execute_sink_node(input, spec, ctx, sink_summary)?;
            buffer_profiled_batches(batches, profile, ctx, "SinkOutput")
        }
    }
}
