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

use std::sync::Arc;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_vector::RowVector;

use crate::ProfileHashAggMode;
use crate::ProfileOperatorKind;
use crate::config::FastPath;
use crate::engine::ExecutionContext;
use crate::engine::grouping::GroupingOutput;
use crate::engine::grouping::GroupingRequest;
use crate::engine::grouping::execute::try_push_scan_aggregates_or_narrow_decimals;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::decompose_pipeline;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::pull::PhysicalPullSink;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::primitives::pipeline::FusedAggPlan;
use crate::primitives::pipeline::PartialBatch;
use crate::primitives::pipeline::StreamingPartial;
use crate::stage::StageDriverWriter;
use crate::stage::StageShuffleSink;

#[derive(Clone, Copy)]
pub enum PartialSink<'a> {
    Shuffle(&'a dyn StageShuffleSink),
    Pull(&'a PhysicalPullSink),
}

pub(crate) fn try_streaming_partial(
    plan: &PhysicalPlan,
    target: PartialSink<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<ExecutionProfileNode>, ExecError> {
    let PhysicalPlan::HashAgg {
        input,
        group_exprs,
        aggr_exprs,
        mode: HashAggMode::Partial,
        schema,
        default_groups,
        ..
    } = plan
    else {
        return Ok(None);
    };
    // Driver-local partials depend on which morsels each driver happened to steal.
    // A worker-held checkpoint must reproduce the same group states on replacement.
    if matches!(target, PartialSink::Shuffle(s) if s.needs_reproducible_output()) {
        return Ok(None);
    }
    if !default_groups.is_empty() {
        return Ok(None);
    }
    let metrics = OperatorMetrics::new_arc();
    ctx.register_operator(&metrics);
    let ctx = &ctx.for_operator(&metrics).child(0);
    let input_schema = input.schema();
    let mut exec = HashAggExec::new(
        group_exprs.clone(),
        aggr_exprs,
        &input_schema,
        HashAggMode::Partial,
        Arc::new(schema.clone()),
        ctx.config.aggregate_partitions(),
        Arc::clone(&metrics),
    )?
    .with_memory_pool(ctx.memory_pool.as_ref())
    .with_fast_paths(&ctx.config.fast_paths);
    let fast_paths = &ctx.config.fast_paths;
    if !exec.can_streaming_partial_flush() || !fast_paths.enabled(FastPath::AggStreamingPartial) {
        return Ok(None);
    }

    let (mut source, mut steps) = decompose_pipeline(input, ctx, vec![])?;
    let pushed = steps.is_empty()
        && try_push_scan_aggregates_or_narrow_decimals(
            &mut source,
            &mut exec,
            &input_schema,
            aggr_exprs,
            true,
            &metrics,
            ctx,
        )?;
    let lanes = if pushed || exec.group_exprs.is_empty() {
        None
    } else {
        super::standard::compile_terminal(&exec, &source, &mut steps, ctx, true)
    };
    let (sink, operator) = if pushed {
        // The scan already emits one partial state per morsel, so nothing is left to group.
        let sink = match target {
            PartialSink::Shuffle(stream) => PipelineSinkKind::Stream(stream),
            PartialSink::Pull(sink) => PipelineSinkKind::Pull(sink),
        };
        (sink, "HashAggExec (Partial)")
    } else {
        // Streamed partial keys may repeat. Materialized partial aggregation retains its
        // normal uniqueness guarantees and remains eligible for local passthrough.
        fast_paths.record(FastPath::AggStreamingPartial);
        let sink = PipelineSinkKind::HashAggStreamingPartial(Arc::new(exec), target, lanes.clone());
        (sink, "HashAggExec (StreamingPartial)")
    };
    let result = run_decomposed_pipeline(source, steps, false, sink, ctx)?;
    Ok(Some(ExecutionProfileNode {
        kind: ProfileOperatorKind::HashAgg(ProfileHashAggMode::Partial),
        rf_meta: Default::default(),
        operator: operator.into(),
        metrics: metrics.snapshot(),
        children: vec![match lanes {
            Some(plan) => plan.tail_profile(result.profile),
            None => result.profile,
        }],
    }))
}

enum PartialOutput<'a> {
    Shuffle(Box<dyn StageDriverWriter + 'a>),
    Pull(&'a PhysicalPullSink),
}

impl PartialOutput<'_> {
    fn push(
        &mut self,
        batch: RowVector,
        donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Shuffle(writer) => writer.push(batch),
            Self::Pull(sink) => sink.push_with_charge(batch, donor),
        }
    }

    fn is_shuffle(&self) -> bool {
        matches!(self, Self::Shuffle(_))
    }

    fn finish(self) -> exn::Result<(), ExecError> {
        match self {
            Self::Shuffle(writer) => writer.finish(),
            Self::Pull(_) => Ok(()),
        }
    }
}

fn streaming_partial_driver_cap_for_memory(host_memory_bytes: Option<usize>) -> usize {
    host_memory_bytes
        .map(|bytes| (bytes / 64).clamp(32 << 20, 256 << 20))
        .unwrap_or(64 << 20)
}

/// Bytes a streaming partial keeps per driver before emitting groups. A partial only
/// pre-reduces shuffle volume, so a larger table mainly holds memory that an overlapped
/// consumer stage on the same worker needs for its decoders and final aggregation.
pub fn streaming_partial_driver_cap(host: &goose_ir::GlobalContext) -> usize {
    streaming_partial_driver_cap_for_memory(host.memory_capacity_bytes())
}

/// True when the query pool has less than a quarter of its limit left. The partial then
/// emits its groups early instead of holding memory that other operators must spill for.
fn pool_under_pressure(ctx: &ExecutionContext<'_>) -> bool {
    ctx.memory_pool
        .as_ref()
        .is_some_and(|pool| pool.is_bounded() && pool.available_bytes() < pool.limit_bytes() / 4)
}

pub struct DriverPartialAgg<'a> {
    pub(crate) exec: Arc<HashAggExec>,
    pub state: DriverAggState,
    reservation: MemoryReservation,
    output: PartialOutput<'a>,
    pub soft_limit: usize,
    flush_before_ingest: bool,
    batch_size: usize,
    flushed_any: bool,
    tiles: Option<Box<StreamingPartial>>,
}

impl<'a> DriverPartialAgg<'a> {
    pub fn new(
        exec: Arc<HashAggExec>,
        target: PartialSink<'a>,
        effective_drivers: usize,
        ctx: &ExecutionContext<'_>,
    ) -> Self {
        let state = exec.new_driver_state();
        let hard_limit = ctx
            .memory_pool
            .as_ref()
            .map_or(usize::MAX, |p| p.limit_bytes());
        let output = match target {
            PartialSink::Shuffle(shuffle) => PartialOutput::Shuffle(shuffle.boxed_writer()),
            PartialSink::Pull(sink) => PartialOutput::Pull(sink),
        };
        let flush_before_ingest =
            hard_limit != usize::MAX && exec.partial_accumulates_multiple_values();
        let driver_cap = match ctx.memory_pool.as_ref().and_then(|pool| pool.host()) {
            Some(host) => streaming_partial_driver_cap(host),
            None => streaming_partial_driver_cap_for_memory(ctx.config.host_memory_bytes),
        };
        Self {
            exec,
            state,
            reservation: MemoryReservation::new(ctx.memory_pool.clone(), "HashAggStreamingPartial"),
            output,
            soft_limit: (hard_limit / effective_drivers.max(1) / 2).clamp(1, driver_cap),
            flush_before_ingest,
            batch_size: ctx.config.batch_size.max(1),
            flushed_any: false,
            tiles: None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        !self.flushed_any
            && !self.state.has_groups()
            && !self.tiles.as_ref().is_some_and(|s| s.has_groups())
    }

    pub(crate) fn with_tiles(
        mut self,
        plan: Option<Arc<FusedAggPlan>>,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Self, ExecError> {
        if let Some(plan) = plan {
            self.tiles = Some(Box::new(StreamingPartial::new(
                Arc::clone(&self.exec),
                plan,
                ctx.memory_pool.clone(),
                self.soft_limit,
                self.batch_size,
            )?));
        }
        Ok(self)
    }

    #[cfg(feature = "test-utils")]
    pub fn ingest(
        &mut self,
        batch: &RowVector,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        self.consume(batch.clone(), ctx)
    }

    pub(crate) fn consume(
        &mut self,
        batch: RowVector,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        let Some(mut tiles) = self.tiles.take() else {
            return self.ordinary(&batch, ctx);
        };
        let result = tiles.ingest(batch, &|| ctx.check_cancelled(), &mut |out| {
            self.accept(out, ctx)
        });
        self.tiles = Some(tiles);
        result
    }

    fn accept(
        &mut self,
        batch: PartialBatch<'_>,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        match batch {
            PartialBatch::Input(rows) => self.ordinary(&rows, ctx),
            PartialBatch::Groups(grouped, donor) => {
                let n = grouped.active_rows();
                self.output.push(grouped, Some(donor))?;
                self.exec.metrics.add_rows_out(n as u64);
                self.exec.metrics.add_batches_out(1);
                self.flushed_any = true;
                Ok(())
            }
        }
    }

    fn flush_tiles(&mut self, ctx: &ExecutionContext<'_>) -> exn::Result<(), ExecError> {
        if let Some(mut tiles) = self.tiles.take() {
            let result = tiles.flush(&|| ctx.check_cancelled(), &mut |out| self.accept(out, ctx));
            self.tiles = Some(tiles);
            result?;
        }
        Ok(())
    }

    fn ordinary(
        &mut self,
        batch: &RowVector,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        self.exec.metrics.add_rows_in(rows as u64);
        self.exec.metrics.add_batches_in(1);
        if rows > 0 {
            self.ingest_slice(batch, ctx)?;
        }
        Ok(())
    }

    fn ingest_slice(
        &mut self,
        batch: &RowVector,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        ctx.check_cancelled()?;
        if self.flush_before_ingest && self.state.has_groups() {
            // A growing accumulator can outsize the pool after appending the next batch.
            // Emit the preceding rows before trying the next slice so a retry never
            // discards or replays an already accumulated fragment.
            self.flush(ctx)?;
        }
        let had_groups = self.state.has_groups();
        let (charge, state_bytes) = match self.exec.ingest_streaming_partial(
            &mut self.state,
            batch,
            &mut self.reservation,
        )? {
            crate::operators::hash_agg::Ingest::Denied(error) => {
                if had_groups {
                    self.flush(ctx)?;
                    return self.ingest_slice(batch, ctx);
                }
                (Err(error), 0)
            }
            crate::operators::hash_agg::Ingest::Applied => {
                let (private, slabs) = self.state.memory_breakdown();
                let bytes = slabs.values().copied().fold(private, usize::saturating_add);
                (self.reservation.resize_state(private, slabs), bytes)
            }
        };
        match charge {
            Ok(()) if state_bytes > self.soft_limit => self.flush(ctx),
            Ok(()) if self.state.has_groups() && pool_under_pressure(ctx) => self.flush(ctx),
            Ok(()) => Ok(()),
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                if had_groups {
                    // Emit both old and new groups together so this slice is never applied twice.
                    return self.flush(ctx);
                }
                self.reset();
                if batch.selection.is_some() {
                    // Grouping scratch still scales with physical rows in a sparse batch.
                    return self.ingest_slice(&batch.compact(), ctx);
                }
                if batch.num_rows <= 1 {
                    return Err(err);
                }
                let middle = batch.num_rows / 2;
                self.ingest_slice(&batch.slice(0, middle).compact(), ctx)?;
                self.ingest_slice(&batch.slice(middle, batch.num_rows - middle).compact(), ctx)
            }
            Err(err) => Err(err),
        }
    }

    fn reset(&mut self) {
        self.state = self.exec.new_driver_state();
        self.reservation.clear();
    }

    /// Emits the groups held so far. A pipeline calls this between union branches,
    /// after their drivers returned.
    pub(crate) fn flush_groups(
        &mut self,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        let shuffle = self.output.is_shuffle();
        outside_drivers(shuffle, || {
            self.flush_tiles(ctx)?;
            if self.state.has_groups() {
                self.flush(ctx)?;
            }
            Ok(())
        })
    }

    fn flush(&mut self, ctx: &ExecutionContext<'_>) -> exn::Result<(), ExecError> {
        let started = Instant::now();
        let _phase = self.exec.metrics.phase(
            crate::metrics::phase::Phase::Finalize,
            ctx.config.host.as_ref(),
        );
        let state = std::mem::replace(&mut self.state, self.exec.new_driver_state());
        let mut flush_reservation = std::mem::replace(
            &mut self.reservation,
            MemoryReservation::new(ctx.memory_pool.clone(), "HashAggStreamingPartial"),
        );
        let output = &mut self.output;
        let exec = &self.exec;
        state.for_each_batch(
            exec,
            &exec.output_schema,
            &HashAggMode::Partial,
            self.batch_size,
            &mut flush_reservation,
            |batch, donor| {
                ctx.check_cancelled()?;
                let rows = batch.active_rows() as u64;
                output.push(batch, Some(donor))?;
                exec.metrics.add_rows_out(rows);
                exec.metrics.add_batches_out(1);
                Ok(())
            },
        )?;
        self.flushed_any = true;
        exec.metrics
            .add_wall_ns(started.elapsed().as_nanos() as u64);
        Ok(())
    }

    /// Emits the remaining groups and closes the output once every driver returned.
    pub(crate) fn finish(
        mut self,
        emit_global_identity: bool,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        let shuffle = self.output.is_shuffle();
        outside_drivers(shuffle, move || {
            self.flush_tiles(ctx)?;
            if self.state.has_groups() || emit_global_identity {
                self.flush(ctx)?;
            }
            self.output.finish()
        })
    }
}

/// Runs a flush issued after the pipeline's drivers returned. A shuffle push waits
/// for exchange credit, so under a simulation the flush gets its own credit
/// continuation and suspends as a blocked driver instead of waiting on the only
/// thread. A pull output, and every native run, flush inline.
fn outside_drivers(
    shuffle: bool,
    work: impl FnOnce() -> exn::Result<(), ExecError> + Send,
) -> exn::Result<(), ExecError> {
    if shuffle {
        crate::pool::credit::cooperative(work)
    } else {
        work()
    }
}

/// Executes a root `HashAggMode::Partial` stage whose materialized groups feed a distributed
/// [`StageShuffleSink`].
pub(crate) fn try_execute_partial_for_shuffle(
    plan: &PhysicalPlan,
    stream: &dyn StageShuffleSink,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<ExecutionProfileNode>, ExecError> {
    let PhysicalPlan::HashAgg {
        grouping_plan,
        input,
        group_exprs,
        aggr_exprs,
        mode: HashAggMode::Partial,
        schema,
        default_groups,
        ..
    } = plan
    else {
        return Ok(None);
    };
    if group_exprs.is_empty() || !default_groups.is_empty() {
        return Ok(None);
    }
    let req = GroupingRequest {
        plan: Some(plan),
        input,
        grouping_plan: Some(grouping_plan),
        group_exprs: group_exprs.clone(),
        aggr_exprs,
        mode: HashAggMode::Partial,
        schema,
        default_groups,
        default_key_positions: &[],
        operator: "HashAggExec (Partial)".to_string(),
        needed_output_cols: None,
        positional_input: None,
    };
    match crate::engine::grouping::execute::execute_grouping_filtered_inner(
        req,
        ctx,
        crate::engine::grouping::execute::GroupingOptions {
            shuffle_stream: Some(stream),
            ..crate::engine::grouping::execute::GroupingOptions::default()
        },
    )? {
        GroupingOutput::Pipeline(source, steps) => {
            let res = run_decomposed_pipeline(
                source,
                steps,
                false,
                PipelineSinkKind::Stream(stream),
                ctx,
            )?;
            Ok(Some(res.profile))
        }
        GroupingOutput::Complete(rows, mut profile) => {
            let ordered = plan.produces_ordered_rows()
                && (!plan.order_depends_on_merge_join() || ctx.require_merge_join_order);
            profile.metrics.output_schedule = Some(Box::new(
                crate::engine::pipeline::output::drain(&rows, ordered, stream, ctx)?,
            ));
            Ok(Some(*profile))
        }
    }
}
