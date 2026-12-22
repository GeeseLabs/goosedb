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
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;

use super::GroupingOutput;
use super::GroupingRequest;
use super::dictionary::GroupDictionary;
use crate::ProfileHashAggMode;
use crate::ProfileOperatorKind;
use crate::config::FastPath;
use crate::distributed::shuffle::DriverShuffleWriter;
use crate::distributed::shuffle::StreamingShuffle;
use crate::engine::ExecutionContext;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::decompose_pipeline;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::pull::PhysicalPullSink;
use crate::engine::steps::DriverSink;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::apply_steps_and_feed_with_bytes;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::JoinProbeScratch;
use crate::planner::PhysicalPlan;

#[derive(Clone, Copy)]
pub enum PartialSink<'a> {
    Shuffle(&'a StreamingShuffle<'a>),
    Pull(&'a PhysicalPullSink),
}

pub(in crate::engine) fn try_streaming_partial(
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
    ctx.register_flow_plan(plan, &metrics);
    let exec = Arc::new(
        HashAggExec::new(
            group_exprs.clone(),
            aggr_exprs,
            &input.schema(),
            HashAggMode::Partial,
            Arc::new(schema.clone()),
            ctx.config.aggregate_partitions(),
            Arc::clone(&metrics),
        )?
        .with_memory_pool(ctx.memory_pool.as_ref())
        .with_fast_paths(&ctx.config.fast_paths),
    );
    if !exec.can_streaming_partial_flush()
        || !ctx.config.fast_paths.select(FastPath::AggStreamingPartial)
    {
        return Ok(None);
    }

    // Streamed partial keys may repeat. Materialized partial aggregation retains its
    // normal uniqueness guarantees and remains eligible for local passthrough.
    let (source, steps) = decompose_pipeline(input, ctx, vec![])?;
    let result = run_decomposed_pipeline(
        source,
        steps,
        false,
        PipelineSinkKind::HashAggStreamingPartial(exec, target),
        ctx,
    )?;
    Ok(Some(ExecutionProfileNode {
        kind: ProfileOperatorKind::HashAgg(ProfileHashAggMode::Partial),
        rf_meta: Default::default(),
        operator: "HashAggExec (StreamingPartial)".into(),
        metrics: metrics.snapshot(),
        children: vec![result.profile],
    }))
}

enum PartialOutput<'a> {
    Shuffle(Box<DriverShuffleWriter<'a>>),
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

/// Bytes a streaming partial keeps per driver before emitting groups. A partial only
/// pre-reduces shuffle volume, so a larger table mainly holds memory that an overlapped
/// consumer stage on the same worker needs for its decoders and final aggregation.
pub fn streaming_partial_driver_cap() -> usize {
    goose_ir::GlobalContext::current()
        .memory_capacity_bytes()
        .map(|bytes| (bytes / 64).clamp(32 << 20, 256 << 20))
        .unwrap_or(64 << 20)
}

/// True when the query pool has less than a quarter of its limit left. The partial then
/// emits its groups early instead of holding memory that other operators must spill for.
fn pool_under_pressure(ctx: &ExecutionContext<'_>) -> bool {
    ctx.memory_pool
        .as_ref()
        .is_some_and(|pool| pool.is_bounded() && pool.available_bytes() < pool.limit_bytes() / 4)
}

pub struct DriverPartialAgg<'a> {
    pub(in crate::engine) exec: Arc<HashAggExec>,
    pub state: DriverAggState,
    reservation: MemoryReservation,
    output: PartialOutput<'a>,
    pub soft_limit: usize,
    flush_before_ingest: bool,
    batch_size: usize,
    flushed_any: bool,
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
            PartialSink::Shuffle(shuffle) => PartialOutput::Shuffle(Box::new(shuffle.writer())),
            PartialSink::Pull(sink) => PartialOutput::Pull(sink),
        };
        let flush_before_ingest =
            hard_limit != usize::MAX && exec.partial_accumulates_multiple_values();
        Self {
            exec,
            state,
            reservation: MemoryReservation::new(ctx.memory_pool.clone(), "HashAggStreamingPartial"),
            output,
            soft_limit: (hard_limit / effective_drivers.max(1) / 2)
                .clamp(1, streaming_partial_driver_cap()),
            flush_before_ingest,
            batch_size: ctx.config.batch_size.max(1),
            flushed_any: false,
        }
    }

    pub(in crate::engine) fn is_empty(&self) -> bool {
        !self.flushed_any && !self.state.has_groups()
    }

    pub fn ingest(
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
    pub(in crate::engine) fn flush_groups(
        &mut self,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        if self.state.has_groups() {
            let shuffle = self.output.is_shuffle();
            outside_drivers(shuffle, || self.flush(ctx))?;
        }
        Ok(())
    }

    fn flush(&mut self, ctx: &ExecutionContext<'_>) -> exn::Result<(), ExecError> {
        let started = Instant::now();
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
    pub(in crate::engine) fn finish(
        mut self,
        emit_global_identity: bool,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        let shuffle = self.output.is_shuffle();
        outside_drivers(shuffle, move || {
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

/// Minimum estimated table rows on one worker before probing for high-cardinality partial bypass.
const PARTIAL_BYPASS_MIN_TOTAL_ROWS: usize = 256_000;
/// Target post-step rows accumulated across evenly strided morsels during the probe.
const PARTIAL_BYPASS_PROBE_ROWS: usize = 16_384;
/// Number of evenly spaced anchor slots across `fixed` so sorted tables (e.g., date-ordered fact
/// scans grouped by month/year) are sampled across the entire shard instead of one leading period.
const PARTIAL_BYPASS_STRIDE_SLOTS: usize = 8;
/// Minimum post-step rows before running the early-reject uniqueness check mid-morsel.
const PARTIAL_BYPASS_EARLY_REJECT_ROWS: usize = 4_096;
/// Minimum post-step rows required for a statistically stable Chao1 estimate.
const PARTIAL_BYPASS_MIN_PROBE_ROWS: usize = 8_192;
/// Maximum strided morsels inspected during the probe (primary strided pass + adjacent fallback).
pub const PARTIAL_BYPASS_MAX_PROBE_MORSELS: usize = 16;
/// Hard upper bound on raw scan rows read by the single-threaded probe, capping cold-disk overhead
/// on highly selective scans.
pub const PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS: usize = 262_144;
/// Minimum observed sample uniqueness (cuts clustered keys like `l_orderkey` immediately).
const PARTIAL_BYPASS_MIN_SAMPLE_UNIQUENESS: f64 = 0.92;
/// Minimum Chao1-predicted full-worker uniqueness (`< 10%` partial reduction).
const PARTIAL_BYPASS_MIN_PREDICTED_UNIQUENESS: f64 = 0.90;

/// Returns a deterministic sequence of strided morsel indices spanning `0..len`:
/// first `min(len, PARTIAL_BYPASS_STRIDE_SLOTS)` evenly spaced anchors, followed by their `+1`
/// neighbors if extra morsels are needed when some anchors are empty after filtering.
pub fn strided_probe_morsel_indices(len: usize, max_morsels: usize) -> Vec<usize> {
    let limit = len.min(max_morsels);
    if limit == 0 {
        return Vec::new();
    }
    let slots = len.min(PARTIAL_BYPASS_STRIDE_SLOTS);
    let mut out = Vec::with_capacity(limit);
    let mut seen = vec![false; len];
    for s in 0..slots {
        if out.len() >= limit {
            break;
        }
        let idx = s * len / slots;
        if !seen[idx] {
            seen[idx] = true;
            out.push(idx);
        }
    }
    for s in 0..slots {
        if out.len() >= limit {
            break;
        }
        let idx = (s * len / slots + 1) % len;
        if !seen[idx] {
            seen[idx] = true;
            out.push(idx);
        }
    }
    out
}

/// Predicts whether partial aggregation on `est_total_rows` rows would achieve `< 10%` row
/// reduction, using the Chao1 lower bound on true distinct group cardinality from a canonical
/// sample (`probe_rows`, `d_obs`, singletons `f1`, doubletons `f2`).
pub fn chao1_predicts_high_uniqueness(
    probe_rows: usize,
    d_obs: usize,
    f1: usize,
    f2: usize,
    est_total_rows: f64,
) -> bool {
    if probe_rows < PARTIAL_BYPASS_MIN_PROBE_ROWS || d_obs == 0 {
        return false;
    }
    let u_sample = (d_obs as f64) / (probe_rows as f64);
    if u_sample < PARTIAL_BYPASS_MIN_SAMPLE_UNIQUENESS {
        return false;
    }
    let d_hat = if f2 > 0 {
        (d_obs as f64) + (f1 as f64) * (f1 as f64) / (2.0 * (f2 as f64))
    } else {
        (d_obs as f64) + (f1 as f64) * (f1.saturating_sub(1) as f64) / 2.0
    };
    let n = est_total_rows.max(probe_rows as f64);
    let x = n / d_hat.max(1.0);
    let u_pred = if x < 1e-6 {
        1.0 - 0.5 * x
    } else {
        (1.0 - (-x).exp()) / x
    };
    u_pred >= PARTIAL_BYPASS_MIN_PREDICTED_UNIQUENESS
}

fn steps_are_probe_safe(steps: &[StreamStep]) -> bool {
    steps.iter().all(|step| match step {
        StreamStep::RuntimeFilter { .. }
        | StreamStep::UnionSemiFilter { .. }
        | StreamStep::Filter { .. }
        | StreamStep::Project { .. }
        | StreamStep::FusedFilterProject(_)
        | StreamStep::ElidedJoinProject { .. }
        | StreamStep::Expand(_)
        | StreamStep::Unnest(_)
        | StreamStep::NotIn(_)
        | StreamStep::CandidateJoin(_) => true,
        StreamStep::HashJoinProbe { table, .. } => {
            !crate::operators::hash_join::emits_build_after_probe(table.join_type)
        }
        StreamStep::UniqueGroup { .. }
        | StreamStep::PartialPassthrough { .. }
        | StreamStep::SetOpDedup(_)
        | StreamStep::RowNumbers { .. }
        | StreamStep::Limit { .. } => false,
    })
}

/// Runs a deterministic strided Chao1 probe across evenly spaced morsels of an immutable,
/// repeatable fixed table scan feeding a `HashAggMode::Partial` shuffle stage.
///
/// The probe borrows `source` immutably, reads at most `PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS` raw
/// rows without buffering batches in memory, and leaves `fixed` intact so the parallel pipeline
/// executes either `PartialPassthrough` or normal `HashAgg` with exact row conservation.
pub fn try_bypass_partial_for_shuffle(
    agg_exec: &HashAggExec,
    dictionaries: &mut Vec<GroupDictionary>,
    output_schema: &Schema,
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<StreamStep>, ExecError> {
    if !agg_exec.can_bypass_partial() || !steps_are_probe_safe(steps) {
        return Ok(None);
    }
    let PipelineSource::Table {
        source: tbl_src,
        morsels: ScanMorsels::Fixed(fixed),
        output_schema: scan_schema,
        ..
    } = source
    else {
        return Ok(None);
    };
    if fixed.len() < 2 {
        return Ok(None);
    }
    let total_est_rows: usize = fixed
        .iter()
        .map(|m| m.estimated_rows().max(1))
        .fold(0usize, usize::saturating_add);
    if total_est_rows < PARTIAL_BYPASS_MIN_TOTAL_ROWS {
        return Ok(None);
    }

    let probe_indices = strided_probe_morsel_indices(fixed.len(), PARTIAL_BYPASS_MAX_PROBE_MORSELS);
    let primary_slots = fixed.len().min(PARTIAL_BYPASS_STRIDE_SLOTS);
    let primary_slot_cap = PARTIAL_BYPASS_PROBE_ROWS.div_ceil(primary_slots.max(1));
    let batch_size = ctx.config.batch_size.max(1);
    let headroom = ctx.memory_pool.as_ref().map_or(16 << 20, |p| {
        (p.available_bytes() / 8).clamp(1 << 20, 16 << 20)
    });
    let mut scratches: Vec<JoinProbeScratch> = (0..steps.len())
        .map(|_| JoinProbeScratch::default())
        .collect();
    let final_schema = Arc::new(output_schema.clone());
    let num_keys = agg_exec.group_exprs.len();
    let mut counts: TableMap<u64, u32> =
        TableMap::with_capacity_and_hasher(PARTIAL_BYPASS_PROBE_ROWS, Default::default());
    let mut hashes = Vec::new();
    let mut early_rejected = false;
    let mut probe_rows = 0usize;
    let mut hashed_rows = 0usize;
    let mut f1 = 0usize;
    let mut f2 = 0usize;
    let mut probe_raw_rows = 0usize;

    for (visit_idx, &morsel_idx) in probe_indices.iter().enumerate() {
        ctx.check_cancelled()?;
        let morsel = &fixed[morsel_idx];
        let slot_cap = if visit_idx < primary_slots {
            primary_slot_cap
        } else {
            PARTIAL_BYPASS_PROBE_ROWS.saturating_sub(hashed_rows)
        };
        if slot_cap == 0 {
            break;
        }
        let mut slot_hashed = 0usize;
        let mut failure: Option<exn::Exn<ExecError>> = None;
        let mut step_out: Vec<RowVector> = Vec::new();
        let io = tbl_src.read_morsel_streaming(morsel, batch_size, headroom, &mut |mut batch| {
            let keep_reading = (|| -> exn::Result<bool, ExecError> {
                ctx.check_cancelled()?;
                if scan_schema.len() == batch.columns.len() {
                    batch.schema = Arc::clone(scan_schema);
                }
                probe_raw_rows = probe_raw_rows.saturating_add(batch.active_rows());
                step_out.clear();
                {
                    let mut sink = DriverSink::CollectVec(&mut step_out);
                    if steps.is_empty() {
                        crate::engine::steps::feed_sink_with_bytes(
                            &mut sink, batch, None, None, ctx,
                        )?;
                    } else {
                        apply_steps_and_feed_with_bytes(
                            batch,
                            None,
                            steps,
                            &mut scratches,
                            &mut sink,
                            ctx,
                        )?;
                    }
                }
                for out_batch in step_out.drain(..) {
                    let out_batch = if out_batch.selection.is_some() {
                        out_batch.compact()
                    } else {
                        out_batch
                    };
                    let n = out_batch.num_rows;
                    if n == 0 {
                        continue;
                    }
                    probe_rows = probe_rows.saturating_add(n);
                    let to_hash = n
                        .min(slot_cap.saturating_sub(slot_hashed))
                        .min(PARTIAL_BYPASS_PROBE_ROWS.saturating_sub(hashed_rows));
                    if to_hash > 0 {
                        let sample = if to_hash < n {
                            out_batch.slice(0, to_hash)
                        } else {
                            out_batch
                        };
                        hashes.resize(to_hash, 0);
                        for (idx, expr) in agg_exec.group_exprs.iter().enumerate() {
                            let col = crate::expr_eval::eval_expr(expr, &sample)?;
                            goose_function::hash_key_column(&col, &mut hashes, idx, num_keys);
                        }
                        for &h in &hashes {
                            let entry = counts.entry(h).or_insert(0);
                            match *entry {
                                0 => f1 += 1,
                                1 => {
                                    f1 -= 1;
                                    f2 += 1;
                                }
                                2 => f2 -= 1,
                                _ => {}
                            }
                            *entry = entry.saturating_add(1);
                        }
                        hashed_rows = hashed_rows.saturating_add(to_hash);
                        slot_hashed = slot_hashed.saturating_add(to_hash);
                    }
                }
                if hashed_rows >= PARTIAL_BYPASS_EARLY_REJECT_ROWS {
                    let u_sample = (counts.len() as f64) / (hashed_rows as f64);
                    if u_sample < PARTIAL_BYPASS_MIN_SAMPLE_UNIQUENESS {
                        early_rejected = true;
                        return Ok(false);
                    }
                }
                Ok(slot_hashed < slot_cap
                    && hashed_rows < PARTIAL_BYPASS_PROBE_ROWS
                    && probe_raw_rows < PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS)
            })();
            match keep_reading {
                Ok(cont) => Ok(cont),
                Err(err) => {
                    failure = Some(err);
                    Ok(false)
                }
            }
        });
        if let Some(err) = failure {
            return Err(err);
        }
        io.map_err(ExecError::from_io)?;
        if early_rejected {
            return Ok(None);
        }
        if hashed_rows >= PARTIAL_BYPASS_PROBE_ROWS
            || probe_raw_rows >= PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS
        {
            break;
        }
    }

    let d_obs = counts.len();
    let est_total_rows =
        (probe_rows as f64) * (total_est_rows as f64 / probe_raw_rows.max(1) as f64);
    if !chao1_predicts_high_uniqueness(hashed_rows, d_obs, f1, f2, est_total_rows) {
        return Ok(None);
    }

    Ok(Some(StreamStep::PartialPassthrough {
        agg: Arc::new(agg_exec.clone()),
        dictionaries: Arc::new(std::mem::take(dictionaries)),
        output_schema: final_schema,
        kind: ProfileOperatorKind::HashAgg(ProfileHashAggMode::Partial),
        name: format!(
            "HashAggExec (PartialPassthrough, sample_u={:.3}, pred_d={:.0})",
            (d_obs as f64) / (hashed_rows.max(1) as f64),
            if f2 > 0 {
                (d_obs as f64) + (f1 as f64) * (f1 as f64) / (2.0 * (f2 as f64))
            } else {
                (d_obs as f64) + (f1 as f64) * (f1.saturating_sub(1) as f64) / 2.0
            }
        ),
    }))
}

/// Executes a root `HashAggMode::Partial` stage feeding a distributed `StreamingShuffle`,
/// allowing high-cardinality stages (like `DS67` Stage 4) to deterministically bypass partial
/// hashing and stream directly into `stream` across all drivers in parallel.
pub(in crate::engine) fn try_execute_partial_for_shuffle(
    plan: &PhysicalPlan,
    stream: &StreamingShuffle<'_>,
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
    if group_exprs.is_empty() || !default_groups.is_empty() {
        return Ok(None);
    }
    let req = GroupingRequest {
        plan: Some(plan),
        input,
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
    match super::execute::execute_grouping_filtered_inner(
        req,
        ctx,
        vec![],
        &mut Vec::new(),
        None,
        None,
        None,
        Some(stream),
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
            Ok(Some(profile))
        }
    }
}
