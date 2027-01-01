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

//! Parallel re-morselization for under-parallelized pipelines that expand
//! through keyless cross joins.
//!
//! When a pipeline's source produces fewer morsels than available drivers (for
//! example a small generated series or single-batch CTE), left-deep keyless
//! cross joins expand into large candidate spaces on one driver. Tiling the
//! Cartesian pair space `(probe_rows x build_rows)` across driver sinks fans
//! both the join probe and its entire downstream tail out across all drivers
//! without materializing expanded intermediates.

use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::config::FastPath;
use crate::engine::ExecutionContext;
use crate::engine::grouping::partial::PartialSink;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::scheduling::SinkDriverState;
use crate::engine::pipeline::scheduling::schedule_sink_drivers;
use crate::engine::pipeline::sink::build_driver_sink;
use crate::engine::steps::DriverSink;
use crate::engine::steps::StreamStep;
use crate::engine::steps::apply_steps_and_feed_with_bytes;
use crate::engine::steps::pipeline_limit_exhausted;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::JoinProbeScratch;
use crate::primitives::tile::TileProgram;

/// Minimum projected pair work required before waking additional drivers.
const MIN_FANOUT_WORK_PAIRS: usize = 65_536;

/// Minimum single-step pairs required to trigger fan-out when additional
/// keyless cross joins follow downstream.
const MIN_CASCADE_STEP_PAIRS: usize = 4_096;

/// Work pairs per additional driver to avoid waking all cores on tiny joins.
const WORK_PAIRS_PER_DRIVER: usize = 32_768;

/// Target tiles per worker for cascading cross joins (balances heavy skew).
const CASCADE_TILES_PER_WORKER: usize = 32;

/// Target tiles per worker for a terminal cross join.
const TERMINAL_TILES_PER_WORKER: usize = 16;

fn is_keyless_cross_step(step: &StreamStep) -> bool {
    matches!(step, StreamStep::Tile(program) if program.cross_fanout().is_some())
}

fn uses_credit_continuation(sink_kind: &PipelineSinkKind<'_>) -> bool {
    match sink_kind.target() {
        PipelineSinkKind::Stream(_)
        | PipelineSinkKind::HashAggStreamingPartial(_, PartialSink::Shuffle(_), _) => true,
        PipelineSinkKind::TableSink { runtime, spec, .. } => {
            runtime.upload_buffer_bytes(spec).is_some()
        }
        _ => false,
    }
}

fn sink_supports_cross_fanout(sink_kind: &PipelineSinkKind<'_>) -> bool {
    if uses_credit_continuation(sink_kind) {
        return false;
    }
    sink_kind.supports_parallel_unmatched()
        || matches!(
            sink_kind.target(),
            PipelineSinkKind::Pull(_) | PipelineSinkKind::TableSink { .. }
        )
}

/// Coordinates lazy multi-driver fan-out for keyless cross joins when the
/// pipeline source launched fewer drivers than `num_drivers`.
pub(crate) struct CrossJoinFanout<'a, 'b, 'ctx> {
    sink_kind: &'b PipelineSinkKind<'a>,
    source_metrics: &'b Arc<OperatorMetrics>,
    ctx: &'b ExecutionContext<'ctx>,
    source_drivers: usize,
    max_drivers: usize,
    /// Lazily created extra driver sinks, reused across batches in this stage.
    sinks: Mutex<Vec<DriverSink<'a>>>,
    /// Ensures at most one source driver fans out at a time.
    active: Mutex<()>,
}

impl<'a, 'b, 'ctx> CrossJoinFanout<'a, 'b, 'ctx> {
    /// The compiler needs to keep the first splittable probe visible.
    /// The exact number of idle drivers becomes known at source launch.
    pub(crate) fn enabled(
        sink_kind: &PipelineSinkKind<'_>,
        steps: &[StreamStep],
        ordered: bool,
        num_drivers: usize,
        ctx: &ExecutionContext<'_>,
    ) -> bool {
        num_drivers > 1
            && !ordered
            && ctx.config.fast_paths.enabled(FastPath::JoinCrossFanout)
            && !sink_kind.branch_ordered()
            && !crate::pool::credit::in_continuation()
            && sink_supports_cross_fanout(sink_kind)
            && !steps.iter().any(|s| {
                matches!(s, StreamStep::RowNumbers { .. })
                    || matches!(s, StreamStep::Tile(p) if p.has_row_numbers())
            })
    }

    pub(crate) fn maybe_new(
        sink_kind: &'b PipelineSinkKind<'a>,
        steps: &[StreamStep],
        ordered: bool,
        source_drivers: usize,
        num_drivers: usize,
        source_metrics: &'b Arc<OperatorMetrics>,
        ctx: &'b ExecutionContext<'ctx>,
    ) -> Option<Self> {
        if source_drivers >= num_drivers
            || !Self::enabled(sink_kind, steps, ordered, num_drivers, ctx)
            || !steps.iter().any(is_keyless_cross_step)
        {
            return None;
        }
        let mut max_drivers = num_drivers;
        if let Some(pool) = ctx.memory_pool.as_ref().filter(|p| p.is_bounded())
            && matches!(
                sink_kind.target(),
                PipelineSinkKind::HashAgg { .. }
                    | PipelineSinkKind::HashAggStreamingPartial(..)
                    | PipelineSinkKind::Sort(..)
                    | PipelineSinkKind::TopN(..)
            )
            && pool.available_bytes() < (128 << 20)
        {
            max_drivers = max_drivers.min((pool.available_bytes() / (8 << 20)).max(1));
        }
        if max_drivers <= 1 {
            return None;
        }
        Some(Self {
            sink_kind,
            source_metrics,
            ctx,
            source_drivers,
            max_drivers,
            sinks: Mutex::new(Vec::new()),
            active: Mutex::new(()),
        })
    }

    /// Returns any extra driver sinks created during fan-out so the stage can
    /// merge them alongside its source driver sinks.
    pub(crate) fn take_sinks(&self) -> Vec<DriverSink<'a>> {
        std::mem::take(&mut *self.sinks.lock())
    }

    /// Attempts to execute a keyless cross-join probe and its remaining `tail`
    /// steps across parallel drivers by tiling `(probe_rows x build_rows)`.
    ///
    /// Returns `Ok(true)` when fan-out executed the probe and fed `tail` into
    /// parallel sinks, or `Ok(false)` when the caller should run the normal
    /// single-driver probe path.
    pub(crate) fn try_probe_cross(
        &self,
        program: &TileProgram,
        probe_batch: &RowVector,
        tail: &[StreamStep],
    ) -> exn::Result<bool, ExecError> {
        let active_in = probe_batch.active_rows();
        let Some((bn, chunk_limit, factor)) = program.cross_fanout() else {
            return Ok(false);
        };
        if active_in == 0 || bn == 0 {
            return Ok(false);
        }
        let Some(total_pairs) = active_in.checked_mul(bn) else {
            return Ok(false);
        };
        let downstream_factor = tail.iter().fold(factor, |acc, step| {
            if let StreamStep::Tile(p) = step
                && let Some((rows, _, mult)) = p.cross_fanout()
            {
                acc.saturating_mul(rows).saturating_mul(mult)
            } else {
                acc
            }
        });
        let projected_work = total_pairs.saturating_mul(downstream_factor);
        if projected_work < MIN_FANOUT_WORK_PAIRS {
            return Ok(false);
        }
        if downstream_factor > 1 && total_pairs < MIN_CASCADE_STEP_PAIRS {
            return Ok(false);
        }
        let workers = (projected_work / WORK_PAIRS_PER_DRIVER)
            .clamp(1, self.max_drivers)
            .min(total_pairs);
        if workers <= 1 {
            return Ok(false);
        }

        let tile_pairs = if downstream_factor > 1 {
            (total_pairs / (workers * CASCADE_TILES_PER_WORKER)).clamp(1, chunk_limit)
        } else {
            let target_tiles = workers * TERMINAL_TILES_PER_WORKER;
            (total_pairs / target_tiles)
                .max(chunk_limit.min(total_pairs.div_ceil(workers)))
                .max(1)
        };
        let num_tiles = total_pairs.div_ceil(tile_pairs);
        let workers = workers.min(num_tiles);
        if workers <= 1 {
            return Ok(false);
        }

        let Some(_active_guard) = self.active.try_lock() else {
            return Ok(false);
        };

        self.ctx.config.fast_paths.record(FastPath::JoinCrossFanout);
        program.input_metrics().add_rows_in(active_in as u64);
        program.input_metrics().add_batches_in(1);

        if program.exhausted() || pipeline_limit_exhausted(tail) || self.sink_kind.branch_done() {
            return Ok(true);
        }

        let compact_probe = probe_batch.compact();

        let effective_budget_drivers = self.source_drivers + self.max_drivers;
        let slots: Vec<Mutex<Option<DriverSink<'a>>>> = {
            let mut pool = self.sinks.lock();
            while pool.len() < workers {
                let driver_id = self.source_drivers + pool.len();
                pool.push(build_driver_sink(
                    self.sink_kind,
                    driver_id,
                    effective_budget_drivers,
                    self.ctx,
                    self.source_metrics,
                )?);
            }
            pool.drain(..workers)
                .map(|sink| Mutex::new(Some(sink)))
                .collect()
        };

        let next_tile = AtomicUsize::new(0);
        let track_flow_bytes = self.ctx.flow_sampling_active();
        let restored = schedule_sink_drivers(
            self.sink_kind,
            workers,
            &|d| {
                Ok(SinkDriverState {
                    sink: slots[d]
                        .lock()
                        .take()
                        .expect("prepared cross-join fanout sink"),
                    scratches: (0..tail.len())
                        .map(|_| JoinProbeScratch::default())
                        .collect(),
                    cursor: (),
                    blocked: None,
                    suspended: None,
                    has_open_claim: false,
                })
            },
            &|driver| {
                self.ctx.check_cancelled()?;
                if program.exhausted()
                    || pipeline_limit_exhausted(tail)
                    || self.sink_kind.branch_done()
                {
                    return Ok(false);
                }
                let tile = next_tile.fetch_add(1, Ordering::Relaxed);
                if tile >= num_tiles {
                    return Ok(false);
                }
                let pair_start = tile * tile_pairs;
                let pair_end = (pair_start + tile_pairs).min(total_pairs);
                let first = pair_start / bn;
                let rows = pair_end.div_ceil(bn) - first;
                let base = first * bn;
                program.feed(
                    compact_probe.slice(first, rows),
                    Some(pair_start - base..pair_end - base),
                    &|| self.ctx.check_cancelled(),
                    |chunk| {
                        self.ctx.check_cancelled()?;
                        if pipeline_limit_exhausted(tail) || self.sink_kind.branch_done() {
                            return Ok(ControlFlow::Break(()));
                        }
                        let out_bytes = track_flow_bytes.then(|| {
                            let b = chunk.decoded_bytes() as u64;
                            program.metrics().add_output_bytes(b);
                            b
                        });
                        goose_ir::timeline::output(|| (chunk.active_rows(), None));
                        apply_steps_and_feed_with_bytes(
                            chunk,
                            out_bytes,
                            tail,
                            &mut driver.scratches,
                            &mut driver.sink,
                            self.ctx,
                        )?;
                        Ok(
                            if pipeline_limit_exhausted(tail) || self.sink_kind.branch_done() {
                                ControlFlow::Break(())
                            } else {
                                ControlFlow::Continue(())
                            },
                        )
                    },
                )?;
                Ok(true)
            },
        )?;

        self.sinks.lock().splice(..0, restored);
        Ok(true)
    }
}
