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

//! Table scan drivers: claim ready morsels, advance them one batch per cooperative
//! quantum with event-driven I/O wakeups, and feed the pipeline steps and sink.

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_ir::GlobalContext;
use goose_ir::Schema;
use goose_vector::IoMorsel;
use goose_vector::LocalScanPrefetcher;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;

use crate::engine::ExecutionContext;
use crate::engine::ProfileStart;
use crate::engine::pipeline::CrossJoinFanout;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::ScanTopN;
use crate::engine::pipeline::scheduling::run_sink_driver_tasks_quanta;
use crate::engine::steps::DriverSink;
use crate::engine::steps::StreamStep;
use crate::engine::steps::pipeline_limit_exhausted;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::PrepaidEvalTracker;
use crate::metrics::OperatorMetrics;
use crate::metrics::ScanTiming;
use crate::operators::hash_join::JoinProbeScratch;
use crate::pool::DriverBlock;
use crate::pool::DriverTicket;
use crate::pool::morsel::MorselDispatcher;
use crate::pool::morsel::ReadyPop;

// Shift the sampled interval across morsels. Typical short morsels get at most
// one pair of CPU clock reads; long morsels get one pair per 32 intervals.
pub const INTERVAL_STRIDE: u64 = 32;

pub struct ScanReadTimer {
    host: Option<Arc<GlobalContext>>,
    phase: u64,
    /// Under a simulation runtime this is virtual time, so a simulated profile
    /// never carries a host timestamp.
    since: ProfileStart,
    cpu_start: Option<u64>,
    pub timing: ScanTiming,
}

impl ScanReadTimer {
    #[cfg(feature = "test-utils")]
    pub fn new(sequence: u64) -> Self {
        let host = crate::pool::try_active_driver_host()
            .unwrap_or_else(|| GlobalContext::builder_from_host().build());
        Self::for_optional_host(Some(host), sequence)
    }

    #[cfg(feature = "test-utils")]
    pub fn for_host(host: Arc<GlobalContext>, sequence: u64) -> Self {
        Self::for_optional_host(Some(host), sequence)
    }

    pub(crate) fn for_optional_host(host: Option<Arc<GlobalContext>>, sequence: u64) -> Self {
        let phase = sequence.wrapping_mul(13);
        let cpu_start = Self::sample_cpu(host.as_deref(), phase);
        Self {
            host,
            phase,
            since: ProfileStart::now(),
            cpu_start,
            timing: ScanTiming::default(),
        }
    }

    fn sample_cpu(host: Option<&GlobalContext>, phase: u64) -> Option<u64> {
        if phase.is_multiple_of(INTERVAL_STRIDE) {
            host.and_then(GlobalContext::thread_cpu_time_ns)
        } else {
            None
        }
    }

    pub fn start(&mut self) {
        self.since = ProfileStart::now();
        self.cpu_start = Self::sample_cpu(self.host.as_deref(), self.phase);
    }

    pub fn stop(&mut self) -> u64 {
        let wall_ns = self.since.elapsed_ns();
        self.timing.read_intervals += 1;
        if self.phase.is_multiple_of(INTERVAL_STRIDE) {
            let cpu = self.cpu_start.take().and_then(|start| {
                self.host
                    .as_deref()?
                    .thread_cpu_time_ns()?
                    .checked_sub(start)
            });
            if let Some(ns) = cpu {
                self.timing.cpu_samples += 1;
                self.timing.sampled_cpu_ns += ns;
                self.timing.sampled_wall_ns += wall_ns;
            } else {
                self.timing.unavailable_samples += 1;
            }
        }
        self.phase = self.phase.wrapping_add(1);
        wall_ns
    }
}

type LookaheadMorsel = (
    IoMorsel,
    Option<MemoryReservation>,
    Option<Box<dyn Any + Send>>,
    Option<MemoryReservation>,
);

struct ActiveMorsel {
    reader: MorselReader,
    eval_tracker: Option<Arc<PrepaidEvalTracker>>,
    charge: MemoryReservation,
    sequence: u64,
    timer: ScanReadTimer,
    planned_bytes: Option<u64>,
    _input_charge: Option<MemoryReservation>,
    _lookahead_charge: Option<MemoryReservation>,
}

enum MorselReader {
    Cursor(Box<dyn MorselBatchCursor>),
    Streaming {
        morsel: IoMorsel,
        prefetched: Option<Box<dyn Any + Send>>,
        read_rows: usize,
        headroom: usize,
    },
}

enum ClaimedSplit {
    Ready(IoMorsel, Option<MemoryReservation>),
    Blocked(Option<DriverTicket>),
    Empty,
}

enum MorselStep {
    EmittedBatch,
    Blocked(Option<DriverTicket>),
    FinishedMorsel,
    LimitReached,
}

/// An error or unwind may abandon the driver's unclaimed local queue or in-flight lookahead.
struct ScanTailDriver<'a> {
    aborted: &'a std::sync::atomic::AtomicBool,
    finished: bool,
    prefetcher: Option<Box<dyn LocalScanPrefetcher>>,
    lookahead: Option<LookaheadMorsel>,
}

impl Drop for ScanTailDriver<'_> {
    fn drop(&mut self) {
        if let (Some(prefetcher), Some((_, _, Some(handle), _))) =
            (&mut self.prefetcher, self.lookahead.take())
        {
            prefetcher.discard(handle);
        }
        if !self.finished {
            self.aborted
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

/// Minimum vectorized scan batch rows preserved while per-driver pool headroom can safely
/// accommodate one batch (with 2x margin for variable-width decoding).
const MIN_VECTORIZED_SCAN_ROWS: usize = 512;

/// Computes `(max_bytes, scan_slot)` for a bounded scan source, preserving a minimum vectorized
/// decoder slot when remaining pool headroom comfortably supports it across all active drivers.
pub(crate) fn compute_scan_slot_bytes(
    target_bytes: usize,
    limit_bytes: usize,
    available_bytes: usize,
    effective_drivers: usize,
    scan_width: usize,
    batch_size: usize,
    deferred: bool,
) -> (usize, usize) {
    let drivers = effective_drivers.max(1);
    let max_bytes = target_bytes.min((limit_bytes / drivers / 4).max(1));
    let base_slot = max_bytes.min(available_bytes / drivers / 4);
    let min_vec_rows = batch_size.clamp(1, MIN_VECTORIZED_SCAN_ROWS);
    let min_decoder_slot = min_vec_rows
        .saturating_mul(scan_width.max(1))
        .saturating_mul(2);
    let min_scan_slot = if deferred {
        min_decoder_slot.saturating_mul(2)
    } else {
        min_decoder_slot
    };
    let per_driver_half_avail = available_bytes / drivers / 2;
    let floored_slot = min_scan_slot.min(per_driver_half_avail).min(target_bytes);
    let scan_slot = base_slot.max(floored_slot);
    (max_bytes, scan_slot)
}

/// Inputs to `compute_scan_headroom_and_rows`.
#[derive(Debug, Clone, Copy)]
pub struct ScanHeadroomInput {
    pub target_bytes: usize,
    pub max_bytes: usize,
    pub decoder_slot: usize,
    pub pool_available_bytes: Option<usize>,
    pub charge_bytes: usize,
    pub effective_drivers: usize,
    pub scan_width: usize,
    pub batch_size: usize,
}

/// Computes `(headroom, read_rows)` for opening a scan morsel, avoiding premature sub-vectorized
/// batch fragmentation under high driver counts while still contracting smoothly to 1 row under
/// genuine tight-memory pressure.
pub(crate) fn compute_scan_headroom_and_rows(input: ScanHeadroomInput) -> (usize, usize) {
    let drivers = input.effective_drivers.max(1);
    let width = input.scan_width.max(1);
    let min_vec_rows = input.batch_size.clamp(1, MIN_VECTORIZED_SCAN_ROWS);
    let min_vec_bytes = min_vec_rows.saturating_mul(width).min(input.target_bytes);
    let headroom = if input.decoder_slot > 0 {
        (input.decoder_slot / 2).max(1)
    } else if let Some(available_bytes) = input.pool_available_bytes {
        let per_driver_half = (available_bytes / drivers / 2).saturating_add(input.charge_bytes);
        let base = input.max_bytes.min(per_driver_half.max(1));
        let floored = min_vec_bytes.min(per_driver_half);
        base.max(floored).max(1)
    } else {
        input.max_bytes
    };
    let read_rows = input.batch_size.min((headroom / width).max(1));
    (headroom, read_rows)
}

pub(crate) struct TableSourceSpec {
    pub(crate) source: Arc<dyn TableSource>,
    pub(crate) morsels: ScanMorsels,
    pub(crate) scan_schema_override: Option<Arc<Schema>>,
    pub(crate) scan_pass: Option<goose_vector::ScanPass>,
    pub(crate) topn: Option<ScanTopN>,
}

pub(crate) struct TableScanRunOptions {
    pub(crate) ordered: bool,
    pub(crate) has_limit: bool,
    pub(crate) num_drivers: usize,
}

pub(crate) fn run_table_source<'a>(
    spec: TableSourceSpec,
    opts: TableScanRunOptions,
    source_metrics: &Arc<OperatorMetrics>,
    steps: &[StreamStep],
    sink_kind: &PipelineSinkKind<'a>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let TableSourceSpec {
        source: tbl_src,
        morsels,
        scan_schema_override,
        scan_pass,
        topn,
    } = spec;
    let TableScanRunOptions {
        ordered,
        has_limit,
        num_drivers,
    } = opts;
    let budget = &ctx.config.scan_byte_budget;
    let batch_size = ctx.config.batch_size;
    let grain = batch_size.max(1);
    let allow_tail = !ordered
        && !has_limit
        && !crate::engine::steps::pipeline_has_early_stop(steps)
        && num_drivers > 1;
    let effective_drivers = match &morsels {
        ScanMorsels::Fixed(fixed) => {
            budget.plan_splits(fixed.len());
            if ordered && has_limit {
                1
            } else if allow_tail && fixed.len() < num_drivers {
                fixed
                    .iter()
                    .fold(0usize, |slots, m| {
                        slots.saturating_add((tbl_src.scan_tail_rows(m) / grain).max(1))
                    })
                    .clamp(1, num_drivers)
            } else {
                num_drivers.min(fixed.len()).max(1)
            }
        }
        ScanMorsels::Deferred(_) if ordered => 1,
        ScanMorsels::Deferred(cursor) => num_drivers.min(cursor.estimated_splits()).max(1),
    };
    let target_bytes = ctx.stage_split_policy.as_ref().map_or_else(
        || ctx.config.target_morsel_bytes(),
        |p| p.target_morsel_bytes,
    );
    let scan_width = scan_schema_override
        .as_ref()
        .map_or_else(
            || tbl_src.schema().nominal_row_bytes(),
            |s| s.nominal_row_bytes(),
        )
        .max(1);
    let deferred_morsels = matches!(morsels, ScanMorsels::Deferred(_));
    let (max_bytes, scan_slot) = match ctx.memory_pool.as_ref() {
        Some(p)
            if p.is_bounded() && (ctx.spill_runtime.is_some() || sink_kind.can_flush_memory()) =>
        {
            compute_scan_slot_bytes(
                target_bytes,
                p.limit_bytes(),
                p.available_bytes(),
                effective_drivers,
                scan_width,
                batch_size,
                deferred_morsels,
            )
        }
        Some(p) => (
            target_bytes.min((p.limit_bytes() / effective_drivers / 4).max(1)),
            0,
        ),
        None => (target_bytes, 0),
    };
    // Keep room for every concurrent decoder while spillable sinks retain state
    // between callbacks. A full sink can then spill on its next ingestion.
    let scan_pool = ctx
        .memory_pool
        .as_ref()
        .map(|pool| pool.for_operator(source_metrics));
    let mut scan_workspace = MemoryReservation::new(scan_pool.clone(), "MorselScanExec");
    scan_workspace.try_resize(scan_slot.saturating_mul(effective_drivers))?;

    let input_slot = if deferred_morsels { scan_slot / 2 } else { 0 };
    let decoder_slot = scan_slot - input_slot;
    let scan_sequence = std::sync::atomic::AtomicU64::new(0);
    // A LIMIT, early-stopping RightSemi, or completed UNION branch may retire every
    // driver while fixed ranges are still unclaimed. Settle those ranges only after
    // the scan succeeds.
    let early_stop_bytes = match &morsels {
        ScanMorsels::Fixed(fixed)
            if budget.is_tracked()
                && (has_limit
                    || crate::engine::steps::pipeline_has_early_stop(steps)
                    || matches!(sink_kind, PipelineSinkKind::Branch { .. })) =>
        {
            fixed.iter().try_fold(0_u64, |total, split| {
                total.checked_add(split.planned_scan_bytes()?)
            })
        }
        _ => None,
    };
    let retired = std::sync::atomic::AtomicU64::new(0);
    let cross_fanout = CrossJoinFanout::maybe_new(
        sink_kind,
        steps,
        ordered,
        effective_drivers,
        num_drivers,
        source_metrics,
        ctx,
    );
    let finish_scan = |mut sinks: Vec<DriverSink<'a>>| {
        if let Some(fanout) = cross_fanout.as_ref() {
            sinks.extend(fanout.take_sinks());
        }
        if let Some(total) = early_stop_bytes {
            let done = retired.load(std::sync::atomic::Ordering::Relaxed);
            if let Some(pass) = &scan_pass {
                pass.complete(budget, total.saturating_sub(done));
            }
        }
        sinks
    };

    let open_active_morsel = |morsel: IoMorsel,
                              prepaid: Option<MemoryReservation>,
                              prefetcher: Option<&mut Box<dyn LocalScanPrefetcher>>,
                              mut prefetched: Option<Box<dyn Any + Send>>,
                              input_charge: Option<MemoryReservation>,
                              lookahead_charge: Option<MemoryReservation>|
     -> exn::Result<ActiveMorsel, ExecError> {
        let _scope = ctx.config.query_deadline.enter();
        let _budget = ctx.config.scan_byte_budget.enter();
        ctx.check_cancelled()?;
        let charge =
            prepaid.unwrap_or_else(|| MemoryReservation::new(scan_pool.clone(), "MorselScanExec"));
        let sequence = scan_sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _morsel =
            goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Morsel { id: sequence });
        let _scan = (
            source_metrics.phase(
                crate::metrics::phase::Phase::Source,
                ctx.config.host.as_ref(),
            ),
            source_metrics.enter_compute("Scan", || 0),
        );
        let mut timer = ScanReadTimer::for_optional_host(ctx.host(), sequence);
        let (headroom, read_rows) = compute_scan_headroom_and_rows(ScanHeadroomInput {
            target_bytes,
            max_bytes,
            decoder_slot,
            pool_available_bytes: ctx.memory_pool.as_ref().map(|p| p.available_bytes()),
            charge_bytes: charge.bytes(),
            effective_drivers,
            scan_width,
            batch_size,
        });
        let planned_bytes = morsel.planned_scan_bytes();

        let cursor = if let Some(p) = prefetcher {
            p.open_morsel_cursor(
                tbl_src.as_ref(),
                &morsel,
                &mut prefetched,
                read_rows,
                headroom,
            )
        } else {
            tbl_src.open_morsel_cursor(&morsel, read_rows, headroom)
        }
        .map_err(ExecError::from_io)?;
        let reader = match cursor {
            Some(cursor) => MorselReader::Cursor(cursor),
            None => MorselReader::Streaming {
                morsel,
                prefetched,
                read_rows,
                headroom,
            },
        };

        let eval_tracker = ctx
            .memory_pool
            .as_ref()
            .and_then(|pool| pool.prepaid_eval_tracker(decoder_slot));
        source_metrics.add_wall_ns(timer.stop());
        Ok(ActiveMorsel {
            reader,
            eval_tracker,
            charge,
            sequence,
            timer,
            planned_bytes,
            _input_charge: input_charge,
            _lookahead_charge: lookahead_charge,
        })
    };

    let retire_active_morsel = |active: ActiveMorsel| {
        source_metrics.record_scan_timing(&active.timer.timing);
        source_metrics.add_morsels(1);
        if let Some(pass) = &scan_pass
            && let Some(bytes) = active.planned_bytes
        {
            if early_stop_bytes.is_some() {
                retired.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
            }
            pass.complete(budget, bytes);
        }
        budget.finish_split();
    };

    // A split skipped by the TopN cutoff settles its planned work without being read.
    let skip_split = |morsel: &IoMorsel| {
        tbl_src.release_morsel(morsel);
        if let Some(pass) = &scan_pass
            && let Some(bytes) = morsel.planned_scan_bytes()
        {
            if early_stop_bytes.is_some() {
                retired.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
            }
            pass.complete(budget, bytes);
        }
        budget.finish_split();
    };

    let poll_active_morsel = |slot: &mut Option<ActiveMorsel>,
                              prefetcher: Option<&mut Box<dyn LocalScanPrefetcher>>,
                              scratches: &mut [JoinProbeScratch],
                              sink: &mut DriverSink|
     -> exn::Result<MorselStep, ExecError> {
        let active = slot.as_mut().expect("active morsel");
        let _scope = ctx.config.query_deadline.enter();
        let _budget = ctx.config.scan_byte_budget.enter();
        ctx.check_cancelled()?;
        let _morsel = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Morsel {
            id: active.sequence,
        });
        let stopped = || pipeline_limit_exhausted(steps) || sink_kind.branch_done();
        let mut feed = |mut batch: RowVector, scope| -> exn::Result<(), ExecError> {
            ctx.check_cancelled()?;
            if let Some(schema) = scan_schema_override
                .as_ref()
                .filter(|s| s.len() == batch.columns.len())
            {
                batch.schema = Arc::clone(schema);
            }
            if stopped() {
                return Ok(());
            }
            let bytes = batch.decoded_bytes();
            budget.observe_scan(batch.active_rows(), bytes);
            let held_pool_bytes = match (&active.eval_tracker, scope) {
                (Some(tracker), Some(scope)) => tracker.take_scope_pool_bytes(&scope),
                _ => 0,
            };
            active.charge.absorb_reserved_bytes_resize(
                held_pool_bytes,
                bytes.saturating_sub(decoder_slot),
            )?;
            {
                let _scan = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
                    operator: "Scan",
                    instance: Some(source_metrics.profile_id()),
                    rows: 0,
                });
                goose_ir::timeline::output(|| (batch.active_rows(), Some(bytes)));
            }
            source_metrics.add_output_bytes(bytes as u64);
            source_metrics.add_rows_out(batch.active_rows() as u64);
            source_metrics.add_batches_out(1);
            let flow_bytes = ctx.flow_sampling_active().then_some(bytes as u64);
            let processed = if steps.is_empty() {
                crate::engine::steps::feed_sink_with_bytes(
                    sink,
                    batch,
                    flow_bytes,
                    Some(&mut active.charge),
                    ctx,
                )
            } else {
                crate::engine::steps::apply_steps_and_feed_with_fanout(
                    batch,
                    flow_bytes,
                    steps,
                    scratches,
                    sink,
                    ctx,
                    cross_fanout.as_ref(),
                )
            };
            active.charge.shrink(active.charge.bytes());
            processed
        };

        active.timer.start();
        match &mut active.reader {
            MorselReader::Cursor(cursor) => {
                let scan = (
                    source_metrics.phase(
                        crate::metrics::phase::Phase::Source,
                        ctx.config.host.as_ref(),
                    ),
                    source_metrics.enter_compute("Scan", || 0),
                );
                let scope = active
                    .eval_tracker
                    .as_ref()
                    .map(PrepaidEvalTracker::enter_scope);
                let poll = cursor.poll_next_batch();
                source_metrics.add_wall_ns(active.timer.stop());
                drop(scan);
                match poll.map_err(ExecError::from_io)? {
                    MorselPoll::PendingIo { signal, observed } => {
                        return Ok(MorselStep::Blocked(Some(DriverTicket::from_io(
                            signal, observed,
                        ))));
                    }
                    MorselPoll::Batch(batch) => {
                        feed(batch, scope)?;
                        if !stopped() {
                            return Ok(MorselStep::EmittedBatch);
                        }
                    }
                    MorselPoll::Done => {}
                }
            }
            MorselReader::Streaming {
                morsel,
                prefetched,
                read_rows,
                headroom,
            } => {
                if let Some((signal, observed)) = morsel.pending_io_signal() {
                    return Ok(MorselStep::Blocked(Some(DriverTicket::from_io(
                        signal, observed,
                    ))));
                }
                // A callback source cannot resume. Process each batch in place and
                // stop the decoder as soon as the consumer finishes or fails.
                let mut failure = None;
                let mut scan = Some((
                    source_metrics.phase(
                        crate::metrics::phase::Phase::Source,
                        ctx.config.host.as_ref(),
                    ),
                    source_metrics.enter_compute("Scan", || 0),
                ));
                let mut emit = |batch| {
                    source_metrics.add_wall_ns(active.timer.stop());
                    drop(scan.take());
                    failure = feed(batch, None).err();
                    scan = Some((
                        source_metrics.phase(
                            crate::metrics::phase::Phase::Source,
                            ctx.config.host.as_ref(),
                        ),
                        source_metrics.enter_compute("Scan", || 0),
                    ));
                    active.timer.start();
                    Ok(failure.is_none() && !stopped())
                };
                let result = match prefetcher {
                    Some(p) => p.read_morsel_streaming(
                        tbl_src.as_ref(),
                        morsel,
                        prefetched.take(),
                        *read_rows,
                        *headroom,
                        &mut emit,
                    ),
                    None => tbl_src.read_morsel_streaming(morsel, *read_rows, *headroom, &mut emit),
                };
                source_metrics.add_wall_ns(active.timer.stop());
                if let Some(error) = failure {
                    return Err(error);
                }
                result.map_err(ExecError::from_io)?;
            }
        }
        retire_active_morsel(slot.take().expect("active morsel"));
        Ok(if stopped() {
            MorselStep::LimitReached
        } else {
            MorselStep::FinishedMorsel
        })
    };

    let morsels = match morsels {
        ScanMorsels::Fixed(fixed) => fixed,
        ScanMorsels::Deferred(cursor) => {
            return run_sink_driver_tasks_quanta(
                sink_kind,
                effective_drivers,
                steps,
                ctx,
                source_metrics,
                |driver| {
                    (
                        driver,
                        None::<(IoMorsel, MemoryReservation)>,
                        None::<ActiveMorsel>,
                    )
                },
                |state| loop {
                    ctx.check_cancelled()?;
                    let (driver, pending, active) = &mut state.cursor;
                    if active.is_none() {
                        let (morsel, input) = if let Some(saved) = pending.take() {
                            saved
                        } else {
                            let capacity = ctx.memory_pool.as_ref().map_or(usize::MAX, |pool| {
                                (pool.available_bytes() / effective_drivers / 4)
                                    .saturating_add(input_slot)
                                    .max(1)
                            });
                            let _deadline = ctx.config.query_deadline.enter();
                            let _budget = budget.enter();
                            let started = ProfileStart::now();
                            let claim = {
                                let _phase = source_metrics.phase(
                                    crate::metrics::phase::Phase::Source,
                                    ctx.config.host.as_ref(),
                                );
                                cursor.next(*driver, capacity, &|| ctx.check_cancelled().is_err())
                            };
                            let ns = started.elapsed_ns();
                            source_metrics.add_wall_ns(ns);
                            source_metrics.record_claim_ns(ns);
                            let Some((morsel, bytes)) = claim.map_err(ExecError::from_io)? else {
                                return Ok(false);
                            };
                            let mut input =
                                MemoryReservation::new(scan_pool.clone(), "MorselScanExec");
                            input.try_resize(bytes.saturating_sub(input_slot))?;
                            budget.plan_splits(1);
                            (morsel, input)
                        };
                        if let goose_vector::MorselIoState::Pending(sig) = morsel.io_state() {
                            state.blocked = Some(DriverBlock::scan_io(
                                sig.map(|(s, o)| DriverTicket::from_io(s, o)),
                            ));
                            *pending = Some((morsel, input));
                            return Ok(true);
                        }
                        *active = Some(open_active_morsel(
                            morsel,
                            None,
                            None,
                            None,
                            Some(input),
                            None,
                        )?);
                    }

                    match poll_active_morsel(active, None, &mut state.scratches, &mut state.sink)? {
                        MorselStep::EmittedBatch => return Ok(true),
                        MorselStep::LimitReached => return Ok(false),
                        MorselStep::Blocked(ticket) => {
                            state.blocked = Some(DriverBlock::scan_io(ticket));
                            return Ok(true);
                        }
                        MorselStep::FinishedMorsel => continue,
                    }
                },
            )
            .map(finish_scan);
        }
    };

    if ordered {
        let prefetchers =
            parking_lot::Mutex::new(tbl_src.create_local_prefetchers(effective_drivers));
        let total = morsels.len();
        let mut iter = morsels.into_iter();
        let driver_queues: Vec<parking_lot::Mutex<VecDeque<IoMorsel>>> = (0..effective_drivers)
            .map(|driver| {
                let start = driver * total / effective_drivers;
                let end = (driver + 1) * total / effective_drivers;
                parking_lot::Mutex::new(iter.by_ref().take(end - start).collect())
            })
            .collect();
        // Merge contiguous source ranges by their index, independently of completion order.
        return run_sink_driver_tasks_quanta(
            sink_kind,
            effective_drivers,
            steps,
            ctx,
            source_metrics,
            |driver| {
                (
                    std::mem::take(&mut *driver_queues[driver].lock()),
                    prefetchers.lock().pop(),
                    None::<ActiveMorsel>,
                )
            },
            |state| loop {
                let (queue, prefetcher, active) = &mut state.cursor;
                if active.is_none() {
                    let Some(front) = queue.front() else {
                        return Ok(false);
                    };
                    ctx.check_cancelled()?;
                    if let goose_vector::MorselIoState::Pending(sig) = front.io_state() {
                        state.blocked = Some(DriverBlock::scan_io(
                            sig.map(|(s, o)| DriverTicket::from_io(s, o)),
                        ));
                        return Ok(true);
                    }
                    let morsel = queue.pop_front().expect("checked front");
                    *active = Some(open_active_morsel(
                        morsel,
                        None,
                        prefetcher.as_mut(),
                        None,
                        None,
                        None,
                    )?);
                }
                match poll_active_morsel(
                    active,
                    prefetcher.as_mut(),
                    &mut state.scratches,
                    &mut state.sink,
                )? {
                    MorselStep::EmittedBatch => return Ok(true),
                    MorselStep::LimitReached => return Ok(false),
                    MorselStep::Blocked(ticket) => {
                        state.blocked = Some(DriverBlock::scan_io(ticket));
                        return Ok(true);
                    }
                    MorselStep::FinishedMorsel => continue,
                }
            },
        )
        .map(finish_scan);
    }

    // A driver that has removed a split may still publish its unread suffix.
    // Count through publication so a peer cannot retire in that interval.
    let unclaimed = std::sync::atomic::AtomicUsize::new(morsels.len());
    let aborted = std::sync::atomic::AtomicBool::new(false);
    let allow_lookahead =
        !ordered && !has_limit && !matches!(sink_kind, PipelineSinkKind::Branch { .. });
    let lookahead_tail_cutoff = effective_drivers.saturating_mul(2);
    let fair_rows = morsels
        .iter()
        .map(IoMorsel::estimated_rows)
        .fold(0usize, usize::saturating_add)
        .div_ceil(effective_drivers);
    let dispatcher =
        MorselDispatcher::new(morsels.into_iter().map(|m| (m, None)), effective_drivers);
    // Probe once before spawning drivers so warm/non-Linux/disabled scans never probe per driver
    // and cold scans share one per-scan file-strategy cache across every driver.
    let prefetchers = parking_lot::Mutex::new(tbl_src.create_local_prefetchers(effective_drivers));
    let pop_next_split =
        |worker: &crossbeam_deque::Worker<(IoMorsel, Option<MemoryReservation>)>,
         driver: usize|
         -> exn::Result<ClaimedSplit, ExecError> {
            let started = ProfileStart::now();
            // A split the TopN cutoff skips is ready: it is never read.
            let next = dispatcher.pop_ready(worker, driver, |(m, _)| {
                if topn
                    .as_ref()
                    .is_some_and(|topn| topn.would_exclude(tbl_src.as_ref(), m))
                {
                    goose_vector::MorselIoState::Ready
                } else {
                    m.io_state()
                }
            });
            source_metrics.record_claim_ns(started.elapsed_ns());
            let (mut morsel, mut prepaid) = match next {
                ReadyPop::Ready(pair) => pair,
                ReadyPop::Blocked(ticket) => return Ok(ClaimedSplit::Blocked(ticket)),
                ReadyPop::Empty => return Ok(ClaimedSplit::Empty),
            };
            let split = (|| -> exn::Result<(), ExecError> {
                let _deadline = ctx.config.query_deadline.enter();
                let _budget = budget.enter();
                // Splitting a tail loads page indexes; a split the cutoff skips needs none.
                if !allow_tail
                    || topn
                        .as_ref()
                        .is_some_and(|topn| topn.would_exclude(tbl_src.as_ref(), &morsel))
                {
                    return Ok(());
                }
                loop {
                    let rows = tbl_src.scan_tail_rows(&morsel);
                    if rows / 2 < grain
                        || rows <= fair_rows / 2
                        || (rows <= fair_rows
                            && unclaimed.load(Ordering::Relaxed) >= effective_drivers)
                    {
                        break;
                    }
                    let window = rows.saturating_mul(scan_width);
                    // Split only if a child can use its seekable native decoder.
                    // A tight-memory sequential decoder must retain one owner.
                    if window > max_bytes || (decoder_slot != 0 && window > decoder_slot / 2) {
                        break;
                    }
                    let Some((left, right)) = tbl_src
                        .split_scan_tail(&morsel, grain)
                        .map_err(ExecError::from_io)?
                    else {
                        break;
                    };
                    let right_rows = right.estimated_rows();
                    if right_rows < grain
                        || left.estimated_rows() < grain
                        || left.estimated_rows().checked_add(right_rows) != Some(rows)
                    {
                        return Err(ExecError::internal("Invalid scan tail ranges").into());
                    }
                    let donor = prepaid.get_or_insert_with(|| {
                        MemoryReservation::new(scan_pool.clone(), "Scan tail")
                    });
                    if donor.bytes() == 0
                        && (ctx
                            .memory_pool
                            .as_ref()
                            .is_some_and(|p| window > p.available_bytes() / 2)
                            || donor.try_resize(window).is_err())
                    {
                        break;
                    }
                    let mut transferred = MemoryReservation::new(scan_pool.clone(), "Scan tail");
                    transferred.take_charge(donor, right_rows.saturating_mul(scan_width))?;
                    unclaimed.fetch_add(1, Ordering::Relaxed);
                    budget.plan_splits(1);
                    worker.push((right, Some(transferred)));
                    morsel = left;
                }
                Ok(())
            })();
            unclaimed.fetch_sub(1, Ordering::Release);
            split?;
            Ok(ClaimedSplit::Ready(morsel, prepaid))
        };

    run_sink_driver_tasks_quanta(
        sink_kind,
        effective_drivers,
        steps,
        ctx,
        source_metrics,
        |d| {
            (
                dispatcher.take_worker(d),
                d,
                None::<(IoMorsel, Option<MemoryReservation>)>,
                None::<ActiveMorsel>,
                ScanTailDriver {
                    aborted: &aborted,
                    finished: false,
                    prefetcher: prefetchers.lock().pop(),
                    lookahead: None,
                },
            )
        },
        |state| {
            // Splits skipped by the TopN cutoff before this step yields to the scheduler.
            const SKIPS_PER_STEP: usize = 64;
            let mut skipped = 0;
            loop {
                ctx.check_cancelled()?;
                let (worker, driver, pending, active, guard) = &mut state.cursor;
                if aborted.load(Ordering::Acquire) {
                    return Ok(false);
                }
                if active.is_none() {
                    let (morsel, prepaid, prefetched_handle, lookahead_charge) =
                        if let Some((m, p)) = pending.take() {
                            (m, p, None, None)
                        } else if let Some(saved) = guard.lookahead.take() {
                            saved
                        } else {
                            match pop_next_split(worker, *driver)? {
                                ClaimedSplit::Ready(morsel, prepaid) => {
                                    (morsel, prepaid, None, None)
                                }
                                ClaimedSplit::Blocked(ticket) => {
                                    state.blocked = Some(DriverBlock::scan_io(ticket));
                                    return Ok(true);
                                }
                                ClaimedSplit::Empty => {
                                    state.blocked = (allow_tail
                                        && unclaimed.load(Ordering::Acquire) != 0)
                                        .then_some(DriverBlock::scan_io(None));
                                    guard.finished = state.blocked.is_none();
                                    return Ok(state.blocked.is_some());
                                }
                            }
                        };

                    if topn
                        .as_ref()
                        .is_some_and(|topn| topn.excludes(tbl_src.as_ref(), &morsel))
                    {
                        if let (Some(p), Some(h)) = (&mut guard.prefetcher, prefetched_handle) {
                            p.discard(h);
                        }
                        skip_split(&morsel);
                        skipped += 1;
                        if skipped == SKIPS_PER_STEP {
                            // Let the quantum check run, so a long dominated inventory
                            // cannot monopolize this worker.
                            return Ok(true);
                        }
                        continue;
                    }

                    if let goose_vector::MorselIoState::Pending(sig) = morsel.io_state() {
                        if let (Some(p), Some(h)) = (&mut guard.prefetcher, prefetched_handle) {
                            p.discard(h);
                        }
                        state.blocked = Some(DriverBlock::scan_io(
                            sig.map(|(s, o)| DriverTicket::from_io(s, o)),
                        ));
                        *pending = Some((morsel, prepaid));
                        return Ok(true);
                    }

                    if allow_lookahead
                        && guard.lookahead.is_none()
                        && guard.prefetcher.is_some()
                        && unclaimed.load(Ordering::Relaxed) >= lookahead_tail_cutoff
                        && let ClaimedSplit::Ready(next_morsel, next_prepaid) =
                            pop_next_split(worker, *driver)?
                    {
                        let prefetch_budget = if decoder_slot > 0 {
                            (decoder_slot / 2).max(1)
                        } else {
                            ctx.memory_pool.as_ref().map_or(max_bytes, |pool| {
                                max_bytes
                                    .min((pool.available_bytes() / effective_drivers / 2).max(1))
                            })
                        };
                        let reserve_bytes = next_morsel
                            .local_prefetch_bytes()
                            .and_then(|b| usize::try_from(b).ok())
                            .unwrap_or(prefetch_budget)
                            .min(prefetch_budget);
                        let mut lookahead_res =
                            MemoryReservation::new(scan_pool.clone(), "MorselScanExec lookahead");
                        // Never prefetch a split the TopN cutoff will skip.
                        let (handle, res_opt) = if next_morsel.waiting_for_io()
                            || topn.as_ref().is_some_and(|topn| {
                                topn.would_exclude(tbl_src.as_ref(), &next_morsel)
                            })
                            || (reserve_bytes > 0
                                && lookahead_res.try_resize(reserve_bytes).is_err())
                        {
                            (None, None)
                        } else {
                            let _scope = ctx.config.query_deadline.enter();
                            let _budget = budget.enter();
                            let h = guard
                                .prefetcher
                                .as_mut()
                                .and_then(|p| p.prefetch(&next_morsel, reserve_bytes));
                            let r = h.is_some().then_some(lookahead_res);
                            (h, r)
                        };
                        guard.lookahead = Some((next_morsel, next_prepaid, handle, res_opt));
                    }

                    *active = Some(open_active_morsel(
                        morsel,
                        prepaid,
                        guard.prefetcher.as_mut(),
                        prefetched_handle,
                        None,
                        lookahead_charge,
                    )?);
                }

                match poll_active_morsel(
                    active,
                    guard.prefetcher.as_mut(),
                    &mut state.scratches,
                    &mut state.sink,
                )? {
                    MorselStep::EmittedBatch => return Ok(true),
                    MorselStep::LimitReached => {
                        guard.finished = true;
                        return Ok(false);
                    }
                    MorselStep::Blocked(ticket) => {
                        state.blocked = Some(DriverBlock::scan_io(ticket));
                        return Ok(true);
                    }
                    MorselStep::FinishedMorsel => continue,
                }
            }
        },
    )
    .map(finish_scan)
}
