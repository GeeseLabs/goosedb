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

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use goose_ir::GlobalContext;
use goose_ir::Schema;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::SinkCommitInfo;
use goose_vector::SpillRuntime;
use goose_vector::TableSource;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::ExecutionConfig;
use crate::engine::CteResults;
use crate::engine::ExecutionContext;
use crate::engine::PhysicalPlan;
use crate::engine::PipelineSinkKind;
use crate::engine::ProfileStart;
use crate::engine::RootBatches;
use crate::engine::SinkRuntime;
use crate::engine::finish_physical_profile;
use crate::engine::grouping::partial::PartialSink;
use crate::engine::grouping::partial::try_streaming_partial;
use crate::engine::result_worker::ResultProducer;
use crate::engine::result_worker::ResultWorkers;
use crate::engine::root_streams_through_pipeline;
use crate::engine::run_streaming_pipeline;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::MetricsSnapshot;
use crate::metrics::ProfileOperatorKind;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::charge_batch;

type ChargedBatch = (RowVector, MemoryReservation);
// The channel signals availability. The slot owns the data so cancellation
// can release the charge even if the reader never polls the channel again.
pub type PullItem = exn::Result<(), ExecError>;

pub struct PullSlotState {
    #[cfg(feature = "test-utils")]
    pub before_wait: Option<mpsc::Sender<()>>,
    pub available: bool,
    closed: Option<ExecError>,
    batch: Option<ChargedBatch>,
}

pub struct PullSlot {
    pub state: Mutex<PullSlotState>,
    cvar: Condvar,
}

impl Default for PullSlot {
    fn default() -> Self {
        Self::new()
    }
}
impl PullSlot {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(PullSlotState {
                #[cfg(feature = "test-utils")]
                before_wait: None,
                available: true,
                closed: None,
                batch: None,
            }),
            cvar: Condvar::new(),
        }
    }

    fn release(&self) {
        let mut state = self.state.lock();
        state.available = true;
        self.cvar.notify_one();
    }

    fn take_batch(&self) -> Option<RowVector> {
        let batch = self.state.lock().batch.take();
        // Return memory credit before waking a producer that may need the full budget.
        batch.map(|(batch, _charge)| batch)
    }

    fn close(&self) {
        self.fail(ExecError::cancelled("Result stream was released"));
    }

    fn fail(&self, error: ExecError) {
        let mut state = self.state.lock();
        state.closed.get_or_insert(error);
        self.cvar.notify_all();
    }
}

pub struct PullSlotPermit<'a> {
    sink: &'a PhysicalPullSink,
    _gate: parking_lot::MutexGuard<'a, ()>,
    committed: bool,
}

impl Drop for PullSlotPermit<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.sink.slot.release();
        }
    }
}

impl PullSlotPermit<'_> {
    fn send(mut self, mut batch: ChargedBatch) -> exn::Result<(), ExecError> {
        if batch.0.active_rows() == 0 {
            return Ok(());
        }
        if let Some(schema) = &self.sink.schema_override {
            batch.0.schema = Arc::clone(schema);
        }
        if self.sink.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        if let PullTarget::Output(sink) = &self.sink.target {
            return deliver_root_chunks(batch.0, sink, || self.sink.check_interrupted())
                .inspect_err(|e| self.sink.slot.fail((**e).clone()));
        }
        {
            let mut state = self.sink.slot.state.lock();
            if let Some(error) = &state.closed {
                return Err(error.clone().into());
            }
            state.batch = Some(batch);
        }
        self.committed = true;
        let PullTarget::Channel { sender, handoff } = &self.sink.target else {
            unreachable!()
        };
        if sender.send(Ok(())).is_err() {
            self.sink.slot.close();
            return Err(ExecError::cancelled("Result stream was released").into());
        }
        if let Some(handoff) = handoff {
            // Suspend until the consumer asks for the next batch, so the producer and
            // the consumer never run at the same time.
            handoff.wait()?;
        }
        Ok(())
    }
}

pub enum PullStep {
    Batch(RowVector),
    Finished(Box<ExecutionProfile>),
}

/// Strict alternation between a simulated stream's consumer and its producer, which
/// runs as a coroutine on a result worker. The consumer grants one step and waits for
/// the next item; the producer runs until it delivers that item, then waits for the
/// next grant. Exactly one side runs at a time, so the interleaving is a function of
/// the seed, and at most one charged batch is ever outstanding.
///
/// The producer keeps its own stack because a pipeline pushes into the sink from deep
/// inside synchronous operator and exchange calls that cannot return to the consumer
/// between batches. Stepping it on the consumer's thread would mean buffering its whole
/// output, which the stream's memory bound forbids. Both sides wait only on the
/// hand-off channels, never on a timed wait or a sleep: the only code that runs on both
/// threads at once is the channel transfer itself, and the producer releases its plan
/// and query scopes before its final send.
pub struct PullHandoff {
    grants: Mutex<mpsc::Receiver<Grant>>,
    /// Set once the producer was told to stop; every later wait fails at once.
    stopped: AtomicBool,
}

enum Grant {
    /// Run until the next item.
    Step,
    /// Release everything and finish without producing another item.
    Stop,
}

impl PullHandoff {
    fn wait(&self) -> exn::Result<(), ExecError> {
        let grants = self.grants.lock();
        if !self.stopped.load(Ordering::Acquire) {
            if let Ok(Grant::Step) = grants.recv() {
                return Ok(());
            }
            self.stopped.store(true, Ordering::Release);
        }
        Err(ExecError::cancelled("Result stream was released").into())
    }
}

/// The consumer's side of a simulated hand-off, shared with the stream's cancel
/// handles.
pub struct PullResume {
    grants: mpsc::Sender<Grant>,
    /// Disconnects once the producer job has returned and dropped everything it held.
    finished: Mutex<mpsc::Receiver<()>>,
}

impl PullResume {
    fn grant(&self) {
        // A failed grant means the producer already finished; its channel reports how.
        let _ = self.grants.send(Grant::Step);
    }

    /// Resumes a suspended producer only to retire it, and waits until it has
    /// finished, so the caller never runs beside it. Returns at once when the
    /// producer has already finished.
    fn retire(&self) {
        let _ = self.grants.send(Grant::Stop);
        let _ = self.finished.lock().recv();
    }
}

pub enum PullSource {
    Buffered {
        receiver: mpsc::Receiver<PullItem>,
        producer: ResultProducer,
        slot: Arc<PullSlot>,
        /// Grants for a simulated producer; `None` for a host producer that runs freely.
        resume: Option<Arc<PullResume>>,
    },
    Inline(Box<dyn FnMut() -> exn::Result<PullStep, ExecError> + Send>),
}

/// Cancels a local result stream from any thread.
#[derive(Clone)]
pub struct StreamCancelHandle {
    pub(crate) cancelled: Arc<AtomicBool>,
    pub(crate) slot: Option<Arc<PullSlot>>,
    pub(crate) resume: Option<Arc<PullResume>>,
}

impl StreamCancelHandle {
    /// Signal cancellation without waiting for producer teardown.
    pub fn request_cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(slot) = &self.slot {
            slot.fail(ExecError::cancelled("Result stream was cancelled"));
            drop(slot.take_batch());
        }
        if let Some(resume) = &self.resume {
            let _ = resume.grants.send(Grant::Stop);
        }
    }

    /// Stops the stream's producer. A producer waiting for the consumer to take its
    /// previous batch wakes immediately, and the next pull reports cancellation. Under
    /// a simulation, the suspended producer resumes only to release its plan, catalog
    /// and reservations, and this call returns after it has finished. Do not call it
    /// from inside the stream's own producer.
    pub fn cancel(&self) {
        self.request_cancel();
        if let Some(resume) = &self.resume {
            let _ = resume.finished.lock().recv();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

/// Bounded local result stream. Streaming pipelines use a producer and one
/// charged output slot. Blocking roots run on first pull and retain their own
/// charged result cursor until consumed or dropped.
pub struct PhysicalPlanStream {
    pub(crate) source: Option<PullSource>,
    pub(crate) profile: Option<Box<ExecutionProfile>>,
    pub(crate) cancelled: Arc<AtomicBool>,
    /// The query's cancellation and deadline, checked before every batch and before
    /// the end of the stream.
    pub(crate) parent_cancelled: Option<Arc<AtomicBool>>,
    pub(crate) deadline: QueryDeadline,
    pub(crate) global: Option<Arc<GlobalContext>>,
}

impl PhysicalPlanStream {
    /// Returns the execution profile after the stream has been consumed to completion.
    pub fn profile(&self) -> Option<&ExecutionProfile> {
        self.profile.as_deref()
    }

    /// Returns a handle that cancels this stream from any thread.
    pub fn cancel_handle(&self) -> StreamCancelHandle {
        let (slot, resume) = match &self.source {
            Some(PullSource::Buffered { slot, resume, .. }) => {
                (Some(Arc::clone(slot)), resume.clone())
            }
            _ => (None, None),
        };
        StreamCancelHandle {
            cancelled: Arc::clone(&self.cancelled),
            slot,
            resume,
        }
    }

    /// Releases the producer and everything it holds. Returns an error when its worker
    /// stopped without reporting how the stream ended.
    fn close(&mut self) -> Option<ExecError> {
        self.cancelled.store(true, Ordering::Release);
        let Some(PullSource::Buffered {
            receiver,
            producer,
            slot,
            resume,
        }) = self.source.take()
        else {
            return None;
        };
        if let Some(resume) = resume {
            // A suspended simulated producer resumes only to observe the release.
            resume.retire();
        }
        slot.close();
        drop(slot.take_batch());
        drop(receiver);
        match producer.finish() {
            Ok(profile) => {
                self.profile = profile;
                None
            }
            Err(error) => Some(error),
        }
    }

    /// Why the stream must stop now: its own cancellation, the query's cancellation,
    /// or the query deadline, read on the stream's clock.
    fn interrupted(&self) -> Option<ExecError> {
        if self.cancelled.load(Ordering::Acquire) {
            return Some(ExecError::cancelled("Result stream was cancelled"));
        }
        if self
            .parent_cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Some(ExecError::cancelled("Job cancelled"));
        }
        if self.deadline == QueryDeadline::default() {
            return None;
        }
        let expired = match &self.global {
            Some(global) => self.deadline.remaining_ms_for_host(global) == Some(0),
            None => self.deadline.remaining_ms() == Some(0),
        };
        expired.then(|| ExecError::cancelled("Query deadline expired"))
    }

    /// Ends the stream with `error`, releasing every batch still held for it.
    fn stop(&mut self, error: ExecError) -> Option<exn::Result<RowVector, ExecError>> {
        self.close();
        Some(Err(error.into()))
    }
}

impl Drop for PhysicalPlanStream {
    fn drop(&mut self) {
        self.close();
    }
}

impl Iterator for PhysicalPlanStream {
    type Item = exn::Result<RowVector, ExecError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.source.as_ref()?;
        if let Some(error) = self.interrupted() {
            // A batch buffered before the cancel must not reach the caller.
            return self.stop(error);
        }
        let result = match self.source.as_mut()? {
            PullSource::Inline(pull) => pull(),
            PullSource::Buffered {
                receiver,
                slot,
                resume,
                ..
            } => {
                // A simulated producer runs only between this grant and its next item.
                if let Some(resume) = resume {
                    resume.grant();
                }
                match receiver.recv() {
                    Ok(item) => item.and_then(|()| {
                        let batch = slot.take_batch();
                        slot.release();
                        batch.map(PullStep::Batch).ok_or_else(|| {
                            ExecError::cancelled("Result stream was cancelled").into()
                        })
                    }),
                    Err(_) => {
                        if let Some(error) = self.interrupted() {
                            return self.stop(error);
                        }
                        // A producer that ended without a profile or an error died.
                        return self.close().map(|error| Err(error.into()));
                    }
                }
            }
        };
        match result {
            Ok(PullStep::Batch(batch)) => match self.interrupted() {
                // Cancelled or expired while the batch was produced: it is dropped here.
                Some(error) => self.stop(error),
                None => Some(Ok(batch)),
            },
            Ok(PullStep::Finished(profile)) => {
                if let Some(error) = self.interrupted() {
                    return self.stop(error);
                }
                self.profile = Some(profile);
                self.close();
                None
            }
            Err(error) => {
                self.close();
                Some(Err(error))
            }
        }
    }
}

pub type RootOutput = Arc<dyn Fn(RowVector) -> exn::Result<(), ExecError> + Send + Sync>;

/// Bound decoded size even for constant/dictionary columns that expand during
/// Arrow conversion. A single indivisible row is delivered intact. `check` runs
/// between chunks, so a cancellation or deadline stops the rest of the batch.
pub fn deliver_root_chunks(
    batch: RowVector,
    output: &RootOutput,
    check: impl Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let mut offset = 0;
    let mut count = batch.num_rows.min(16 << 10);
    while offset < batch.num_rows {
        if count > 1 && batch.decoded_bytes_in_range(offset..offset + count) > 1 << 20 {
            count = count.div_ceil(2);
            continue;
        }
        if count == batch.num_rows {
            return output(batch);
        }
        if offset != 0 {
            check()?;
        }
        let slice = batch.slice(offset, count);
        if slice.active_rows() != 0 {
            output(slice)?;
        }
        offset += count;
        count = count.min(batch.num_rows - offset);
    }
    Ok(())
}

#[derive(Clone)]
pub enum PullTarget {
    Channel {
        sender: mpsc::SyncSender<PullItem>,
        /// Set for a simulated stream: each delivered batch suspends the producer.
        handoff: Option<Arc<PullHandoff>>,
    },
    Output(RootOutput),
}

#[derive(Clone)]
pub struct PhysicalPullSink {
    pub target: PullTarget,
    pub pool: Arc<MemoryPool>,
    pub cancelled: Arc<AtomicBool>,
    /// Set by `cancel_producer` on a driver error to retire sibling drivers without
    /// marking the caller's stream/job cancelled (so `PhysicalPlanStream::next`
    /// surfaces the real producer error rather than `Cancelled`).
    pub abort: Arc<AtomicBool>,
    pub schema_override: Option<Arc<Schema>>,
    pub send_gate: Arc<Mutex<()>>,
    pub slot: Arc<PullSlot>,
}

impl PhysicalPullSink {
    pub fn for_output(
        output: RootOutput,
        pool: Arc<MemoryPool>,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            target: PullTarget::Output(output),
            pool,
            cancelled,
            abort: Arc::default(),
            schema_override: None,
            send_gate: Arc::default(),
            slot: Arc::new(PullSlot::new()),
        }
    }

    pub fn acquire_slot(&self) -> exn::Result<PullSlotPermit<'_>, ExecError> {
        let gate = self.send_gate.lock();
        if self.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        let mut state = self.slot.state.lock();
        while !state.available && state.closed.is_none() && !self.cancelled.load(Ordering::Acquire)
        {
            let _wait =
                goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Wait("downstream"));
            #[cfg(feature = "test-utils")]
            if let Some(ready) = state.before_wait.take() {
                ready.send(()).unwrap();
            }
            self.slot.cvar.wait(&mut state);
        }
        if let Some(error) = &state.closed {
            return Err(error.clone().into());
        }
        if self.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        state.available = false;
        drop(state);
        Ok(PullSlotPermit {
            sink: self,
            _gate: gate,
            committed: false,
        })
    }

    pub(crate) fn push(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.push_with_charge(batch, None)
    }

    pub(crate) fn push_with_charge(
        &self,
        batch: RowVector,
        donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        if batch.active_rows() == 0 {
            return Ok(());
        }
        let permit = self.acquire_slot()?;
        let reservation = charge_batch(
            &batch,
            Some(Arc::clone(&self.pool)),
            "PhysicalPlanStream",
            donor,
        )?;
        permit.send((batch, reservation))
    }

    /// A live Grace table may own the bytes required for the output batch. Defer
    /// only a failed reservation, before calling the consumer or sending any rows.
    pub(crate) fn push_or_defer(
        &self,
        batch: RowVector,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        if batch.active_rows() == 0 {
            return Ok(None);
        }
        let permit = self.acquire_slot()?;
        match charge_batch(&batch, Some(self.pool.clone()), "PhysicalPlanStream", None) {
            Ok(charge) => {
                permit.send((batch, charge))?;
                Ok(None)
            }
            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(Some(batch)),
            Err(err) => Err(err),
        }
    }

    /// Whether a driver must stop feeding this sink. A cancelled stream or query is an
    /// error, so a direct output cannot finish as if it had delivered every row. A
    /// sibling's failure (`cancel_producer`) only retires the driver: that failure is
    /// reported on its own.
    pub(crate) fn producer_retired(&self) -> exn::Result<bool, ExecError> {
        if self.cancelled.load(Ordering::Acquire) {
            exn::bail!(ExecError::cancelled("Result stream was cancelled"));
        }
        Ok(self.abort.load(Ordering::Acquire))
    }

    /// Fails once the stream or query is cancelled or the active deadline has passed.
    pub fn check_interrupted(&self) -> exn::Result<(), ExecError> {
        if self.cancelled.load(Ordering::Acquire) {
            exn::bail!(ExecError::cancelled("Result stream was cancelled"));
        }
        if QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline expired"));
        }
        Ok(())
    }

    pub(crate) fn cancel_producer(&self) {
        self.abort.store(true, Ordering::Release);
        self.slot.close();
    }

    fn with_schema_if_unset(&self, schema: Arc<Schema>) -> Self {
        Self {
            target: self.target.clone(),
            pool: Arc::clone(&self.pool),
            cancelled: Arc::clone(&self.cancelled),
            abort: Arc::clone(&self.abort),
            schema_override: self.schema_override.clone().or(Some(schema)),
            send_gate: Arc::clone(&self.send_gate),
            slot: Arc::clone(&self.slot),
        }
    }
}

fn stream_plan_into_sink(
    plan: &PhysicalPlan,
    sink: &PhysicalPullSink,
    ctx: &ExecutionContext<'_>,
    summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    if let Some(profile) = try_streaming_partial(plan, PartialSink::Pull(sink), ctx)? {
        return Ok(profile);
    }
    if root_streams_through_pipeline(plan) {
        return Ok(run_streaming_pipeline(plan, PipelineSinkKind::Pull(sink), ctx)?.profile);
    }
    if let PhysicalPlan::Union { inputs, schema } = plan {
        let started = ProfileStart::now();
        let union_sink = sink.with_schema_if_unset(Arc::new(schema.clone()));
        let mut children = Vec::with_capacity(inputs.len());
        let mut metrics = MetricsSnapshot {
            plan_id: ctx.position.as_ref().map(|p| p.id),
            ..Default::default()
        };
        for (i, input) in inputs.iter().enumerate() {
            ctx.check_cancelled()?;
            let child = stream_plan_into_sink(input, &union_sink, &ctx.child(i), summary)?;
            metrics.rows_out = metrics.rows_out.saturating_add(child.metrics.rows_out);
            metrics.batches_out = metrics
                .batches_out
                .saturating_add(child.metrics.batches_out);
            children.push(child);
        }
        metrics.wall_time_ns = started.elapsed_ns();
        return Ok(ExecutionProfileNode {
            kind: ProfileOperatorKind::Union,
            rf_meta: Default::default(),
            operator: "UnionExec".into(),
            metrics,
            children,
        });
    }
    let result = RootBatches::open(plan, ctx, summary)?;
    loop {
        ctx.check_cancelled()?;
        let permit = sink.acquire_slot()?;
        let Some(batch) = result.rows.next_charged_batch_checking(
            Some(Arc::clone(&sink.pool)),
            "PhysicalPlanStream",
            &|| ctx.check_cancelled(),
        )?
        else {
            break;
        };
        permit.send(batch)?;
    }
    Ok(result.finish())
}

pub fn execute_to_output(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    output: &RootOutput,
) -> exn::Result<(Vec<RowVector>, ExecutionProfile), ExecError> {
    let started = ProfileStart::now();
    let host = ctx.resolve_or_build_host();
    let _query = crate::pool::MorselThreadPool::enter_query_for_host(&host, &ctx.config.tenant);
    let _deadline = ctx.config.query_deadline.enter_for_host(host);
    ctx.check_cancelled()?;
    let pool = MemoryPool::for_execution(ctx.memory_pool.as_ref(), ctx.config.memory_limit_bytes);
    let cache = CteResults::default();
    let mut flow = crate::engine::LocalFlowScope::start(plan, ctx, &pool, false);
    // The output sink and every check derived from this context share one flag.
    let cancelled = ctx.shared_cancelled().unwrap_or_default();
    let ctx = ExecutionContext {
        position: Some(crate::metrics::position::Position::root(plan)),
        cte_results: Some(&cache),
        memory_pool: Some(pool.clone()),
        flow_registry: flow.registry(),
        cancel: Some(crate::engine::CancelFlag::Shared(Arc::clone(&cancelled))),
        ..ctx.clone()
    };
    let sink = PhysicalPullSink::for_output(output.clone(), pool.clone(), cancelled);
    let mut summary = None;
    let (body, ctx) = cache.register_root_ctes(plan, &ctx);
    let node = stream_plan_into_sink(body, &sink, &ctx, &mut summary)
        .map_err(|e| crate::engine::spill_guidance(e, &ctx))?;
    // Drivers stop early once the output cancels the query; that is not a full result.
    ctx.check_cancelled()?;
    let profile = finish_physical_profile(started, node, summary, &ctx, &pool);
    flow.finish();
    Ok((Vec::new(), profile))
}

fn inline_root(mut plan: &PhysicalPlan) -> bool {
    while let PhysicalPlan::WithCtes { body, .. } = plan {
        plan = body;
    }
    // A partial aggregate and UNION can emit before their inputs finish. Sinks
    // preserve the existing producer lifecycle for writes.
    if !root_streams_through_pipeline(plan) {
        return !matches!(
            plan,
            PhysicalPlan::Union { .. }
                | PhysicalPlan::Sink { .. }
                | PhysicalPlan::HashAgg {
                    mode: crate::HashAggMode::Partial,
                    ..
                }
        );
    }
    // Project/Filter above a global aggregate has at most one result row.
    // Larger pipelined outputs must keep their original bounded backpressure.
    while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = plan {
        plan = input;
    }
    matches!(plan, PhysicalPlan::HashAgg { group_exprs, mode: crate::HashAggMode::Single, default_groups, .. }
        if group_exprs.is_empty() && default_groups.is_empty())
}

/// What a result stream checks before every batch, captured when it opens.
struct StreamGuard {
    parent_cancelled: Option<Arc<AtomicBool>>,
    deadline: QueryDeadline,
    global: Option<Arc<GlobalContext>>,
}

/// Query-scoped resources captured before an owned plan and catalog enter a local result stream.
pub struct LocalStreamContext {
    config: ExecutionConfig,
    sink: Option<Arc<dyn SinkRuntime>>,
    spill: Option<Arc<dyn SpillRuntime>>,
    pool: Arc<MemoryPool>,
    parent_cancelled: Option<Arc<AtomicBool>>,
    cancelled: Arc<AtomicBool>,
    global: Arc<GlobalContext>,
    ctes: CteResults,
}

impl LocalStreamContext {
    fn run<T>(
        &self,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        flow_registry: Option<Arc<crate::flow::FlowRegistry>>,
        work: impl FnOnce(&ExecutionContext<'_>) -> exn::Result<T, ExecError>,
    ) -> exn::Result<T, ExecError> {
        let _global = self.global.enter();
        let _query =
            crate::pool::MorselThreadPool::enter_query_for_host(&self.global, &self.config.tenant);
        // The captured deadline already includes the one active at capture. An inline
        // pull may run under another query's deadline or clock, so it is not merged.
        let _deadline = self
            .config
            .query_deadline
            .replace_for_host(Arc::clone(&self.global));
        let _scan_budget = self.config.scan_byte_budget.enter();
        let _cpu = self.config.scan_byte_budget.enter_query_cpu();
        let ctx = ExecutionContext {
            cte_results: Some(&self.ctes),
            cancel: Some(crate::engine::CancelFlag::Shared(Arc::clone(
                &self.cancelled,
            ))),
            parent_cancelled: self.parent_cancelled.as_deref(),
            sink_runtime: self.sink.clone(),
            spill_runtime: self.spill.clone(),
            memory_pool: Some(Arc::clone(&self.pool)),
            flow_registry,
            ..ExecutionContext::local(&self.config, catalog)
        };
        catch_unwind(AssertUnwindSafe(|| work(&ctx)))
            .unwrap_or_else(
                |_| Err(ExecError::internal("Physical result producer panicked").into()),
            )
            .map_err(|e| crate::engine::spill_guidance(e, &ctx))
    }

    fn start_flow_sampler(
        &self,
        plan: &PhysicalPlan,
        pool: &Arc<MemoryPool>,
        ctx: &ExecutionContext<'_>,
    ) -> Option<crate::flow::FlowSampler> {
        crate::flow::FlowSampler::start_local(
            plan,
            Arc::clone(pool),
            ctx.spill_runtime.clone(),
            self.config.scan_byte_budget.clone(),
            ctx.config.query_hash.as_deref(),
            ctx.config.build_commit.as_deref(),
        )
    }

    /// Streams the plan into `sink` and returns its profile.
    fn produce(
        &self,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        plan: &PhysicalPlan,
        sink: &PhysicalPullSink,
        flow_enabled: bool,
    ) -> exn::Result<Box<ExecutionProfile>, ExecError> {
        self.run(catalog, None, |ctx| {
            let started = ProfileStart::now();
            let mut summary = None;
            let mut flow_sampler = flow_enabled
                .then(|| self.start_flow_sampler(plan, &sink.pool, ctx))
                .flatten();
            let flow_registry = flow_sampler
                .as_ref()
                .map(crate::flow::FlowSampler::registry);
            let exec_ctx = ExecutionContext {
                position: Some(crate::metrics::position::Position::root(plan)),
                flow_registry,
                ..ctx.clone()
            };
            let (body, exec_ctx) = self.ctes.register_root_ctes(plan, &exec_ctx);
            let node = stream_plan_into_sink(body, sink, &exec_ctx, &mut summary)?;
            let profile = finish_physical_profile(started, node, summary, &exec_ctx, &sink.pool);
            if let Some(sampler) = &mut flow_sampler {
                sampler.finish();
            }
            Ok(Box::new(profile))
        })
    }
}

/// Opens a local result stream using the query's catalog and execution scopes.
pub fn execute_physical_plan_stream(
    plan: &PhysicalPlan,
    context: &ExecutionContext<'_>,
) -> exn::Result<PhysicalPlanStream, ExecError> {
    LocalStreamContext::capture(context)?.open(plan.clone(), context.catalog.clone())
}

impl LocalStreamContext {
    /// Capture cancellation, budgets, runtimes and tenant scopes against an explicit host
    /// [`GlobalContext`] without retaining catalog borrows.
    pub fn capture_for_host(
        context: &ExecutionContext<'_>,
        host: Arc<GlobalContext>,
    ) -> exn::Result<Self, ExecError> {
        Self::capture_with_host(context, host)
    }

    fn capture_with_host(
        context: &ExecutionContext<'_>,
        host: Arc<GlobalContext>,
    ) -> exn::Result<Self, ExecError> {
        let mut config = context.config.clone();
        if config.host.is_none() {
            config.host = Some(Arc::clone(&host));
        }
        // The stream runs on other threads and after this call returns, so it keeps the
        // tighter of the configured deadline and the one active here.
        config.query_deadline = config.query_deadline.earliest(QueryDeadline::current());
        if config.scan_byte_budget.remaining().is_none() {
            config.scan_byte_budget = ScanByteBudget::current();
        }
        // The initial check must use the same clock as subsequent pulls,
        // including when the caller has no active deadline scope.
        let _deadline = config.query_deadline.enter_for_host(Arc::clone(&host));
        context.check_cancelled()?;
        let pool =
            MemoryPool::for_execution(context.memory_pool.as_ref(), config.memory_limit_bytes);
        Ok(Self {
            config,
            sink: context.sink_runtime.clone(),
            spill: context.spill_runtime.clone(),
            pool,
            parent_cancelled: context.shared_cancelled(),
            cancelled: Arc::new(AtomicBool::new(false)),
            global: host,
            ctes: CteResults::default(),
        })
    }

    /// Capture cancellation, budgets, runtimes and tenant scopes without retaining catalog borrows.
    pub fn capture(context: &ExecutionContext<'_>) -> exn::Result<Self, ExecError> {
        Self::capture_with_host(context, context.resolve_or_build_host())
    }

    /// Transfer a bound physical plan and its catalog snapshot into the stream.
    pub fn open(
        mut self,
        plan: PhysicalPlan,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<PhysicalPlanStream, ExecError> {
        let pool = Arc::clone(&self.pool);
        let cancelled = Arc::clone(&self.cancelled);
        let guard = StreamGuard {
            parent_cancelled: self.parent_cancelled.clone(),
            deadline: self.config.query_deadline,
            global: Some(Arc::clone(&self.global)),
        };
        let simulated = self.global.simulation().is_some();
        let flow_enabled = crate::flow::resolve_config_for_host(&self.global).is_some();
        if flow_enabled {
            self.config.scan_byte_budget = crate::engine::ensure_tracked_flow_budget(
                Some(&self.global),
                &self.config.scan_byte_budget,
                self.config.num_drivers,
            );
        }
        let source = if inline_root(&plan) {
            let mut output = None;
            let mut flow_sampler: Option<crate::flow::FlowSampler> = None;
            PullSource::Inline(Box::new(move || {
                let existing_reg = flow_sampler
                    .as_ref()
                    .map(crate::flow::FlowSampler::registry);
                self.run(&catalog, existing_reg, |ctx| {
                    ctx.check_cancelled()?;
                    if output.is_none() {
                        let started = ProfileStart::now();
                        let mut summary = None;
                        if flow_enabled && flow_sampler.is_none() {
                            flow_sampler = self.start_flow_sampler(&plan, &pool, ctx);
                        }
                        let flow_registry = flow_sampler
                            .as_ref()
                            .map(crate::flow::FlowSampler::registry);
                        let exec_ctx = ExecutionContext {
                            position: Some(crate::metrics::position::Position::root(&plan)),
                            flow_registry,
                            ..ctx.clone()
                        };
                        let (body, exec_ctx) = self.ctes.register_root_ctes(&plan, &exec_ctx);
                        let result = RootBatches::open(body, &exec_ctx, &mut summary)?;
                        output = Some((result, summary, started));
                    }
                    let rows = &output.as_ref().unwrap().0.rows;
                    while let Some((batch, _charge)) = rows.next_charged_batch_checking(
                        Some(Arc::clone(&pool)),
                        "PhysicalPlanStream",
                        &|| ctx.check_cancelled(),
                    )? {
                        if batch.active_rows() != 0 {
                            return Ok(PullStep::Batch(batch));
                        }
                    }
                    let (result, summary, started) = output.take().unwrap();
                    let profile =
                        finish_physical_profile(started, result.finish(), summary, ctx, &pool);
                    if let Some(mut sampler) = flow_sampler.take() {
                        sampler.finish();
                    }
                    Ok(PullStep::Finished(Box::new(profile)))
                })
            }))
        } else {
            // One batch notification plus a possible terminal error. Reporting an
            // error must never block behind an unread batch during cancellation.
            let (sender, receiver) = mpsc::sync_channel(2);
            let slot = Arc::new(PullSlot::new());
            // A simulated producer is a coroutine: it waits for the consumer's first
            // pull, and again after every batch it delivers.
            let (resume, handoff, finished) = if simulated {
                let (grants, granted) = mpsc::channel();
                let (finished, retired) = mpsc::channel::<()>();
                let resume = PullResume {
                    grants,
                    finished: Mutex::new(retired),
                };
                let handoff = PullHandoff {
                    grants: Mutex::new(granted),
                    stopped: AtomicBool::new(false),
                };
                (
                    Some(Arc::new(resume)),
                    Some(Arc::new(handoff)),
                    Some(finished),
                )
            } else {
                (None, None, None)
            };
            let sink = PhysicalPullSink {
                target: PullTarget::Channel {
                    sender: sender.clone(),
                    handoff,
                },
                pool,
                cancelled: Arc::clone(&cancelled),
                abort: Arc::default(),
                schema_override: None,
                send_gate: Arc::new(Mutex::new(())),
                slot: Arc::clone(&slot),
            };
            let workers = self
                .global
                .extension_or_init(|ctx| ResultWorkers::new(ctx.available_parallelism()));
            let produce = move || {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    if let PullTarget::Channel {
                        handoff: Some(handoff),
                        ..
                    } = &sink.target
                    {
                        handoff.wait()?;
                    }
                    let result = self.produce(&catalog, &plan, &sink, flow_enabled);
                    // Release the plan, catalog and query scopes before the consumer can
                    // resume: it resumes on the last sender or the error below, so under
                    // a simulation none of this stream's teardown runs beside it. A
                    // panicking drop is an execution error like any other panic here.
                    drop((self, catalog, plan));
                    result
                }))
                .unwrap_or_else(|_| {
                    Err(ExecError::internal("Physical result producer panicked").into())
                });
                match result {
                    Ok(profile) => Some(profile),
                    Err(error) => {
                        sink.slot.close();
                        let _ = sender.send(Err(error));
                        None
                    }
                }
            };
            let producer = workers
                .start(move || {
                    let profile = produce();
                    // A cancel handle retiring this producer resumes only after the job
                    // has dropped everything it captured.
                    drop(finished);
                    profile
                })
                .map_err(|e| ExecError::internal(format!("Could not start result stream: {e}")))?;
            PullSource::Buffered {
                receiver,
                producer,
                slot,
                resume,
            }
        };
        Ok(PhysicalPlanStream {
            source: Some(source),
            profile: None,
            cancelled,
            parent_cancelled: guard.parent_cancelled,
            deadline: guard.deadline,
            global: guard.global,
        })
    }
}

pub struct BoundedBatchCollector {
    batches: Vec<RowVector>,
    reservations: Vec<MemoryReservation>,
    pool: Arc<MemoryPool>,
}

impl BoundedBatchCollector {
    pub fn new(pool: Arc<MemoryPool>) -> Self {
        Self {
            batches: Vec::new(),
            reservations: Vec::new(),
            pool,
        }
    }

    pub fn extend(
        &mut self,
        batches: impl IntoIterator<Item = RowVector>,
    ) -> exn::Result<(), ExecError> {
        self.extend_reserved(batches, None)
    }

    pub fn extend_reserved(
        &mut self,
        batches: impl IntoIterator<Item = RowVector>,
        mut donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        for batch in batches {
            let charge = charge_batch(
                &batch,
                Some(Arc::clone(&self.pool)),
                "ResultCollect",
                donor.as_deref_mut(),
            )?;
            self.push_charged((batch, charge));
        }
        Ok(())
    }

    fn push_charged(&mut self, (batch, reservation): ChargedBatch) {
        self.batches.push(batch);
        self.reservations.push(reservation);
    }

    pub fn into_batches(self) -> Vec<RowVector> {
        self.batches
    }

    pub(crate) fn collect(
        stream: &BatchStream,
        pool: &Arc<MemoryPool>,
        max_batch_rows: usize,
        check: crate::spill_buffer::CheckCancelled<'_>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        stream.collect_bounded(pool, max_batch_rows, "ResultCollect", check)
    }
}
