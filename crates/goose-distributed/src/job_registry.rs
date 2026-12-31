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

//! Per-job lifecycle, cancellation, resource accounting, spill-arbiter sharing, and
//! pipelined-stage slot leases on a distributed worker.
//!
//! Shuffle data itself lives in [`crate::partition_store::ShufflePartitionStore`]
//! (pull-based) or `ShuffleStore` (object-store packed segments); this module owns only the
//! lightweight per-job control state.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::metrics::shuffle::ShuffleRecorder;
use goose_exec::spill_arbiter::SpillArbiter;
use goose_ir::GlobalContext;
use goose_vector::SpillRuntime;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::DistributedError;
use crate::partition_store::ShufflePartitionStore;

// Allow long gaps between stages on different workers. Progress polls,
// transfers and stage completion all renew the job.
const IDLE_TTL: Duration = Duration::from_secs(30 * 60);

/// Use `host`'s monotonic epoch, including under a simulated clock.
pub(crate) fn lease_now_for_host(host: &GlobalContext) -> Instant {
    Instant::ZERO + Duration::from_nanos(host.monotonic_ns())
}

/// Use the active driver/worker's monotonic epoch, including under a simulated clock.
pub(crate) fn lease_now() -> Instant {
    lease_now_for_host(&goose_exec::pool::active_driver_host())
}

struct PipelineSeat {
    expires_ns: u64,
    ticket: Option<crate::slots::SlotTicket>,
}

struct Job {
    last_activity: Instant,
    cancelled: Arc<AtomicBool>,
    /// Stop flags of attempts that are running, or that were cancelled before they arrived.
    attempts: HashMap<u64, Arc<AtomicBool>>,
    deadline: Option<goose_vector::QueryDeadline>,
    active_stages: usize,
    spill_runtime: Option<Arc<dyn SpillRuntime>>,
    scan_charge: Option<goose_vector::RemoteScanCharge>,
    static_progress: goose_vector::ScanByteBudget,
    shuffle_profile: Option<Arc<ShuffleRecorder>>,
    spill_arbiter: Option<Arc<SpillArbiter>>,
    stage_pools: Vec<Weak<MemoryPool>>,
    stage_spills: Vec<Weak<dyn SpillRuntime>>,
    pipeline_tickets: HashMap<u64, PipelineSeat>,
}

impl Job {
    fn new(host: &Arc<GlobalContext>, spill_runtime: Option<Arc<dyn SpillRuntime>>) -> Self {
        let cancelled = Arc::new(AtomicBool::new(false));
        let static_progress = goose_vector::ScanByteBudget::tracked_with_cancellation_for_host(
            Arc::clone(host),
            None,
            Some(cancelled.clone()),
        );
        Self {
            last_activity: lease_now_for_host(host),
            cancelled,
            attempts: HashMap::new(),
            deadline: None,
            active_stages: 0,
            spill_runtime,
            scan_charge: None,
            static_progress,
            shuffle_profile: None,
            spill_arbiter: None,
            stage_pools: Vec::new(),
            stage_spills: Vec::new(),
            pipeline_tickets: HashMap::new(),
        }
    }

    /// Stops the job and every attempt running for it.
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        for attempt in self.attempts.values() {
            attempt.store(true, Ordering::Release);
        }
    }
}

#[derive(Default)]
struct JobsInner {
    jobs: HashMap<u64, Job>,
    store: Weak<ShufflePartitionStore>,
    reaping_pipeline: bool,
}

impl JobsInner {
    fn flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        let job = self
            .jobs
            .get(&job_id)
            .ok_or_else(|| DistributedError::cancelled("Worker job is closed"))?;
        if job.cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Worker job cancelled"));
        }
        Ok(Arc::clone(&job.cancelled))
    }

    fn pipeline_flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        let job = self
            .jobs
            .get(&job_id)
            .ok_or_else(|| DistributedError::transport("Prepared job missing on worker"))?;
        if job.cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Worker job cancelled"));
        }
        Ok(Arc::clone(&job.cancelled))
    }

    fn clear(&mut self, job_id: u64) -> impl FnOnce() + use<> {
        let job = self.jobs.remove(&job_id);
        let drain = self.store.upgrade().map(|store| store.retire(job_id));
        move || {
            if let Some(drain) = drain {
                drain();
            }
            drop(job);
        }
    }
}

/// Per-worker registry tracking open distributed jobs, cancellation flags, active stages,
/// shared spill arbiters, resource snapshots, and pipelined-stage admission leases.
pub struct WorkerJobRegistry {
    host: Arc<GlobalContext>,
    pipeline_changed: Condvar,
    inner: Mutex<JobsInner>,
    stage_done_cv: Condvar,
}

impl Default for WorkerJobRegistry {
    fn default() -> Self {
        Self::for_host(goose_exec::pool::active_driver_host())
    }
}

pub struct WorkerStageGuard {
    inbox: Arc<WorkerJobRegistry>,
    job_id: u64,
}

impl Drop for WorkerStageGuard {
    fn drop(&mut self) {
        let mut inner = self.inbox.inner.lock();
        let job = inner.jobs.get_mut(&self.job_id).expect("active job");
        job.active_stages -= 1;
        job.last_activity = lease_now_for_host(&self.inbox.host);
        if job.active_stages == 0 {
            if job.cancelled.load(Ordering::Acquire) {
                let drain = inner.clear(self.job_id);
                drop(inner);
                drain();
            }
            self.inbox.stage_done_cv.notify_all();
        }
    }
}

/// Keeps one attempt addressable by `CancelAttempt` while its stage runs.
pub(crate) struct AttemptGuard<'a> {
    inbox: &'a WorkerJobRegistry,
    job_id: u64,
    attempt: Option<u64>,
    cancelled: Arc<AtomicBool>,
}

impl AttemptGuard<'_> {
    /// Set when either this attempt or its whole job is cancelled.
    pub(crate) fn cancelled(&self) -> &Arc<AtomicBool> {
        &self.cancelled
    }
}

impl Drop for AttemptGuard<'_> {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt
            && let Some(job) = self.inbox.inner.lock().jobs.get_mut(&self.job_id)
        {
            job.attempts.remove(&attempt);
        }
    }
}

impl WorkerJobRegistry {
    pub fn for_host(host: Arc<GlobalContext>) -> Self {
        Self {
            host,
            pipeline_changed: Condvar::new(),
            inner: Mutex::default(),
            stage_done_cv: Condvar::new(),
        }
    }

    pub(crate) fn host(&self) -> &Arc<GlobalContext> {
        &self.host
    }

    /// Registers a fragment execution of an open job. An execution without an identity stops
    /// only with its job.
    pub(crate) fn enter_attempt(
        &self,
        job_id: u64,
        attempt: Option<u64>,
    ) -> Result<AttemptGuard<'_>, DistributedError> {
        let mut inner = self.inner.lock();
        let job_flag = inner.flag(job_id)?;
        let cancelled = match attempt {
            Some(id) => Arc::clone(
                inner
                    .jobs
                    .get_mut(&job_id)
                    .expect("open job")
                    .attempts
                    .entry(id)
                    .or_default(),
            ),
            None => job_flag,
        };
        drop(inner);
        let guard = AttemptGuard {
            inbox: self,
            job_id,
            attempt,
            cancelled,
        };
        if guard.cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Stage attempt cancelled"));
        }
        Ok(guard)
    }

    /// Stops one attempt. If its stage has yet to arrive, the stage is refused on arrival.
    pub(crate) fn cancel_attempt(&self, job_id: u64, attempt: u64) {
        if let Some(job) = self.inner.lock().jobs.get_mut(&job_id) {
            job.attempts
                .entry(attempt)
                .or_default()
                .store(true, Ordering::Release);
        }
    }

    pub(crate) fn set_pipeline_ticket(
        self: &Arc<Self>,
        job: u64,
        stage: u64,
        generation: &Arc<AtomicBool>,
        ticket: crate::slots::SlotTicket,
        deadline: goose_vector::QueryDeadline,
    ) -> Result<(), DistributedError> {
        let mut inner = self.inner.lock();
        let current = inner.pipeline_flag(job)?;
        if !Arc::ptr_eq(&current, generation) {
            return Err(DistributedError::transport(
                "Pipeline reservation job generation changed",
            ));
        }
        self.start_reaper(&mut inner)?;
        let tickets = &mut inner
            .jobs
            .get_mut(&job)
            .expect("active job")
            .pipeline_tickets;
        let std::collections::hash_map::Entry::Vacant(entry) = tickets.entry(stage) else {
            return Err(DistributedError::new(
                goose_ir::ErrorCode::CasConflict,
                "Stage already reserved",
            ));
        };
        let ttl = deadline.cap_for_host(&self.host, crate::transport::FRAME_TIMEOUT);
        let expires_ns = self
            .host
            .monotonic_ns()
            .saturating_add(ttl.as_nanos().min(u128::from(u64::MAX)) as u64);
        entry.insert(PipelineSeat {
            expires_ns,
            ticket: Some(ticket),
        });
        self.pipeline_changed.notify_one();
        Ok(())
    }

    pub(crate) fn watch_shuffle(
        self: &Arc<Self>,
        store: &Arc<ShufflePartitionStore>,
    ) -> Result<(), DistributedError> {
        let mut inner = self.inner.lock();
        inner.store = Arc::downgrade(store);
        self.start_reaper(&mut inner)
    }

    fn start_reaper(self: &Arc<Self>, inner: &mut JobsInner) -> Result<(), DistributedError> {
        if !inner.reaping_pipeline {
            let inbox = self.clone();
            let context = Arc::clone(&self.host);
            std::thread::Builder::new()
                .name("goose-worker-leases".into())
                .spawn(move || {
                    let _context = context.enter();
                    inbox.expire_pipeline_tickets();
                })
                .map_err(|err| {
                    DistributedError::internal(format!("Cannot start worker lease timer: {err}"))
                })?;
            inner.reaping_pipeline = true;
        }
        Ok(())
    }

    /// Reclaim an idle generation only after both stage and shuffle activity stop.
    pub fn reap_idle(&self) {
        let now = lease_now_for_host(&self.host);
        let mut inner = self.inner.lock();
        let Some(store) = inner.store.upgrade() else {
            return;
        };
        store.expire_cancellations(now);
        let expired: Vec<_> = inner
            .jobs
            .iter()
            .filter_map(|(&id, job)| {
                (job.active_stages == 0
                    && (job.cancelled.load(Ordering::Acquire)
                        || (now.saturating_duration_since(job.last_activity) >= IDLE_TTL
                            && store.idle(id, now, IDLE_TTL))))
                .then_some(id)
            })
            .collect();
        let drains: Vec<_> = expired
            .into_iter()
            .map(|id| {
                inner.jobs[&id].cancel();
                inner.clear(id)
            })
            .collect();
        drop(inner);
        for drain in drains {
            drain();
        }
    }

    fn expire_pipeline_tickets(&self) {
        loop {
            self.reap_idle();
            let mut inner = self.inner.lock();
            let now_ns = self.host.monotonic_ns();
            let mut next_ns = inner
                .store
                .upgrade()
                .map(|_| now_ns.saturating_add(crate::transport::FRAME_TIMEOUT.as_nanos() as u64));
            for seat in inner
                .jobs
                .values_mut()
                .flat_map(|job| job.pipeline_tickets.values_mut())
            {
                if seat.expires_ns <= now_ns {
                    seat.ticket = None;
                } else if seat.ticket.is_some() {
                    next_ns = Some(next_ns.map_or(seat.expires_ns, |old| old.min(seat.expires_ns)));
                }
            }
            let Some(next) = next_ns else {
                inner.reaping_pipeline = false;
                return;
            };
            self.pipeline_changed.wait_for(
                &mut inner,
                Duration::from_nanos(next.saturating_sub(now_ns)),
            );
        }
    }

    pub(crate) fn take_pipeline_ticket(
        &self,
        job: u64,
        stage: u64,
    ) -> Result<Option<crate::slots::SlotTicket>, DistributedError> {
        let mut inner = self.inner.lock();
        let Some(seat) = inner
            .jobs
            .get_mut(&job)
            .and_then(|j| j.pipeline_tickets.remove(&stage))
        else {
            return Ok(None);
        };
        self.pipeline_changed.notify_one();
        let now_ns = self.host.monotonic_ns();
        seat.ticket
            .filter(|_| now_ns < seat.expires_ns)
            .map(Some)
            .ok_or_else(|| DistributedError::transport("Pipeline stage reservation expired"))
    }

    pub fn scan_charge(&self, id: u64) -> Option<goose_vector::RemoteScanCharge> {
        self.inner
            .lock()
            .jobs
            .get(&id)
            .and_then(|j| j.scan_charge.clone())
    }

    pub(crate) fn shuffle_profile(&self, id: u64) -> Option<Arc<ShuffleRecorder>> {
        self.inner.lock().jobs.get(&id)?.shuffle_profile.clone()
    }

    pub fn static_progress(&self, id: u64) -> Option<goose_vector::ScanByteBudget> {
        self.inner.lock().jobs.get_mut(&id).map(|j| {
            j.last_activity = lease_now_for_host(&self.host);
            j.static_progress.clone()
        })
    }

    pub(crate) fn register_stage_resources(
        &self,
        job_id: u64,
        pool: &Arc<MemoryPool>,
        spill: Option<&Arc<dyn SpillRuntime>>,
    ) {
        let mut inner = self.inner.lock();
        let Some(job) = inner.jobs.get_mut(&job_id) else {
            return;
        };
        job.stage_pools.retain(|p| p.strong_count() > 0);
        if !job.stage_pools.iter().any(|p| {
            p.upgrade()
                .is_some_and(|existing| Arc::ptr_eq(&existing, pool))
        }) {
            job.stage_pools.push(Arc::downgrade(pool));
        }
        job.stage_spills.retain(|s| s.strong_count() > 0);
        if let Some(spill) = spill
            && !job.stage_spills.iter().any(|s| {
                s.upgrade()
                    .is_some_and(|existing| Arc::ptr_eq(&existing, spill))
            })
        {
            job.stage_spills.push(Arc::downgrade(spill));
        }
    }

    /// Returns `(live_mem_bytes, live_disk_bytes)` across all active stage pools and open spill
    /// runtimes belonging to `job_id`.
    pub(crate) fn job_resource_bytes(&self, job_id: u64) -> (u64, u64) {
        let inner = self.inner.lock();
        let Some(job) = inner.jobs.get(&job_id) else {
            return (0, 0);
        };
        let mut mem_bytes = 0u64;
        for weak in &job.stage_pools {
            if let Some(pool) = weak.upgrade() {
                mem_bytes = mem_bytes.saturating_add(pool.reserved_bytes() as u64);
            }
        }
        let mut live_disk_bytes = job
            .spill_runtime
            .as_ref()
            .map_or(0, |spill| spill.live_bytes());
        for weak in &job.stage_spills {
            if let Some(spill) = weak.upgrade()
                && job
                    .spill_runtime
                    .as_ref()
                    .is_none_or(|job_spill| !Arc::ptr_eq(job_spill, &spill))
            {
                live_disk_bytes = live_disk_bytes.saturating_add(spill.live_bytes());
            }
        }
        (mem_bytes, live_disk_bytes)
    }

    pub fn enter_stage(
        self: &Arc<Self>,
        job_id: u64,
        require_open: bool,
    ) -> Result<WorkerStageGuard, DistributedError> {
        let mut inner = self.inner.lock();
        if require_open {
            inner.pipeline_flag(job_id)?;
        } else {
            inner.flag(job_id)?;
        }
        inner.jobs.get_mut(&job_id).expect("open job").active_stages += 1;
        Ok(WorkerStageGuard {
            inbox: Arc::clone(self),
            job_id,
        })
    }

    #[cfg(feature = "test-utils")]
    pub fn open(&self, job_id: u64) {
        self.open_with_read_limits(job_id, None, None, Default::default(), false)
            .unwrap();
    }

    pub fn open_with_read_limits(
        &self,
        job_id: u64,
        spill_runtime: Option<Arc<dyn SpillRuntime>>,
        scan_charge: Option<goose_vector::RemoteScanCharge>,
        limits: goose_vector::ReadLimits,
        profile_shuffle: bool,
    ) -> exn::Result<(), goose_vector::IoError> {
        let mut guard = self.inner.lock();
        let job = guard
            .jobs
            .entry(job_id)
            .or_insert_with(|| Job::new(&self.host, spill_runtime));
        job.static_progress.set_read_limits(limits)?;
        job.last_activity = lease_now_for_host(&self.host);
        if profile_shuffle {
            job.shuffle_profile.get_or_insert_with(Default::default);
        }
        if scan_charge.is_some() {
            job.scan_charge = scan_charge;
        }
        if let Some(store) = guard.store.upgrade() {
            store.open_job(job_id);
        }
        Ok(())
    }

    pub fn flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        self.inner.lock().flag(job_id)
    }

    /// Records the query deadline that a stage of an open job carries. Every stage of a query
    /// carries the same one, apart from the skew of its transmission, so the latest recorded
    /// expiry stands; a stage without a deadline lifts it.
    pub(crate) fn record_deadline(&self, job_id: u64, deadline: goose_vector::QueryDeadline) {
        if let Some(job) = self.inner.lock().jobs.get_mut(&job_id) {
            job.deadline = Some(
                match (job.deadline, deadline.remaining_ms_for_host(&self.host)) {
                    (Some(recorded), Some(ms))
                        if recorded
                            .remaining_ms_for_host(&self.host)
                            .is_none_or(|current| current >= ms) =>
                    {
                        recorded
                    }
                    _ => deadline,
                },
            );
        }
    }

    /// The cancellation flag and query deadline that bound a shuffle transfer of an open job.
    pub(crate) fn transfer_scope(
        &self,
        job_id: u64,
    ) -> Option<(Arc<AtomicBool>, goose_vector::QueryDeadline)> {
        let mut inner = self.inner.lock();
        let job = inner.jobs.get_mut(&job_id)?;
        job.last_activity = lease_now_for_host(&self.host);
        Some((Arc::clone(&job.cancelled), job.deadline.unwrap_or_default()))
    }

    /// Returns the arbiter shared by all stages of an open job, so a shuffle decoder
    /// can spill aggregation or join state held by a sibling or overlapped stage. The
    /// first caller sets the forced-spill budget; a job opened after clearing starts afresh.
    pub(crate) fn job_spill_arbiter(
        &self,
        job_id: u64,
        budget: usize,
    ) -> Option<Arc<SpillArbiter>> {
        let mut inner = self.inner.lock();
        let job = inner.jobs.get_mut(&job_id)?;
        Some(
            job.spill_arbiter
                .get_or_insert_with(|| Arc::new(SpillArbiter::new(budget)))
                .clone(),
        )
    }

    pub fn pipeline_flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        self.inner.lock().pipeline_flag(job_id)
    }

    /// Marks every currently open job cancelled and wakes any stage-drain waiters.
    pub fn cancel_all(&self) {
        let inner = self.inner.lock();
        for job in inner.jobs.values() {
            job.cancel();
        }
        self.stage_done_cv.notify_all();
    }

    pub fn clear(&self, job_id: u64) -> Result<(), DistributedError> {
        self.clear_with_timeout(job_id, Duration::from_secs(5))
    }

    fn clear_with_timeout(&self, job_id: u64, timeout: Duration) -> Result<(), DistributedError> {
        let mut inner = self.inner.lock();
        let Some(job) = inner.jobs.get(&job_id) else {
            let drain = inner.clear(job_id);
            drop(inner);
            drain();
            return Ok(());
        };
        let cancelled = Arc::clone(&job.cancelled);
        job.cancel();
        self.stage_done_cv.notify_all();
        let start_ns = self.host.monotonic_ns();
        let timeout_ns = timeout.as_nanos().min(u128::from(u64::MAX)) as u64;
        loop {
            let Some(job) = inner.jobs.get(&job_id) else {
                return Ok(());
            };
            if !Arc::ptr_eq(&cancelled, &job.cancelled) {
                return Ok(());
            }
            if job.active_stages == 0 {
                break;
            }
            let elapsed_ns = self.host.monotonic_ns().saturating_sub(start_ns);
            if elapsed_ns >= timeout_ns {
                return Err(DistributedError::transport(
                    "Timed out draining worker stages",
                ));
            }
            self.stage_done_cv
                .wait_for(&mut inner, Duration::from_nanos(timeout_ns - elapsed_ns));
        }
        let drain = inner.clear(job_id);
        drop(inner);
        drain();
        Ok(())
    }
}
