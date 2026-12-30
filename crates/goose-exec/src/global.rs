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

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::GlobalContext;
use goose_ir::runtime::GlobalService;
use goose_ir::runtime::GlobalServices;
use goose_ir::runtime::RuntimeLimits;
use goose_ir::runtime::Slot;
use parking_lot::Mutex;

use crate::distributed::stage_sessions::StageSessions;
use crate::distributed::transport::ConnectionPool;
use crate::metrics::SpeculationCounters;
use crate::metrics::shuffle::ShuffleReservoirMetrics;
use crate::metrics::shuffle::ShuffleReservoirMetricsSnapshot;
use crate::pool::MorselThreadPool;

pub(crate) type PullPrefetchTask = Box<dyn FnOnce(bool) + Send>;

const MAX_PENDING_SHUFFLE_CLEANUPS: usize = 4096;
const MAX_SHUFFLE_CLEANUP_ATTEMPTS: u32 = 32;
const MAX_SHUFFLE_CLEANUP_TTL_NS: u64 = 3_600_000_000_000;
const SHUFFLE_CLEANUP_BASE_BACKOFF_NS: u64 = 1_000_000_000;
const SHUFFLE_CLEANUP_MAX_BACKOFF_NS: u64 = 60_000_000_000;

struct PendingShuffleCleanup {
    store: Arc<dyn goose_vector::ShuffleStore>,
    job_id: u64,
    attempts: u32,
    enqueued_ns: u64,
    next_retry_ns: u64,
}

/// Workers and connections shared by instances derived from one runtime.
struct ExecGlobalServices {
    cpus: usize,
    morsel_pool: OnceLock<Arc<MorselThreadPool>>,
    rpc_pool: OnceLock<Arc<ConnectionPool>>,
    pull_prefetch_pool: OnceLock<Arc<StageSessions<PullPrefetchTask>>>,
    shuffle_drain_pool: OnceLock<Arc<StageSessions<PullPrefetchTask>>>,
}

impl GlobalService for ExecGlobalServices {
    const SLOT: fn(&GlobalServices) -> &Slot = |s| &s.exec;

    fn new(limits: &RuntimeLimits) -> Self {
        Self {
            cpus: limits.cores,
            morsel_pool: OnceLock::new(),
            rpc_pool: OnceLock::new(),
            pull_prefetch_pool: OnceLock::new(),
            shuffle_drain_pool: OnceLock::new(),
        }
    }
}

impl Drop for ExecGlobalServices {
    fn drop(&mut self) {
        // The final reference can be released by a job on one of these threads.
        for pool in [&self.pull_prefetch_pool, &self.shuffle_drain_pool] {
            if let Some(pool) = pool.get() {
                pool.stop();
            }
        }
    }
}

impl goose_ir::runtime::Service for ExecGlobalContext {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.exec;
}

impl goose_ir::runtime::Service for crate::engine::result_worker::ResultWorkers {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.result_workers;
}

/// Instance metrics, admission and explicit overrides of the runtime pools.
pub struct ExecGlobalContext {
    services: Arc<ExecGlobalServices>,
    memory_capacity: Option<usize>,
    morsel_pool: OnceLock<Arc<MorselThreadPool>>,
    /// A configured host pool must never run simulated work.
    simulated_pool: OnceLock<Arc<MorselThreadPool>>,
    rpc_pool: OnceLock<Arc<ConnectionPool>>,
    receive_pool: OnceLock<Arc<crate::MemoryPool>>,
    pub(crate) active_samplers: AtomicUsize,
    #[cfg(feature = "test-utils")]
    pub(crate) level2_in_memory_joins: AtomicUsize,
    /// Totals across the queries that this context coordinated.
    speculation: Mutex<SpeculationCounters>,
    shuffle_reservoir_metrics: Arc<ShuffleReservoirMetrics>,
    pending_shuffle_cleanups: Mutex<VecDeque<PendingShuffleCleanup>>,
    reconcile_shuffle_in_flight: AtomicBool,
}

impl ExecGlobalContext {
    pub fn for_host(host: &GlobalContext) -> Self {
        Self {
            services: host.runtime_service(),
            memory_capacity: host.memory_capacity_bytes(),
            morsel_pool: OnceLock::new(),
            simulated_pool: OnceLock::new(),
            rpc_pool: OnceLock::new(),
            receive_pool: OnceLock::new(),
            active_samplers: AtomicUsize::new(0),
            #[cfg(feature = "test-utils")]
            level2_in_memory_joins: AtomicUsize::new(0),
            speculation: Mutex::default(),
            shuffle_reservoir_metrics: Arc::default(),
            pending_shuffle_cleanups: Mutex::default(),
            reconcile_shuffle_in_flight: AtomicBool::new(false),
        }
    }

    pub fn of(host: &GlobalContext) -> Arc<Self> {
        host.service_or_init(Self::for_host)
    }

    pub fn current() -> Arc<Self> {
        Self::of(&crate::pool::active_driver_host())
    }

    pub fn with_morsel_threads(threads: usize) -> Self {
        Self::with_morsel_threads_for_host(&crate::pool::active_driver_host(), threads)
    }

    pub fn with_morsel_threads_for_host(host: &GlobalContext, threads: usize) -> Self {
        Self {
            morsel_pool: OnceLock::from(Arc::new(MorselThreadPool::new(threads))),
            ..Self::for_host(host)
        }
    }

    /// Creates an isolated worker-node pool where external caller threads never inline quanta,
    /// so every driver quantum executes strictly on the `threads` pool workers.
    pub fn with_worker_threads_for_host(host: &GlobalContext, threads: usize) -> Self {
        Self {
            morsel_pool: OnceLock::from(Arc::new(MorselThreadPool::for_worker(threads))),
            ..Self::for_host(host)
        }
    }

    /// Uses a separate TCP connection pool for this context.
    pub fn with_isolated_rpc_pool(mut self) -> Self {
        self.rpc_pool = OnceLock::from(Arc::new(ConnectionPool::default()));
        self
    }

    /// Backup fragment executions of every query coordinated in this context.
    pub fn speculation(&self) -> SpeculationCounters {
        *self.speculation.lock()
    }

    pub(crate) fn record_speculation(&self, record: impl FnOnce(&mut SpeculationCounters)) {
        record(&mut self.speculation.lock());
    }

    /// Shared atomic counters and gauges for the three-tier shuffle reservoir and deferred cleanup.
    pub fn shuffle_reservoir_metrics(&self) -> &Arc<ShuffleReservoirMetrics> {
        &self.shuffle_reservoir_metrics
    }

    /// Snapshot of shuffle reservoir metrics for `/metrics` reporting and tests.
    pub fn shuffle_reservoir_snapshot(&self) -> ShuffleReservoirMetricsSnapshot {
        self.shuffle_reservoir_metrics.snapshot()
    }

    pub(crate) fn record_coalesce_retry(&self) {
        self.shuffle_reservoir_metrics
            .coalesce_retries_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Defers remote shuffle job cleanup when immediate deletion fails (for example on S3 `503`).
    pub fn defer_shuffle_cleanup(&self, store: Arc<dyn goose_vector::ShuffleStore>, job_id: u64) {
        self.defer_shuffle_cleanup_for_host(&crate::pool::active_driver_host(), store, job_id);
    }

    /// Defers remote shuffle job cleanup using `host`'s monotonic clock.
    pub fn defer_shuffle_cleanup_for_host(
        &self,
        host: &GlobalContext,
        store: Arc<dyn goose_vector::ShuffleStore>,
        job_id: u64,
    ) {
        let now = host.monotonic_ns();
        let mut q = self.pending_shuffle_cleanups.lock();
        if !q
            .iter()
            .any(|item| item.job_id == job_id && Arc::ptr_eq(&item.store, &store))
        {
            while q.len() >= MAX_PENDING_SHUFFLE_CLEANUPS {
                q.pop_front();
            }
            q.push_back(PendingShuffleCleanup {
                store,
                job_id,
                attempts: 0,
                enqueued_ns: now,
                next_retry_ns: now.saturating_add(SHUFFLE_CLEANUP_BASE_BACKOFF_NS),
            });
        }
        self.shuffle_reservoir_metrics
            .pending_cleanup_jobs
            .store(q.len(), Ordering::Relaxed);
    }

    /// Number of remote shuffle jobs currently awaiting background cleanup reconciliation.
    pub fn pending_shuffle_cleanups(&self) -> usize {
        self.pending_shuffle_cleanups.lock().len()
    }

    /// Idempotently retries all deferred remote shuffle job cleanups immediately (ignoring
    /// exponential backoff), used on graceful shutdown and in deterministic tests.
    pub fn reconcile_shuffle_cleanup(&self) -> usize {
        self.reconcile_shuffle_cleanup_with_current(false)
    }

    /// Idempotently retries all deferred remote shuffle job cleanups using `host`'s monotonic
    /// clock.
    pub fn reconcile_shuffle_cleanup_for_host(&self, host: &GlobalContext) -> usize {
        self.reconcile_shuffle_cleanup_inner(host, false)
    }

    /// Idempotently retries deferred remote shuffle job cleanups whose exponential backoff has
    /// elapsed, dropping entries that exceed retry/TTL bounds. Single-flight guarded so
    /// concurrent ticks never pile up.
    pub fn reconcile_shuffle_cleanup_due(&self) -> usize {
        self.reconcile_shuffle_cleanup_with_current(true)
    }

    /// Idempotently retries due deferred remote shuffle job cleanups using `host`'s monotonic
    /// clock.
    pub fn reconcile_shuffle_cleanup_due_for_host(&self, host: &GlobalContext) -> usize {
        self.reconcile_shuffle_cleanup_inner(host, true)
    }

    fn reconcile_shuffle_cleanup_with_current(&self, respect_backoff: bool) -> usize {
        let host = crate::pool::active_driver_host();
        self.reconcile_shuffle_cleanup_inner(&host, respect_backoff)
    }

    fn reconcile_shuffle_cleanup_inner(
        &self,
        host: &GlobalContext,
        respect_backoff: bool,
    ) -> usize {
        if self
            .reconcile_shuffle_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return 0;
        }
        struct SingleFlightGuard<'a>(&'a AtomicBool);
        impl Drop for SingleFlightGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _flight = SingleFlightGuard(&self.reconcile_shuffle_in_flight);

        let now = host.monotonic_ns();
        let mut due = Vec::new();
        {
            let mut q = self.pending_shuffle_cleanups.lock();
            let count = q.len();
            for _ in 0..count {
                let Some(item) = q.pop_front() else {
                    break;
                };
                if !respect_backoff || now >= item.next_retry_ns {
                    due.push(item);
                } else {
                    q.push_back(item);
                }
            }
            if due.is_empty() {
                self.shuffle_reservoir_metrics
                    .pending_cleanup_jobs
                    .store(q.len(), Ordering::Relaxed);
                return 0;
            }
        }
        let mut reconciled = 0usize;
        let mut still_pending = Vec::new();
        for mut item in due {
            if item.store.cleanup_job(item.job_id).is_ok() {
                reconciled += 1;
                self.shuffle_reservoir_metrics
                    .reconciled_cleanups_total
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                item.attempts = item.attempts.saturating_add(1);
                let retry_now = host.monotonic_ns();
                let expired = item.attempts >= MAX_SHUFFLE_CLEANUP_ATTEMPTS
                    || retry_now.saturating_sub(item.enqueued_ns) >= MAX_SHUFFLE_CLEANUP_TTL_NS;
                if !expired {
                    let shift = item.attempts.saturating_sub(1).min(6);
                    let backoff = SHUFFLE_CLEANUP_BASE_BACKOFF_NS
                        .saturating_mul(1u64 << shift)
                        .min(SHUFFLE_CLEANUP_MAX_BACKOFF_NS);
                    item.next_retry_ns = retry_now.saturating_add(backoff);
                    still_pending.push(item);
                }
            }
        }
        let mut q = self.pending_shuffle_cleanups.lock();
        for item in still_pending {
            if q.len() < MAX_PENDING_SHUFFLE_CLEANUPS {
                q.push_back(item);
            }
        }
        self.shuffle_reservoir_metrics
            .pending_cleanup_jobs
            .store(q.len(), Ordering::Relaxed);
        reconciled
    }

    pub(crate) fn shuffle_drain_pool(&self) -> Arc<StageSessions<PullPrefetchTask>> {
        let services = &self.services;
        services
            .shuffle_drain_pool
            .get_or_init(|| {
                let threads = services.cpus.saturating_mul(2).clamp(4, 64);
                let max_sessions = threads.saturating_mul(16).clamp(128, 4096);
                StageSessions::new(max_sessions, threads, |job: PullPrefetchTask| job(true))
            })
            .clone()
    }

    /// Runs a background maintenance closure (such as deferred spill/shuffle cleanup
    /// reconciliation) off the caller's async runtime threads on the shared shuffle drain pool.
    pub fn spawn_background_reconcile(&self, work: impl FnOnce() + Send + 'static) {
        let task: PullPrefetchTask = Box::new(move |execute: bool| {
            if !execute {
                return;
            }
            work();
        });
        let _ = self.shuffle_drain_pool().push(task);
    }

    pub(crate) fn morsel_pool(&self, context: &GlobalContext) -> Arc<MorselThreadPool> {
        if let Some(runtime) = context.simulation() {
            let simulated = || {
                Arc::new(MorselThreadPool::simulated(
                    runtime.clone(),
                    context.available_parallelism(),
                ))
            };
            let pool = self.simulated_pool.get_or_init(simulated);
            // A pool shared with a context under another runtime gets a pool
            // of its own runtime rather than a cached one.
            return if pool.simulates(runtime) {
                pool.clone()
            } else {
                simulated()
            };
        }
        self.morsel_pool
            .get_or_init(|| {
                self.services
                    .morsel_pool
                    .get_or_init(|| Arc::new(MorselThreadPool::new(self.services.cpus)))
                    .clone()
            })
            .clone()
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn has_morsel_pool(&self) -> bool {
        self.morsel_pool.get().is_some()
    }

    pub(crate) fn receive_pool(&self) -> Arc<crate::MemoryPool> {
        self.receive_pool
            .get_or_init(|| {
                let min_cap = crate::distributed::transport::MAX_FRAME_BYTES;
                let max_cap = min_cap.saturating_mul(4);
                let cap = self
                    .memory_capacity
                    .map_or(min_cap, |bytes| (bytes / 8).clamp(min_cap, max_cap));
                crate::MemoryPool::new(cap)
            })
            .clone()
    }

    pub(crate) fn rpc_pool(&self) -> Arc<ConnectionPool> {
        self.rpc_pool
            .get_or_init(|| {
                self.services
                    .rpc_pool
                    .get_or_init(|| Arc::new(ConnectionPool::default()))
                    .clone()
            })
            .clone()
    }

    pub(crate) fn pull_prefetch_pool(&self) -> Arc<StageSessions<PullPrefetchTask>> {
        let services = &self.services;
        services
            .pull_prefetch_pool
            .get_or_init(|| {
                let warm = services.cpus.clamp(1, 32);
                let max_sessions = services.cpus.saturating_mul(16).clamp(64, 2048);
                StageSessions::new(max_sessions, warm, |job: PullPrefetchTask| job(true))
            })
            .clone()
    }
}

/// Enters an explicit `context` when executing `run` on a different host thread.
pub(crate) fn with_host<T>(
    context: Arc<GlobalContext>,
    run: impl FnOnce() -> T,
) -> impl FnOnce() -> T {
    move || {
        let _context = context.enter();
        run()
    }
}

/// Captures the active driver/worker host context before handing a closure to a different host
/// thread.
pub(crate) fn with_current<T>(run: impl FnOnce() -> T) -> impl FnOnce() -> T {
    with_host(crate::pool::active_driver_host(), run)
}
