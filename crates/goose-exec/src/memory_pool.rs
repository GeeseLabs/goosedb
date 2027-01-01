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

//! Per-query thread-safe memory accounting pool and RAII operator reservations.
//!
//! Stateful execution operators (`HashAgg`, `HashJoin`, `Sort`, `TopN`, `Window`) reserve memory
//! against a query-scoped [`MemoryPool`] before large allocations or table growth. When a
//! reservation would exceed the configured limit, [`MemoryReservation::try_grow`] returns
//! `ExecError::memory_limit_exceeded` (`ErrorCode::MemoryLimitExceeded`), and dropping the guard
//! releases all reserved bytes deterministically — even on error or panic unwind.

mod collect_compact;
mod reservation;
mod rss;
mod slabs;
pub mod spill_arbiter;
pub mod spill_buffer;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_vector::RowVector;
pub use reservation::MemoryReservation;
use reservation::ReservationOwner;
use rss::RssSampleState;
use slabs::SLAB_SHARDS;
pub use slabs::SharedSlabs;
use slabs::SlabKey;
use slabs::SlabShard;
use slabs::new_slab_shards;

use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::spill_arbiter::SpillArbiter;

/// Leave space for the hash index and row metadata when rereading each spill partition.
pub(crate) fn spill_partitions(volume: usize, pool: Option<&MemoryPool>) -> usize {
    let available = pool.map_or(8 * 1024 * 1024, MemoryPool::available_bytes);
    volume
        .div_ceil((available / 4).max(1))
        .clamp(4, 64)
        .next_power_of_two()
}

#[derive(Debug, Default)]
#[repr(align(64))]
pub(crate) struct CachePadded<T>(pub(crate) T);

/// Minimum pool limit (`32 MiB`) required before [`MemoryReservation`] engages adaptive local
/// wholesale quantum caching. Pools below this threshold remain strictly byte-exact so tight
/// pools and small-memory tests see zero slack overhead.
const QUANTUM_MIN_POOL_BYTES: usize = 32 << 20;
/// Maximum wholesale quantum (`2 MiB`) per reservation on large pools.
const QUANTUM_MAX_BYTES: usize = 2 << 20;
/// Pool divisor (`1 / 256`) scaling per-reservation wholesale quantum proportionally to pool
/// capacity so `16` concurrent drivers hold at most `~6%` of the pool limit in idle slack.
const QUANTUM_POOL_DIVISOR: usize = 256;

/// Thread-safe per-query memory budget shared across all operators and driver threads.
pub struct MemoryPool {
    pub spill_arbiter: Arc<SpillArbiter>,
    account: Arc<PoolAccount>,
    owner: ReservationOwner,
}

/// An operator-scoped handle shares admission, release and physical slab
/// identity with its query. Only an explicit child creates a new account.
struct PoolAccount {
    /// Executions below this pool arbitrate with its consumers instead of a fresh arbiter,
    /// so a worker job's stages and shuffle decoders can spill each other's state.
    inherit_arbiter: bool,
    limit_bytes: usize,
    host: Option<Arc<goose_ir::GlobalContext>>,
    container: Option<goose_vector::ContainerMemory>,
    _query_limit_guard: Option<goose_vector::QueryMemoryLimitGuard>,
    parent: Option<Arc<MemoryPool>>,
    slabs: Box<[SlabShard; SLAB_SHARDS]>,
    reserved_bytes: CachePadded<AtomicUsize>,
    peak_bytes: CachePadded<AtomicUsize>,
    tracked_slabs: CachePadded<AtomicUsize>,
    rss_check_bytes: CachePadded<AtomicUsize>,
    rss_pressure_active: CachePadded<AtomicBool>,
    released_bytes: CachePadded<AtomicUsize>,
    release_epoch: CachePadded<AtomicU64>,
    rss_sample: RssSampleState,
}

impl std::fmt::Debug for MemoryPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryPool")
            .field("limit_bytes", &self.account.limit_bytes)
            .field("has_host", &self.account.host.is_some())
            .field("reserved_bytes", &self.account.reserved_bytes.0)
            .field("peak_bytes", &self.account.peak_bytes.0)
            .field("tracked_slabs", &self.account.tracked_slabs.0)
            .field("inherit_arbiter", &self.account.inherit_arbiter)
            .finish_non_exhaustive()
    }
}

impl MemoryPool {
    /// Carry the owner into nested scratch, replay and output reservations.
    /// Rebinding never nests budgets or changes the spill arbiter.
    pub(crate) fn for_operator(self: &Arc<Self>, metrics: &Arc<OperatorMetrics>) -> Arc<Self> {
        if self
            .owner
            .0
            .as_ref()
            .is_some_and(|m| Arc::ptr_eq(m, metrics))
        {
            return self.clone();
        }
        Arc::new(Self {
            spill_arbiter: self.spill_arbiter.clone(),
            account: self.account.clone(),
            owner: ReservationOwner(Some(metrics.clone())),
        })
    }

    /// Whether two handles spend the same reservation credits. Operator
    /// handles share the account, while children have a separate limit.
    pub fn same_budget(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.account, &other.account)
    }

    pub fn new(limit_bytes: usize) -> Arc<Self> {
        let host = Self::resolve_host(None)
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        let container = goose_vector::ContainerMemory::current_for_host(&host);
        Self::with_container(limit_bytes, None, container)
    }

    /// Creates a pool explicitly bound to `host` so admission, fault injection, and
    /// host-capacity queries read `host` directly without ambient TLS lookups.
    pub fn for_host(limit_bytes: usize, host: Arc<goose_ir::GlobalContext>) -> Arc<Self> {
        let container = goose_vector::ContainerMemory::current_for_host(&host);
        Self::with_container(limit_bytes, Some(host), container)
    }

    pub fn host(&self) -> Option<&Arc<goose_ir::GlobalContext>> {
        self.account.host.as_ref()
    }

    /// Returns the pool's explicitly bound host context, or the active driver/worker
    /// host context when bound on the current thread.
    pub(crate) fn resolve_host(pool: Option<&Arc<Self>>) -> Option<Arc<goose_ir::GlobalContext>> {
        pool.and_then(|p| p.account.host.as_ref())
            .cloned()
            .or_else(crate::pool::try_active_driver_host)
    }

    pub fn worker_root_for_host(
        limit_bytes: usize,
        host: Arc<goose_ir::GlobalContext>,
    ) -> Arc<Self> {
        let container = goose_vector::ContainerMemory::for_worker_for_host(&host, limit_bytes);
        Self::with_container(limit_bytes, Some(host), container)
    }

    pub fn worker_root(limit_bytes: usize) -> Arc<Self> {
        let host = Self::resolve_host(None)
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        let container = goose_vector::ContainerMemory::for_worker_for_host(&host, limit_bytes);
        Self::with_container(limit_bytes, None, container)
    }

    fn with_container(
        limit_bytes: usize,
        host: Option<Arc<goose_ir::GlobalContext>>,
        container: Option<goose_vector::ContainerMemory>,
    ) -> Arc<Self> {
        let limit_bytes = container
            .as_ref()
            .map_or(limit_bytes, |budget| limit_bytes.min(budget.limit()));
        let query_limit_guard = container
            .as_ref()
            .and_then(|budget| budget.register_query_limit(limit_bytes));
        Arc::new(Self {
            spill_arbiter: Arc::new(SpillArbiter::new(limit_bytes)),
            owner: ReservationOwner::default(),
            account: Arc::new(PoolAccount {
                limit_bytes,
                host,
                container,
                _query_limit_guard: query_limit_guard,
                inherit_arbiter: false,
                parent: None,
                slabs: new_slab_shards(),
                reserved_bytes: CachePadded(AtomicUsize::new(0)),
                peak_bytes: CachePadded(AtomicUsize::new(0)),
                tracked_slabs: CachePadded(AtomicUsize::new(0)),
                rss_check_bytes: CachePadded(AtomicUsize::new(0)),
                rss_pressure_active: CachePadded(AtomicBool::new(false)),
                released_bytes: CachePadded(AtomicUsize::new(0)),
                release_epoch: CachePadded(AtomicU64::new(0)),
                rss_sample: RssSampleState::new(),
            }),
        })
    }

    pub(crate) fn for_execution(parent: Option<&Arc<Self>>, limit: Option<usize>) -> Arc<Self> {
        let limit = limit.unwrap_or(usize::MAX);
        match parent {
            Some(parent) => {
                let limit = limit.min(parent.account.limit_bytes);
                let arbiter = if parent.account.inherit_arbiter {
                    parent.spill_arbiter.clone()
                } else {
                    Arc::new(SpillArbiter::new(limit))
                };
                parent.subpool(limit, arbiter, parent.account.inherit_arbiter)
            }
            None => Self::new(limit),
        }
    }

    /// Limits a group's retained state while charging every reservation to the
    /// enclosing query. The parent remains available for transient source work.
    pub fn child(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
        self.subpool(
            limit_bytes,
            self.spill_arbiter.clone(),
            self.account.inherit_arbiter,
        )
    }

    /// Like [`Self::child`], but every descendant, including each execution's pool,
    /// registers its spillable consumers with `arbiter`.
    pub fn child_with_arbiter(
        self: &Arc<Self>,
        limit_bytes: usize,
        arbiter: Arc<SpillArbiter>,
    ) -> Arc<Self> {
        self.subpool(limit_bytes, arbiter, true)
    }

    fn subpool(
        self: &Arc<Self>,
        limit_bytes: usize,
        spill_arbiter: Arc<SpillArbiter>,
        inherit_arbiter: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            spill_arbiter,
            owner: self.owner.clone(),
            account: Arc::new(PoolAccount {
                limit_bytes: limit_bytes.min(self.account.limit_bytes),
                host: self.account.host.clone(),
                container: None,
                _query_limit_guard: None,
                inherit_arbiter,
                parent: Some(self.clone()),
                slabs: new_slab_shards(),
                reserved_bytes: CachePadded(AtomicUsize::new(0)),
                peak_bytes: CachePadded(AtomicUsize::new(0)),
                tracked_slabs: CachePadded(AtomicUsize::new(0)),
                rss_check_bytes: CachePadded(AtomicUsize::new(0)),
                rss_pressure_active: CachePadded(AtomicBool::new(false)),
                released_bytes: CachePadded(AtomicUsize::new(0)),
                release_epoch: CachePadded(AtomicU64::new(0)),
                rss_sample: RssSampleState::new(),
            }),
        })
    }

    /// Creates a pool with no explicit query cap (`usize::MAX`), automatically bounded by
    /// the host/cgroup [`ContainerMemory`](goose_vector::ContainerMemory) budget when present.
    pub fn unbounded() -> Arc<Self> {
        Self::new(usize::MAX)
    }

    pub fn limit_bytes(&self) -> usize {
        self.account.limit_bytes
    }

    #[inline]
    pub(crate) fn reservation_max_quantum(&self) -> usize {
        if self.account.limit_bytes < QUANTUM_MIN_POOL_BYTES {
            0
        } else {
            (self.account.limit_bytes / QUANTUM_POOL_DIVISOR).min(QUANTUM_MAX_BYTES)
        }
    }

    /// A finite admission ceiling, including the automatic host safety budget.
    pub fn is_bounded(&self) -> bool {
        self.account.limit_bytes < usize::MAX
    }

    pub(crate) fn host_budget(&self) -> Option<&goose_vector::ContainerMemory> {
        let mut root = self;
        while let Some(parent) = &root.account.parent {
            root = parent;
        }
        root.account.container.as_ref()
    }

    /// Keep half the pool free for blocking operators. The shared data budget also
    /// accounts for other queries and excludes the dedicated spill workspace.
    pub(crate) fn has_headroom_for(&self, bytes: u64) -> bool {
        if !self.is_bounded() {
            return true;
        }
        let mut available = self.available_bytes();
        if let Some(host) = self.host_budget() {
            available = available.min(host.data_limit().saturating_sub(host.data_active()));
        }
        bytes.saturating_add(self.account.limit_bytes.div_ceil(2) as u64) <= available as u64
    }

    pub(crate) fn under_pressure(&self) -> bool {
        !self.has_headroom_for(0)
    }

    /// A database may pass the host ceiling explicitly as its session default.
    pub(crate) fn is_constrained(&self) -> bool {
        self.account.limit_bytes < self.host_budget().map_or(usize::MAX, |host| host.limit())
            || self.under_pressure()
    }

    pub fn reserved_bytes(&self) -> usize {
        self.account.reserved_bytes.0.load(Ordering::Acquire)
    }

    /// Current headroom for spill planning. Admission still checks every ancestor
    /// atomically because other stages may consume this space concurrently.
    pub fn available_bytes(&self) -> usize {
        let local = self
            .account
            .limit_bytes
            .saturating_sub(self.reserved_bytes());
        self.account
            .parent
            .as_ref()
            .map_or(local, |parent| local.min(parent.available_bytes()))
    }

    pub fn peak_bytes(&self) -> usize {
        self.account.peak_bytes.0.load(Ordering::Acquire)
    }

    #[inline]
    fn record_peak(&self, next: usize) {
        if next > self.account.peak_bytes.0.load(Ordering::Relaxed) {
            self.account.peak_bytes.0.fetch_max(next, Ordering::Relaxed);
        }
    }

    /// Atomically attempts to reserve `bytes` for `operator`, failing with
    /// `ErrorCode::MemoryLimitExceeded` if `reserved + bytes > limit_bytes`.
    pub fn try_reserve(&self, bytes: usize, operator: &str) -> exn::Result<(), ExecError> {
        self.try_reserve_with_headroom(bytes, 0, operator)
    }

    /// Atomically reserves `bytes` only if at least `headroom` bytes still remain free in
    /// every bounded ancestor pool afterwards, without charging `headroom` to `reserved_bytes`
    /// or inflating `peak_bytes`.
    pub(crate) fn try_reserve_with_headroom(
        &self,
        bytes: usize,
        headroom: usize,
        operator: &str,
    ) -> exn::Result<(), ExecError> {
        if bytes == 0 && headroom == 0 {
            return Ok(());
        }
        if bytes > 0 && goose_ir::runtime::simulation_installed() {
            let ambient;
            let context = match self.account.host.as_deref() {
                Some(host) => Some(host),
                None => {
                    ambient = crate::pool::try_active_driver_host();
                    ambient.as_deref()
                }
            };
            if let Some(runtime) = context.and_then(|ctx| ctx.simulation()) {
                // An exhausted event budget ends the run like any other simulation failure.
                let fired = runtime
                    .inject(goose_ir::runtime::FaultPoint::MemoryReserve)
                    .unwrap_or_else(|failure| std::panic::panic_any(*failure));
                if fired {
                    exn::bail!(ExecError::memory_limit_exceeded(format!(
                        "{operator} exceeded query memory limit (simulated memory pressure, requested {bytes} bytes)"
                    )));
                }
            }
        }
        self.admit(bytes, headroom, operator)
    }

    fn admit(&self, bytes: usize, headroom: usize, operator: &str) -> exn::Result<(), ExecError> {
        if let Some(parent) = &self.account.parent {
            // Record the peak only once every ancestor admits the bytes. A refused
            // reservation was never held, so it must not raise this pool's peak.
            let next = self.reserve_query(bytes, headroom, operator)?;
            if let Err(error) = parent.admit(bytes, headroom, operator) {
                if bytes > 0 {
                    self.account
                        .reserved_bytes
                        .0
                        .fetch_sub(bytes, Ordering::AcqRel);
                }
                return Err(error);
            }
            if bytes > 0 {
                self.record_peak(next);
            }
            return Ok(());
        }
        if bytes > 0
            && let Some(container) = &self.account.container
        {
            self.check_rss_safety_valve(bytes, operator)?;
            container
                .try_reserve(bytes, operator)
                .map_err(ExecError::from_vector)?;
            let next = self
                .reserve_query(bytes, headroom, operator)
                .inspect_err(|_| container.release(bytes))?;
            self.record_peak(next);
            return Ok(());
        }
        if bytes > 0 {
            self.check_rss_safety_valve(bytes, operator)?;
        }
        let next = self.reserve_query(bytes, headroom, operator)?;
        if bytes > 0 {
            self.record_peak(next);
        }
        Ok(())
    }

    /// Adds `bytes` to this pool's own counter (requiring `reserved + bytes + headroom <= limit`)
    /// and returns the new total. The caller records the peak after all enclosing budgets admit
    /// the reservation.
    fn reserve_query(
        &self,
        bytes: usize,
        headroom: usize,
        operator: &str,
    ) -> exn::Result<usize, ExecError> {
        if self.account.limit_bytes == usize::MAX {
            let prev = self
                .account
                .reserved_bytes
                .0
                .fetch_add(bytes, Ordering::Relaxed);
            return Ok(prev.saturating_add(bytes));
        }
        let mut cur = self.account.reserved_bytes.0.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "{operator} memory reservation overflow (requested {bytes} bytes, limit {} bytes)",
                    self.account.limit_bytes
                )));
            };
            let Some(admitted) = next.checked_add(headroom) else {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "{operator} memory reservation overflow (requested {bytes} bytes + {headroom} headroom, limit {} bytes)",
                    self.account.limit_bytes
                )));
            };
            if admitted > self.account.limit_bytes {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "{operator} exceeded query memory limit ({admitted} > {} bytes, currently reserved {cur} bytes)",
                    self.account.limit_bytes
                )));
            }
            if bytes == 0 {
                return Ok(cur);
            }
            match self.account.reserved_bytes.0.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(next),
                Err(actual) => cur = actual,
            }
        }
    }

    pub(crate) fn enter_eval_memory_scope(
        self: &Arc<Self>,
    ) -> Option<goose_vector::eval_memory::EvalMemoryScope> {
        if !self.is_bounded() {
            return None;
        }
        Some(goose_vector::eval_memory::EvalMemoryScope::enter(
            self.clone(),
        ))
    }

    pub(crate) fn prepaid_eval_tracker(
        self: &Arc<Self>,
        prepaid: usize,
    ) -> Option<Arc<PrepaidEvalTracker>> {
        if !self.is_bounded() {
            return None;
        }
        Some(PrepaidEvalTracker::new(Arc::clone(self), prepaid))
    }

    /// Releases previously reserved bytes back to the pool.
    pub fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let prev = self
            .account
            .reserved_bytes
            .0
            .fetch_sub(bytes, Ordering::AcqRel);
        if let Some(parent) = &self.account.parent {
            parent.release(bytes);
        }
        if let Some(container) = &self.account.container {
            container.release(bytes);
        }
        if self.account.parent.is_none() && self.is_bounded() {
            self.record_release_for_rss(bytes);
        }
        debug_assert!(
            prev >= bytes,
            "MemoryPool underflow: released {bytes} bytes with only {prev} reserved"
        );
    }

    #[inline]
    pub(crate) fn has_any_tracked_slabs(&self) -> bool {
        self.account.tracked_slabs.0.load(Ordering::Acquire) > 0
    }

    #[inline]
    pub(crate) fn has_tracked_slab(&self, key: SlabKey) -> bool {
        let shard = &self.account.slabs[slabs::slab_shard_idx(key)];
        shard.entries.read().contains_key(&key)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn live_slab_count(&self) -> usize {
        self.account
            .slabs
            .iter()
            .map(|s| s.entries.read().len())
            .sum()
    }
}

impl Drop for PoolAccount {
    fn drop(&mut self) {
        let reserved = *self.reserved_bytes.0.get_mut();
        if let Some(parent) = &self.parent {
            parent.release(reserved);
        }
        if let Some(container) = &self.container {
            container.release(reserved);
        }
    }
}

impl goose_vector::eval_memory::EvalMemoryTracker for MemoryPool {
    fn try_reserve(&self, bytes: usize) -> exn::Result<(), goose_vector::VectorError> {
        self.try_reserve(bytes, "Expression evaluation")
            .map_err(|err| {
                exn::Exn::new(goose_vector::VectorError::new(
                    err.code,
                    err.message.clone(),
                ))
            })
    }

    fn release(&self, bytes: usize) {
        MemoryPool::release(self, bytes);
    }
}

/// Evaluation memory tracker backed by a prepaid reservation slice (such as a scan driver's
/// `decoder_slot` inside `scan_workspace`). Only allocations exceeding `prepaid` charge the
/// underlying [`MemoryPool`], preventing double-charging against pre-reserved scan headroom
/// while still rejecting oversized allocations before allocation.
pub(crate) struct PrepaidEvalTracker {
    pool: Arc<MemoryPool>,
    prepaid: usize,
    used: parking_lot::Mutex<usize>,
}

impl PrepaidEvalTracker {
    pub(crate) fn new(pool: Arc<MemoryPool>, prepaid: usize) -> Arc<Self> {
        Arc::new(Self {
            pool,
            prepaid,
            used: parking_lot::Mutex::new(0),
        })
    }

    pub(crate) fn enter_scope(self: &Arc<Self>) -> goose_vector::eval_memory::EvalMemoryScope {
        goose_vector::eval_memory::EvalMemoryScope::enter(
            Arc::clone(self) as Arc<dyn goose_vector::eval_memory::EvalMemoryTracker>
        )
    }

    /// Transfers bytes held by `scope` out of this tracker and returns only the portion that
    /// was actually reserved from the underlying `MemoryPool` (above `self.prepaid`).
    pub(crate) fn take_scope_pool_bytes(
        &self,
        scope: &goose_vector::eval_memory::EvalMemoryScope,
    ) -> usize {
        let held = scope.take_held_bytes();
        if held == 0 {
            return 0;
        }
        let mut used = self.used.lock();
        let prev = *used;
        let next = prev.saturating_sub(held);
        *used = next;
        prev.saturating_sub(self.prepaid)
            .saturating_sub(next.saturating_sub(self.prepaid))
    }
}

impl goose_vector::eval_memory::EvalMemoryTracker for PrepaidEvalTracker {
    fn try_reserve(&self, bytes: usize) -> exn::Result<(), goose_vector::VectorError> {
        if bytes == 0 {
            return Ok(());
        }
        let mut used = self.used.lock();
        let prev = *used;
        let next = prev.saturating_add(bytes);
        let overflow = next
            .saturating_sub(self.prepaid)
            .saturating_sub(prev.saturating_sub(self.prepaid));
        if overflow > 0 {
            self.pool
                .try_reserve(overflow, "Expression evaluation")
                .map_err(|err| {
                    exn::Exn::new(goose_vector::VectorError::new(
                        err.code,
                        err.message.clone(),
                    ))
                })?;
        }
        *used = next;
        Ok(())
    }

    fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut used = self.used.lock();
        let prev = *used;
        let next = prev.saturating_sub(bytes);
        *used = next;
        let release_pool = prev
            .saturating_sub(self.prepaid)
            .saturating_sub(next.saturating_sub(self.prepaid));
        self.pool.release(release_pool);
    }
}

/// Estimates total heap bytes held by a slice of [`RowVector`]s, deduplicating shared
/// underlying allocations (such as sliced batches) across the entire slice.
pub fn estimate_batches_bytes(batches: &[RowVector]) -> usize {
    let mut seen = goose_ir::hash::TableSet::default();
    let mut total = 0usize;
    for b in batches {
        total = total
            .saturating_add(std::mem::size_of::<RowVector>())
            .saturating_add(
                b.columns
                    .capacity()
                    .saturating_mul(std::mem::size_of::<goose_vector::Vector>()),
            );
        b.visit_allocations(|id, bytes| {
            if seen.insert(id) {
                total = total.saturating_add(bytes);
            }
        });
    }
    total
}
