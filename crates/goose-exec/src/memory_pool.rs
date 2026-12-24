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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::hash::TableMap;
use goose_vector::RowVector;
use parking_lot::RwLock;

pub(crate) type SharedSlabs = TableMap<SlabKey, usize>;

type SlabKey = (usize, usize);
type AcquiredAndMissing = (Vec<SlabKey>, Vec<(SlabKey, usize)>);

const SLAB_SHARDS: usize = 64;

#[inline]
fn try_inc_nonzero(refs: &AtomicUsize) -> bool {
    let mut cur = refs.load(Ordering::Acquire);
    while cur > 0 {
        match refs.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
    false
}

#[inline]
fn try_dec_above_one(refs: &AtomicUsize) -> bool {
    let mut cur = refs.load(Ordering::Acquire);
    while cur > 1 {
        match refs.compare_exchange_weak(cur, cur - 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
    false
}

#[derive(Debug, Default)]
#[repr(align(64))]
struct SlabShard {
    entries: RwLock<TableMap<(usize, usize), (AtomicUsize, usize)>>,
}

#[inline]
fn slab_shard_idx(key: (usize, usize)) -> usize {
    let mixed = (key.0 as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ (key.1 as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    ((mixed ^ (mixed >> 32)) as usize) & (SLAB_SHARDS - 1)
}

fn new_slab_shards() -> Box<[SlabShard; SLAB_SHARDS]> {
    Box::new(std::array::from_fn(|_| SlabShard::default()))
}

fn group_by_shard<T: Copy>(
    items: impl IntoIterator<Item = (usize, T)>,
    cap: usize,
) -> ([usize; SLAB_SHARDS + 1], Vec<T>) {
    let mut raw = Vec::with_capacity(cap);
    let mut counts = [0usize; SLAB_SHARDS];
    for (s, item) in items {
        counts[s] += 1;
        raw.push((s, item));
    }
    let mut offsets = [0usize; SLAB_SHARDS + 1];
    for s in 0..SLAB_SHARDS {
        offsets[s + 1] = offsets[s] + counts[s];
    }
    let total = offsets[SLAB_SHARDS];
    let mut grouped = Vec::with_capacity(total);
    if total == 0 {
        return (offsets, grouped);
    }
    let mut write_pos = [0usize; SLAB_SHARDS];
    write_pos.copy_from_slice(&offsets[..SLAB_SHARDS]);
    let first = raw[0].1;
    grouped.resize(total, first);
    for (s, item) in raw {
        let idx = write_pos[s];
        grouped[idx] = item;
        write_pos[s] = idx + 1;
    }
    (offsets, grouped)
}

use crate::error::ExecError;
use crate::spill_arbiter::SpillArbiter;

/// Leave space for the hash index and row metadata when rereading each spill partition.
pub(crate) fn spill_partitions(volume: usize, pool: Option<&MemoryPool>) -> usize {
    let available = pool.map_or(8 * 1024 * 1024, MemoryPool::available_bytes);
    volume
        .div_ceil((available / 4).max(1))
        .clamp(4, 64)
        .next_power_of_two()
}

/// Sampling stride for the process RSS safety valve (one lightweight check per 4 MiB of
/// cumulative root reservations, keeping the hot path to a single relaxed atomic add).
const RSS_CHECK_STRIDE_BYTES: usize = 4 << 20;
/// Process RSS redline relative to usable host/cgroup capacity (`86%` sits safely above the
/// default `80%` `MemoryPool` cap and `14%` below OS OOM-kill).
const RSS_REDLINE_PCT: usize = 86;
/// Upper redline ceiling when a caller explicitly configures a pool limit above `86%`.
const RSS_MAX_REDLINE_PCT: usize = 92;
/// Minimum interval between `/proc/self/statm` refreshes when cached RSS is well below redline
/// (`< 75%` of redline), avoiding procfs contention on high-core-count machines.
const RSS_HEALTHY_SAMPLE_INTERVAL_NS: u64 = 100_000_000;
/// Refresh interval when cached RSS is warm (`>= 75%` of redline) but still below redline.
const RSS_WARM_SAMPLE_INTERVAL_NS: u64 = 25_000_000;
/// Refresh interval when cached RSS is already above redline during spill/retry loops.
const RSS_PRESSURE_SAMPLE_INTERVAL_NS: u64 = 5_000_000;
/// Minimum cooldown between steady-state process-wide allocator dirty-page purges
/// (`thread.tcache.flush` + `arena.4096.purge`) when no significant memory was released.
const RSS_PURGE_COOLDOWN_NS: u64 = 500_000_000;
/// Minimum cumulative root-pool release stride (`1 MiB`) for advancing `release_epoch` on
/// small pools/containers.
const RSS_RELEASE_EPOCH_MIN_BYTES: usize = 1 << 20;
/// Maximum cumulative root-pool release stride (`8 MiB`) on large pools so steady-state
/// high-core-count workloads keep epoch updates infrequent.
const RSS_RELEASE_EPOCH_MAX_BYTES: usize = 8 << 20;
/// Debounce between consecutive single-stride release-triggered purges (`50 ms`) to prevent
/// high-frequency `MADV_DONTNEED` arena-lock churn while allowing the first post-release
/// purge immediately.
const RSS_RELEASE_PURGE_DEBOUNCE_NS: u64 = 50_000_000;
/// Shorter debounce (`10 ms`) when multiple release strides (`>= 2x` stride, e.g., back-to-back
/// spill drops in `SpillArbiter::retry`) freed substantial memory since the last purge.
const RSS_MAJOR_RELEASE_PURGE_DEBOUNCE_NS: u64 = 10_000_000;
const UNSET_NS: u64 = u64::MAX;

#[inline]
fn rss_release_epoch_bytes(limit_bytes: usize) -> usize {
    (limit_bytes / 64).clamp(RSS_RELEASE_EPOCH_MIN_BYTES, RSS_RELEASE_EPOCH_MAX_BYTES)
}

#[derive(Debug, Default)]
#[repr(align(64))]
struct CachePadded<T>(T);

#[derive(Debug)]
#[repr(align(64))]
struct RssSampleState {
    last_rss_sample_ns: AtomicU64,
    last_rss_bytes: AtomicUsize,
    last_rss_release_epoch: AtomicU64,
    last_purge_release_epoch: AtomicU64,
    last_release_purge_ns: AtomicU64,
}

impl RssSampleState {
    fn new() -> Self {
        Self {
            last_rss_sample_ns: AtomicU64::new(UNSET_NS),
            last_rss_bytes: AtomicUsize::new(0),
            last_rss_release_epoch: AtomicU64::new(0),
            last_purge_release_epoch: AtomicU64::new(0),
            last_release_purge_ns: AtomicU64::new(UNSET_NS),
        }
    }
}

/// Minimum pool limit (`32 MiB`) required before [`MemoryReservation`] engages adaptive local
/// wholesale quantum caching. Pools below this threshold remain strictly byte-exact so tight
/// pools and small-memory tests see zero slack overhead.
const QUANTUM_MIN_POOL_BYTES: usize = 32 << 20;
/// Maximum wholesale quantum (`2 MiB`) per reservation on large pools.
const QUANTUM_MAX_BYTES: usize = 2 << 20;
/// Pool divisor (`1 / 256`) scaling per-reservation wholesale quantum proportionally to pool
/// capacity so `16` concurrent drivers hold at most `~6%` of the pool limit in idle slack.
const QUANTUM_POOL_DIVISOR: usize = 256;
/// Minimum consecutive small `try_grow` calls before engaging wholesale quantum prefetch, so
/// one-shot allocations and tiny builds remain byte-exact without peak inflation.
const QUANTUM_MIN_SMALL_GROWS: u8 = 4;
/// Minimum logical reservation size (`64 KiB`) required before engaging wholesale quantum
/// prefetch. Small queries and tiny operators remain strictly byte-exact while real streaming
/// operators cross the threshold within 1-2 batches.
const QUANTUM_MIN_ACTIVE_BYTES: usize = 64 << 10;

/// Thread-safe per-query memory budget shared across all operators and driver threads.
#[derive(Debug)]
pub struct MemoryPool {
    pub(crate) spill_arbiter: Arc<SpillArbiter>,
    /// Executions below this pool arbitrate with its consumers instead of a fresh arbiter,
    /// so a worker job's stages and shuffle decoders can spill each other's state.
    inherit_arbiter: bool,
    limit_bytes: usize,
    container: Option<goose_vector::ContainerMemory>,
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

impl MemoryPool {
    pub fn new(limit_bytes: usize) -> Arc<Self> {
        Self::with_container(limit_bytes, goose_vector::ContainerMemory::current())
    }

    pub(crate) fn worker_root(limit_bytes: usize) -> Arc<Self> {
        Self::with_container(
            limit_bytes,
            goose_vector::ContainerMemory::for_worker(limit_bytes),
        )
    }

    fn with_container(
        limit_bytes: usize,
        container: Option<goose_vector::ContainerMemory>,
    ) -> Arc<Self> {
        let limit_bytes = container
            .as_ref()
            .map_or(limit_bytes, |budget| limit_bytes.min(budget.limit()));
        Arc::new(Self {
            limit_bytes,
            container,
            spill_arbiter: Arc::new(SpillArbiter::new(limit_bytes)),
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
        })
    }

    pub(crate) fn for_execution(parent: Option<&Arc<Self>>, limit: Option<usize>) -> Arc<Self> {
        let limit = limit.unwrap_or(usize::MAX);
        match parent {
            Some(parent) => {
                let limit = limit.min(parent.limit_bytes);
                let arbiter = if parent.inherit_arbiter {
                    parent.spill_arbiter.clone()
                } else {
                    Arc::new(SpillArbiter::new(limit))
                };
                parent.subpool(limit, arbiter, parent.inherit_arbiter)
            }
            None => Self::new(limit),
        }
    }

    /// Limits a group's retained state while charging every reservation to the
    /// enclosing query. The parent remains available for transient source work.
    pub(crate) fn child(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
        self.subpool(
            limit_bytes,
            self.spill_arbiter.clone(),
            self.inherit_arbiter,
        )
    }

    /// Like [`Self::child`], but every descendant, including each execution's pool,
    /// registers its spillable consumers with `arbiter`.
    pub(crate) fn child_with_arbiter(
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
            limit_bytes: limit_bytes.min(self.limit_bytes),
            container: None,
            spill_arbiter,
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
        })
    }

    /// Creates a pool with no explicit query cap (`usize::MAX`), automatically bounded by
    /// the host/cgroup [`ContainerMemory`](goose_vector::ContainerMemory) budget when present.
    pub fn unbounded() -> Arc<Self> {
        Self::new(usize::MAX)
    }

    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    #[inline]
    pub(crate) fn reservation_max_quantum(&self) -> usize {
        if self.limit_bytes < QUANTUM_MIN_POOL_BYTES {
            0
        } else {
            (self.limit_bytes / QUANTUM_POOL_DIVISOR).min(QUANTUM_MAX_BYTES)
        }
    }

    pub fn is_bounded(&self) -> bool {
        self.limit_bytes < usize::MAX
    }

    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes.0.load(Ordering::Acquire)
    }

    /// Current headroom for spill planning. Admission still checks every ancestor
    /// atomically because other stages may consume this space concurrently.
    pub(crate) fn available_bytes(&self) -> usize {
        let local = self.limit_bytes.saturating_sub(self.reserved_bytes());
        self.parent
            .as_ref()
            .map_or(local, |parent| local.min(parent.available_bytes()))
    }

    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.0.load(Ordering::Acquire)
    }

    #[inline]
    fn record_peak(&self, next: usize) {
        if next > self.peak_bytes.0.load(Ordering::Relaxed) {
            self.peak_bytes.0.fetch_max(next, Ordering::Relaxed);
        }
    }

    /// Atomically attempts to reserve `bytes` for `operator`, failing with
    /// `ErrorCode::MemoryLimitExceeded` if `reserved + bytes > limit_bytes`.
    pub fn try_reserve(&self, bytes: usize, operator: &str) -> exn::Result<(), ExecError> {
        if bytes == 0 {
            return Ok(());
        }
        if goose_ir::runtime::simulation_installed() {
            let context = goose_ir::GlobalContext::current();
            if let Some(runtime) = context.simulation() {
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
        self.admit(bytes, operator)
    }

    fn admit(&self, bytes: usize, operator: &str) -> exn::Result<(), ExecError> {
        if let Some(parent) = &self.parent {
            // Record the peak only once every ancestor admits the bytes. A refused
            // reservation was never held, so it must not raise this pool's peak.
            let next = self.reserve_query(bytes, operator)?;
            if let Err(error) = parent.admit(bytes, operator) {
                self.reserved_bytes.0.fetch_sub(bytes, Ordering::AcqRel);
                return Err(error);
            }
            self.record_peak(next);
            return Ok(());
        }
        if let Some(container) = &self.container {
            self.check_rss_safety_valve(bytes, operator)?;
            container
                .try_reserve(bytes, operator)
                .map_err(ExecError::from_vector)?;
            let next = self
                .reserve_query(bytes, operator)
                .inspect_err(|_| container.release(bytes))?;
            self.record_peak(next);
            return Ok(());
        }
        self.check_rss_safety_valve(bytes, operator)?;
        let next = self.reserve_query(bytes, operator)?;
        self.record_peak(next);
        Ok(())
    }

    /// Periodic real-RSS safety valve on bounded root pools.
    ///
    /// Samples process RSS via lightweight `/proc/self/statm` at most once per stride and
    /// watermark-scaled time interval so high-core-count runs do not contend on procfs. When
    /// `rss + bytes` breaches the host/cgroup redline (default `86%`), invokes a cooldown-gated
    /// allocator dirty-page purge (`arena.<all>.purge`, `500 ms` cooldown) and re-checks before
    /// rejecting with `MemoryLimitExceeded` so operators spill instead of tripping OS OOM-kill.
    fn check_rss_safety_valve(&self, bytes: usize, operator: &str) -> exn::Result<(), ExecError> {
        if !self.is_bounded() {
            return Ok(());
        }
        let prev = self.rss_check_bytes.0.fetch_add(bytes, Ordering::Relaxed);
        let next = prev.wrapping_add(bytes);
        if bytes < RSS_CHECK_STRIDE_BYTES
            && prev / RSS_CHECK_STRIDE_BYTES == next / RSS_CHECK_STRIDE_BYTES
        {
            return Ok(());
        }
        let ctx = goose_ir::GlobalContext::current();
        let Some(capacity) = ctx.memory_capacity_bytes().filter(|&c| c > 0) else {
            return Ok(());
        };
        let base_redline =
            capacity / 100 * RSS_REDLINE_PCT + capacity % 100 * RSS_REDLINE_PCT / 100;
        let max_redline =
            capacity / 100 * RSS_MAX_REDLINE_PCT + capacity % 100 * RSS_MAX_REDLINE_PCT / 100;
        let redline = base_redline.max(self.limit_bytes.min(max_redline));

        let now_ns = ctx.monotonic_ns();
        let release_epoch = self.release_epoch.0.load(Ordering::Acquire);
        let last_ns = self.rss_sample.last_rss_sample_ns.load(Ordering::Acquire);
        let cached_rss = self.rss_sample.last_rss_bytes.load(Ordering::Acquire);
        let sampled_epoch = self
            .rss_sample
            .last_rss_release_epoch
            .load(Ordering::Acquire);
        let cached_breaches = cached_rss.saturating_add(bytes) > redline;
        // Releasing memory cannot increase RSS; only bypass the sample cache when the cached
        // reading would otherwise reject and a post-sample release may have reclaimed space.
        let release_invalidated = cached_breaches && release_epoch > sampled_epoch;
        let sample_interval_ns = if last_ns == UNSET_NS || release_invalidated {
            0
        } else if !cached_breaches {
            if cached_rss < redline / 4 * 3 {
                RSS_HEALTHY_SAMPLE_INTERVAL_NS
            } else {
                RSS_WARM_SAMPLE_INTERVAL_NS
            }
        } else {
            RSS_PRESSURE_SAMPLE_INTERVAL_NS
        };

        let mut rss = if last_ns != UNSET_NS
            && !release_invalidated
            && now_ns.saturating_sub(last_ns) < sample_interval_ns
        {
            cached_rss
        } else if self
            .rss_sample
            .last_rss_sample_ns
            .compare_exchange(last_ns, now_ns, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let Some(measured) = ctx.process_rss_bytes() else {
                return Ok(());
            };
            self.rss_sample
                .last_rss_bytes
                .store(measured, Ordering::Release);
            self.rss_sample
                .last_rss_release_epoch
                .fetch_max(release_epoch, Ordering::AcqRel);
            measured
        } else if last_ns != UNSET_NS {
            self.rss_sample.last_rss_bytes.load(Ordering::Acquire)
        } else {
            let Some(measured) = ctx.process_rss_bytes() else {
                return Ok(());
            };
            self.rss_sample
                .last_rss_bytes
                .store(measured, Ordering::Release);
            self.rss_sample
                .last_rss_release_epoch
                .fetch_max(release_epoch, Ordering::AcqRel);
            measured
        };

        if rss.saturating_add(bytes) <= redline {
            if rss < redline / 4 * 3 && self.rss_pressure_active.0.load(Ordering::Relaxed) {
                self.rss_pressure_active.0.store(false, Ordering::Release);
            }
            return Ok(());
        }
        if !self.rss_pressure_active.0.load(Ordering::Relaxed) {
            self.rss_pressure_active.0.store(true, Ordering::Release);
        }
        let mut purged =
            ctx.purge_allocator_dirty_pages_with_cooldown(now_ns, RSS_PURGE_COOLDOWN_NS);
        if purged {
            self.rss_sample
                .last_purge_release_epoch
                .fetch_max(release_epoch, Ordering::AcqRel);
        } else {
            let last_purge_epoch = self
                .rss_sample
                .last_purge_release_epoch
                .load(Ordering::Acquire);
            if release_epoch > last_purge_epoch {
                let last_rel_ns = self
                    .rss_sample
                    .last_release_purge_ns
                    .load(Ordering::Acquire);
                let debounce_ns = if release_epoch.saturating_sub(last_purge_epoch) >= 2 {
                    RSS_MAJOR_RELEASE_PURGE_DEBOUNCE_NS
                } else {
                    RSS_RELEASE_PURGE_DEBOUNCE_NS
                };
                let debounce_ok =
                    last_rel_ns == UNSET_NS || now_ns.saturating_sub(last_rel_ns) >= debounce_ns;
                if debounce_ok
                    && self
                        .rss_sample
                        .last_release_purge_ns
                        .compare_exchange(last_rel_ns, now_ns, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    purged = ctx.purge_allocator_dirty_pages_with_cooldown(now_ns, 0);
                    if purged {
                        self.rss_sample
                            .last_purge_release_epoch
                            .fetch_max(release_epoch, Ordering::AcqRel);
                    } else {
                        let _ = self.rss_sample.last_release_purge_ns.compare_exchange(
                            now_ns,
                            last_rel_ns,
                            Ordering::AcqRel,
                            Ordering::Relaxed,
                        );
                    }
                }
            }
        }
        if purged && let Some(after_purge) = ctx.process_rss_bytes() {
            self.rss_sample
                .last_rss_bytes
                .store(after_purge, Ordering::Release);
            self.rss_sample
                .last_rss_sample_ns
                .store(ctx.monotonic_ns(), Ordering::Release);
            self.rss_sample
                .last_rss_release_epoch
                .fetch_max(release_epoch, Ordering::AcqRel);
            rss = after_purge;
            if rss.saturating_add(bytes) <= redline {
                if rss < redline / 4 * 3 && self.rss_pressure_active.0.load(Ordering::Relaxed) {
                    self.rss_pressure_active.0.store(false, Ordering::Release);
                }
                return Ok(());
            }
        }
        exn::bail!(ExecError::memory_limit_exceeded(format!(
            "{operator} rejected by process RSS safety valve (rss {rss} + requested {bytes} > redline {redline} of {capacity} bytes)"
        )));
    }

    /// Adds `bytes` to this pool's own counter and returns the new total. The caller
    /// records the peak after all enclosing budgets admit the reservation.
    fn reserve_query(&self, bytes: usize, operator: &str) -> exn::Result<usize, ExecError> {
        if self.limit_bytes == usize::MAX {
            let prev = self.reserved_bytes.0.fetch_add(bytes, Ordering::Relaxed);
            return Ok(prev.saturating_add(bytes));
        }
        let mut cur = self.reserved_bytes.0.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "{operator} memory reservation overflow (requested {bytes} bytes, limit {} bytes)",
                    self.limit_bytes
                )));
            };
            if next > self.limit_bytes {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "{operator} exceeded query memory limit ({next} > {} bytes, currently reserved {cur} bytes)",
                    self.limit_bytes
                )));
            }
            match self.reserved_bytes.0.compare_exchange_weak(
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
            Arc::clone(self) as Arc<dyn goose_vector::eval_memory::EvalMemoryTracker>,
        ))
    }

    /// Releases previously reserved bytes back to the pool.
    pub fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let prev = self.reserved_bytes.0.fetch_sub(bytes, Ordering::AcqRel);
        if let Some(parent) = &self.parent {
            parent.release(bytes);
        }
        if let Some(container) = &self.container {
            container.release(bytes);
        }
        if self.parent.is_none()
            && self.is_bounded()
            && self.rss_pressure_active.0.load(Ordering::Relaxed)
        {
            let stride = rss_release_epoch_bytes(self.limit_bytes);
            let prev_released = self.released_bytes.0.fetch_add(bytes, Ordering::Relaxed);
            let steps = prev_released.wrapping_add(bytes) / stride - prev_released / stride;
            let bump = if bytes >= stride {
                (bytes / stride).max(steps) as u64
            } else {
                steps as u64
            };
            if bump > 0 {
                self.release_epoch.0.fetch_add(bump, Ordering::Release);
            }
        }
        debug_assert!(
            prev >= bytes,
            "MemoryPool underflow: released {bytes} bytes with only {prev} reserved"
        );
    }

    fn try_acquire_existing_slabs(&self, slabs: &SharedSlabs) -> AcquiredAndMissing {
        let mut acquired = Vec::with_capacity(slabs.len());
        let mut missing = Vec::new();
        if slabs.len() <= 8 {
            for (&key, &bytes) in slabs {
                let shard = &self.slabs[slab_shard_idx(key)];
                let guard = shard.entries.read();
                if let Some((refs, _)) = guard.get(&key)
                    && try_inc_nonzero(refs)
                {
                    acquired.push(key);
                    continue;
                }
                missing.push((key, bytes));
            }
            return (acquired, missing);
        }
        let (offsets, grouped) = group_by_shard(
            slabs
                .iter()
                .map(|(&key, &bytes)| (slab_shard_idx(key), (key, bytes))),
            slabs.len(),
        );
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = self.slabs[s].entries.read();
            for &(key, bytes) in slice {
                if let Some((refs, _)) = guard.get(&key)
                    && try_inc_nonzero(refs)
                {
                    acquired.push(key);
                    continue;
                }
                missing.push((key, bytes));
            }
        }
        (acquired, missing)
    }

    fn release_slab_keys(&self, keys: impl IntoIterator<Item = SlabKey>, count_hint: usize) {
        if count_hint == 0 {
            return;
        }
        if count_hint <= 8 {
            for key in keys {
                let shard = &self.slabs[slab_shard_idx(key)];
                let released_fast = {
                    let guard = shard.entries.read();
                    guard
                        .get(&key)
                        .is_some_and(|(refs, _)| try_dec_above_one(refs))
                };
                if !released_fast {
                    let mut guard = shard.entries.write();
                    let remove_bytes = {
                        let (refs, bytes) = guard.get(&key).expect("referenced slab");
                        let prev = refs.fetch_sub(1, Ordering::AcqRel);
                        debug_assert!(prev >= 1);
                        (prev == 1).then_some(*bytes)
                    };
                    if let Some(bytes) = remove_bytes {
                        guard.remove(&key);
                        self.tracked_slabs.0.fetch_sub(1, Ordering::AcqRel);
                        self.release(bytes);
                    }
                }
            }
            return;
        }
        let (offsets, grouped) = group_by_shard(
            keys.into_iter().map(|key| (slab_shard_idx(key), key)),
            count_hint,
        );
        let mut last_refs: Vec<(usize, SlabKey)> = Vec::new();
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = self.slabs[s].entries.read();
            for &key in slice {
                let ok = guard
                    .get(&key)
                    .is_some_and(|(refs, _)| try_dec_above_one(refs));
                if !ok {
                    last_refs.push((s, key));
                }
            }
        }
        let mut i = 0usize;
        while i < last_refs.len() {
            let s = last_refs[i].0;
            let mut end = i + 1;
            while end < last_refs.len() && last_refs[end].0 == s {
                end += 1;
            }
            let mut guard = self.slabs[s].entries.write();
            let mut freed = 0usize;
            for &(_, key) in &last_refs[i..end] {
                let remove_bytes = {
                    let (refs, bytes) = guard.get(&key).expect("referenced slab");
                    let prev = refs.fetch_sub(1, Ordering::AcqRel);
                    debug_assert!(prev >= 1);
                    (prev == 1).then_some(*bytes)
                };
                if let Some(bytes) = remove_bytes {
                    guard.remove(&key);
                    self.tracked_slabs.0.fetch_sub(1, Ordering::AcqRel);
                    freed = freed.saturating_add(bytes);
                }
            }
            self.release(freed);
            i = end;
        }
    }

    #[inline]
    pub(crate) fn has_any_tracked_slabs(&self) -> bool {
        self.tracked_slabs.0.load(Ordering::Acquire) > 0
    }

    #[inline]
    pub(crate) fn has_tracked_slab(&self, key: SlabKey) -> bool {
        let shard = &self.slabs[slab_shard_idx(key)];
        shard.entries.read().contains_key(&key)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn live_slab_count(&self) -> usize {
        self.slabs.iter().map(|s| s.entries.read().len()).sum()
    }
}

impl Drop for MemoryPool {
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

/// Slab references taken for a charge that has not committed yet. Dropping the guard
/// gives them back, so neither an error nor an unwind leaves them charged.
struct AcquiredSlabs<'a> {
    pool: &'a MemoryPool,
    keys: Vec<SlabKey>,
}

impl AcquiredSlabs<'_> {
    /// The charge now owns the references.
    fn commit(mut self) {
        self.keys.clear();
    }
}

impl Drop for AcquiredSlabs<'_> {
    fn drop(&mut self) {
        let count = self.keys.len();
        self.pool.release_slab_keys(self.keys.drain(..), count);
    }
}

/// RAII memory reservation owned by a stateful operator or driver state.
///
/// Automatically releases all held bytes (including any local wholesale quantum slack) to its
/// [`MemoryPool`] on drop.
#[derive(Debug)]
pub struct MemoryReservation {
    pool: Option<Arc<MemoryPool>>,
    bytes: usize,
    /// Portion of `bytes` accounted through the lock-free exclusive buffer fast path (never
    /// registered in `pool.slabs`). Always `<= bytes`.
    exclusive_bytes: usize,
    /// Unused wholesale quantum bytes currently pre-reserved from `pool`. Always `0` when
    /// `pool.is_none()` or when the pool disables quantum caching (`limit < 32 MiB`).
    slack: usize,
    /// Count of small incremental `try_grow` calls (`< max_quantum`), saturated at `u8::MAX`.
    small_grows: u8,
    label: &'static str,
    slabs: Option<Box<SharedSlabs>>,
}

impl MemoryReservation {
    pub fn new(pool: Option<Arc<MemoryPool>>, label: &'static str) -> Self {
        Self {
            pool,
            bytes: 0,
            exclusive_bytes: 0,
            slack: 0,
            small_grows: 0,
            label,
            slabs: None,
        }
    }

    #[inline]
    fn has_slabs(&self) -> bool {
        self.slabs.as_deref().is_some_and(|s| !s.is_empty())
    }

    #[inline]
    fn contains_slab(&self, key: &SlabKey) -> bool {
        self.slabs.as_deref().is_some_and(|s| s.contains_key(key))
    }

    #[inline]
    fn set_slabs(&mut self, slabs: SharedSlabs) {
        self.slabs = (!slabs.is_empty()).then(|| Box::new(slabs));
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn slack_bytes(&self) -> usize {
        self.slack
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn exclusive_bytes(&self) -> usize {
        self.exclusive_bytes
    }

    #[inline]
    pub(crate) fn has_exclusive_slabs(&self) -> bool {
        self.exclusive_bytes > 0
    }

    #[inline]
    fn active_quantum(&self, logical_bytes: usize) -> usize {
        if self.small_grows < QUANTUM_MIN_SMALL_GROWS || logical_bytes < QUANTUM_MIN_ACTIVE_BYTES {
            return 0;
        }
        let Some(pool) = &self.pool else {
            return 0;
        };
        let max_q = pool.reservation_max_quantum();
        if max_q == 0 || goose_ir::runtime::simulation_installed() {
            0
        } else {
            (logical_bytes / 4).min(max_q)
        }
    }

    #[inline]
    pub(crate) fn flush_slack(&mut self) {
        if self.slack > 0 {
            let flush = std::mem::take(&mut self.slack);
            if let Some(pool) = &self.pool {
                pool.release(flush);
            }
        }
    }

    #[inline]
    fn trim_excess_slack(&mut self) {
        if self.slack == 0 {
            return;
        }
        let q = self.active_quantum(self.bytes);
        let max_slack = q.saturating_mul(2);
        if self.slack > max_slack {
            let flush = self.slack - q;
            if let Some(pool) = &self.pool {
                pool.release(flush);
            }
            self.slack = q;
        }
    }

    /// Rank only charged bytes whose physical owner can release them. A row collector
    /// can hold externally borrowed vector buffers not represented by another pool lease.
    pub(crate) fn releasable_batch_bytes(&self, batches: &[RowVector]) -> usize {
        self.releasable_charge()
            .min(batches.iter().map(RowVector::exclusive_bytes).sum())
    }

    pub(crate) fn slab_keys(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.slabs
            .as_deref()
            .into_iter()
            .flat_map(|s| s.keys().copied())
    }

    /// Charge returned by dropping this reservation and any slabs it alone leases.
    pub(crate) fn releasable_charge(&self) -> usize {
        let Some(pool) = &self.pool else { return 0 };
        let base = self.bytes.saturating_add(self.slack);
        let Some(slabs) = self.slabs.as_deref().filter(|s| !s.is_empty()) else {
            return base;
        };
        let (offsets, grouped) = group_by_shard(
            slabs.keys().map(|&key| (slab_shard_idx(key), key)),
            slabs.len(),
        );
        let mut total = base;
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = pool.slabs[s].entries.read();
            for &key in slice {
                if let Some((refs, bytes)) = guard.get(&key)
                    && refs.load(Ordering::Acquire) == 1
                {
                    total = total.saturating_add(*bytes);
                }
            }
        }
        total
    }

    pub(crate) fn pool(&self) -> Option<&Arc<MemoryPool>> {
        self.pool.as_ref()
    }

    /// Atomically transfers bytes held by an `EvalMemoryScope` into `self` and resizes `self` to
    /// `target_total` with zero release-before-reserve race window and zero double-charging.
    pub(crate) fn absorb_eval_scope_resize(
        &mut self,
        scope: Option<goose_vector::eval_memory::EvalMemoryScope>,
        target_total: usize,
    ) -> exn::Result<(), ExecError> {
        let held = scope.as_ref().map_or(0, |s| s.take_held_bytes());
        if self.pool.is_none() {
            self.bytes = target_total;
            self.exclusive_bytes = self.exclusive_bytes.min(self.bytes);
            return Ok(());
        }
        self.slack = self.slack.saturating_add(held);
        if target_total > self.bytes {
            let delta = target_total - self.bytes;
            self.try_grow(delta)?;
            self.trim_excess_slack();
        } else if target_total < self.bytes {
            self.shrink(self.bytes - target_total);
        } else {
            self.trim_excess_slack();
        }
        Ok(())
    }

    /// Atomically transfers bytes held by an `EvalMemoryScope` into `self` and grows `self` by
    /// `additional_retained` bytes.
    pub(crate) fn absorb_eval_scope(
        &mut self,
        scope: Option<goose_vector::eval_memory::EvalMemoryScope>,
        additional_retained: usize,
    ) -> exn::Result<(), ExecError> {
        let target = self.bytes.saturating_add(additional_retained);
        self.absorb_eval_scope_resize(scope, target)
    }

    pub(crate) fn sync_shared_slabs(&mut self, next: SharedSlabs) -> exn::Result<(), ExecError> {
        self.resize_state(self.bytes, next)
    }

    /// Replaces both parts of a live operator's charge in one transaction.
    /// On admission failure the previous private bytes and slab references stay held.
    pub(crate) fn resize_state(
        &mut self,
        private: usize,
        next: SharedSlabs,
    ) -> exn::Result<(), ExecError> {
        let unchanged = match self.slabs.as_deref() {
            None => next.is_empty(),
            Some(cur) => cur == &next,
        };
        if unchanged || self.pool.is_none() {
            return self.try_resize(private);
        }
        // Fast path for `clear()` / `Drop`: release private bytes and drop slabs using shared read
        // locks whenever another reservation still references them.
        if next.is_empty() && private <= self.bytes {
            self.shrink(self.bytes - private);
            let pool = self.pool.as_ref().expect("metered state");
            if let Some(old) = self.slabs.take() {
                let n = old.len();
                pool.release_slab_keys(old.into_keys(), n);
            }
            return Ok(());
        }

        // Return any idle quantum slack before computing net growth across multiple slab shards.
        self.flush_slack();
        let pool = self.pool.as_ref().expect("metered state");

        let removed_keys: Vec<(usize, usize)> = self
            .slab_keys()
            .filter(|key| !next.contains_key(key))
            .collect();
        let added_entries: Vec<((usize, usize), usize)> = next
            .iter()
            .filter(|(key, _)| !self.contains_slab(key))
            .map(|(&key, &bytes)| (key, bytes))
            .collect();

        // Acquire write guards on all touched shards in strictly ascending shard order.
        let mut shard_ids = Vec::with_capacity(removed_keys.len() + added_entries.len());
        for &key in &removed_keys {
            shard_ids.push(slab_shard_idx(key));
        }
        for &(key, _) in &added_entries {
            shard_ids.push(slab_shard_idx(key));
        }
        shard_ids.sort_unstable();
        shard_ids.dedup();
        let mut guards: Vec<_> = shard_ids
            .iter()
            .map(|&s| (s, pool.slabs[s].entries.write()))
            .collect();

        let added = added_entries
            .iter()
            .filter(|(key, _)| {
                let s = slab_shard_idx(*key);
                let pos = shard_ids.binary_search(&s).expect("locked shard");
                !guards[pos].1.contains_key(key)
            })
            .map(|(_, bytes)| *bytes)
            .fold(private.saturating_sub(self.bytes), usize::saturating_add);
        let removed = removed_keys
            .iter()
            .filter_map(|key| {
                let s = slab_shard_idx(*key);
                let pos = shard_ids.binary_search(&s).expect("locked shard");
                guards[pos]
                    .1
                    .get(key)
                    .filter(|(refs, _)| refs.load(Ordering::Acquire) == 1)
                    .map(|(_, bytes)| *bytes)
            })
            .fold(self.bytes.saturating_sub(private), usize::saturating_add);
        // Reserve the net growth before publishing either refcount change.
        pool.try_reserve(added.saturating_sub(removed), self.label)?;
        for &key in &removed_keys {
            let s = slab_shard_idx(key);
            let pos = shard_ids.binary_search(&s).expect("locked shard");
            let remove = {
                let (refs, _) = guards[pos].1.get(&key).expect("referenced slab");
                let prev = refs.fetch_sub(1, Ordering::AcqRel);
                debug_assert!(prev >= 1);
                prev == 1
            };
            if remove {
                guards[pos].1.remove(&key);
                pool.tracked_slabs.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        for &(key, bytes) in &added_entries {
            let s = slab_shard_idx(key);
            let pos = shard_ids.binary_search(&s).expect("locked shard");
            if let Some((refs, _)) = guards[pos].1.get(&key) {
                refs.fetch_add(1, Ordering::AcqRel);
            } else {
                guards[pos].1.insert(key, (AtomicUsize::new(1), bytes));
                pool.tracked_slabs.0.fetch_add(1, Ordering::Release);
            }
        }
        pool.release(removed.saturating_sub(added));
        drop(guards);
        self.bytes = private;
        self.exclusive_bytes = self.exclusive_bytes.min(self.bytes);
        self.set_slabs(next);
        Ok(())
    }

    /// Acquires a batch's private bytes and backing slabs as one transaction. An
    /// upstream operator can transfer its existing private charge into this lease.
    pub(crate) fn charge_batch(
        &mut self,
        private: usize,
        slabs: SharedSlabs,
        donor: Option<&mut Self>,
    ) -> exn::Result<(), ExecError> {
        self.charge_batch_with_exclusive(private, 0, slabs, donor)
    }

    /// Acquires a batch's private bytes, lock-free exclusive column buffer bytes, and shared
    /// backing slabs as one transaction. Exclusive buffers bypass the 64-shard `SlabKey` table
    /// completely and release symmetrically on drop even if the batch is later cloned.
    pub(crate) fn charge_batch_with_exclusive(
        &mut self,
        private: usize,
        exclusive: usize,
        slabs: SharedSlabs,
        donor: Option<&mut Self>,
    ) -> exn::Result<(), ExecError> {
        // Overwriting a live lease would leak its bytes and slab references for the
        // rest of the query, so this is checked in every build.
        if self.bytes != 0 || self.slack != 0 || self.has_slabs() {
            exn::bail!(ExecError::internal(format!(
                "{} charged a batch into a reservation that already holds {} bytes",
                self.label, self.bytes
            )));
        }
        let Some(pool) = &self.pool else {
            return Ok(());
        };
        let direct = private.saturating_add(exclusive);
        // Only a lease from the same pool can hand over its charge. Moving bytes out of
        // another pool's lease would strand them there and undercharge this pool.
        let donor = donor.filter(|donor| self.same_pool(donor));
        if slabs.is_empty() {
            let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(direct));
            pool.try_reserve(direct - transfer, self.label)?;
            if let Some(donor) = donor {
                donor.bytes -= transfer;
                donor.exclusive_bytes = donor.exclusive_bytes.min(donor.bytes);
                donor.trim_excess_slack();
            }
            self.bytes = direct;
            self.exclusive_bytes = exclusive;
            return Ok(());
        }

        // Fast path: increment refcounts of already-tracked slabs under shared read locks.
        // The guard gives them back unless the charge commits, also when admission
        // unwinds, as a simulation failure does.
        let (acquired, missing) = pool.try_acquire_existing_slabs(&slabs);
        let acquired = AcquiredSlabs {
            pool,
            keys: acquired,
        };
        if missing.is_empty() {
            let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(direct));
            pool.try_reserve(direct - transfer, self.label)?;
            acquired.commit();
            if let Some(donor) = donor {
                donor.bytes -= transfer;
                donor.exclusive_bytes = donor.exclusive_bytes.min(donor.bytes);
                donor.trim_excess_slack();
            }
            self.bytes = direct;
            self.exclusive_bytes = exclusive;
            self.set_slabs(slabs);
            return Ok(());
        }

        // Slow path: acquire write locks only for shards containing new slabs, in ascending order.
        let mut shard_ids: Vec<usize> = missing.iter().map(|&(k, _)| slab_shard_idx(k)).collect();
        shard_ids.sort_unstable();
        shard_ids.dedup();
        let mut guards: Vec<_> = shard_ids
            .iter()
            .map(|&s| (s, pool.slabs[s].entries.write()))
            .collect();

        let new_bytes = missing
            .iter()
            .filter(|(key, _)| {
                let s = slab_shard_idx(*key);
                let pos = shard_ids.binary_search(&s).expect("locked shard");
                !guards[pos].1.contains_key(key)
            })
            .fold(direct, |sum, (_, bytes)| sum.saturating_add(*bytes));
        let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(new_bytes));
        // The write guards were taken after `acquired`, so they drop first on an early
        // return or unwind and the rollback can lock the shards again.
        pool.try_reserve(new_bytes - transfer, self.label)?;
        acquired.commit();
        if let Some(donor) = donor {
            donor.bytes -= transfer;
            donor.exclusive_bytes = donor.exclusive_bytes.min(donor.bytes);
            donor.trim_excess_slack();
        }
        for &(key, bytes) in &missing {
            let s = slab_shard_idx(key);
            let pos = shard_ids.binary_search(&s).expect("locked shard");
            if let Some((refs, _)) = guards[pos].1.get(&key) {
                refs.fetch_add(1, Ordering::AcqRel);
            } else {
                guards[pos].1.insert(key, (AtomicUsize::new(1), bytes));
                pool.tracked_slabs.0.fetch_add(1, Ordering::Release);
            }
        }
        drop(guards);
        self.bytes = direct;
        self.exclusive_bytes = exclusive;
        self.set_slabs(slabs);
        Ok(())
    }

    /// Promotes exclusive buffer bytes held by this reservation into `pool.slabs` before the
    /// owning batch is shared or exposed alongside this reservation.
    ///
    /// If a lazy interior allocation (such as `SelectivityVector`'s `OnceLock` cache) appeared
    /// after initial charging, reserves the incremental difference before mutating any shard so
    /// either every live slab is promoted or the reservation rolls back untouched.
    pub(crate) fn promote_exclusive_slabs(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        if self.exclusive_bytes == 0 {
            return Ok(());
        }
        let Some(pool) = &self.pool else {
            self.exclusive_bytes = 0;
            return Ok(());
        };
        let mut to_promote = SharedSlabs::default();
        batch.visit_allocations(|id, size| {
            let key = (id, size);
            if !self.contains_slab(&key) {
                to_promote.insert(key, size);
            }
        });
        let old_exclusive = self.exclusive_bytes;
        if to_promote.is_empty() {
            self.bytes = self.bytes.saturating_sub(old_exclusive);
            self.exclusive_bytes = 0;
            pool.release(old_exclusive);
            self.trim_excess_slack();
            return Ok(());
        }
        let mut shard_ids: Vec<usize> = to_promote.keys().map(|&k| slab_shard_idx(k)).collect();
        shard_ids.sort_unstable();
        shard_ids.dedup();
        let mut guards: Vec<_> = shard_ids
            .iter()
            .map(|&s| (s, pool.slabs[s].entries.write()))
            .collect();
        let new_slab_bytes = to_promote
            .iter()
            .filter(|(key, _)| {
                let s = slab_shard_idx(**key);
                let pos = shard_ids.binary_search(&s).expect("locked shard");
                !guards[pos].1.contains_key(*key)
            })
            .fold(0usize, |sum, (_, &bytes)| sum.saturating_add(bytes));
        if new_slab_bytes > old_exclusive {
            pool.try_reserve(new_slab_bytes - old_exclusive, self.label)?;
        }
        let slabs = self
            .slabs
            .get_or_insert_with(|| Box::new(SharedSlabs::default()));
        for (key, bytes) in to_promote {
            let s = slab_shard_idx(key);
            let pos = shard_ids.binary_search(&s).expect("locked shard");
            if let Some((refs, _)) = guards[pos].1.get(&key) {
                refs.fetch_add(1, Ordering::AcqRel);
            } else {
                guards[pos].1.insert(key, (AtomicUsize::new(1), bytes));
                pool.tracked_slabs.0.fetch_add(1, Ordering::Release);
            }
            slabs.insert(key, bytes);
        }
        drop(guards);
        self.bytes = self.bytes.saturating_sub(old_exclusive);
        self.exclusive_bytes = 0;
        if old_exclusive > new_slab_bytes {
            pool.release(old_exclusive - new_slab_bytes);
        }
        self.trim_excess_slack();
        Ok(())
    }

    /// Releases private capacity and slab memberships that no longer back live state.
    /// A donated or previously uncharged byte is never reserved again by shrinking.
    pub(crate) fn shrink_to(&mut self, private: usize, mut live_slabs: SharedSlabs) {
        self.shrink(self.bytes.saturating_sub(private));
        live_slabs.retain(|key, _| self.contains_slab(key));
        self.sync_shared_slabs(live_slabs)
            .expect("shrinking a reservation cannot require growth");
    }

    pub(crate) fn clear(&mut self) {
        self.shrink_to(0, SharedSlabs::default());
        self.flush_slack();
    }

    fn same_pool(&self, other: &Self) -> bool {
        self.pool
            .as_ref()
            .zip(other.pool.as_ref())
            .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
    }

    pub fn try_grow(&mut self, additional: usize) -> exn::Result<(), ExecError> {
        if additional == 0 {
            return Ok(());
        }
        if self.pool.is_none() {
            self.bytes = self.bytes.saturating_add(additional);
            return Ok(());
        }
        if additional <= self.slack {
            self.slack -= additional;
            self.bytes = self.bytes.saturating_add(additional);
            return Ok(());
        }
        let shortfall = additional - self.slack;
        let next_bytes = self.bytes.saturating_add(additional);
        let max_q = self
            .pool
            .as_ref()
            .expect("tracked pool")
            .reservation_max_quantum();
        let is_small = max_q > 0 && additional < max_q;
        if is_small {
            self.small_grows = self.small_grows.saturating_add(1);
        }
        let q = if is_small {
            self.active_quantum(next_bytes)
        } else {
            0
        };
        let pool = self.pool.as_ref().expect("tracked pool");
        let added_slack = if q > 0 {
            if let Some(wholesale) = shortfall.checked_add(q)
                && pool.try_reserve(wholesale, self.label).is_ok()
            {
                q
            } else {
                if let Err(err) = pool.try_reserve(shortfall, self.label) {
                    self.flush_slack();
                    return Err(err);
                }
                0
            }
        } else {
            if let Err(err) = pool.try_reserve(shortfall, self.label) {
                self.flush_slack();
                return Err(err);
            }
            0
        };
        self.slack = added_slack;
        self.bytes = next_bytes;
        Ok(())
    }

    /// Moves ownership of an already-charged buffer without reopening a reservation race.
    pub(crate) fn take_charge(
        &mut self,
        donor: &mut Self,
        bytes: usize,
    ) -> exn::Result<(), ExecError> {
        debug_assert!(self.same_pool(donor) || (self.pool.is_none() && donor.pool.is_none()));
        let shared = donor.bytes.min(bytes);
        let mut remaining = bytes - shared;
        let slack_xfer = if self.pool.is_some() {
            donor.slack.min(remaining)
        } else {
            0
        };
        remaining -= slack_xfer;
        self.try_grow(remaining)?;
        donor.bytes -= shared;
        donor.exclusive_bytes = donor.exclusive_bytes.min(donor.bytes);
        donor.slack -= slack_xfer;
        donor.trim_excess_slack();
        self.bytes = self.bytes.saturating_add(shared.saturating_add(slack_xfer));
        Ok(())
    }

    pub fn shrink(&mut self, delta: usize) {
        let release = delta.min(self.bytes);
        if release == 0 {
            return;
        }
        self.bytes -= release;
        self.exclusive_bytes = self.exclusive_bytes.min(self.bytes);
        if self.pool.is_none() {
            return;
        }
        self.slack = self.slack.saturating_add(release);
        self.trim_excess_slack();
    }

    /// Adjusts the held reservation to `target_bytes`, growing or shrinking atomically.
    pub fn try_resize(&mut self, target_bytes: usize) -> exn::Result<(), ExecError> {
        if target_bytes > self.bytes {
            self.try_grow(target_bytes - self.bytes)
        } else if target_bytes < self.bytes {
            self.shrink(self.bytes - target_bytes);
            Ok(())
        } else {
            Ok(())
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Estimates total heap bytes held by a slice of [`RowVector`]s, deduplicating shared
/// underlying allocations (such as sliced batches) across the entire slice.
pub(crate) fn estimate_batches_bytes(batches: &[RowVector]) -> usize {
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
