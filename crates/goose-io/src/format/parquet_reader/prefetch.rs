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
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use asyncband::semaphore::OwnedSemaphorePermit;
use asyncband::semaphore::Semaphore;
use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::task::AbortHandle;

use crate::IoError;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::IoRequestContext;
use crate::object_store::ObjectStore;
use crate::object_store::validate_range_batch;
use crate::pread::ColumnChunkSlice;
use crate::table_source::AdaptiveFilterFeedback;

const MAX_SEMAPHORE_PERMITS: usize = 1_048_576;

/// Process-wide shared async I/O concurrency semaphore preventing concurrent scans from
/// multiplying in-flight object-store requests unboundedly.
#[cfg(feature = "test-utils")]
pub fn global_io_semaphore() -> Arc<Semaphore> {
    global_io_semaphore_in(&crate::parquet_reader::default_io())
}

pub fn global_io_semaphore_in(io: &crate::IoGlobalContext) -> Arc<Semaphore> {
    io.io_semaphore.clone()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectStoreScanMode {
    /// Baseline: each worker synchronously fetches one column chunk at a time via `get_range`.
    NaiveSerial,
    /// Cloud-native engine: decoupled async lookahead prefetcher + range coalescing + multi-stream
    /// striping.
    AsyncPrefetchCoalesced,
}

#[derive(Debug, Clone)]
pub struct ObjectStoreScanOptions {
    /// Scheduling identity for footer reads and prefetch.
    pub tenant: goose_ir::TenantTag,
    /// Maximum number of concurrent row-group prefetch tasks dispatched for this scan
    /// (also bounded by the process global I/O semaphore).
    pub io_concurrency: usize,
    /// Bounded lookahead window (maximum prefetched / in-flight row-group slots ahead of compute).
    pub prefetch_morsels: usize,
    /// Hard byte budget on prefetched / in-flight row-group buffers per scan so wide row groups
    /// cannot pin unbounded RAM.
    pub max_prefetch_bytes: usize,
    /// Range coalescing & multi-stream striping options.
    pub coalesce: CoalesceOptions,
    /// Execution mode (`NaiveSerial` vs `AsyncPrefetchCoalesced`).
    pub mode: ObjectStoreScanMode,
}

impl ObjectStoreScanOptions {
    pub const PREFETCH_MORSELS_PER_CORE: usize = 16;
    pub const MIN_PREFETCH_MORSELS: usize = 32;
    pub const MAX_PREFETCH_MORSELS: usize = 1024;
    pub const PREFETCH_BYTES_PER_CORE: u64 = 64 * 1024 * 1024;
    pub const MIN_MAX_PREFETCH_BYTES: u64 = 128 * 1024 * 1024;
    pub const MAX_MAX_PREFETCH_BYTES: u64 = 4 * 1024 * 1024 * 1024;

    /// Computes object-store scan defaults from node CPU cores and memory specs.
    ///
    /// High-latency remote object storage scales prefetch depth, concurrency, and buffer budget
    /// with core count (starting generously on large nodes so cloud S3 bandwidth is saturated and
    /// can be tuned downward), while clamping the byte budget to a safe fraction of container or
    /// host RAM (`container_limit / 8`, equivalent to `cgroup_limit / 16`, or `host_ram / 16`).
    pub fn for_node(
        cores: usize,
        memory_capacity_bytes: Option<usize>,
        container_memory_limit: Option<usize>,
    ) -> Self {
        let cores = cores.max(1);
        let io_concurrency =
            goose_vector::io_scheduler::HostIoScheduler::default_object_capacity(cores);
        let prefetch_morsels = cores
            .saturating_mul(Self::PREFETCH_MORSELS_PER_CORE)
            .clamp(Self::MIN_PREFETCH_MORSELS, Self::MAX_PREFETCH_MORSELS);
        let core_bytes = usize::try_from(
            (cores as u64)
                .saturating_mul(Self::PREFETCH_BYTES_PER_CORE)
                .clamp(Self::MIN_MAX_PREFETCH_BYTES, Self::MAX_MAX_PREFETCH_BYTES),
        )
        .unwrap_or(usize::MAX);
        let memory_cap = container_memory_limit
            .map(|limit| (limit / 8).max(1))
            .or_else(|| memory_capacity_bytes.map(|total| (total / 16).max(1)));
        let max_prefetch_bytes = memory_cap.map_or(core_bytes, |cap| core_bytes.min(cap));
        Self {
            tenant: Default::default(),
            io_concurrency,
            prefetch_morsels,
            max_prefetch_bytes,
            coalesce: CoalesceOptions::default(),
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        }
    }

    /// Computes object-store scan defaults for `host`, applying optional `GOOSE_OBJECT_*`
    /// tuning overrides from `host`'s environment while keeping container memory caps enforced.
    pub fn for_host(host: &goose_ir::GlobalContext, container_memory_limit: Option<usize>) -> Self {
        let mut opts = Self::for_node(
            host.available_parallelism(),
            host.memory_capacity_bytes(),
            container_memory_limit,
        );
        let parse_pos = |key: &str| {
            host.env_var(key)
                .and_then(|v| v.trim().parse::<usize>().ok())
                .filter(|&v| v > 0)
        };
        if let Some(conc) = parse_pos("GOOSE_OBJECT_IO_CONCURRENCY") {
            opts.io_concurrency = conc.clamp(1, MAX_SEMAPHORE_PERMITS);
        }
        if let Some(morsels) = parse_pos("GOOSE_OBJECT_PREFETCH_MORSELS") {
            opts.prefetch_morsels = morsels.clamp(1, MAX_SEMAPHORE_PERMITS);
        }
        if let Some(bytes) = parse_pos("GOOSE_OBJECT_MAX_PREFETCH_BYTES") {
            let capped = container_memory_limit.map_or(bytes, |limit| bytes.min(limit.max(1)));
            opts.max_prefetch_bytes = capped.max(1);
        }
        opts
    }

    /// Returns a copy of these scan options clamped by an explicit query/operator prefetch byte
    /// ceiling when present.
    pub fn with_prefetch_limit(&self, prefetch_limit: Option<usize>) -> Self {
        let mut opts = self.clone();
        if let Some(limit) = prefetch_limit {
            opts.max_prefetch_bytes = opts.max_prefetch_bytes.min(limit.max(1));
        }
        opts
    }

    /// Effective per-scan prefetch byte budget bounded by any tighter
    /// [`goose_vector::ContainerMemory`] query limit.
    pub fn effective_max_prefetch_bytes(
        &self,
        memory: Option<&goose_vector::ContainerMemory>,
    ) -> usize {
        let query_cap = memory
            .filter(|b| b.effective_limit() < b.limit())
            .map_or(usize::MAX, |b| (b.effective_limit() / 8).max(1));
        self.max_prefetch_bytes.min(query_cap).max(1)
    }
    pub fn default_for_host(host: &goose_ir::GlobalContext) -> Self {
        let container_limit =
            goose_vector::ContainerMemory::current_for_host(host).map(|b| b.effective_limit());
        Self::for_host(host, container_limit)
    }
}

impl Default for ObjectStoreScanOptions {
    fn default() -> Self {
        Self::default_for_host(&crate::parquet_reader::default_host())
    }
}

/// Defer indexed payloads when fewer than one in sixteen rows survive.
pub(crate) const SPARSE_ROW_FACTOR: usize = 16;

pub(crate) const SPARSE_PASS_RATE: f64 = 1.0 / SPARSE_ROW_FACTOR as f64;

/// Bounded speculative lookahead while adaptive filter feedback is still warming up so
/// `MorselPrefetchHub` never freezes hundreds of row groups at `t=0` in zero-feedback state.
const WARMUP_LOOKAHEAD: usize = 8;

/// Surviving page byte ranges and row spans for a `PageIndex`-pruned column prefetched
/// asynchronously inside [`MorselPrefetchHub`].
#[derive(Debug, Clone)]
pub struct SparsePrefetchColumn {
    pub ranges: Vec<ByteRange>,
    pub rows: Vec<std::ops::Range<usize>>,
}

/// Prefetch plan for one unique `(file, row_group)` unit shared by 1 or more sub-RG morsels.
///
/// Planning estimates selectivity from static statistics. Columns it withholds are kept in
/// separate lists and join the coalesced request once observed filter feedback indicates
/// they will be read anyway.
#[derive(Debug, Clone, Default)]
pub struct RgPrefetchPlan {
    pub file_key: String,
    pub file_len: u64,
    /// Deduplicated `(col_idx, byte_start, byte_len)` column chunks to prefetch in one coalesced
    /// batch. When a slot also carries a `SparsePrefetchColumn` entry in the hub, `byte_len` is
    /// the sum of that column's sparse page lengths.
    pub cols: Vec<(usize, u64, usize)>,
    /// Number of `ParquetMorsel`s referencing this RG slot.
    pub morsel_count: usize,
    /// Filter and payload chunks withheld because static estimates expect no surviving row.
    /// They are fetched once observed pass rates predict at least one surviving row.
    pub deferred_cols: Vec<(usize, u64, usize)>,
    /// Indexed payloads that benefit from late reads even when some rows survive.
    pub sparse_deferred_cols: Vec<(usize, u64, usize)>,
    /// Filter chunks whose dictionary is probed with a separate read. Each is fetched once
    /// `filter_feedback` reports that its dictionary probes stopped rejecting morsels.
    pub dict_first_cols: Vec<(usize, u64, usize)>,
    /// `(col_idx, static_selectivity)` of each filter stage in the row group.
    pub stage_static_sels: Vec<(usize, f64)>,
    pub rg_rows: usize,
    /// Scan feedback that decides whether withheld chunks are fetched.
    pub filter_feedback: Option<Arc<AdaptiveFilterFeedback>>,
}

impl RgPrefetchPlan {
    fn may_fetch(&self) -> bool {
        !(self.cols.is_empty()
            && self.deferred_cols.is_empty()
            && self.sparse_deferred_cols.is_empty()
            && self.dict_first_cols.is_empty())
    }

    fn full_bytes(&self) -> usize {
        let mut seen = Vec::with_capacity(
            self.cols.len()
                + self.deferred_cols.len()
                + self.sparse_deferred_cols.len()
                + self.dict_first_cols.len(),
        );
        let mut sum = 0usize;
        for &(col, _, len) in self
            .cols
            .iter()
            .chain(&self.deferred_cols)
            .chain(&self.sparse_deferred_cols)
            .chain(&self.dict_first_cols)
        {
            if !seen.contains(&col) {
                seen.push(col);
                sum = sum.saturating_add(len);
            }
        }
        sum
    }

    fn has_promotable_cols(&self) -> bool {
        self.filter_feedback.is_some()
            && (!self.deferred_cols.is_empty()
                || !self.sparse_deferred_cols.is_empty()
                || !self.dict_first_cols.is_empty())
    }

    /// Observed `(pass_rate, expect_surviving)` once feedback has warmed up.
    ///
    /// Prefers the end-to-end atomic morsel survival rate so a selective upstream filter stage
    /// (e.g. a runtime filter) never starves downstream stages below `REORDER_WARMUP_ROWS` and
    /// traps the product at pessimistic static priors. Falls back to the per-stage observed
    /// product when only stage-level samples have been recorded.
    fn observed_survival(&self, fb: &AdaptiveFilterFeedback) -> Option<(f64, bool)> {
        let sel = if let Some(rate) = fb.observed_morsel_pass_rate() {
            rate
        } else {
            let mut observed = false;
            let prod = self
                .stage_static_sels
                .iter()
                .map(|&(col, est)| {
                    let rate = fb.observed_pass_rate(col);
                    observed |= rate.is_some();
                    rate.unwrap_or(est)
                })
                .product::<f64>();
            if !observed {
                return None;
            }
            prod
        };
        let sel = if sel.is_nan() {
            0.0
        } else {
            sel.clamp(0.0, 1.0)
        };
        let expect_surviving = sel * self.rg_rows as f64 >= 1.0;
        Some((sel, expect_surviving))
    }

    fn is_feedback_warmed_up(&self) -> bool {
        let Some(fb) = self.filter_feedback.as_deref() else {
            return true;
        };
        if !self.deferred_cols.is_empty() || !self.sparse_deferred_cols.is_empty() {
            let Some((sel, expect_surviving)) = self.observed_survival(fb) else {
                return false;
            };
            if !self.sparse_deferred_cols.is_empty()
                && expect_surviving
                && sel < SPARSE_PASS_RATE
                && fb.morsels_completed() < WARMUP_LOOKAHEAD as u64
                && fb.morsels_with_survivors() < AdaptiveFilterFeedback::SPARSE_BAILOUT_PROBES
                && self
                    .sparse_deferred_cols
                    .iter()
                    .any(|&(col, ..)| !fb.has_sparse_probe_verdict(col))
            {
                return false;
            }
        }
        self.dict_first_cols.is_empty()
            || fb.morsels_completed() >= u64::from(AdaptiveFilterFeedback::DICT_BAILOUT_PROBES)
            || self
                .dict_first_cols
                .iter()
                .all(|&(col, ..)| fb.should_skip_dict_first(col))
    }

    /// Column chunks to fetch when the slot starts, given the feedback observed so far.
    fn resolve_columns(&self) -> Vec<(usize, u64, usize)> {
        let mut cols = self.cols.clone();
        let Some(fb) = self.filter_feedback.as_deref() else {
            return cols;
        };
        let mut include = |chunk: &(usize, u64, usize)| {
            if !cols.iter().any(|&(col, ..)| col == chunk.0) {
                cols.push(*chunk);
            }
        };
        self.dict_first_cols
            .iter()
            .filter(|&&(col, ..)| fb.should_skip_dict_first(col))
            .for_each(&mut include);
        if (!self.deferred_cols.is_empty() || !self.sparse_deferred_cols.is_empty())
            && let Some((sel, expect_surviving)) = self.observed_survival(fb)
        {
            if expect_surviving {
                self.deferred_cols.iter().for_each(&mut include);
            }
            if sel >= SPARSE_PASS_RATE {
                self.sparse_deferred_cols.iter().for_each(&mut include);
            } else if expect_surviving {
                self.sparse_deferred_cols
                    .iter()
                    .filter(|&&(col, ..)| fb.should_skip_sparse_defer(col))
                    .for_each(&mut include);
            }
        }
        cols
    }
}

fn total_bytes(cols: &[(usize, u64, usize)]) -> usize {
    cols.iter()
        .fold(0usize, |acc, &(_, _, len)| acc.saturating_add(len))
}

type Chunks = HashMap<usize, ColumnChunkSlice>;

struct PrefetchResidentGuard {
    budget: goose_vector::ScanByteBudget,
    bytes: u64,
}

impl PrefetchResidentGuard {
    fn new(budget: goose_vector::ScanByteBudget, bytes: u64) -> Self {
        budget.add_prefetch_bytes(bytes);
        Self { budget, bytes }
    }
}

impl Drop for PrefetchResidentGuard {
    fn drop(&mut self) {
        self.budget.sub_prefetch_bytes(self.bytes);
    }
}

struct PrefetchedBytes {
    data: bytes::Bytes,
    _charge: Option<Arc<crate::local_io::IoMemoryCharge>>,
    _resident: Option<Arc<PrefetchResidentGuard>>,
}

impl AsRef<[u8]> for PrefetchedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

struct SlotPermits {
    _window: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

enum SlotState {
    Pending,
    InFlight {
        abort: AbortHandle,
    },
    Complete {
        result: Result<Arc<Chunks>, IoError>,
        _permits: Option<SlotPermits>,
    },
    Released,
}

pub(crate) struct RgSlot {
    state: Mutex<SlotState>,
    cvar: Condvar,
    remaining_morsels: AtomicUsize,
}

impl RgSlot {
    fn new(morsel_count: usize) -> Self {
        Self {
            state: Mutex::new(SlotState::Pending),
            cvar: Condvar::new(),
            remaining_morsels: AtomicUsize::new(morsel_count),
        }
    }

    fn retire(&self) {
        let previous = {
            let mut guard = self.state.lock();
            let previous = std::mem::replace(&mut *guard, SlotState::Released);
            self.cvar.notify_all();
            previous
        };
        if let SlotState::InFlight { abort, .. } = &previous {
            abort.abort();
        }
        drop(previous);
    }
}

pub(crate) mod test_internal {
    pub struct MorselPrefetchHubInner {
        pub(crate) request: std::sync::Arc<crate::object_store::IoRequestContext>,
        pub(crate) memory: Option<goose_vector::ContainerMemory>,
        pub(crate) io: std::sync::Arc<crate::IoGlobalContext>,
        pub(crate) store: std::sync::Arc<dyn crate::object_store::ObjectStore>,
        pub(crate) opts: crate::parquet_reader::prefetch::ObjectStoreScanOptions,
        pub plans: Vec<crate::parquet_reader::prefetch::RgPrefetchPlan>,
        pub(crate) sparse_pages: std::collections::HashMap<
            usize,
            std::collections::HashMap<usize, crate::parquet_reader::prefetch::SparsePrefetchColumn>,
        >,
        pub planned_bytes: std::sync::atomic::AtomicU64,
        pub full_planned_bytes: std::sync::atomic::AtomicU64,
        pub(crate) slots: Vec<crate::parquet_reader::prefetch::RgSlot>,
        pub(crate) cancelled: std::sync::atomic::AtomicBool,
        pub speculative_stopped: std::sync::atomic::AtomicBool,
        pub window_sem: std::sync::Arc<asyncband::semaphore::Semaphore>,
        pub(crate) held_window_permits: std::sync::atomic::AtomicUsize,
        pub(crate) byte_sem: std::sync::Arc<asyncband::semaphore::Semaphore>,
        pub(crate) demand_bypass: std::sync::Arc<asyncband::semaphore::Semaphore>,
        pub(crate) byte_unit: usize,
        pub(crate) byte_cap: usize,
        pub io_sem: std::sync::Arc<asyncband::semaphore::Semaphore>,
        pub(crate) global_io_sem: std::sync::Arc<asyncband::semaphore::Semaphore>,
        /// Position in the speculative order of the next slot to read ahead.
        pub next_speculative_slot: parking_lot::Mutex<usize>,
        pub speculative_plan: std::sync::OnceLock<SpeculativePlan>,
        pub(crate) wake_signal: std::sync::Arc<crate::io_channel::AsyncIoSignal>,
        pub(crate) in_flight_fetches: (parking_lot::Mutex<usize>, parking_lot::Condvar),
        pub driver_handle: std::sync::OnceLock<tokio::task::JoinHandle<()>>,
    }

    /// The order in which read-ahead visits slots, and per-slot checks that skip a slot whose
    /// rows a consumer has already ruled out, such as a row group dominated by a TopN cutoff.
    /// Read-ahead visits the planned slots first, then every other slot in planning order. The
    /// plan holds only the slots a consumer listed, however large the hub.
    pub struct SpeculativePlan {
        pub order: Vec<usize>,
        pub planned: std::collections::HashSet<usize>,
        pub skip: std::collections::HashMap<usize, goose_vector::SplitSkipCheck>,
    }
}
pub(crate) use test_internal::MorselPrefetchHubInner;
pub(crate) use test_internal::SpeculativePlan;

struct FetchGuard {
    pub(crate) inner: Arc<MorselPrefetchHubInner>,
    slot: usize,
    permits: Option<SlotPermits>,
    finished: bool,
}

impl Drop for FetchGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.inner.finish_slot(
                self.slot,
                Err(exn::Exn::new(IoError::data_corruption(
                    "Parquet prefetch cancelled or panicked",
                ))),
                None,
            );
        }
        let (lock, cvar) = &self.inner.in_flight_fetches;
        let mut active = lock.lock();
        *active = active.saturating_sub(1);
        if *active == 0 {
            cvar.notify_all();
        }
    }
}

impl MorselPrefetchHubInner {
    fn byte_permits_for(&self, cols: &[(usize, u64, usize)]) -> usize {
        total_bytes(cols)
            .div_ceil(self.byte_unit)
            .clamp(1, self.byte_cap)
    }

    fn is_armed(&self) -> bool {
        self.driver_handle.get().is_some()
    }

    /// The slot read ahead at `position`: planning order unless a plan puts its slots
    /// first.
    pub fn speculative_slot(&self, position: usize) -> Option<usize> {
        let position = match self.speculative_plan.get() {
            Some(plan) if position < plan.order.len() => return Some(plan.order[position]),
            Some(plan) => position - plan.order.len(),
            None => position,
        };
        (position < self.slots.len()).then_some(position)
    }

    /// Whether read-ahead should pass over `slot_id` at `position`: no morsel remains, the
    /// plan already visited it, or its consumer has ruled out every row of it.
    pub fn skips_speculatively(&self, position: usize, slot_id: usize) -> bool {
        if self.slots[slot_id]
            .remaining_morsels
            .load(Ordering::Acquire)
            == 0
        {
            return true;
        }
        let Some(plan) = self.speculative_plan.get() else {
            return false;
        };
        (position >= plan.order.len() && plan.planned.contains(&slot_id))
            || plan.skip.get(&slot_id).is_some_and(|check| check())
    }

    fn is_speculative_halted(&self) -> bool {
        self.cancelled.load(Ordering::Acquire) || self.speculative_stopped.load(Ordering::Acquire)
    }

    fn maybe_release_warmup_permits(&self, slot_id: usize) {
        if self.held_window_permits.load(Ordering::Acquire) > 0
            && self
                .plans
                .get(slot_id)
                .is_some_and(|p| p.has_promotable_cols() && p.is_feedback_warmed_up())
        {
            let extra = self.held_window_permits.swap(0, Ordering::AcqRel);
            if extra > 0 {
                self.window_sem.release(extra);
            }
        }
    }

    fn commit_speculative_slot(
        self: &Arc<Self>,
        next_guard: &mut usize,
        slot_id: usize,
        window: OwnedSemaphorePermit,
        bytes: OwnedSemaphorePermit,
        io_permit: OwnedSemaphorePermit,
        cols: Vec<(usize, u64, usize)>,
    ) {
        // A cutoff may have tightened while the permits were taken.
        if self.skips_speculatively(*next_guard, slot_id) {
            drop((io_permit, bytes, window));
            *next_guard += 1;
            return;
        }
        let mut state = self.slots[slot_id].state.lock();
        self.start_slot(
            slot_id,
            &mut state,
            Some(SlotPermits {
                _window: window,
                _bytes: bytes,
            }),
            Some(io_permit),
            cols,
        );
        *next_guard += 1;
    }

    pub fn pump_ready_window(self: &Arc<Self>) {
        let Some(mut next_guard) = self.next_speculative_slot.try_lock() else {
            return;
        };
        while let Some(slot_id) = self.speculative_slot(*next_guard) {
            if self.is_speculative_halted() {
                break;
            }
            if self.skips_speculatively(*next_guard, slot_id) {
                *next_guard += 1;
                continue;
            }
            self.maybe_release_warmup_permits(slot_id);
            let Some(window) = Arc::clone(&self.window_sem).try_acquire_owned(1) else {
                break;
            };
            let Some(io_permit) = Arc::clone(&self.io_sem).try_acquire_owned(1) else {
                drop(window);
                break;
            };
            let cols = self.plans[slot_id].resolve_columns();
            let byte_permits = self.byte_permits_for(&cols);
            let Some(bytes) = Arc::clone(&self.byte_sem).try_acquire_owned(byte_permits) else {
                drop((io_permit, window));
                break;
            };
            self.commit_speculative_slot(&mut next_guard, slot_id, window, bytes, io_permit, cols);
        }
    }

    fn stop_speculative(&self) {
        if !self.speculative_stopped.swap(true, Ordering::AcqRel)
            && let Some(h) = self.driver_handle.get()
        {
            h.abort();
        }
    }

    /// Starts fetching `cols`, the slot's columns resolved before its byte permits were
    /// sized, so the permits and the memory charge cover the same bytes.
    fn start_slot(
        self: &Arc<Self>,
        slot_id: usize,
        state: &mut SlotState,
        permits: Option<SlotPermits>,
        io_permit: Option<OwnedSemaphorePermit>,
        cols: Vec<(usize, u64, usize)>,
    ) {
        if !matches!(state, SlotState::Pending)
            || self.cancelled.load(Ordering::Acquire)
            || (permits.is_some() && self.speculative_stopped.load(Ordering::Acquire))
        {
            return;
        }
        if cols.len() > self.plans[slot_id].cols.len() {
            let full = self.full_planned_bytes.load(Ordering::Acquire);
            if full > 0 {
                self.planned_bytes.fetch_max(full, Ordering::AcqRel);
            }
        }

        let mut charge = None;
        if let Some(budget) = &self.memory {
            let mut memory = crate::local_io::IoMemoryCharge::new(Some(budget.clone()));
            if let Err(error) = memory.grow_to(total_bytes(&cols), "Parquet column prefetch") {
                // Skip speculative work under pressure. Demand can retry once earlier
                // slots retire and only then report a genuine reservation failure.
                if permits.is_none() {
                    *state = SlotState::Complete {
                        result: Err((*error).clone()),
                        _permits: None,
                    };
                    self.slots[slot_id].cvar.notify_all();
                    self.wake_signal.notify();
                }
                return;
            }
            charge = Some(Arc::new(memory));
        }
        let is_demand = permits.is_none();
        // Construct before spawning so cancellation before the first poll is also covered.
        // Hold window and byte permits inside the task guard so an aborted slot only
        // returns its lookahead permits once its in-flight task actually unwinds.
        {
            let mut active = self.in_flight_fetches.0.lock();
            *active += 1;
        }
        let safety = FetchGuard {
            inner: Arc::clone(self),
            slot: slot_id,
            permits,
            finished: false,
        };
        let task = self.request.clone().spawn_io(async move {
            let mut safety = safety;
            let result = crate::object_store::query_read(
                &safety.inner.request.budget,
                safety.inner.request.deadline,
                safety
                    .inner
                    .fetch_with_permit(slot_id, &cols, charge, is_demand, io_permit),
            )
            .await;
            let permits = safety.permits.take();
            safety.inner.finish_slot(slot_id, result, permits);
            safety.finished = true;
        });
        *state = SlotState::InFlight {
            abort: task.abort_handle(),
        };
    }

    fn finish_slot(
        &self,
        slot_id: usize,
        result: exn::Result<Chunks, IoError>,
        permits: Option<SlotPermits>,
    ) {
        let slot = &self.slots[slot_id];
        let notified = {
            let mut state = slot.state.lock();
            if matches!(*state, SlotState::InFlight { .. }) {
                *state = SlotState::Complete {
                    result: result.map(Arc::new).map_err(|e| (*e).clone()),
                    _permits: permits,
                };
                slot.cvar.notify_all();
                true
            } else {
                false
            }
        };
        if notified {
            self.wake_signal.notify();
        }
    }

    async fn scheduled_read<T>(
        &self,
        bytes: u64,
        read: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        // An explicitly supplied scan-group limit supplements the host limit.
        let _group = if Arc::ptr_eq(&self.global_io_sem, &self.io.io_semaphore) {
            None
        } else {
            Some(self.global_io_sem.acquire(1).await)
        };
        IoRequestContext::run_for_tenant(
            self.request.tenant(),
            self.io.read(self.store.as_ref(), bytes, read),
        )
        .await
    }

    #[cfg(feature = "test-utils")]
    pub async fn fetch(
        &self,
        slot_id: usize,
        cols: &[(usize, u64, usize)],
        charge: Option<Arc<crate::local_io::IoMemoryCharge>>,
        is_demand: bool,
    ) -> exn::Result<Chunks, IoError> {
        self.fetch_with_permit(slot_id, cols, charge, is_demand, None)
            .await
    }

    async fn fetch_with_permit(
        &self,
        slot_id: usize,
        cols: &[(usize, u64, usize)],
        charge: Option<Arc<crate::local_io::IoMemoryCharge>>,
        is_demand: bool,
        io_permit: Option<OwnedSemaphorePermit>,
    ) -> exn::Result<Chunks, IoError> {
        let plan = &self.plans[slot_id];
        if cols.is_empty() {
            return Ok(HashMap::new());
        }
        // Bound demand reads by the same prefetch byte budget as speculative lookahead,
        // while keeping a 1-slot bypass permit so a demand read can never deadlock behind
        // unconsumed speculative buffers.
        let _demand_byte_permit = if is_demand {
            let byte_permits = self.byte_permits_for(cols);
            match Arc::clone(&self.byte_sem).try_acquire_owned(byte_permits) {
                Some(permit) => Some(permit),
                None => Some(Arc::clone(&self.demand_bypass).acquire_owned(1).await),
            }
        } else {
            None
        };
        // Demand reads use the same per-scan & global I/O caps without waiting for the lookahead
        // window. Speculative slots already hold their `io_permit` acquired before resolving
        // columns and drop it as soon as this fetch completes.
        let _scan_permit = match io_permit {
            Some(permit) => permit,
            None => Arc::clone(&self.io_sem).acquire_owned(1).await,
        };
        let slot_sparse = self.sparse_pages.get(&slot_id);
        let mut ranges = Vec::with_capacity(cols.len());
        let mut entries = Vec::with_capacity(cols.len());
        for &(col, start, len) in cols {
            if let Some(sparse) = slot_sparse.and_then(|m| m.get(&col)) {
                ranges.extend_from_slice(&sparse.ranges);
                entries.push((col, start, Some(sparse)));
            } else {
                ranges.push(ByteRange::new(start, len));
                entries.push((col, start, None));
            }
        }
        if ranges
            .iter()
            .any(|range| range.end().is_none_or(|end| end > plan.file_len))
        {
            return Err(exn::Exn::new(IoError::transport(
                "Prefetch column chunk exceeds the object size",
            )));
        }
        if self.cancelled.load(Ordering::Acquire) {
            return Err(exn::Exn::new(IoError::new(
                goose_ir::ErrorCode::Cancelled,
                "Parquet prefetch cancelled",
            )));
        }
        let buffers = self
            .scheduled_read(
                total_bytes(cols) as u64,
                self.store.get_prefetch_ranges(
                    &plan.file_key,
                    &ranges,
                    self.opts.coalesce,
                    self.planned_bytes.load(Ordering::Acquire),
                ),
            )
            .await?;
        validate_range_batch(&ranges, &buffers)?;
        let resident_bytes: u64 = buffers.iter().map(|b| b.len() as u64).sum();
        let resident = (resident_bytes != 0 && self.request.budget.is_tracked()).then(|| {
            Arc::new(PrefetchResidentGuard::new(
                self.request.budget.clone(),
                resident_bytes,
            ))
        });
        let wrap = |bytes: bytes::Bytes| {
            if charge.is_some() || resident.is_some() {
                bytes::Bytes::from_owner(PrefetchedBytes {
                    data: bytes,
                    _charge: charge.clone(),
                    _resident: resident.clone(),
                })
            } else {
                bytes
            }
        };
        let mut buffers = buffers.into_iter();
        let mut chunks = HashMap::with_capacity(entries.len());
        for (col, start, sparse) in entries {
            let slice = match sparse {
                Some(sparse) => {
                    let page_bufs: Vec<bytes::Bytes> =
                        buffers.by_ref().take(sparse.ranges.len()).collect();
                    let data = wrap(crate::parquet_reader::morsel::join_page_bytes(page_bufs)?);
                    ColumnChunkSlice::from_bytes(data, 0, plan.file_len)
                        .with_indexed_rows(sparse.rows.clone())
                }
                None => {
                    let bytes = wrap(buffers.next().expect("validated range batch"));
                    ColumnChunkSlice::from_bytes(bytes, start, plan.file_len)
                }
            };
            chunks.insert(col, slice);
        }
        Ok(chunks)
    }

    fn try_slot_locked(
        self: &Arc<Self>,
        slot_id: usize,
        state: &mut SlotState,
    ) -> exn::Result<Option<Option<Arc<Chunks>>>, IoError> {
        self.maybe_release_warmup_permits(slot_id);
        if matches!(*state, SlotState::Pending) {
            let cols = self.plans[slot_id].resolve_columns();
            self.start_slot(slot_id, state, None, None, cols);
        }
        match &*state {
            SlotState::Complete { result, .. } => result
                .clone()
                .map(|chunks| Some(Some(chunks)))
                .map_err(exn::Exn::new),
            SlotState::Pending | SlotState::Released => Ok(Some(None)),
            SlotState::InFlight { .. } => Ok(None),
        }
    }

    fn get_slot_blocking(
        self: &Arc<Self>,
        slot_id: usize,
    ) -> exn::Result<Option<Arc<Chunks>>, IoError> {
        let slot = self
            .slots
            .get(slot_id)
            .ok_or_else(|| IoError::transport(format!("Unknown prefetch slot {slot_id}")))?;
        let mut state = slot.state.lock();
        loop {
            if let Some(out) = self.try_slot_locked(slot_id, &mut state)? {
                return Ok(out);
            }
            match self
                .request
                .deadline
                .remaining_ms_for_host(&self.request.host)
            {
                Some(0) => exn::bail!(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Prefetch deadline expired"
                )),
                Some(ms) => {
                    slot.cvar
                        .wait_for(&mut state, std::time::Duration::from_millis(ms));
                }
                None => slot.cvar.wait(&mut state),
            }
        }
    }

    fn release_slot(&self, slot_id: usize) {
        self.maybe_release_warmup_permits(slot_id);
        let Some(slot) = self.slots.get(slot_id) else {
            return;
        };
        let mut remaining = slot.remaining_morsels.load(Ordering::Acquire);
        while remaining != 0 {
            match slot.remaining_morsels.compare_exchange_weak(
                remaining,
                remaining - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(1) => {
                    slot.retire();
                    return;
                }
                Ok(_) => return,
                Err(actual) => remaining = actual,
            }
        }
    }
}

/// Decoupled async lookahead prefetcher hub for a single Parquet scan.
/// Dropping the last `Arc<MorselPrefetchHub>` immediately cancels the background tokio
/// driver and aborts all in-flight prefetch futures (e.g. on `LIMIT` early termination).
pub struct MorselPrefetchHub {
    pub(crate) inner: Arc<MorselPrefetchHubInner>,
}

impl fmt::Debug for MorselPrefetchHub {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MorselPrefetchHub")
            .field("num_slots", &self.inner.slots.len())
            .field("io_concurrency", &self.inner.opts.io_concurrency)
            .field("prefetch_morsels", &self.inner.opts.prefetch_morsels)
            .field("max_prefetch_bytes", &self.inner.opts.max_prefetch_bytes)
            .finish()
    }
}

impl MorselPrefetchHub {
    #[cfg(feature = "test-utils")]
    pub fn start(
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
    ) -> Arc<Self> {
        let hub = Self::new_deferred(store, opts, plans);
        hub.arm();
        hub
    }

    pub fn new_deferred(
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
    ) -> Arc<Self> {
        Self::new_deferred_with_sparse(store, opts, plans, HashMap::new())
    }

    pub(crate) fn new_deferred_with_sparse(
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
        sparse_pages: HashMap<usize, HashMap<usize, SparsePrefetchColumn>>,
    ) -> Arc<Self> {
        let host = crate::parquet_reader::default_host();
        let io = crate::IoGlobalContext::of(&host);
        Self::new_deferred_with_sparse_in(&host, io, store, opts, plans, sparse_pages)
    }

    pub(crate) fn new_deferred_with_sparse_in(
        host: &goose_ir::GlobalContext,
        io: Arc<crate::IoGlobalContext>,
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
        sparse_pages: HashMap<usize, HashMap<usize, SparsePrefetchColumn>>,
    ) -> Arc<Self> {
        let global_io_sem = global_io_semaphore_in(&io);
        Self::with_global_io_sem_and_sparse_in(
            host,
            io,
            store,
            opts,
            plans,
            sparse_pages,
            global_io_sem,
        )
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn with_global_io_sem(
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
        global_io_sem: Arc<Semaphore>,
    ) -> Arc<Self> {
        let host = crate::parquet_reader::default_host();
        let io = crate::IoGlobalContext::of(&host);
        Self::with_global_io_sem_and_sparse_in(
            &host,
            io,
            store,
            opts,
            plans,
            HashMap::new(),
            global_io_sem,
        )
    }

    fn with_global_io_sem_and_sparse_in(
        host: &goose_ir::GlobalContext,
        io: Arc<crate::IoGlobalContext>,
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
        sparse_pages: HashMap<usize, HashMap<usize, SparsePrefetchColumn>>,
        global_io_sem: Arc<Semaphore>,
    ) -> Arc<Self> {
        let slots: Vec<RgSlot> = plans.iter().map(|p| RgSlot::new(p.morsel_count)).collect();
        let window_cap = opts.prefetch_morsels.clamp(1, MAX_SEMAPHORE_PERMITS);
        let io_cap = opts.io_concurrency.clamp(1, MAX_SEMAPHORE_PERMITS);
        let memory = goose_vector::ContainerMemory::current_for_host(host);
        let mut opts = opts;
        opts.max_prefetch_bytes = opts.effective_max_prefetch_bytes(memory.as_ref());
        let max_bytes = opts.max_prefetch_bytes;
        let byte_unit = max_bytes.div_ceil(MAX_SEMAPHORE_PERMITS).max(1);
        let byte_cap = max_bytes
            .div_ceil(byte_unit)
            .clamp(1, MAX_SEMAPHORE_PERMITS);
        let needs_warmup_pacing = plans
            .iter()
            .any(|p| p.has_promotable_cols() && !p.is_feedback_warmed_up());
        let initial_window = if needs_warmup_pacing {
            window_cap.min(io_cap).clamp(1, WARMUP_LOOKAHEAD)
        } else {
            window_cap
        };
        let held_window_permits = window_cap.saturating_sub(initial_window);

        let inner = Arc::new(MorselPrefetchHubInner {
            request: Arc::new(IoRequestContext::capture().with_tenant(opts.tenant.clone())),
            memory,
            io,
            store,
            opts,
            planned_bytes: AtomicU64::new(0),
            full_planned_bytes: AtomicU64::new(0),
            plans,
            sparse_pages,
            slots,
            cancelled: AtomicBool::new(false),
            speculative_stopped: AtomicBool::new(false),
            window_sem: Arc::new(Semaphore::new(initial_window)),
            held_window_permits: AtomicUsize::new(held_window_permits),
            byte_sem: Arc::new(Semaphore::new(byte_cap)),
            demand_bypass: Arc::new(Semaphore::new(1)),
            byte_unit,
            byte_cap,
            io_sem: Arc::new(Semaphore::new(io_cap)),
            global_io_sem,
            next_speculative_slot: Mutex::new(0),
            speculative_plan: OnceLock::new(),
            wake_signal: Arc::new(crate::io_channel::AsyncIoSignal::default()),
            in_flight_fetches: (Mutex::new(0), Condvar::new()),
            driver_handle: OnceLock::new(),
        });
        Arc::new(Self { inner })
    }

    /// Orders read-ahead by `order`, which lists slot ids best first, and skips a slot
    /// while its check in `skip` holds. Slots missing from `order` follow in planning
    /// order. Only the first plan, set before the hub is armed, applies. The plan's size
    /// follows `order`, not the hub's.
    pub(crate) fn plan_speculation(
        &self,
        order: Vec<usize>,
        skip: HashMap<usize, goose_vector::SplitSkipCheck>,
    ) {
        if self.inner.is_armed() {
            return;
        }
        let slots = self.inner.slots.len();
        let mut planned = HashSet::with_capacity(order.len());
        let mut ordered = Vec::with_capacity(order.len());
        for slot in order {
            if slot < slots && planned.insert(slot) {
                ordered.push(slot);
            }
        }
        let _ = self.inner.speculative_plan.set(SpeculativePlan {
            order: ordered,
            planned,
            skip,
        });
    }

    pub fn arm(&self) {
        self.inner.driver_handle.get_or_init(|| {
            let inner = &self.inner;
            let (planned_bytes, full_planned_bytes) = inner
                .plans
                .iter()
                .zip(&inner.slots)
                .filter(|(_, slot)| slot.remaining_morsels.load(Ordering::Acquire) != 0)
                .fold((0u64, 0u64), |(base, full), (plan, _)| {
                    (
                        base.saturating_add(total_bytes(&plan.cols) as u64),
                        full.saturating_add(plan.full_bytes() as u64),
                    )
                });
            inner.planned_bytes.store(planned_bytes, Ordering::Release);
            inner
                .full_planned_bytes
                .store(full_planned_bytes, Ordering::Release);
            if inner.held_window_permits.load(Ordering::Acquire) > 0
                && !inner.plans.iter().zip(&inner.slots).any(|(plan, slot)| {
                    slot.remaining_morsels.load(Ordering::Acquire) != 0
                        && plan.has_promotable_cols()
                        && !plan.is_feedback_warmed_up()
                })
            {
                let extra = inner.held_window_permits.swap(0, Ordering::AcqRel);
                if extra > 0 {
                    inner.window_sem.release(extra);
                }
            }
            inner.pump_ready_window();
            let driver_inner = Arc::clone(inner);
            inner.request.clone().spawn_io(async move {
                loop {
                    driver_inner.pump_ready_window();
                    let position = *driver_inner.next_speculative_slot.lock();
                    let Some(slot_id) = driver_inner.speculative_slot(position) else {
                        break;
                    };
                    if driver_inner.is_speculative_halted() {
                        break;
                    }
                    if driver_inner.skips_speculatively(position, slot_id) {
                        let mut g = driver_inner.next_speculative_slot.lock();
                        if *g == position {
                            *g += 1;
                        }
                        continue;
                    }
                    let window = Arc::clone(&driver_inner.window_sem).acquire_owned(1).await;
                    let mut io_permit = Arc::clone(&driver_inner.io_sem).acquire_owned(1).await;
                    if driver_inner.is_speculative_halted() {
                        break;
                    }
                    // Resolve once an I/O dispatch slot is free so columns reflect the latest
                    // adaptive filter feedback rather than stale t=0 estimates.
                    let mut cols = driver_inner.plans[slot_id].resolve_columns();
                    let mut byte_permits = driver_inner.byte_permits_for(&cols);
                    let bytes = match Arc::clone(&driver_inner.byte_sem)
                        .try_acquire_owned(byte_permits)
                    {
                        Some(bytes) => bytes,
                        None => {
                            // Never hold `io_sem` while awaiting `byte_sem`, or demand reads
                            // behind `demand_bypass` could stall behind a blocked speculative
                            // slot.
                            drop(io_permit);
                            let mut bytes = Arc::clone(&driver_inner.byte_sem)
                                .acquire_owned(byte_permits)
                                .await;
                            loop {
                                io_permit = Arc::clone(&driver_inner.io_sem).acquire_owned(1).await;
                                if driver_inner.is_speculative_halted() {
                                    break;
                                }
                                let fresh_cols = driver_inner.plans[slot_id].resolve_columns();
                                let fresh_permits = driver_inner.byte_permits_for(&fresh_cols);
                                if fresh_permits <= byte_permits {
                                    cols = fresh_cols;
                                    break;
                                }
                                // Columns promoted while awaiting `byte_sem`; drop `io_sem`
                                // before acquiring the expanded byte budget.
                                drop(io_permit);
                                drop(bytes);
                                cols = fresh_cols;
                                byte_permits = fresh_permits;
                                bytes = Arc::clone(&driver_inner.byte_sem)
                                    .acquire_owned(byte_permits)
                                    .await;
                            }
                            bytes
                        }
                    };
                    if driver_inner.is_speculative_halted() {
                        break;
                    }
                    let mut g = driver_inner.next_speculative_slot.lock();
                    if *g != position {
                        drop((g, io_permit, bytes, window));
                        continue;
                    }
                    driver_inner
                        .commit_speculative_slot(&mut g, slot_id, window, bytes, io_permit, cols);
                }
            })
        });
    }

    pub fn new_ticket(self: &Arc<Self>, slot_id: usize) -> Arc<PrefetchMorselTicket> {
        Arc::new(PrefetchMorselTicket {
            hub: Arc::clone(self),
            slot_id,
            touched: AtomicBool::new(false),
            released: AtomicBool::new(false),
        })
    }

    pub fn get_slot_chunks(
        &self,
        slot_id: usize,
    ) -> exn::Result<Arc<HashMap<usize, ColumnChunkSlice>>, IoError> {
        self.arm();
        self.inner.get_slot_blocking(slot_id)?.ok_or_else(|| {
            exn::Exn::new(IoError::transport(format!(
                "Prefetch slot {slot_id} was released"
            )))
        })
    }

    pub fn release_slot(&self, slot_id: usize) {
        self.inner.release_slot(slot_id);
    }
}

impl Drop for MorselPrefetchHub {
    fn drop(&mut self) {
        self.inner.cancelled.store(true, Ordering::Release);
        self.inner.stop_speculative();
        for slot in &self.inner.slots {
            slot.retire();
        }
        self.inner.wake_signal.notify();
        // Wait for any already-dispatched prefetch tasks (whose `AbortHandle::abort()` was just
        // issued above) to unwind their `FetchGuard` before returning to synchronous callers.
        // Because every slot lock has been cycled under `cancelled = true`, no new task can start,
        // so synchronous callers (e.g. offline sampling followed by zero-I/O planning) observe
        // strictly zero post-drop background reads.
        if tokio::runtime::Handle::try_current().is_err() {
            let (lock, cvar) = &self.inner.in_flight_fetches;
            let mut active = lock.lock();
            while *active > 0 {
                cvar.wait(&mut active);
            }
        }
    }
}

/// Per-morsel RAII ticket tying a `ParquetMorsel` to its `MorselPrefetchHub` RG slot.
/// Guarantees slot memory & backpressure permits are released whether the morsel is read
/// normally, fails partway, or is dropped unread (e.g. `LIMIT` early exit or shard filtering).
pub struct PrefetchMorselTicket {
    pub(crate) hub: Arc<MorselPrefetchHub>,
    slot_id: usize,
    touched: AtomicBool,
    released: AtomicBool,
}

impl fmt::Debug for PrefetchMorselTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrefetchMorselTicket")
            .field("slot_id", &self.slot_id)
            .field("released", &self.released.load(Ordering::Relaxed))
            .finish()
    }
}

impl PrefetchMorselTicket {
    /// Late column reads belong to the same scan as the prefetched predicate ranges.
    pub fn planned_bytes(&self) -> u64 {
        self.touched.store(true, Ordering::Release);
        self.arm();
        self.hub.inner.planned_bytes.load(Ordering::Acquire)
    }

    pub fn arm(&self) {
        self.touched.store(true, Ordering::Release);
        self.hub.arm();
    }

    pub(crate) fn slot_id(&self) -> usize {
        self.slot_id
    }

    /// Identifies this ticket's hub among live hubs.
    pub(crate) fn hub_id(&self) -> usize {
        Arc::as_ptr(&self.hub) as usize
    }

    pub(crate) fn io(&self) -> &Arc<crate::IoGlobalContext> {
        &self.hub.inner.io
    }

    /// Sets the read-ahead order and skip checks of this ticket's hub before it is armed.
    pub(crate) fn plan_speculation(
        &self,
        order: Vec<usize>,
        skip: HashMap<usize, goose_vector::SplitSkipCheck>,
    ) {
        self.hub.plan_speculation(order, skip);
    }

    pub fn pending_io_signal(&self) -> Option<(Arc<dyn goose_vector::IoWakeSignal>, u64)> {
        self.hub.arm();
        let inner = &self.hub.inner;
        if !inner.speculative_stopped.load(Ordering::Acquire) {
            inner.pump_ready_window();
        }
        let slot = inner.slots.get(self.slot_id)?;
        if !inner.plans[self.slot_id].may_fetch() {
            return None;
        }
        let observed = goose_vector::IoWakeSignal::generation(inner.wake_signal.as_ref());
        // Only park for admitted work. Demand outside the lookahead window stays
        // on the reading driver so parked drivers cannot accumulate uncharged permits.
        let state = slot.state.lock();
        matches!(*state, SlotState::InFlight { .. }).then(|| {
            (
                Arc::clone(&inner.wake_signal) as Arc<dyn goose_vector::IoWakeSignal>,
                observed,
            )
        })
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn waiting_for_io(&self) -> bool {
        self.pending_io_signal().is_some()
    }

    pub fn poll_chunks(
        &self,
    ) -> exn::Result<crate::io_channel::PollAsyncSlot<Option<Arc<Chunks>>>, IoError> {
        self.touched.store(true, Ordering::Release);
        self.arm();
        let inner = &self.hub.inner;
        let slot = inner
            .slots
            .get(self.slot_id)
            .ok_or_else(|| IoError::transport(format!("Unknown prefetch slot {}", self.slot_id)))?;
        let observed = goose_vector::IoWakeSignal::generation(inner.wake_signal.as_ref());
        let mut state = slot.state.lock();
        let was_pending = matches!(*state, SlotState::Pending);
        if let Some(out) = inner.try_slot_locked(self.slot_id, &mut state)? {
            return Ok(crate::io_channel::PollAsyncSlot::Ready(out));
        }
        if !was_pending
            && inner
                .request
                .deadline
                .remaining_ms_for_host(&inner.request.host)
                == Some(0)
        {
            exn::bail!(IoError::new(
                goose_ir::ErrorCode::Cancelled,
                "Prefetch deadline expired"
            ));
        }
        Ok(crate::io_channel::PollAsyncSlot::Pending {
            signal: Arc::clone(&inner.wake_signal) as Arc<dyn goose_vector::IoWakeSignal>,
            observed,
        })
    }

    pub fn get_chunks(&self) -> exn::Result<Arc<HashMap<usize, ColumnChunkSlice>>, IoError> {
        self.touched.store(true, Ordering::Release);
        self.hub.get_slot_chunks(self.slot_id)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn try_get_chunks(&self) -> exn::Result<Option<Arc<Chunks>>, IoError> {
        self.touched.store(true, Ordering::Release);
        self.arm();
        self.hub.inner.get_slot_blocking(self.slot_id)
    }

    pub(crate) async fn with_io_permit<T>(
        &self,
        bytes: u64,
        read: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        self.touched.store(true, Ordering::Release);
        let inner = &self.hub.inner;
        crate::object_store::before_deadline(inner.request.deadline, async {
            let _scan_permit = inner.io_sem.acquire(1).await;
            inner.scheduled_read(bytes, read).await
        })
        .await
    }

    pub fn release(&self) {
        self.touched.store(true, Ordering::Release);
        if !self.released.swap(true, Ordering::AcqRel) {
            self.hub.release_slot(self.slot_id);
        }
    }
}

impl Drop for PrefetchMorselTicket {
    fn drop(&mut self) {
        if !self.released.swap(true, Ordering::AcqRel) {
            // If an untouched ticket drops after the scan has already armed lookahead
            // (e.g. `Vec<IoMorsel>::drop` in forward order on `LIMIT` early exit),
            // stop speculative lookahead *before* retiring this slot's window permit
            // so the background driver cannot race to launch later row-group GETs.
            if !self.touched.load(Ordering::Acquire) && self.hub.inner.is_armed() {
                self.hub.inner.stop_speculative();
            }
            self.hub.release_slot(self.slot_id);
        }
    }
}
