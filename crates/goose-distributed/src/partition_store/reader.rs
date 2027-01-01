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

//! Consumer-side shuffle partition store, local/remote fetchers, and hot eviction.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::spill_arbiter::SpillArbiter;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillRuntime;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::MutexGuard;

use crate::DistributedError;
use crate::partition_store::AttemptPartitions;
use crate::partition_store::AttemptSpec;
use crate::partition_store::ChunkLoc;
use crate::partition_store::ChunkSelection;
use crate::partition_store::FetchChunkRequest;
use crate::partition_store::FetchChunkResponse;
use crate::partition_store::FetchStatus;
use crate::partition_store::LazyWirePayload;
use crate::partition_store::LocalFetchItem;
use crate::partition_store::LocalFetchResponse;
use crate::partition_store::MAX_PARTITION_SPILL_SHARDS;
use crate::partition_store::MAX_PIPELINED_WAIT_MS;
use crate::partition_store::OwnedSpan;
use crate::partition_store::ReplayLease;
use crate::partition_store::ReplayWaiters;
use crate::partition_store::SelectedChunk;
use crate::partition_store::ShuffleAttemptWriter;
use crate::partition_store::SpanSlice;
use crate::partition_store::SpilledReadGroup;
use crate::partition_store::encode_hot_local_payload;
use crate::partition_store::encode_row_vector_wire;
use crate::protocol::ChunkPayload;
use crate::shuffle_reservoir::ShuffleReservoirConfig;
use crate::shuffle_reservoir::WorkerShuffleReservoir;

// Attempts share a lease: a fetch of one partition can precede replay of any sibling.
enum ShuffleLease {
    Active(Instant),
    Cancelled(Instant),
}

/// Per-worker unified pull-based shuffle partition store.
pub struct ShufflePartitionStore {
    pub(crate) host: Arc<GlobalContext>,
    pub(crate) pool: Arc<MemoryPool>,
    pub(crate) force_spill: bool,
    pub(crate) reservoir: Arc<WorkerShuffleReservoir>,
    pub(crate) attempts: Mutex<HashMap<(u64, u64), Arc<AttemptPartitions>>>,
    pub(crate) aborted_attempts: Mutex<HashMap<(u64, u64), DistributedError>>,
    leases: Mutex<HashMap<u64, ShuffleLease>>,
    pub(crate) attempt_cv: Condvar,
    pub(crate) space_mu: Mutex<()>,
    pub(crate) space_cv: Condvar,
    pub(crate) job_arbiters: Mutex<HashMap<u64, Arc<SpillArbiter>>>,
    pub(crate) replays: Arc<ReplayWaiters>,
}

impl ShufflePartitionStore {
    /// Creates a new partition store charging hot shuffle chunks to `pool`.
    pub fn new(pool: Arc<MemoryPool>, force_spill: bool) -> Arc<Self> {
        let host = goose_exec::pool::try_active_driver_host()
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        Self::new_for_host(host, pool, force_spill)
    }

    /// Creates a new partition store bound to an explicit [`GlobalContext`].
    pub fn new_for_host(
        host: Arc<GlobalContext>,
        pool: Arc<MemoryPool>,
        force_spill: bool,
    ) -> Arc<Self> {
        let cfg = ShuffleReservoirConfig::for_host_context(&host, pool.limit_bytes());
        Self::with_reservoir_config_for_host(host, pool, force_spill, cfg)
    }

    /// Creates a partition store with an explicit [`ShuffleReservoirConfig`] (for deterministic
    /// tight-slot / dual-watermark testing).
    #[cfg(feature = "test-utils")]
    pub fn with_reservoir_config(
        pool: Arc<MemoryPool>,
        force_spill: bool,
        cfg: ShuffleReservoirConfig,
    ) -> Arc<Self> {
        let host = goose_exec::pool::try_active_driver_host()
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        Self::with_reservoir_config_for_host(host, pool, force_spill, cfg)
    }

    /// Creates a partition store with an explicit [`GlobalContext`] and [`ShuffleReservoirConfig`].
    pub fn with_reservoir_config_for_host(
        host: Arc<GlobalContext>,
        pool: Arc<MemoryPool>,
        force_spill: bool,
        cfg: ShuffleReservoirConfig,
    ) -> Arc<Self> {
        let metrics =
            Arc::clone(crate::DistributedGlobalContext::of(&host).shuffle_reservoir_metrics());
        let reservoir = Arc::new(WorkerShuffleReservoir::new_for_host(
            Arc::clone(&host),
            cfg,
            metrics,
        ));
        Arc::new(Self {
            host,
            pool,
            force_spill,
            reservoir,
            attempts: Mutex::default(),
            aborted_attempts: Mutex::default(),
            leases: Mutex::default(),
            attempt_cv: Condvar::new(),
            space_mu: Mutex::new(()),
            space_cv: Condvar::new(),
            job_arbiters: Mutex::default(),
            replays: Arc::default(),
        })
    }

    pub fn host(&self) -> &Arc<GlobalContext> {
        &self.host
    }

    /// Returns this store's configured three-tier reservoir parameters.
    pub fn reservoir_config(&self) -> ShuffleReservoirConfig {
        self.reservoir.config()
    }

    /// Returns `true` when shuffle memory is at or above the 45% low watermark (or draining),
    /// signaling that new overlap pairs should fall back to materialized stages.
    pub fn is_above_low_watermark(&self) -> bool {
        let cfg = self.reservoir.config();
        self.reservoir.is_above_low_watermark()
            || (cfg.mem_limit != usize::MAX && self.pool.reserved_bytes() >= cfg.low_watermark)
    }

    pub(crate) fn notify_attempt_change(&self) {
        let _guard = self.attempts.lock();
        self.attempt_cv.notify_all();
    }

    pub(crate) fn notify_space(&self) {
        let _guard = self.space_mu.lock();
        self.space_cv.notify_all();
    }

    /// Returns whether `force_spill` is enabled on this store.
    pub fn force_spill(&self) -> bool {
        self.force_spill
    }

    /// Returns `true` if `(job_id, attempt_id)` is currently hosted locally on this worker.
    pub fn has_attempt(&self, job_id: u64, attempt_id: u64) -> bool {
        self.attempts.lock().contains_key(&(job_id, attempt_id))
    }

    /// Marks `job_id` open for pipelined pull waits.
    pub fn open_job(&self, job_id: u64) {
        self.leases.lock().insert(
            job_id,
            ShuffleLease::Active(crate::job_registry::lease_now_for_host(&self.host)),
        );
    }

    fn touch(&self, job_id: u64) {
        if let Some(ShuffleLease::Active(last)) = self.leases.lock().get_mut(&job_id) {
            *last = crate::job_registry::lease_now_for_host(&self.host);
        }
    }

    pub(crate) fn idle(&self, job_id: u64, now: Instant, ttl: Duration) -> bool {
        !matches!(self.leases.lock().get(&job_id), Some(ShuffleLease::Active(last))
            if now.saturating_duration_since(*last) < ttl)
    }

    // Late pipelined fetches must still observe cancellation after the data is gone.
    pub(crate) fn expire_cancellations(&self, now: Instant) {
        let mut leases = self.leases.lock();
        leases.retain(|_, lease| {
            !matches!(lease, ShuffleLease::Cancelled(at)
            if now.saturating_duration_since(*at) >= crate::transport::FRAME_TIMEOUT)
        });
    }

    /// Cancels `job_id`, waking any waiting pipelined producers and consumers immediately.
    pub fn cancel_job(&self, job_id: u64) {
        self.leases.lock().insert(
            job_id,
            ShuffleLease::Cancelled(crate::job_registry::lease_now_for_host(&self.host)),
        );
        let active: Vec<Arc<AttemptPartitions>> = self
            .attempts
            .lock()
            .iter()
            .filter(|&(&(j, _), _)| j == job_id)
            .map(|(_, attempt)| Arc::clone(attempt))
            .collect();
        for attempt in active {
            let mut aborted = attempt.aborted.lock();
            if aborted.is_none() && !attempt.sealed.load(Ordering::Acquire) {
                *aborted = Some(DistributedError::cancelled("Shuffle job cancelled"));
            }
            drop(aborted);
            attempt.notify_waiters();
        }
        self.notify_attempt_change();
        self.notify_space();
        self.reservoir.notify_all();
        self.replays.notify_all();
    }

    /// Stores the serialized `StageResult` completion record for lost-reply recovery.
    pub fn publish_completion(
        &self,
        job_id: u64,
        attempt_id: u64,
        bytes: Vec<u8>,
    ) -> Result<(), DistributedError> {
        let attempt = self.get_attempt(job_id, attempt_id)?;
        *attempt.completion.lock() = Some(Arc::new(bytes));
        Ok(())
    }

    /// Returns the memory ceiling of the worker shuffle pool.
    pub fn limit_bytes(&self) -> usize {
        self.pool.limit_bytes()
    }

    /// Returns bytes currently reserved in the worker shuffle pool.
    pub fn reserved_bytes(&self) -> usize {
        self.pool.reserved_bytes()
    }

    /// Registers a per-job spill arbiter so cold partition reads can trigger operator spill
    /// when worker memory is tight.
    pub fn set_job_arbiter(&self, job_id: u64, arbiter: Arc<SpillArbiter>) {
        self.job_arbiters.lock().insert(job_id, arbiter);
    }

    /// Opens a materialized producer attempt for `num_partitions` partitions.
    pub fn begin_attempt(
        self: &Arc<Self>,
        job_id: u64,
        attempt_id: u64,
        producer_id: u32,
        num_partitions: u16,
        spill: Option<Arc<dyn SpillRuntime>>,
        cancelled: Arc<AtomicBool>,
    ) -> Result<ShuffleAttemptWriter, DistributedError> {
        self.begin_attempt_with(AttemptSpec {
            job_id,
            attempt_id,
            producer_id,
            num_partitions,
            consume_once: false,
            spill,
            overflow_store: None,
            cancelled,
        })
    }

    /// Opens a single-consumer pipelined-over-pull producer attempt whose already-fetched hot
    /// chunks are reclaimed incrementally as the consumer advances its byte cursor.
    pub fn begin_pipelined_attempt(
        self: &Arc<Self>,
        job_id: u64,
        attempt_id: u64,
        producer_id: u32,
        num_partitions: u16,
        spill: Option<Arc<dyn SpillRuntime>>,
        cancelled: Arc<AtomicBool>,
    ) -> Result<ShuffleAttemptWriter, DistributedError> {
        self.begin_attempt_with(AttemptSpec {
            job_id,
            attempt_id,
            producer_id,
            num_partitions,
            consume_once: true,
            spill,
            overflow_store: None,
            cancelled,
        })
    }

    /// Opens a materialized or pipelined producer attempt from an explicit [`AttemptSpec`],
    /// supporting three-tier reservoir spilling (`Memory -> Local Disk -> S3 Overflow ->
    /// Backpressure`).
    pub fn begin_attempt_with(
        self: &Arc<Self>,
        spec: AttemptSpec,
    ) -> Result<ShuffleAttemptWriter, DistributedError> {
        let job_id = spec.job_id;
        let attempt_id = spec.attempt_id;
        self.touch(job_id);
        let count = usize::from(spec.num_partitions.max(1));
        let spill = spec.spill.clone();
        let attempt = Arc::new(AttemptPartitions::new(spec));
        {
            let mut map = self.attempts.lock();
            match map.entry((job_id, attempt_id)) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(Arc::clone(&attempt));
                }
                std::collections::hash_map::Entry::Occupied(_) => {
                    return Err(DistributedError::data_corruption(format!(
                        "Duplicate shuffle partition attempt ({job_id}, {attempt_id})"
                    )));
                }
            }
            self.attempt_cv.notify_all();
        }
        let shard_count = count.clamp(1, MAX_PARTITION_SPILL_SHARDS);
        Ok(ShuffleAttemptWriter {
            store: Arc::clone(self),
            attempt,
            spill,
            shards: (0..shard_count).map(|_| Mutex::default()).collect(),
            finished: false,
        })
    }

    /// Releases every attempt and spill file owned by `job_id`.
    pub fn clear_job(&self, job_id: u64) {
        self.leases.lock().remove(&job_id);
        self.drain(self.detach(job_id));
    }

    /// Unlink under the job registry lock so a reopened ID cannot lose its new
    /// attempts. Wait for spill I/O only after releasing that lock.
    pub(crate) fn retire(self: Arc<Self>, job_id: u64) -> impl FnOnce() {
        let mut leases = self.leases.lock();
        if matches!(leases.get(&job_id), Some(ShuffleLease::Active(_))) {
            leases.remove(&job_id);
        }
        drop(leases);
        let removed = self.detach(job_id);
        move || self.drain(removed)
    }

    fn detach(&self, job_id: u64) -> Vec<Arc<AttemptPartitions>> {
        self.aborted_attempts
            .lock()
            .retain(|&(j, _), _| j != job_id);
        let removed: Vec<Arc<AttemptPartitions>> = {
            let mut map = self.attempts.lock();
            let out = map
                .extract_if(|&(j, _), _| j == job_id)
                .map(|(_, attempt)| attempt)
                .collect();
            self.attempt_cv.notify_all();
            out
        };
        self.job_arbiters.lock().remove(&job_id);
        removed
    }

    fn drain(&self, removed: Vec<Arc<AttemptPartitions>>) {
        const CLEAR_DRAIN_TIMEOUT_NS: u64 = 5_000_000_000;
        for attempt in &removed {
            attempt.cleared.store(true, Ordering::Release);
            let mut aborted = attempt.aborted.lock();
            if aborted.is_none() && !attempt.sealed.load(Ordering::Acquire) {
                *aborted = Some(DistributedError::cancelled("Shuffle job cleared"));
            }
            drop(aborted);
            attempt.notify_waiters();
        }
        self.notify_space();
        self.reservoir.notify_all();
        self.replays.notify_all();
        let deadline_ns = self
            .host
            .monotonic_ns()
            .saturating_add(CLEAR_DRAIN_TIMEOUT_NS);
        for attempt in &removed {
            let mut inflight = attempt.inflight_drains.count.lock();
            while *inflight > 0 {
                let now_ns = self.host.monotonic_ns();
                if now_ns >= deadline_ns {
                    break;
                }
                let wait = Duration::from_nanos(deadline_ns - now_ns);
                if attempt
                    .inflight_drains
                    .done_cv
                    .wait_for(&mut inflight, wait)
                    .timed_out()
                {
                    break;
                }
            }
        }
        drop(removed);
        self.notify_space();
        self.reservoir.notify_all();
        self.replays.notify_all();
    }

    /// Discards one specific `(job_id, attempt_id)` attempt and releases its resources.
    pub fn discard_attempt(&self, job_id: u64, attempt_id: u64) {
        let removed = self.attempts.lock().remove(&(job_id, attempt_id));
        if let Some(attempt) = removed {
            attempt.notify_waiters();
            drop(attempt);
            self.replays.notify_all();
        }
    }

    /// Returns total hot in-memory wire/local bytes currently pinned by `job_id`.
    pub fn job_hot_bytes(&self, job_id: u64) -> usize {
        let attempts: Vec<Arc<AttemptPartitions>> = self
            .attempts
            .lock()
            .iter()
            .filter(|&(&(j, _), _)| j == job_id)
            .map(|(_, attempt)| Arc::clone(attempt))
            .collect();
        let mut total = 0usize;
        for attempt in attempts {
            for part_mu in &attempt.partitions {
                let part = part_mu.lock();
                for chunk in &part.chunks {
                    match &chunk.loc {
                        ChunkLoc::HotWire { payload, .. } => {
                            total = total.saturating_add(payload.len());
                        }
                        ChunkLoc::HotLocal {
                            _row_charge,
                            wire_charge,
                            ..
                        } => {
                            total = total
                                .saturating_add(_row_charge.bytes())
                                .saturating_add(wire_charge.lock().bytes());
                        }
                        ChunkLoc::PendingSpill { .. }
                        | ChunkLoc::Draining
                        | ChunkLoc::Spilled { .. }
                        | ChunkLoc::RemoteOverflow => {}
                    }
                }
            }
        }
        total
    }

    /// Evicts up to `target_bytes` of sealed hot wire chunks for `job_id` onto `spill`,
    /// releasing their worker memory reservations while preserving byte offsets.
    pub fn evict_hot(
        &self,
        job_id: u64,
        target_bytes: usize,
        spill: &dyn SpillRuntime,
        cancelled: &AtomicBool,
    ) -> Result<u64, DistributedError> {
        if target_bytes == 0 {
            return Ok(0);
        }
        let mut attempts: Vec<Arc<AttemptPartitions>> = self
            .attempts
            .lock()
            .iter()
            .filter(|&(&(j, _), _)| j == job_id)
            .map(|(_, attempt)| Arc::clone(attempt))
            .collect();
        // Prefer evicting non-pipelined and already-sealed attempts before active pipelined ones.
        attempts.sort_by_key(|a| (a.consume_once, !a.sealed.load(Ordering::Acquire)));
        let mut selected: Vec<(Arc<AttemptPartitions>, usize, u64, ChunkPayload)> = Vec::new();
        let mut remaining = target_bytes;
        for attempt in attempts {
            for (p_idx, part_mu) in attempt.partitions.iter().enumerate() {
                if remaining == 0 {
                    break;
                }
                let part = part_mu.lock();
                for chunk in &part.chunks {
                    if remaining == 0 {
                        break;
                    }
                    match &chunk.loc {
                        ChunkLoc::HotWire { payload, .. } => {
                            remaining = remaining.saturating_sub(payload.len());
                            selected.push((
                                Arc::clone(&attempt),
                                p_idx,
                                chunk.byte_offset,
                                payload.clone(),
                            ));
                        }
                        ChunkLoc::HotLocal {
                            batch,
                            _row_charge,
                            wire_charge,
                            wire,
                            ..
                        } => {
                            let bytes = encode_hot_local_payload(batch, wire)?;
                            let freed = _row_charge
                                .bytes()
                                .saturating_add(wire_charge.lock().bytes())
                                .max(bytes.len());
                            remaining = remaining.saturating_sub(freed);
                            selected.push((Arc::clone(&attempt), p_idx, chunk.byte_offset, bytes));
                        }
                        ChunkLoc::PendingSpill { .. }
                        | ChunkLoc::Draining
                        | ChunkLoc::Spilled { .. }
                        | ChunkLoc::RemoteOverflow => {}
                    }
                }
            }
        }
        if selected.is_empty() {
            return Ok(0);
        }
        let mut writer = spill
            .create_spill_file("exchange")
            .map_err(|e| DistributedError::from_io_value(&e))?;
        for (attempt, _, _, payload) in &selected {
            if cancelled.load(Ordering::Acquire) || attempt.cleared.load(Ordering::Acquire) {
                return Err(DistributedError::cancelled(
                    "Shuffle hot eviction cancelled",
                ));
            }
            let _ = writer
                .write_wire_chunk(payload)
                .map_err(|e| DistributedError::from_io_value(&e))?;
        }
        let reader: Arc<dyn SpillFileReader> = Arc::from(
            writer
                .finish()
                .map_err(|e| DistributedError::from_io_value(&e))?,
        );
        let mut total_freed_mem = 0u64;
        for (chunk_idx, (attempt, p_idx, byte_offset, _)) in selected.into_iter().enumerate() {
            if attempt.is_cancelled() {
                continue;
            }
            let mut part = attempt.partitions[p_idx].lock();
            let mut freed_mem = 0usize;
            if let Ok(c_idx) = part
                .chunks
                .binary_search_by_key(&byte_offset, |c| c.byte_offset)
                && let Some(chunk) = part.chunks.get_mut(c_idx)
                && matches!(
                    chunk.loc,
                    ChunkLoc::HotWire { .. } | ChunkLoc::HotLocal { .. }
                )
            {
                freed_mem = match &chunk.loc {
                    ChunkLoc::HotWire { mem_bytes, .. } | ChunkLoc::HotLocal { mem_bytes, .. } => {
                        *mem_bytes
                    }
                    _ => 0,
                };
                chunk.loc = ChunkLoc::Spilled {
                    reader: Arc::clone(&reader),
                    chunk_idx,
                };
            }
            if freed_mem > 0 {
                part.hot_bytes = part.hot_bytes.saturating_sub(freed_mem);
                total_freed_mem = total_freed_mem.saturating_add(freed_mem as u64);
            }
        }
        if total_freed_mem > 0 {
            self.notify_space();
        }
        Ok(total_freed_mem)
    }

    fn has_inflight_drains(&self, job_id: u64) -> bool {
        if self.reservoir.has_inflight_slots() {
            return true;
        }
        self.attempts
            .lock()
            .iter()
            .any(|(&(j, _), a)| j == job_id && *a.inflight_drains.count.lock() > 0)
    }

    fn get_attempt(
        &self,
        job_id: u64,
        attempt_id: u64,
    ) -> Result<Arc<AttemptPartitions>, DistributedError> {
        self.attempts
            .lock()
            .get(&(job_id, attempt_id))
            .cloned()
            .ok_or_else(|| {
                DistributedError::transport(format!(
                    "Shuffle partition attempt ({job_id}, {attempt_id}) is unavailable"
                ))
            })
    }

    pub(crate) fn is_attempt_dropped(&self, job_id: u64, attempt: &Arc<AttemptPartitions>) -> bool {
        self.attempts
            .lock()
            .get(&(job_id, attempt.attempt_id))
            .is_none_or(|cur| !Arc::ptr_eq(cur, attempt))
            || attempt.is_cancelled()
            || QueryDeadline::current().remaining_ms() == Some(0)
    }

    fn job_spill_runtime(
        &self,
        job_id: u64,
        attempt: &Arc<AttemptPartitions>,
    ) -> Option<Arc<dyn SpillRuntime>> {
        if let Some(spill) = attempt.spill.as_ref() {
            return Some(Arc::clone(spill));
        }
        self.attempts
            .lock()
            .iter()
            .find_map(|(&(j, _), a)| (j == job_id).then(|| a.spill.clone()).flatten())
    }

    pub(crate) fn evict_for_headroom(
        &self,
        job_id: u64,
        attempt: &Arc<AttemptPartitions>,
        target_bytes: usize,
    ) -> Result<u64, DistributedError> {
        if attempt.is_cancelled() {
            return Err(DistributedError::cancelled(
                "Shuffle hot eviction cancelled",
            ));
        }
        let Some(spill) = self.job_spill_runtime(job_id, attempt) else {
            return Ok(0);
        };
        let evicted = self.evict_hot(job_id, target_bytes, spill.as_ref(), &attempt.cancelled)?;
        if evicted > 0 {
            self.replays.notify_all();
        }
        Ok(evicted)
    }

    fn reserve_replay(
        &self,
        job_id: u64,
        attempt: &Arc<AttemptPartitions>,
        peak: usize,
        non_blocking: bool,
    ) -> Result<Option<ReplayLease>, DistributedError> {
        const MAX_TRANSIENT_WAITS: u32 = 20;
        const MAX_STALLED_REPLAY_WAITS: u32 = 50;
        const MAX_REPLAY_WAIT_NS: u64 = 5_000_000_000;
        let mut state = self.replays.state.lock();
        let mut memory = MemoryReservation::new(Some(self.pool.clone()), "ShufflePartitionReplay");
        let mut can_evict = true;
        let mut transient_waits = 0u32;
        let mut stalled_waits = 0u32;
        let wait_deadline_ns = self.host.monotonic_ns().saturating_add(MAX_REPLAY_WAIT_NS);
        loop {
            if self.is_attempt_dropped(job_id, attempt) {
                return Err(DistributedError::cancelled("Shuffle replay cancelled"));
            }
            match memory.try_grow(peak) {
                Ok(()) => {
                    state.active += 1;
                    return Ok(Some(ReplayLease {
                        memory,
                        waiters: Arc::clone(&self.replays),
                    }));
                }
                Err(_) if non_blocking => return Ok(None),
                Err(err) if peak > self.pool.limit_bytes() => {
                    return Err((*err).clone());
                }
                Err(_) if can_evict => {
                    let evict_target = peak.max(self.pool.limit_bytes() / 2);
                    let freed = MutexGuard::unlocked(&mut state, || {
                        self.evict_for_headroom(job_id, attempt, evict_target)
                    })?;
                    if freed > 0 {
                        // Keep `can_evict = true` so if concurrent producers refill the pool
                        // before our next `try_grow`, we can evict another batch.
                        transient_waits = 0;
                        stalled_waits = 0;
                        continue;
                    }
                    can_evict = false;
                }
                Err(err) => {
                    let epoch_before = state.epoch;
                    if MutexGuard::unlocked(&mut state, || self.has_inflight_drains(job_id)) {
                        let wait = QueryDeadline::current().cap(Duration::from_millis(5));
                        if wait.is_zero() {
                            return Err(DistributedError::cancelled("Query deadline expired"));
                        }
                        MutexGuard::unlocked(&mut state, || {
                            self.reservoir.wait_for_slot_or_space(wait);
                        });
                        can_evict = true;
                        transient_waits = 0;
                        continue;
                    }
                    // If an active replay or OwnedSpan released while `state` was unlocked,
                    // immediately loop back and retry `try_grow` instead of falling through.
                    if state.epoch != epoch_before {
                        can_evict = true;
                        stalled_waits = 0;
                        transient_waits = 0;
                        continue;
                    }
                    if state.active.saturating_add(state.active_spans) > 0
                        && stalled_waits < MAX_STALLED_REPLAY_WAITS
                        && self.host.monotonic_ns() < wait_deadline_ns
                    {
                        let wait = QueryDeadline::current().cap(Duration::from_millis(10));
                        if wait.is_zero() {
                            return Err(DistributedError::cancelled("Query deadline expired"));
                        }
                        let prev_epoch = state.epoch;
                        let timed_out = self.replays.changed.wait_for(&mut state, wait).timed_out();
                        if state.epoch != prev_epoch {
                            stalled_waits = 0;
                        } else if timed_out {
                            stalled_waits += 1;
                        }
                        can_evict = true;
                        continue;
                    }
                    if state.active == 0
                        && state.active_spans == 0
                        && transient_waits < MAX_TRANSIENT_WAITS
                        && self.pool.reserved_bytes().saturating_add(peak) > self.pool.limit_bytes()
                    {
                        // A concurrent hot fetch/encode may momentarily hold a cloned
                        // `Arc<MemoryReservation>` after eviction; wait briefly for it to drop
                        // before escalating to `arbiter.retry` / OOM.
                        let wait = QueryDeadline::current().cap(Duration::from_millis(5));
                        if wait.is_zero() {
                            return Err(DistributedError::cancelled("Query deadline expired"));
                        }
                        transient_waits += 1;
                        MutexGuard::unlocked(&mut state, || {
                            self.reservoir.wait_for_slot_or_space(wait);
                        });
                        can_evict = true;
                        continue;
                    }
                    let Some(arbiter) = self.job_arbiters.lock().get(&job_id).cloned() else {
                        return Err((*err).clone());
                    };
                    let check_cancelled = || {
                        if self.is_attempt_dropped(job_id, attempt) {
                            exn::bail!(ExecError::cancelled("Shuffle replay cancelled"));
                        }
                        Ok(())
                    };
                    let res = MutexGuard::unlocked(&mut state, || {
                        arbiter.retry(|| memory.try_grow(peak), check_cancelled)
                    });
                    res.map_err(|e| (*e).clone())?;
                    if self.is_attempt_dropped(job_id, attempt) {
                        return Err(DistributedError::cancelled("Shuffle replay cancelled"));
                    }
                    state.active += 1;
                    return Ok(Some(ReplayLease {
                        memory,
                        waiters: Arc::clone(&self.replays),
                    }));
                }
            }
        }
    }

    fn resolve_attempt_for_fetch(
        &self,
        req: FetchChunkRequest,
    ) -> Result<Option<Arc<AttemptPartitions>>, DistributedError> {
        self.touch(req.job_id);
        if !req.pipelined {
            return self.get_attempt(req.job_id, req.attempt_id).map(Some);
        }
        let wait_cap_ms = u64::from(req.wait_ms).min(MAX_PIPELINED_WAIT_MS);
        let deadline_ns = (wait_cap_ms > 0).then(|| {
            self.host
                .monotonic_ns()
                .saturating_add(wait_cap_ms.saturating_mul(1_000_000))
        });
        let mut map = self.attempts.lock();
        loop {
            if let Some(attempt) = map.get(&(req.job_id, req.attempt_id)) {
                return Ok(Some(Arc::clone(attempt)));
            }
            if let Some(err) = self
                .aborted_attempts
                .lock()
                .get(&(req.job_id, req.attempt_id))
                .cloned()
            {
                return Err(err);
            }
            if matches!(
                self.leases.lock().get(&req.job_id),
                Some(ShuffleLease::Cancelled(_))
            ) {
                return Err(DistributedError::cancelled("Shuffle job cancelled"));
            }
            let Some(end_ns) = deadline_ns else {
                return Ok(None);
            };
            let now_ns = self.host.monotonic_ns();
            if now_ns >= end_ns {
                return Ok(None);
            }
            let wait = QueryDeadline::current().cap(Duration::from_nanos(end_ns - now_ns));
            if wait.is_zero() {
                return Err(DistributedError::cancelled("Query deadline expired"));
            }
            self.attempt_cv.wait_for(&mut map, wait);
        }
    }

    /// Selects chunks in `[req.byte_offset, req.end_offset)` up to `req.max_bytes`, waiting
    /// up to `wait_ms` when pipelined-over-pull has no readable bytes yet.
    ///
    /// On `consume_once` attempts, only chunks strictly before `req.byte_offset` (already
    /// acknowledged by the consumer) are reclaimed here; reclaiming `[req.byte_offset,
    /// next_offset)` is deferred until after materialization succeeds so failed fetches never
    /// silently drop chunks on retry.
    fn select_chunks(
        &self,
        attempt: &Arc<AttemptPartitions>,
        req: FetchChunkRequest,
    ) -> Result<ChunkSelection, DistributedError> {
        let p_idx = usize::from(req.partition_id);
        if p_idx >= attempt.partitions.len() {
            return Err(DistributedError::data_corruption(format!(
                "Fetch partition {} out of range ({})",
                req.partition_id, attempt.num_partitions
            )));
        }
        if req.byte_offset > req.end_offset {
            return Err(DistributedError::data_corruption(
                "Fetch byte_offset exceeds end_offset",
            ));
        }
        if req.byte_offset == req.end_offset {
            return Ok((Vec::new(), req.byte_offset, FetchStatus::Eof));
        }

        let max_bytes = u64::from(req.max_bytes.max(1));
        let spilled_budget = if self.pool.is_bounded() {
            max_bytes.min((self.pool.limit_bytes() / 4).max(1) as u64)
        } else {
            max_bytes
        };
        let wait_cap_ms = u64::from(req.wait_ms).min(MAX_PIPELINED_WAIT_MS);
        let start_ns = (wait_cap_ms > 0).then(|| self.host.monotonic_ns());
        let deadline_ns = start_ns.map(|s| s.saturating_add(wait_cap_ms.saturating_mul(1_000_000)));

        loop {
            attempt.check_open()?;
            {
                let mut part = attempt.partitions[p_idx].lock();
                let mut freed_space = false;
                if attempt.consume_once && req.byte_offset > 0 {
                    freed_space |= part.reclaim_consumed_before(req.byte_offset);
                }
                // Find the first chunk with `chunk.byte_offset >= req.byte_offset`.
                let first_idx = part
                    .chunks
                    .partition_point(|c| c.byte_offset < req.byte_offset);
                let mut selected = Vec::new();
                let mut collected_bytes = 0u64;
                let mut spilled_bytes = 0u64;
                let mut next_offset = req.byte_offset;
                let mut idx = first_idx;
                let mut hit_unreadable = false;

                while idx < part.chunks.len() {
                    let chunk = &part.chunks[idx];
                    if chunk.byte_offset >= req.end_offset {
                        break;
                    }
                    let chunk_end = chunk.byte_offset.saturating_add(u64::from(chunk.byte_len));
                    if chunk_end > part.readable_bytes {
                        hit_unreadable = true;
                        break;
                    }
                    let sz = u64::from(chunk.byte_len);
                    let is_spilled = matches!(chunk.loc, ChunkLoc::Spilled { .. });
                    if !selected.is_empty()
                        && (collected_bytes.saturating_add(sz) > max_bytes
                            || (is_spilled && spilled_bytes.saturating_add(sz) > spilled_budget))
                    {
                        break;
                    }
                    selected.push((chunk.byte_offset, chunk.byte_len, chunk.loc.clone()));
                    collected_bytes = collected_bytes.saturating_add(sz);
                    if is_spilled {
                        spilled_bytes = spilled_bytes.saturating_add(sz);
                    }
                    next_offset = chunk_end;
                    idx += 1;
                }

                // Determine status cleanly while holding the partition snapshot.
                let slice_done = if idx < part.chunks.len() {
                    part.chunks[idx].byte_offset >= req.end_offset
                } else {
                    part.sealed || next_offset >= req.end_offset
                };

                let sealed = part.sealed;
                drop(part);
                if freed_space {
                    self.notify_space();
                }

                if !selected.is_empty() {
                    let status = if slice_done {
                        FetchStatus::Eof
                    } else {
                        FetchStatus::MoreData
                    };
                    return Ok((selected, next_offset, status));
                }

                if sealed || (!hit_unreadable && slice_done) {
                    return Ok((Vec::new(), next_offset, FetchStatus::Eof));
                }
            }

            // Producer is still active and no readable chunk has arrived yet at `req.byte_offset`.
            let Some(end_ns) = deadline_ns else {
                return Ok((Vec::new(), req.byte_offset, FetchStatus::Pending));
            };
            let now_ns = self.host.monotonic_ns();
            if now_ns >= end_ns {
                return Ok((Vec::new(), req.byte_offset, FetchStatus::Pending));
            }
            let remaining = Duration::from_nanos(end_ns - now_ns);
            let remaining = QueryDeadline::current().cap(remaining);
            if remaining.is_zero() {
                return Err(DistributedError::cancelled("Query deadline expired"));
            }
            let mut guard = attempt.wait_mu.lock();
            attempt.check_open()?;
            // Re-check sealed/readable state under wait_mu before sleeping to avoid lost wakeups.
            if attempt.sealed.load(Ordering::Acquire) {
                continue;
            }
            let has_readable = {
                let part = attempt.partitions[p_idx].lock();
                part.sealed || part.readable_bytes > req.byte_offset
            };
            if has_readable {
                continue;
            }
            attempt.ready_cv.wait_for(&mut guard, remaining);
        }
    }

    fn materialize_wire_chunks(
        &self,
        attempt: &Arc<AttemptPartitions>,
        selected: Vec<SelectedChunk>,
        non_blocking: bool,
    ) -> Result<Option<Vec<ChunkPayload>>, DistributedError> {
        if selected.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let mut results: Vec<Option<ChunkPayload>> = vec![None; selected.len()];
        // Group spilled chunks by underlying reader pointer to coalesce range reads in one call.
        let mut spilled_groups: Vec<SpilledReadGroup> = Vec::new();
        for (out_idx, (_, byte_len, loc)) in selected.into_iter().enumerate() {
            match loc {
                ChunkLoc::HotWire { payload, .. } => {
                    results[out_idx] = Some(payload);
                }
                ChunkLoc::HotLocal {
                    batch,
                    wire_charge,
                    wire,
                    ..
                } => {
                    let Some(payload) = self.encode_local_cached(
                        attempt,
                        &batch,
                        &wire_charge,
                        &wire,
                        non_blocking,
                    )?
                    else {
                        return Ok(None);
                    };
                    results[out_idx] = Some(payload);
                }
                ChunkLoc::Spilled { reader, chunk_idx } => {
                    if let Some((_, group)) = spilled_groups
                        .iter_mut()
                        .find(|(existing, _)| Arc::ptr_eq(existing, &reader))
                    {
                        group.push((out_idx, chunk_idx, byte_len as usize));
                    } else {
                        spilled_groups
                            .push((reader, vec![(out_idx, chunk_idx, byte_len as usize)]));
                    }
                }
                ChunkLoc::PendingSpill { .. } | ChunkLoc::Draining => {
                    return Err(DistributedError::internal(
                        "Attempted to materialize an unsealed or draining spilled chunk",
                    ));
                }
                ChunkLoc::RemoteOverflow => {
                    return Err(DistributedError::internal(
                        "Remote overflow chunks must be fetched via object storage",
                    ));
                }
            }
        }

        if !spilled_groups.is_empty() {
            // Reserve one upfront lease covering every spilled shard group so a thread never
            // blocks waiting on an `OwnedSpan` it already materialized into `results`.
            let all_spilled_est: usize = spilled_groups
                .iter()
                .flat_map(|(_, group)| group.iter())
                .map(|&(_, _, len)| len)
                .fold(0usize, usize::saturating_add);
            let Some(mut lease) =
                self.reserve_replay(attempt.job_id, attempt, all_spilled_est, non_blocking)?
            else {
                return Ok(None);
            };
            for (reader, group) in spilled_groups {
                let group_est: usize = group
                    .iter()
                    .map(|&(_, _, len)| len)
                    .fold(0usize, usize::saturating_add);
                let mut group_mem =
                    MemoryReservation::new(Some(self.pool.clone()), "ShufflePartitionReplay");
                group_mem
                    .take_charge(&mut lease.memory, group_est)
                    .map_err(|e| (*e).clone())?;
                let indices: Vec<usize> =
                    group.iter().map(|&(_, chunk_idx, _)| chunk_idx).collect();
                let spans = reader
                    .read_wire_chunks(&indices)
                    .map_err(|e| DistributedError::from_io_value(&e))?;
                let mut cursor = 0usize;
                for span in spans {
                    let actual = span.bytes.capacity();
                    let mut span_res = MemoryReservation::new(
                        Some(self.pool.clone()),
                        "ShufflePartitionReplaySpan",
                    );
                    let charge_ok = match span_res.take_charge(&mut group_mem, actual) {
                        Ok(()) => true,
                        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                            if non_blocking {
                                false
                            } else {
                                let deficit = actual.saturating_sub(group_mem.bytes()).max(1);
                                let _ =
                                    self.evict_for_headroom(attempt.job_id, attempt, deficit)?;
                                span_res.take_charge(&mut group_mem, actual).is_ok()
                            }
                        }
                        Err(err) => return Err((*err).clone()),
                    };
                    if charge_ok {
                        let owned = Arc::new(OwnedSpan::new(
                            span.bytes,
                            span_res,
                            Arc::clone(&self.replays),
                        ));
                        for range in span.ranges {
                            let (out_idx, _, _) = group[cursor];
                            cursor += 1;
                            results[out_idx] = Some(ChunkPayload::from_reserved(SpanSlice {
                                span: Arc::clone(&owned),
                                range,
                            }));
                        }
                    } else {
                        // Tight pool: drop inter-chunk coalescing gaps by copying only live ranges
                        // so replay stays strictly within the pre-reserved `group_est` bytes.
                        let extracted: Vec<Vec<u8>> = span
                            .ranges
                            .iter()
                            .map(|range| span.bytes[range.clone()].to_vec())
                            .collect();
                        drop(span);
                        for slice in extracted {
                            let (out_idx, _, _) = group[cursor];
                            cursor += 1;
                            let cap = slice.capacity();
                            let mut item_res = MemoryReservation::new(
                                Some(self.pool.clone()),
                                "ShufflePartitionReplaySpan",
                            );
                            if let Err(err) = item_res.take_charge(&mut group_mem, cap) {
                                if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                                    if non_blocking {
                                        return Ok(None);
                                    }
                                    let _ =
                                        self.evict_for_headroom(attempt.job_id, attempt, cap)?;
                                    item_res
                                        .take_charge(&mut group_mem, cap)
                                        .map_err(|e| (*e).clone())?;
                                } else {
                                    return Err((*err).clone());
                                }
                            }
                            let len = slice.len();
                            let owned = Arc::new(OwnedSpan::new(
                                slice,
                                item_res,
                                Arc::clone(&self.replays),
                            ));
                            results[out_idx] = Some(ChunkPayload::from_reserved(SpanSlice {
                                span: owned,
                                range: 0..len,
                            }));
                        }
                    }
                }
                if cursor != group.len() {
                    return Err(DistributedError::data_corruption(format!(
                        "Coalesced spill read returned {cursor} chunks, expected {}",
                        group.len()
                    )));
                }
            }
        }

        Ok(Some(
            results
                .into_iter()
                .map(|item| item.expect("every selected chunk materialized"))
                .collect(),
        ))
    }

    fn encode_local_cached(
        &self,
        attempt: &Arc<AttemptPartitions>,
        batch: &RowVector,
        wire_charge: &Arc<Mutex<MemoryReservation>>,
        wire: &Arc<Mutex<Option<Arc<Vec<u8>>>>>,
        non_blocking: bool,
    ) -> Result<Option<ChunkPayload>, DistributedError> {
        let mut cached = wire.lock();
        if let Some(existing) = cached.as_ref() {
            return Ok(Some(ChunkPayload::from_reserved(LazyWirePayload {
                bytes: Arc::clone(existing),
                _reservation: Arc::clone(wire_charge),
            })));
        }
        let bytes = Arc::new(encode_row_vector_wire(batch)?);
        let cap = bytes.capacity();
        // Release `wire_charge` lock before entering the error branch so eviction/retry paths
        // can re-acquire it without self-deadlocking under Rust 2024 temporary drop rules.
        let resize_res = { wire_charge.lock().try_resize(cap) };
        if let Err(err) = resize_res {
            if non_blocking && err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                return Ok(None);
            }
            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                let evicted = MutexGuard::unlocked(&mut cached, || {
                    self.evict_for_headroom(attempt.job_id, attempt, cap)
                })?;
                if let Some(existing) = cached.as_ref() {
                    return Ok(Some(ChunkPayload::from_reserved(LazyWirePayload {
                        bytes: Arc::clone(existing),
                        _reservation: Arc::clone(wire_charge),
                    })));
                }
                let retry_err = if evicted > 0 {
                    wire_charge.lock().try_resize(cap)
                } else {
                    Err(err)
                };
                if let Err(err) = retry_err {
                    if let Some(arbiter) = self.job_arbiters.lock().get(&attempt.job_id).cloned() {
                        let check_cancelled = || {
                            if self.is_attempt_dropped(attempt.job_id, attempt) {
                                exn::bail!(ExecError::cancelled("Shuffle encode cancelled"));
                            }
                            Ok(())
                        };
                        MutexGuard::unlocked(&mut cached, || {
                            arbiter.retry(|| wire_charge.lock().try_resize(cap), check_cancelled)
                        })
                        .map_err(|e| (*e).clone())?;
                        if let Some(existing) = cached.as_ref() {
                            return Ok(Some(ChunkPayload::from_reserved(LazyWirePayload {
                                bytes: Arc::clone(existing),
                                _reservation: Arc::clone(wire_charge),
                            })));
                        }
                    } else {
                        return Err((*err).clone());
                    }
                }
            } else {
                return Err((*err).clone());
            }
        }
        *cached = Some(Arc::clone(&bytes));
        Ok(Some(ChunkPayload::from_reserved(LazyWirePayload {
            bytes,
            _reservation: Arc::clone(wire_charge),
        })))
    }

    /// Fetches framed wire chunks for remote TCP data-lane requests.
    pub fn fetch_chunks(
        &self,
        req: FetchChunkRequest,
    ) -> Result<FetchChunkResponse, DistributedError> {
        self.fetch_chunks_inner(req, false).map(|opt| {
            opt.expect("blocking fetch_chunks always produces a response")
                .0
        })
    }

    /// Non-blocking variant of [`Self::fetch_chunks`] used for follow-up entries (`idx > 0`) in
    /// `FetchShuffleBatch`. Returns `Ok(None)` if serving `req` would block on replay/encode
    /// memory already held by earlier entries in the same batch.
    ///
    /// On `consume_once` attempts, reclaim of the fetched chunks is deferred into the returned
    /// [`PendingConsumeReclaim`] handle so the caller only evicts them after committing the
    /// response into the outgoing batch frame.
    pub(crate) fn try_fetch_chunks_non_blocking(
        &self,
        mut req: FetchChunkRequest,
    ) -> Result<Option<(FetchChunkResponse, Option<PendingConsumeReclaim>)>, DistributedError> {
        req.wait_ms = 0;
        self.fetch_chunks_inner(req, true)
    }

    /// Commits a deferred `consume_once` partition reclaim after the caller has committed the
    /// fetched response into its outgoing frame or ready queue.
    pub(crate) fn commit_consume_once_reclaim(&self, pending: PendingConsumeReclaim) {
        if let Some(part) = pending
            .attempt
            .partitions
            .get(usize::from(pending.partition_id))
        {
            let freed = part.lock().reclaim_consumed_before(pending.next_offset);
            if freed {
                self.notify_space();
            }
        }
    }

    fn fetch_chunks_inner(
        &self,
        req: FetchChunkRequest,
        non_blocking: bool,
    ) -> Result<Option<(FetchChunkResponse, Option<PendingConsumeReclaim>)>, DistributedError> {
        if req.partition_id == crate::protocol::COMPLETION_BUCKET {
            let attempt = self.get_attempt(req.job_id, req.attempt_id)?;
            let completion = attempt.completion.lock().clone().ok_or_else(|| {
                DistributedError::transport("Committed producer output is unavailable")
            })?;
            let len = completion.len() as u64;
            return Ok(Some((
                FetchChunkResponse {
                    chunks: vec![ChunkPayload::from_arc_vec(completion)],
                    next_offset: len,
                    status: FetchStatus::Eof,
                },
                None,
            )));
        }
        let Some(attempt) = self.resolve_attempt_for_fetch(req)? else {
            return Ok(Some((
                FetchChunkResponse {
                    chunks: Vec::new(),
                    next_offset: req.byte_offset,
                    status: FetchStatus::Pending,
                },
                None,
            )));
        };
        let (selected, next_offset, status) = self.select_chunks(&attempt, req)?;
        let had_selected = !selected.is_empty();
        let Some(chunks) = self.materialize_wire_chunks(&attempt, selected, non_blocking)? else {
            return Ok(None);
        };
        let reclaim =
            (attempt.consume_once && had_selected && status == FetchStatus::Eof).then(|| {
                PendingConsumeReclaim {
                    attempt: Arc::clone(&attempt),
                    partition_id: req.partition_id,
                    next_offset,
                }
            });
        let pending_reclaim = if non_blocking {
            reclaim
        } else {
            if let Some(r) = reclaim {
                self.commit_consume_once_reclaim(r);
            }
            None
        };
        Ok(Some((
            FetchChunkResponse {
                chunks,
                next_offset,
                status,
            },
            pending_reclaim,
        )))
    }

    /// Fetches chunks for a same-worker consumer, bypassing wire encoding/decoding for
    /// in-memory local row batches while seamlessly reading hot wire and spilled chunks.
    pub fn fetch_local(
        &self,
        req: FetchChunkRequest,
    ) -> Result<LocalFetchResponse, DistributedError> {
        self.fetch_local_inner(req, false).map(|opt| {
            opt.expect("blocking fetch_local always produces a response")
                .0
        })
    }

    /// Non-blocking variant of [`Self::fetch_local`] used for follow-up entries (`idx > 0`) in
    /// local batched pulls so earlier spilled spans never self-deadlock on replay memory.
    ///
    /// On `consume_once` attempts, reclaim of the fetched chunks is deferred into the returned
    /// [`PendingConsumeReclaim`] handle so the caller only evicts them after admitting the
    /// response into its local ready queue.
    pub(crate) fn try_fetch_local_non_blocking(
        &self,
        mut req: FetchChunkRequest,
    ) -> Result<Option<(LocalFetchResponse, Option<PendingConsumeReclaim>)>, DistributedError> {
        req.wait_ms = 0;
        self.fetch_local_inner(req, true)
    }

    fn fetch_local_inner(
        &self,
        req: FetchChunkRequest,
        non_blocking: bool,
    ) -> Result<Option<(LocalFetchResponse, Option<PendingConsumeReclaim>)>, DistributedError> {
        let Some(attempt) = self.resolve_attempt_for_fetch(req)? else {
            return Ok(Some((
                LocalFetchResponse {
                    items: Vec::new(),
                    next_offset: req.byte_offset,
                    status: FetchStatus::Pending,
                },
                None,
            )));
        };
        let (selected, next_offset, status) = self.select_chunks(&attempt, req)?;
        if selected.is_empty() {
            return Ok(Some((
                LocalFetchResponse {
                    items: Vec::new(),
                    next_offset,
                    status,
                },
                None,
            )));
        }
        let mut out: Vec<Option<LocalFetchItem>> = vec![None; selected.len()];
        let mut need_wire = Vec::new();
        let mut wire_positions = Vec::new();
        for (idx, (off, len, loc)) in selected.into_iter().enumerate() {
            match loc {
                ChunkLoc::HotLocal { batch, .. } => {
                    out[idx] = Some(LocalFetchItem::Rows(batch));
                }
                other => {
                    wire_positions.push(idx);
                    need_wire.push((off, len, other));
                }
            }
        }
        if !need_wire.is_empty() {
            let Some(wire_chunks) =
                self.materialize_wire_chunks(&attempt, need_wire, non_blocking)?
            else {
                return Ok(None);
            };
            for (pos, payload) in wire_positions.into_iter().zip(wire_chunks) {
                out[pos] = Some(LocalFetchItem::Wire(payload));
            }
        }
        let reclaim = attempt.consume_once.then(|| PendingConsumeReclaim {
            attempt: Arc::clone(&attempt),
            partition_id: req.partition_id,
            next_offset,
        });
        let pending_reclaim = if non_blocking {
            reclaim
        } else {
            if let Some(r) = reclaim {
                self.commit_consume_once_reclaim(r);
            }
            None
        };
        Ok(Some((
            LocalFetchResponse {
                items: out
                    .into_iter()
                    .map(|item| item.expect("every selected local item populated"))
                    .collect(),
                next_offset,
                status,
            },
            pending_reclaim,
        )))
    }
}

/// Deferred `consume_once` reclaim handle returned by non-blocking batch fetch helpers.
/// Dropping this handle without calling [`ShufflePartitionStore::commit_consume_once_reclaim`]
/// leaves the partition's chunks intact for a subsequent retry fetch.
pub(crate) struct PendingConsumeReclaim {
    attempt: Arc<AttemptPartitions>,
    partition_id: u16,
    next_offset: u64,
}
