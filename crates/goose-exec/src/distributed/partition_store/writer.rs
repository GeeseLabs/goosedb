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

//! Producer-side shuffle attempt writer with 3-tier memory/disk/S3 reservoir draining.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillRuntime;
use parking_lot::Mutex;

use super::super::DistributedError;
use super::super::protocol::ChunkPayload;
use super::super::shuffle_reservoir::DrainRoute;
use super::super::shuffle_reservoir::SHUFFLE_LOCAL_DISK_CAP_PCT;
use super::super::shuffle_reservoir::WorkerShuffleReservoir;
use crate::distributed::partition_store::AttemptPartitions;
use crate::distributed::partition_store::ChargedWireBytes;
use crate::distributed::partition_store::ChunkLoc;
use crate::distributed::partition_store::CompactPartitionTable;
use crate::distributed::partition_store::HotMemGuard;
use crate::distributed::partition_store::RemoteBlockExtent;
use crate::distributed::partition_store::ShufflePartitionStore;
use crate::distributed::partition_store::SpillShardState;
use crate::distributed::partition_store::SpillWriteOutcome;
use crate::distributed::partition_store::encode_hot_local_payload;
use crate::distributed::partition_store::encode_remote_block;
use crate::memory_pool::MemoryReservation;

/// Producer-side writer for one `(job_id, attempt_id)` inside [`ShufflePartitionStore`].
///
/// Dropping without calling [`Self::seal`] automatically aborts the attempt, drops any open
/// spill files, and wakes pipelined consumers with a cancellation error.
pub struct ShuffleAttemptWriter {
    pub(super) store: Arc<ShufflePartitionStore>,
    pub(super) attempt: Arc<AttemptPartitions>,
    pub(super) spill: Option<Arc<dyn SpillRuntime>>,
    pub(super) shards: Vec<Mutex<SpillShardState>>,
    pub(super) finished: bool,
}

impl ShuffleAttemptWriter {
    /// Returns the attempt identifier.
    pub fn attempt_id(&self) -> u64 {
        self.attempt.attempt_id
    }

    /// Records logical row count emitted by this producer attempt.
    pub fn add_rows(&self, rows: u64) {
        self.attempt.total_rows.fetch_add(rows, Ordering::Relaxed);
    }

    /// Appends one encoded wire chunk to `partition_id` and returns spill bytes written (`0` if
    /// kept hot in memory).
    pub fn append_wire(
        &self,
        partition_id: u16,
        bytes: Arc<Vec<u8>>,
    ) -> Result<u64, DistributedError> {
        self.append_wire_outcome(partition_id, bytes)
            .map(|o| o.spilled_bytes)
    }

    /// Appends one encoded wire chunk to `partition_id`, returning both spilled bytes and whether
    /// a new spill shard file was created.
    ///
    /// Uses the three-tier reservoir controller:
    /// 1. Admits hot chunks into the worker shuffle pool while space permits, opening the drain
    ///    gate at `>= 65%` and closing only at `<= 45%`.
    /// 2. While draining, dispatches blocks (up to `drain_block_bytes`) from the largest unconsumed
    ///    hot partition into bounded local-disk write slots (`C_local`) first, immediately
    ///    overflowing to S3 upload slots (`C_s3`) whenever local disk reaches `>= 80%`, hits
    ///    `ENOSPC`/error, or all local write slots are busy.
    /// 3. Applies natural backpressure when both slot queues are full and memory reaches ceiling.
    pub fn append_wire_outcome(
        &self,
        partition_id: u16,
        bytes: Arc<Vec<u8>>,
    ) -> Result<SpillWriteOutcome, DistributedError> {
        self.append_wire_for(&Default::default(), partition_id, bytes)
    }

    pub(crate) fn append_wire_for(
        &self,
        tenant: &goose_ir::TenantTag,
        partition_id: u16,
        bytes: Arc<Vec<u8>>,
    ) -> Result<SpillWriteOutcome, DistributedError> {
        self.attempt.check_open()?;
        let p_idx = usize::from(partition_id);
        if p_idx >= self.attempt.partitions.len() {
            return Err(DistributedError::internal(format!(
                "Shuffle partition {partition_id} out of range ({})",
                self.attempt.num_partitions
            )));
        }
        let wire_len = u32::try_from(bytes.len())
            .map_err(|_| DistributedError::internal("Encoded shuffle chunk exceeds 4 GiB limit"))?;
        let has_drain_tier = if self.attempt.consume_once {
            self.spill.is_some()
        } else {
            self.spill.is_some() || self.attempt.overflow_store.is_some()
        };
        let force_spill = self.store.force_spill && has_drain_tier;
        let cap = bytes.capacity();
        let mut mem_err = None;
        if !force_spill {
            loop {
                self.attempt.check_open()?;
                let mut reservation = MemoryReservation::new(
                    Some(self.store.pool.clone()),
                    "ShufflePartitionHotChunk",
                );
                match reservation.try_grow(cap) {
                    Ok(()) => {
                        let mut part = self.attempt.partitions[p_idx].lock();
                        self.attempt.check_open()?;
                        self.store
                            .reservoir
                            .observe_hot_admit(cap, self.store.pool.reserved_bytes());
                        let hot_guard = Arc::new(HotMemGuard {
                            reservoir: Arc::clone(&self.store.reservoir),
                            pool: Arc::clone(&self.store.pool),
                            bytes: cap,
                            transferred: AtomicBool::new(false),
                        });
                        let payload = ChunkPayload::from_reserved(ChargedWireBytes {
                            bytes,
                            _reservation: reservation,
                            _hot_guard: Arc::clone(&hot_guard),
                        });
                        let prev_readable = part.readable_bytes;
                        part.push_chunk(
                            wire_len,
                            ChunkLoc::HotWire {
                                payload,
                                hot_guard,
                                mem_bytes: cap,
                            },
                        );
                        let advanced = part.readable_bytes > prev_readable;
                        drop(part);
                        if advanced {
                            self.attempt.notify_waiters();
                        }
                        if !self.attempt.consume_once
                            && has_drain_tier
                            && self.store.reservoir.is_draining()
                        {
                            self.try_dispatch_drains(tenant, 0);
                        }
                        return Ok(SpillWriteOutcome::default());
                    }
                    Err(err) => {
                        drop(reservation);
                        if self.attempt.consume_once {
                            if has_drain_tier {
                                match self.write_direct_chunk(p_idx, wire_len, Arc::clone(&bytes)) {
                                    Ok(outcome) => return Ok(outcome),
                                    Err(spill_err)
                                        if cap <= self.store.pool.limit_bytes()
                                            && !matches!(
                                                spill_err.code,
                                                goose_ir::ErrorCode::Cancelled
                                                    | goose_ir::ErrorCode::Timeout
                                            ) => {}
                                    Err(spill_err) => return Err(spill_err),
                                }
                            }
                            if cap <= self.store.pool.limit_bytes() {
                                let mut guard = self.store.space_mu.lock();
                                self.attempt.check_open()?;
                                let wait = QueryDeadline::current().cap(Duration::from_millis(5));
                                if wait.is_zero() {
                                    return Err(DistributedError::cancelled(
                                        "Query deadline expired",
                                    ));
                                }
                                self.store.space_cv.wait_for(&mut guard, wait);
                                continue;
                            }
                        }
                        if !self.attempt.consume_once && has_drain_tier {
                            let dispatched = self.try_dispatch_drains(tenant, cap);
                            let has_inflight = *self.attempt.inflight_drains.count.lock() > 0
                                || self.store.reservoir.has_inflight_slots();
                            if (dispatched || has_inflight) && cap <= self.store.pool.limit_bytes()
                            {
                                self.attempt.check_open()?;
                                let wait = QueryDeadline::current().cap(Duration::from_millis(5));
                                if wait.is_zero() {
                                    return Err(DistributedError::cancelled(
                                        "Query deadline expired",
                                    ));
                                }
                                self.store.reservoir.wait_for_slot_or_space(wait);
                                continue;
                            }
                        }
                        mem_err = Some(err);
                        break;
                    }
                }
            }
        }

        if !has_drain_tier {
            let err = mem_err.expect("hot reservation must fail when no drain tier is configured");
            return Err((*err).clone());
        }

        // Direct slot-routed write (`force_spill` or single chunk exceeding pool ceiling).
        self.write_direct_chunk(p_idx, wire_len, bytes)
    }

    fn is_local_disk_over_80pct(&self) -> bool {
        self.spill.as_ref().is_some_and(|rt| {
            rt.local_disk_usage().is_some_and(|(used, cap)| {
                cap == 0
                    || used.saturating_mul(100) >= cap.saturating_mul(SHUFFLE_LOCAL_DISK_CAP_PCT)
            })
        })
    }

    /// Writes a single chunk directly through the bounded local/S3 slot router (used when
    /// `force_spill` is active or a single chunk exceeds the hot memory ceiling).
    fn write_direct_chunk(
        &self,
        p_idx: usize,
        wire_len: u32,
        bytes: Arc<Vec<u8>>,
    ) -> Result<SpillWriteOutcome, DistributedError> {
        let block_bytes = bytes.len().max(1);
        let has_local = self.spill.is_some();
        let has_s3 = !self.attempt.consume_once && self.attempt.overflow_store.is_some();
        let mut slot_guard = loop {
            self.attempt.check_open()?;
            let over_80 = self.is_local_disk_over_80pct();
            match self.store.reservoir.try_acquire_drain_slot_outcome(
                &self.store.pool,
                crate::distributed::shuffle_reservoir::DrainSlotRequest {
                    block_bytes,
                    has_local_spill: has_local,
                    disk_over_80pct: over_80,
                    has_s3,
                    from_hot: false,
                    force_drain: true,
                },
            ) {
                crate::distributed::shuffle_reservoir::DrainSlotAttempt::Acquired(guard) => {
                    break guard;
                }
                crate::distributed::shuffle_reservoir::DrainSlotAttempt::Busy => {}
                crate::distributed::shuffle_reservoir::DrainSlotAttempt::NoEligibleTier => {
                    return Err(DistributedError::new(
                        goose_ir::ErrorCode::QuotaExceeded,
                        "No eligible shuffle spill tier available (local spill disk unavailable and no remote shuffle store)",
                    ));
                }
            }
            let wait = QueryDeadline::current().cap(Duration::from_millis(5));
            if wait.is_zero() {
                return Err(DistributedError::cancelled("Query deadline expired"));
            }
            self.store.reservoir.wait_for_slot_or_space(wait);
        };

        if slot_guard.route() == DrainRoute::Local {
            let spill = self.spill.as_ref().expect("local spill present");
            if self.attempt.consume_once {
                let write_res =
                    (|| -> Result<(Arc<dyn SpillFileReader>, u64), DistributedError> {
                        self.attempt.check_open()?;
                        let mut writer = spill
                            .create_spill_file("exchange")
                            .map_err(|e| DistributedError::from_io_value(&e))?;
                        let written = writer
                            .write_wire_chunk(&bytes)
                            .map_err(|e| DistributedError::from_io_value(&e))?;
                        let reader: Arc<dyn SpillFileReader> = Arc::from(
                            writer
                                .finish()
                                .map_err(|e| DistributedError::from_io_value(&e))?,
                        );
                        Ok((reader, written))
                    })();
                match write_res {
                    Ok((reader, spilled_bytes)) => {
                        slot_guard.complete_ok(spilled_bytes);
                        let mut part = self.attempt.partitions[p_idx].lock();
                        self.attempt.check_open()?;
                        let prev_readable = part.readable_bytes;
                        part.push_chunk(
                            wire_len,
                            ChunkLoc::Spilled {
                                reader,
                                chunk_idx: 0,
                            },
                        );
                        let advanced = part.readable_bytes > prev_readable;
                        drop(part);
                        if advanced {
                            self.attempt.notify_waiters();
                        }
                        return Ok(SpillWriteOutcome {
                            spilled_bytes,
                            created_file: true,
                        });
                    }
                    Err(local_err) => {
                        if matches!(
                            local_err.code,
                            goose_ir::ErrorCode::Cancelled | goose_ir::ErrorCode::Timeout
                        ) {
                            slot_guard.complete_aborted();
                        } else {
                            slot_guard.complete_local_disk_error();
                        }
                        return Err(local_err);
                    }
                }
            }
            let shard_idx = p_idx % self.shards.len();
            let write_res = (|| -> Result<(usize, u64, bool), DistributedError> {
                let mut shard = self.shards[shard_idx].lock();
                self.attempt.check_open()?;
                let mut created = false;
                if shard.writer.is_none() {
                    shard.writer = Some(
                        spill
                            .create_spill_file("exchange")
                            .map_err(|e| DistributedError::from_io_value(&e))?,
                    );
                    created = true;
                }
                let writer = shard.writer.as_mut().expect("opened shard spill writer");
                let written = writer
                    .write_wire_chunk(&bytes)
                    .map_err(|e| DistributedError::from_io_value(&e))?;
                let idx = shard.chunk_count;
                shard.chunk_count += 1;
                Ok((idx, written, created))
            })();
            match write_res {
                Ok((chunk_idx, spilled_bytes, created_file)) => {
                    slot_guard.complete_ok(spilled_bytes);
                    let mut part = self.attempt.partitions[p_idx].lock();
                    self.attempt.check_open()?;
                    part.push_chunk(
                        wire_len,
                        ChunkLoc::PendingSpill {
                            shard_idx,
                            chunk_idx,
                        },
                    );
                    return Ok(SpillWriteOutcome {
                        spilled_bytes,
                        created_file,
                    });
                }
                Err(local_err) => {
                    if matches!(
                        local_err.code,
                        goose_ir::ErrorCode::Cancelled | goose_ir::ErrorCode::Timeout
                    ) {
                        slot_guard.complete_aborted();
                        return Err(local_err);
                    }
                    slot_guard.complete_local_disk_error();
                    if !has_s3 {
                        return Err(local_err);
                    }
                    // Local disk hit ENOSPC or I/O failure: seamlessly fall back to S3 slot.
                    slot_guard = acquire_s3_failover_slot(&self.store, &self.attempt, block_bytes)?;
                }
            }
        }

        // Write single chunk to S3 overflow object (`slot_guard` releases the S3 slot on any
        // early return, cancel, or error).
        let s3_store = self
            .attempt
            .overflow_store
            .as_ref()
            .expect("s3 overflow store present");
        let byte_offset = {
            let mut part = self.attempt.partitions[p_idx].lock();
            self.attempt.check_open()?;
            part.push_chunk(wire_len, ChunkLoc::Draining)
        };
        let payload = ChunkPayload::from_arc_vec(bytes);
        let upload_res = self.upload_remote_block(
            s3_store.as_ref(),
            p_idx as u16,
            byte_offset,
            byte_offset.saturating_add(u64::from(wire_len.max(1))),
            &[(byte_offset, payload)],
        );
        match upload_res {
            Ok(ext) => {
                slot_guard.complete_ok(u64::from(ext.wire_len));
                self.attempt.remote_extents.lock().push(ext);
                let mut part = self.attempt.partitions[p_idx].lock();
                if let Ok(c_idx) = part
                    .chunks
                    .binary_search_by_key(&byte_offset, |c| c.byte_offset)
                    && let Some(c) = part.chunks.get_mut(c_idx)
                    && matches!(c.loc, ChunkLoc::Draining)
                {
                    c.loc = ChunkLoc::RemoteOverflow;
                    part.pending_spill_count = part.pending_spill_count.saturating_sub(1);
                }
                let advanced = part.refresh_readable();
                drop(part);
                if advanced {
                    self.attempt.notify_waiters();
                }
                Ok(SpillWriteOutcome::default())
            }
            Err(err) => {
                slot_guard.complete_aborted();
                let mut part = self.attempt.partitions[p_idx].lock();
                if let Ok(c_idx) = part
                    .chunks
                    .binary_search_by_key(&byte_offset, |c| c.byte_offset)
                    && matches!(part.chunks[c_idx].loc, ChunkLoc::Draining)
                {
                    part.pending_spill_count = part.pending_spill_count.saturating_sub(1);
                    if c_idx + 1 == part.chunks.len() {
                        part.chunks.pop_back();
                        part.total_bytes = byte_offset;
                    }
                }
                let advanced = part.refresh_readable();
                drop(part);
                if advanced {
                    self.attempt.notify_waiters();
                }
                Err(err)
            }
        }
    }

    fn upload_remote_block(
        &self,
        store: &dyn goose_vector::ShuffleStore,
        partition_id: u16,
        start_offset: u64,
        end_offset: u64,
        chunks: &[(u64, ChunkPayload)],
    ) -> Result<RemoteBlockExtent, DistributedError> {
        upload_remote_block_to_store(
            store,
            self.attempt.job_id,
            self.attempt.producer_id,
            partition_id,
            start_offset,
            end_offset,
            chunks,
        )
    }

    /// Dispatches contiguous hot blocks (up to `drain_block_bytes`) from the largest unconsumed
    /// partition into open local-disk or S3 write slots on the background drain pool.
    /// When `needed_bytes > 0`, forces draining even below the `65%` watermark until the pool has
    /// at least `needed_bytes` available.
    /// Returns `true` if at least one block was dispatched.
    fn try_dispatch_drains(&self, tenant: &goose_ir::TenantTag, needed_bytes: usize) -> bool {
        struct InflightDrainGuard {
            drains: Arc<super::InflightDrains>,
            reservoir: Arc<WorkerShuffleReservoir>,
        }
        impl Drop for InflightDrainGuard {
            fn drop(&mut self) {
                let mut n = self.drains.count.lock();
                *n = n.saturating_sub(1);
                if *n == 0 {
                    self.drains.done_cv.notify_all();
                }
                self.reservoir.notify_all();
            }
        }
        struct DrainTaskPayload {
            store: Arc<ShufflePartitionStore>,
            attempt: Arc<AttemptPartitions>,
            spill: Option<Arc<dyn SpillRuntime>>,
            slot_guard: crate::distributed::shuffle_reservoir::DrainSlotGuard,
            block_mem: usize,
            p_idx: usize,
            start_offset: u64,
            end_offset: u64,
            items: Vec<(u64, ChunkLoc)>,
            host_ctx: Arc<GlobalContext>,
            deadline: QueryDeadline,
            tenant: goose_ir::TenantTag,
        }
        struct DrainTask {
            // Field order is load-bearing: `payload` (holding strong `Arc<AttemptPartitions>`,
            // `Arc<ShufflePartitionStore>`, `Option<Arc<dyn SpillRuntime>>`, and `slot_guard`)
            // MUST drop before `_inflight_guard` decrements `inflight_drains` and notifies
            // `done_cv`, on normal return, early return, panic unwind, and unexecuted drop.
            payload: Option<DrainTaskPayload>,
            _inflight_guard: InflightDrainGuard,
        }

        let has_local = self.spill.is_some();
        let has_s3 = self.attempt.overflow_store.is_some();
        if !has_local && !has_s3 {
            return false;
        }
        let target_block = self.store.reservoir.config().drain_block_bytes;
        let mut dispatched_any = false;

        loop {
            let needs_space = needed_bytes > 0 && self.store.pool.available_bytes() < needed_bytes;
            if !self.store.reservoir.is_draining() && !needs_space {
                break;
            }
            if self.attempt.check_open().is_err() {
                break;
            }
            // Pick the partition with the largest hot in-memory footprint.
            let best_p = self
                .attempt
                .partitions
                .iter()
                .enumerate()
                .filter_map(|(idx, p_mu)| {
                    let hot = p_mu.lock().hot_bytes;
                    (hot > 0).then_some((idx, hot))
                })
                .max_by_key(|&(_, hot)| hot)
                .map(|(idx, _)| idx);
            let Some(p_idx) = best_p else {
                break;
            };

            let disk_over_80 = self.is_local_disk_over_80pct();
            let extracted = {
                let mut part = self.attempt.partitions[p_idx].lock();
                // Find the first hot chunk in this partition and take a contiguous run up to
                // `target_block` bytes so byte offsets form one exact contiguous range.
                let Some(first_hot) = part.chunks.iter().position(|c| {
                    matches!(c.loc, ChunkLoc::HotWire { .. } | ChunkLoc::HotLocal { .. })
                }) else {
                    part.hot_bytes = 0;
                    continue;
                };
                let mut end = first_hot;
                let mut block_mem = 0usize;
                while end < part.chunks.len() {
                    let mem = match &part.chunks[end].loc {
                        ChunkLoc::HotWire { mem_bytes, .. }
                        | ChunkLoc::HotLocal { mem_bytes, .. } => *mem_bytes,
                        _ => break,
                    };
                    if end > first_hot && block_mem.saturating_add(mem) > target_block {
                        break;
                    }
                    block_mem = block_mem.saturating_add(mem);
                    end += 1;
                }
                if block_mem == 0 {
                    break;
                }
                let Some(slot_guard) = self.store.reservoir.try_acquire_drain_slot(
                    &self.store.pool,
                    crate::distributed::shuffle_reservoir::DrainSlotRequest {
                        block_bytes: block_mem,
                        has_local_spill: has_local,
                        disk_over_80pct: disk_over_80,
                        has_s3,
                        from_hot: true,
                        force_drain: needs_space,
                    },
                ) else {
                    break;
                };
                let start_offset = part.chunks[first_hot].byte_offset;
                let last = &part.chunks[end - 1];
                let end_offset = last.byte_offset.saturating_add(u64::from(last.byte_len));
                let mut items: Vec<(u64, ChunkLoc)> = Vec::with_capacity(end - first_hot);
                for chunk in part.chunks.iter_mut().take(end).skip(first_hot) {
                    let prev = std::mem::replace(&mut chunk.loc, ChunkLoc::Draining);
                    match &prev {
                        ChunkLoc::HotWire { hot_guard, .. }
                        | ChunkLoc::HotLocal { hot_guard, .. } => {
                            hot_guard.mark_transferred();
                        }
                        _ => {}
                    }
                    items.push((chunk.byte_offset, prev));
                }
                part.hot_bytes = part.hot_bytes.saturating_sub(block_mem);
                part.pending_spill_count += items.len();
                (slot_guard, block_mem, start_offset, end_offset, items)
            };

            let (slot_guard, block_mem, start_offset, end_offset, items) = extracted;
            *self.attempt.inflight_drains.count.lock() += 1;
            let drain_task = DrainTask {
                payload: Some(DrainTaskPayload {
                    store: Arc::clone(&self.store),
                    attempt: Arc::clone(&self.attempt),
                    spill: self.spill.clone(),
                    slot_guard,
                    block_mem,
                    p_idx,
                    start_offset,
                    end_offset,
                    items,
                    host_ctx: GlobalContext::current(),
                    deadline: QueryDeadline::current(),
                    tenant: tenant.clone(),
                }),
                _inflight_guard: InflightDrainGuard {
                    drains: Arc::clone(&self.attempt.inflight_drains),
                    reservoir: Arc::clone(&self.store.reservoir),
                },
            };
            dispatched_any = true;

            // Both `payload` and `_inflight_guard` are packed into `DrainTask` BEFORE pushing onto
            // the drain pool so normal completion, early error return, panic unwinding, and
            // unexecuted drop all release `attempt`, `store`, `spill`, and `slot_guard` BEFORE
            // decrementing `inflight_drains` and waking `done_cv`.
            fn execute_drain_task(payload: DrainTaskPayload) {
                let DrainTaskPayload {
                    store,
                    attempt,
                    spill,
                    mut slot_guard,
                    block_mem,
                    p_idx,
                    start_offset,
                    end_offset,
                    items,
                    host_ctx,
                    deadline,
                    tenant,
                } = payload;
                let _host = host_ctx.enter();
                let _tenant = tenant.enter();
                let _deadline = deadline.enter();
                let _interrupt = goose_vector::io_scheduler::InterruptScope::enter(&[
                    &attempt.cancelled,
                    &attempt.cleared,
                ]);

                let release_pending_on_error = |offsets: &[u64]| {
                    let mut part = attempt.partitions[p_idx].lock();
                    for &offset in offsets {
                        if let Ok(c_idx) =
                            part.chunks.binary_search_by_key(&offset, |c| c.byte_offset)
                            && matches!(part.chunks[c_idx].loc, ChunkLoc::Draining)
                        {
                            part.pending_spill_count = part.pending_spill_count.saturating_sub(1);
                        }
                    }
                    part.refresh_readable();
                };

                // Materialize any `HotLocal` row batches into wire payloads before writing.
                let all_offsets: Vec<u64> = items.iter().map(|&(offset, _)| offset).collect();
                let mut wire_items: Vec<(u64, ChunkPayload)> = Vec::with_capacity(items.len());
                for (offset, loc) in items {
                    match loc {
                        ChunkLoc::HotWire { payload, .. } => {
                            wire_items.push((offset, payload));
                        }
                        ChunkLoc::HotLocal { batch, wire, .. } => {
                            let payload = match encode_hot_local_payload(&batch, &wire) {
                                Ok(payload) => payload,
                                Err(dist_err) => {
                                    slot_guard.complete_aborted();
                                    release_pending_on_error(&all_offsets);
                                    attempt.record_drain_error(dist_err);
                                    return;
                                }
                            };
                            wire_items.push((offset, payload));
                        }
                        _ => {}
                    }
                }

                if slot_guard.route() == DrainRoute::Local {
                    let local_res =
                        (|| -> Result<(Arc<dyn SpillFileReader>, u64), DistributedError> {
                            attempt.check_open()?;
                            let spill_rt = spill.as_ref().ok_or_else(|| {
                                DistributedError::internal("Missing local spill runtime for drain")
                            })?;
                            let mut writer = spill_rt
                                .create_spill_file("exchange")
                                .map_err(|e| DistributedError::from_io_value(&e))?;
                            let mut written = 0u64;
                            for (_, payload) in &wire_items {
                                attempt.check_open()?;
                                written = written.saturating_add(
                                    writer
                                        .write_wire_chunk(payload.as_ref())
                                        .map_err(|e| DistributedError::from_io_value(&e))?,
                                );
                            }
                            let reader: Arc<dyn SpillFileReader> = Arc::from(
                                writer
                                    .finish()
                                    .map_err(|e| DistributedError::from_io_value(&e))?,
                            );
                            Ok((reader, written))
                        })();
                    match local_res {
                        Ok((reader, written)) => {
                            let advanced = {
                                let mut part = attempt.partitions[p_idx].lock();
                                for (local_idx, &(offset, _)) in wire_items.iter().enumerate() {
                                    if let Ok(c_idx) =
                                        part.chunks.binary_search_by_key(&offset, |c| c.byte_offset)
                                        && let Some(slot) = part.chunks.get_mut(c_idx)
                                        && matches!(slot.loc, ChunkLoc::Draining)
                                    {
                                        slot.loc = ChunkLoc::Spilled {
                                            reader: Arc::clone(&reader),
                                            chunk_idx: local_idx,
                                        };
                                        part.pending_spill_count =
                                            part.pending_spill_count.saturating_sub(1);
                                    }
                                }
                                part.refresh_readable()
                            };
                            if advanced {
                                attempt.notify_waiters();
                            }
                            attempt
                                .async_spilled_bytes
                                .fetch_add(written, Ordering::Relaxed);
                            attempt.async_spill_files.fetch_add(1, Ordering::Relaxed);
                            drop(wire_items);
                            slot_guard.complete_ok(written);
                            return;
                        }
                        Err(local_err) => {
                            if matches!(
                                local_err.code,
                                goose_ir::ErrorCode::Cancelled | goose_ir::ErrorCode::Timeout
                            ) {
                                drop(wire_items);
                                slot_guard.complete_aborted();
                                release_pending_on_error(&all_offsets);
                                attempt.record_drain_error(local_err);
                                return;
                            }
                            slot_guard.complete_local_disk_error();
                            if attempt.overflow_store.is_none() {
                                drop(wire_items);
                                release_pending_on_error(&all_offsets);
                                attempt.record_drain_error(local_err);
                                return;
                            }
                            // Failover the exact same block to an S3 upload slot on ENOSPC/disk
                            // error.
                            slot_guard = match acquire_s3_failover_slot(&store, &attempt, block_mem)
                            {
                                Ok(guard) => guard,
                                Err(err) => {
                                    drop(wire_items);
                                    release_pending_on_error(&all_offsets);
                                    attempt.record_drain_error(err);
                                    return;
                                }
                            };
                        }
                    }
                }

                if slot_guard.route() == DrainRoute::S3 {
                    let s3_res = (|| -> Result<RemoteBlockExtent, DistributedError> {
                        attempt.check_open()?;
                        let s3_store = attempt.overflow_store.as_ref().ok_or_else(|| {
                            DistributedError::internal("Missing object store for S3 overflow drain")
                        })?;
                        upload_remote_block_to_store(
                            s3_store.as_ref(),
                            attempt.job_id,
                            attempt.producer_id,
                            p_idx as u16,
                            start_offset,
                            end_offset,
                            &wire_items,
                        )
                    })();
                    match s3_res {
                        Ok(ext) => {
                            attempt.remote_extents.lock().push(ext);
                            let advanced = {
                                let mut part = attempt.partitions[p_idx].lock();
                                for &(offset, _) in &wire_items {
                                    if let Ok(c_idx) =
                                        part.chunks.binary_search_by_key(&offset, |c| c.byte_offset)
                                        && let Some(slot) = part.chunks.get_mut(c_idx)
                                        && matches!(slot.loc, ChunkLoc::Draining)
                                    {
                                        slot.loc = ChunkLoc::RemoteOverflow;
                                        part.pending_spill_count =
                                            part.pending_spill_count.saturating_sub(1);
                                    }
                                }
                                part.refresh_readable()
                            };
                            if advanced {
                                attempt.notify_waiters();
                            }
                            drop(wire_items);
                            slot_guard.complete_ok(u64::from(ext.wire_len));
                        }
                        Err(err) => {
                            drop(wire_items);
                            slot_guard.complete_aborted();
                            release_pending_on_error(&all_offsets);
                            attempt.record_drain_error(err);
                        }
                    }
                }
            }
            let task: crate::global::PullPrefetchTask = Box::new(move |_execute: bool| {
                let mut drain_task = drain_task;
                if let Some(payload) = drain_task.payload.take() {
                    execute_drain_task(payload);
                }
            });

            let drain_pool = crate::ExecGlobalContext::current().shuffle_drain_pool();
            if let Err(err) = drain_pool.push(task) {
                let (task, _) = err.into_item_and_wire_error("Shuffle drain pool");
                task(true);
            }
        }
        dispatched_any
    }

    /// Returns cumulative local spill bytes and files written by background drain tasks.
    pub fn async_spill_stats(&self) -> (u64, u64) {
        (
            self.attempt.async_spilled_bytes.load(Ordering::Relaxed),
            self.attempt.async_spill_files.load(Ordering::Relaxed),
        )
    }

    /// Stores a local [`RowVector`] zero-copy for same-worker consumers while the shuffle
    /// reservoir remains below its high-watermark drain threshold (`65%` of pool limit) and not
    /// actively draining down to the `45%` low watermark. Returns `Ok(true)` if admitted locally,
    /// or `Ok(false)` if the caller should encode and call [`Self::append_wire`].
    pub fn try_append_local_rows(
        &self,
        partition_id: u16,
        batch: &RowVector,
    ) -> Result<bool, DistributedError> {
        self.try_append_local_for(&Default::default(), partition_id, batch)
    }

    pub(crate) fn try_append_local_for(
        &self,
        tenant: &goose_ir::TenantTag,
        partition_id: u16,
        batch: &RowVector,
    ) -> Result<bool, DistributedError> {
        self.attempt.check_open()?;
        let p_idx = usize::from(partition_id);
        if p_idx >= self.attempt.partitions.len() {
            return Err(DistributedError::internal(format!(
                "Shuffle partition {partition_id} out of range ({})",
                self.attempt.num_partitions
            )));
        }
        let has_drain_tier = if self.attempt.consume_once {
            self.spill.is_some()
        } else {
            self.spill.is_some() || self.attempt.overflow_store.is_some()
        };
        if self.store.force_spill && has_drain_tier {
            return Ok(false);
        }
        if self.store.reservoir.is_draining() {
            return Ok(false);
        }
        let cap = self.store.reservoir.config().high_watermark;
        if self.store.pool.reserved_bytes() >= cap {
            return Ok(false);
        }
        let wire_charge =
            MemoryReservation::new(Some(self.store.pool.clone()), "ShufflePartitionLocalEncode");
        let compact = batch.compact();
        let Ok(row_charge) = crate::spill_buffer::charge_batch(
            &compact,
            Some(self.store.pool.clone()),
            "ShufflePartitionLocalRows",
            None,
        ) else {
            return Ok(false);
        };
        if self.store.pool.reserved_bytes() >= cap {
            return Ok(false);
        }
        let mem_bytes = row_charge.bytes().max(1);
        let logical_len = u32::try_from(compact.approx_memory_bytes().max(1)).unwrap_or(u32::MAX);
        let mut part = self.attempt.partitions[p_idx].lock();
        self.attempt.check_open()?;
        self.store
            .reservoir
            .observe_hot_admit(mem_bytes, self.store.pool.reserved_bytes());
        let hot_guard = Arc::new(HotMemGuard {
            reservoir: Arc::clone(&self.store.reservoir),
            pool: Arc::clone(&self.store.pool),
            bytes: mem_bytes,
            transferred: AtomicBool::new(false),
        });
        let prev_readable = part.readable_bytes;
        part.push_chunk(
            logical_len,
            ChunkLoc::HotLocal {
                batch: compact,
                _row_charge: Arc::new(row_charge),
                wire_charge: Arc::new(Mutex::new(wire_charge)),
                wire: Arc::new(Mutex::new(None)),
                hot_guard,
                mem_bytes,
            },
        );
        let advanced = part.readable_bytes > prev_readable;
        drop(part);
        if advanced {
            self.attempt.notify_waiters();
        }
        if !self.attempt.consume_once && has_drain_tier && self.store.reservoir.is_draining() {
            self.try_dispatch_drains(tenant, 0);
        }
        Ok(true)
    }

    /// Seals every open spill shard writer atomically, waits for any in-flight async drain
    /// blocks, advances every partition's readable watermark to EOF, wakes waiting pipelined
    /// consumers, and returns the compact `P x 8B` [`CompactPartitionTable`].
    pub fn seal(mut self) -> Result<CompactPartitionTable, DistributedError> {
        match self.seal_inner() {
            Ok(table) => Ok(table),
            Err(err) => {
                self.abort(err.clone());
                Err(err)
            }
        }
    }

    /// Seals this attempt and returns `(table, async_spilled_bytes, async_spill_files)` after
    /// all background drain writes have completed.
    pub fn seal_with_async_stats(
        mut self,
    ) -> Result<(CompactPartitionTable, u64, u64), DistributedError> {
        match self.seal_inner() {
            Ok(table) => {
                let (bytes, files) = self.async_spill_stats();
                Ok((table, bytes, files))
            }
            Err(err) => {
                self.abort(err.clone());
                Err(err)
            }
        }
    }

    fn seal_inner(&mut self) -> Result<CompactPartitionTable, DistributedError> {
        self.attempt.wait_for_inflight_drains();
        self.attempt.check_open()?;
        let mut sealed_readers: Vec<Option<Arc<dyn SpillFileReader>>> =
            Vec::with_capacity(self.shards.len());
        for shard_mu in std::mem::take(&mut self.shards) {
            let shard = shard_mu.into_inner();
            if let Some(writer) = shard.writer {
                self.attempt.check_open()?;
                let reader: Arc<dyn SpillFileReader> = Arc::from(
                    writer
                        .finish()
                        .map_err(|e| DistributedError::from_io_value(&e))?,
                );
                sealed_readers.push(Some(reader));
            } else {
                sealed_readers.push(None);
            }
        }

        let mut partition_bytes = Vec::with_capacity(self.attempt.partitions.len());
        let mut has_local_chunks = false;
        for part_mu in &self.attempt.partitions {
            let mut part = part_mu.lock();
            for chunk in &mut part.chunks {
                if matches!(chunk.loc, ChunkLoc::Draining) {
                    return Err(DistributedError::internal(
                        "Shuffle partition still contains an unsettled draining chunk at seal",
                    ));
                }
                if let ChunkLoc::PendingSpill {
                    shard_idx,
                    chunk_idx,
                } = chunk.loc
                {
                    let reader = sealed_readers
                        .get(shard_idx)
                        .and_then(|r| r.as_ref())
                        .ok_or_else(|| {
                            DistributedError::internal("Missing sealed shuffle spill shard reader")
                        })?;
                    chunk.loc = ChunkLoc::Spilled {
                        reader: Arc::clone(reader),
                        chunk_idx,
                    };
                }
                if !matches!(chunk.loc, ChunkLoc::RemoteOverflow) {
                    has_local_chunks = true;
                }
            }
            part.pending_spill_count = 0;
            part.readable_bytes = part.total_bytes;
            part.sealed = true;
            partition_bytes.push(part.total_bytes);
        }

        let mut remote_extents = self.attempt.remote_extents.lock().clone();
        remote_extents.sort_by_key(|e| (e.partition_id, e.start_offset));

        self.attempt.sealed.store(true, Ordering::Release);
        self.finished = true;
        self.attempt.notify_waiters();

        Ok(CompactPartitionTable {
            attempt_id: self.attempt.attempt_id,
            producer_id: self.attempt.producer_id,
            total_rows: self.attempt.total_rows.load(Ordering::Relaxed),
            partition_bytes,
            has_local_chunks,
            remote_extents,
        })
    }

    /// Explicitly aborts the attempt, dropping unsealed spill writers and waking all waiters.
    pub fn abort(mut self, err: DistributedError) {
        self.finished = true;
        self.shards.clear();
        if self.attempt.consume_once {
            self.store
                .aborted_attempts
                .lock()
                .insert((self.attempt.job_id, self.attempt.attempt_id), err.clone());
        }
        *self.attempt.aborted.lock() = Some(err);
        self.attempt.notify_waiters();
        self.store.notify_attempt_change();
        self.store.notify_space();
        self.store.reservoir.notify_all();
        self.attempt.wait_for_inflight_drains();
        self.store
            .discard_attempt(self.attempt.job_id, self.attempt.attempt_id);
    }
}

impl Drop for ShuffleAttemptWriter {
    fn drop(&mut self) {
        if !self.finished {
            self.shards.clear();
            let err = {
                let mut aborted = self.attempt.aborted.lock();
                if aborted.is_none() {
                    *aborted = Some(DistributedError::cancelled(
                        "Shuffle producer attempt dropped before sealing",
                    ));
                }
                aborted.clone().expect("populated above")
            };
            if self.attempt.consume_once {
                self.store
                    .aborted_attempts
                    .lock()
                    .insert((self.attempt.job_id, self.attempt.attempt_id), err);
            }
            self.attempt.notify_waiters();
            self.store.notify_attempt_change();
            self.store.notify_space();
            self.store.reservoir.notify_all();
            self.attempt.wait_for_inflight_drains();
            self.store
                .discard_attempt(self.attempt.job_id, self.attempt.attempt_id);
        }
    }
}

pub(super) fn upload_remote_block_to_store(
    store: &dyn goose_vector::ShuffleStore,
    job_id: u64,
    producer_id: u32,
    partition_id: u16,
    start_offset: u64,
    end_offset: u64,
    chunks: &[(u64, ChunkPayload)],
) -> Result<RemoteBlockExtent, DistributedError> {
    let encoded = encode_remote_block(chunks)?;
    let wire_len = u32::try_from(encoded.len())
        .map_err(|_| DistributedError::internal("Remote shuffle overflow block exceeds 4 GiB"))?;
    let segment_attempt = super::super::cluster::next_distributed_job_id();
    let seg_id = goose_vector::ShuffleSegmentId {
        job: job_id,
        attempt: segment_attempt,
        fragment: producer_id,
    };
    store.register_attempt(seg_id);
    let mut writer = store
        .segment_writer_concurrent(seg_id, 1)
        .map_err(|e| DistributedError::from_io_value(&e))?;
    writer
        .append(encoded)
        .map_err(|e| DistributedError::from_io_value(&e))?;
    writer
        .finish()
        .map_err(|e| DistributedError::from_io_value(&e))?;
    Ok(RemoteBlockExtent {
        partition_id,
        start_offset,
        end_offset,
        segment_attempt,
        segment_fragment: producer_id,
        wire_len,
    })
}

fn acquire_s3_failover_slot(
    store: &ShufflePartitionStore,
    attempt: &AttemptPartitions,
    block_bytes: usize,
) -> Result<crate::distributed::shuffle_reservoir::DrainSlotGuard, DistributedError> {
    loop {
        attempt.check_open()?;
        if let Some(guard) = store.reservoir.try_acquire_drain_slot(
            &store.pool,
            crate::distributed::shuffle_reservoir::DrainSlotRequest {
                block_bytes,
                has_local_spill: false,
                disk_over_80pct: true,
                has_s3: true,
                from_hot: false,
                force_drain: true,
            },
        ) {
            return Ok(guard);
        }
        let wait = QueryDeadline::current().cap(Duration::from_millis(5));
        if wait.is_zero() {
            return Err(DistributedError::cancelled("Query deadline expired"));
        }
        store.reservoir.wait_for_slot_or_space(wait);
    }
}
