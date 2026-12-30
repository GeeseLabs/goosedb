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

//! Unified pull-based `ShufflePartitionStore` and compact `P x 8B` exchange directories.
//!
//! Replaces the legacy Push + Credit + `RetainedFrames` per-chunk HashMap design with one
//! byte-addressed partition stream per `(job_id, attempt_id, partition_id)`:
//! - **3-tier backing**: hot worker shuffle memory -> bounded coalesced shard writers on
//!   `SpillRuntime` (async local NVMe, diskless object store, or seamless tiered overflow).
//! - **Pipelined-over-pull**: hot chunks become readable immediately while the producer is still
//!   running; if a partition spills, the readable watermark pauses at the first pending spill chunk
//!   until `seal()` commits the spill readers atomically, preserving FIFO order.
//! - **Compact directory (`P x 8B`)**: each producer reports one compact byte-length table per
//!   stage; the coordinator freezes it once into `Arc<[u8]>` for zero-copy broadcast to all
//!   downstream workers.
//! - **Exact byte-range skew slicing**: a chunk starting at `chunk.byte_offset` belongs to the
//!   unique slice `[start_offset, end_offset)` with `start_offset <= chunk.byte_offset <
//!   end_offset`, guaranteeing zero duplicates and zero dropped rows without shipping per-chunk
//!   offsets.

mod directory;
mod reader;
mod wire;
mod writer;

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use parking_lot::Condvar;
use parking_lot::Mutex;

pub use self::directory::ExchangeDirectory;
pub use self::directory::PartitionByteSlice;
pub use self::directory::PreSerializedDirectory;
#[cfg(feature = "test-utils")]
pub use self::directory::ProducerPartitionEntry;
#[cfg(feature = "test-utils")]
pub(crate) use self::reader::PendingConsumeReclaim;
pub use self::reader::ShufflePartitionStore;
pub use self::wire::CompactPartitionTable;
pub use self::wire::FetchChunkRequest;
pub use self::wire::FetchChunkResponse;
pub use self::wire::FetchStatus;
pub use self::wire::LocalFetchItem;
pub use self::wire::LocalFetchResponse;
pub use self::wire::RemoteBlockExtent;
pub use self::wire::SpillWriteOutcome;
pub(crate) use self::wire::decode_remote_block_slice;
use self::wire::encode_hot_local_payload;
pub(crate) use self::wire::encode_remote_block;
use self::wire::encode_row_vector_wire;
pub use self::writer::ShuffleAttemptWriter;
use crate::distributed::DistributedError;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::shuffle_reservoir::WorkerShuffleReservoir;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// Maximum coalesced spill shard writers opened per producer attempt.
///
/// Keeping shard fanout bounded (`<= 8`) avoids opening hundreds of small scratch files while
/// still letting `SpillFileReader::read_wire_chunks` coalesce contiguous partition reads.
pub const MAX_PARTITION_SPILL_SHARDS: usize = 8;

/// Hard upper bound on partitions in a single compact exchange directory.
pub const MAX_SHUFFLE_PARTITIONS: usize = u16::MAX as usize;

/// Default maximum bytes returned in a single `FetchChunk` RPC response.
pub const DEFAULT_FETCH_BATCH_BYTES: u32 = 4 * 1024 * 1024;

/// Maximum poll wait accepted by a server handling a pipelined-over-pull `FetchChunk`.
pub const MAX_PIPELINED_WAIT_MS: u64 = 50;

pub(crate) struct HotMemGuard {
    pub(crate) reservoir: Arc<WorkerShuffleReservoir>,
    pub(crate) pool: Arc<MemoryPool>,
    pub(crate) bytes: usize,
    pub(crate) transferred: AtomicBool,
}

impl HotMemGuard {
    fn mark_transferred(&self) {
        self.transferred.store(true, Ordering::Release);
    }
}

impl Drop for HotMemGuard {
    fn drop(&mut self) {
        if !self.transferred.swap(true, Ordering::AcqRel) {
            self.reservoir
                .observe_hot_release(self.bytes, self.pool.reserved_bytes());
        }
    }
}

pub(crate) struct ChargedWireBytes {
    pub(crate) bytes: Arc<Vec<u8>>,
    pub(crate) _reservation: MemoryReservation,
    pub(crate) _hot_guard: Arc<HotMemGuard>,
}

impl AsRef<[u8]> for ChargedWireBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

pub(crate) struct OwnedSpan {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
    replays: Arc<ReplayWaiters>,
}

impl OwnedSpan {
    pub(crate) fn new(
        bytes: Vec<u8>,
        reservation: MemoryReservation,
        replays: Arc<ReplayWaiters>,
    ) -> Self {
        replays.state.lock().active_spans += 1;
        Self {
            bytes,
            _reservation: reservation,
            replays,
        }
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for OwnedSpan {
    fn drop(&mut self) {
        self._reservation.clear();
        let mut st = self.replays.state.lock();
        st.active_spans = st.active_spans.saturating_sub(1);
        st.epoch = st.epoch.wrapping_add(1);
        self.replays.changed.notify_all();
    }
}

pub(crate) struct SpanSlice {
    pub(crate) span: Arc<OwnedSpan>,
    pub(crate) range: std::ops::Range<usize>,
}

impl AsRef<[u8]> for SpanSlice {
    fn as_ref(&self) -> &[u8] {
        &self.span.bytes()[self.range.clone()]
    }
}

pub(crate) struct LazyWirePayload {
    pub(crate) bytes: Arc<Vec<u8>>,
    pub(crate) _reservation: Arc<Mutex<MemoryReservation>>,
}

impl AsRef<[u8]> for LazyWirePayload {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

#[derive(Clone)]
pub(crate) enum ChunkLoc {
    HotWire {
        payload: ChunkPayload,
        hot_guard: Arc<HotMemGuard>,
        mem_bytes: usize,
    },
    HotLocal {
        batch: RowVector,
        _row_charge: Arc<MemoryReservation>,
        wire_charge: Arc<Mutex<MemoryReservation>>,
        wire: Arc<Mutex<Option<Arc<Vec<u8>>>>>,
        hot_guard: Arc<HotMemGuard>,
        mem_bytes: usize,
    },

    PendingSpill {
        shard_idx: usize,
        chunk_idx: usize,
    },
    Draining,

    Spilled {
        reader: Arc<dyn SpillFileReader>,
        chunk_idx: usize,
    },
    RemoteOverflow,
}

pub(crate) struct PartitionChunk {
    pub(crate) byte_offset: u64,
    pub(crate) byte_len: u32,
    pub(crate) loc: ChunkLoc,
}

pub(crate) type SelectedChunk = (u64, u32, ChunkLoc);
pub(crate) type ChunkSelection = (Vec<SelectedChunk>, u64, FetchStatus);
pub(crate) type SpilledReadGroup = (Arc<dyn SpillFileReader>, Vec<(usize, usize, usize)>);

#[derive(Default)]
pub(crate) struct PartitionState {
    pub(crate) chunks: VecDeque<PartitionChunk>,
    pub(crate) total_bytes: u64,
    pub(crate) readable_bytes: u64,
    pub(crate) hot_bytes: usize,
    pub(crate) pending_spill_count: usize,
    pub(crate) sealed: bool,
}

impl PartitionState {
    fn push_chunk(&mut self, byte_len: u32, loc: ChunkLoc) -> u64 {
        let stride = byte_len.max(1);
        let offset = self.total_bytes;
        match &loc {
            ChunkLoc::HotWire { mem_bytes, .. } | ChunkLoc::HotLocal { mem_bytes, .. } => {
                self.hot_bytes = self.hot_bytes.saturating_add(*mem_bytes);
            }
            ChunkLoc::PendingSpill { .. } | ChunkLoc::Draining => {
                self.pending_spill_count += 1;
            }
            ChunkLoc::Spilled { .. } | ChunkLoc::RemoteOverflow => {}
        }
        self.chunks.push_back(PartitionChunk {
            byte_offset: offset,
            byte_len: stride,
            loc,
        });
        self.total_bytes = self.total_bytes.saturating_add(u64::from(stride));
        if self.pending_spill_count == 0 {
            self.readable_bytes = self.total_bytes;
        }
        offset
    }

    /// Advances `readable_bytes` to `total_bytes` once all pending/draining spill chunks settle.
    pub(crate) fn refresh_readable(&mut self) -> bool {
        if self.pending_spill_count == 0 && self.readable_bytes < self.total_bytes {
            self.readable_bytes = self.total_bytes;
            true
        } else {
            false
        }
    }

    /// Drops already-consumed prefix chunks (`chunk_end <= offset`) on a single-consumer
    /// pipelined attempt and returns `true` if any hot memory was freed.
    fn reclaim_consumed_before(&mut self, offset: u64) -> bool {
        let mut freed = false;
        while let Some(front) = self.chunks.front() {
            let chunk_end = front.byte_offset.saturating_add(u64::from(front.byte_len));
            if chunk_end <= offset {
                let dropped = self.chunks.pop_front().expect("checked front");
                match &dropped.loc {
                    ChunkLoc::HotWire { mem_bytes, .. } | ChunkLoc::HotLocal { mem_bytes, .. } => {
                        self.hot_bytes = self.hot_bytes.saturating_sub(*mem_bytes);
                    }
                    ChunkLoc::PendingSpill { .. } | ChunkLoc::Draining => {
                        self.pending_spill_count = self.pending_spill_count.saturating_sub(1);
                    }
                    ChunkLoc::Spilled { .. } | ChunkLoc::RemoteOverflow => {}
                }
                drop(dropped);
                freed = true;
            } else {
                break;
            }
        }
        self.refresh_readable();
        freed
    }
}

#[derive(Default)]
pub(crate) struct InflightDrains {
    pub(crate) count: Mutex<usize>,
    pub(crate) done_cv: Condvar,
}

pub(crate) struct AttemptPartitions {
    pub(crate) job_id: u64,
    pub(crate) attempt_id: u64,
    pub(crate) producer_id: u32,
    pub(crate) num_partitions: u16,
    pub(crate) consume_once: bool,
    pub(crate) partitions: Vec<Mutex<PartitionState>>,
    pub(crate) completion: Mutex<Option<Arc<Vec<u8>>>>,
    pub(crate) ready_cv: Condvar,
    pub(crate) wait_mu: Mutex<()>,
    pub(crate) sealed: AtomicBool,
    pub(crate) aborted: Mutex<Option<DistributedError>>,
    pub(crate) total_rows: AtomicU64,
    pub(crate) cancelled: Arc<AtomicBool>,
    /// Attempt-private cancellation flag set by [`ShufflePartitionStore::clear_job`] so clearing
    /// a completed job interrupts in-flight drains without mutating a caller-shared `cancelled`
    /// flag that may still be live for subsequent stages.
    pub(crate) cleared: Arc<AtomicBool>,
    pub(crate) spill: Option<Arc<dyn SpillRuntime>>,
    pub(crate) overflow_store: Option<Arc<dyn goose_vector::ShuffleStore>>,
    pub(crate) remote_extents: Mutex<Vec<RemoteBlockExtent>>,
    pub(crate) inflight_drains: Arc<InflightDrains>,
    pub(crate) drain_error: Mutex<Option<DistributedError>>,
    pub(crate) async_spilled_bytes: AtomicU64,
    pub(crate) async_spill_files: AtomicU64,
}

/// Specification for opening a producer attempt in [`ShufflePartitionStore`].
pub struct AttemptSpec {
    pub job_id: u64,
    pub attempt_id: u64,
    pub producer_id: u32,
    pub num_partitions: u16,
    pub consume_once: bool,
    pub spill: Option<Arc<dyn SpillRuntime>>,
    pub overflow_store: Option<Arc<dyn goose_vector::ShuffleStore>>,
    pub cancelled: Arc<AtomicBool>,
}

impl AttemptPartitions {
    fn new(spec: AttemptSpec) -> Self {
        let AttemptSpec {
            job_id,
            attempt_id,
            producer_id,
            num_partitions,
            consume_once,
            cancelled,
            spill,
            overflow_store,
        } = spec;
        let count = usize::from(num_partitions.max(1));
        Self {
            job_id,
            attempt_id,
            producer_id,
            num_partitions: num_partitions.max(1),
            consume_once,
            partitions: (0..count).map(|_| Mutex::default()).collect(),
            completion: Mutex::new(None),
            ready_cv: Condvar::new(),
            wait_mu: Mutex::new(()),
            sealed: AtomicBool::new(false),
            aborted: Mutex::new(None),
            total_rows: AtomicU64::new(0),
            cancelled,
            cleared: Arc::new(AtomicBool::new(false)),
            spill,
            overflow_store,
            remote_extents: Mutex::default(),
            inflight_drains: Arc::new(InflightDrains::default()),
            drain_error: Mutex::new(None),
            async_spilled_bytes: AtomicU64::new(0),
            async_spill_files: AtomicU64::new(0),
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cleared.load(Ordering::Acquire) || self.cancelled.load(Ordering::Acquire)
    }

    fn check_open(&self) -> Result<(), DistributedError> {
        if let Some(err) = self.drain_error.lock().as_ref() {
            return Err(err.clone());
        }
        if let Some(err) = self.aborted.lock().as_ref() {
            return Err(err.clone());
        }
        if self.is_cancelled() {
            return Err(DistributedError::cancelled(
                "Shuffle partition attempt cancelled",
            ));
        }
        if QueryDeadline::current().remaining_ms() == Some(0) {
            return Err(DistributedError::cancelled("Query deadline expired"));
        }
        Ok(())
    }

    fn record_drain_error(&self, err: DistributedError) {
        self.drain_error.lock().get_or_insert(err);
        self.notify_waiters();
    }

    fn wait_for_inflight_drains(&self) {
        let mut inflight = self.inflight_drains.count.lock();
        while *inflight > 0 {
            self.inflight_drains.done_cv.wait(&mut inflight);
        }
    }

    fn notify_waiters(&self) {
        let _guard = self.wait_mu.lock();
        self.ready_cv.notify_all();
    }
}

#[derive(Default)]
pub(crate) struct SpillShardState {
    pub(crate) writer: Option<Box<dyn SpillFileWriter>>,
    pub(crate) chunk_count: usize,
}

#[derive(Default)]
pub(crate) struct ReplayWaitState {
    pub(crate) active: usize,
    pub(crate) active_spans: usize,
    pub(crate) epoch: u64,
}

#[derive(Default)]
pub(crate) struct ReplayWaiters {
    pub(crate) state: Mutex<ReplayWaitState>,
    pub(crate) changed: Condvar,
}

impl ReplayWaiters {
    pub(crate) fn notify_all(&self) {
        let _guard = self.state.lock();
        self.changed.notify_all();
    }
}

pub(crate) struct ReplayLease {
    pub(crate) memory: MemoryReservation,
    pub(crate) waiters: Arc<ReplayWaiters>,
}

impl Drop for ReplayLease {
    fn drop(&mut self) {
        self.memory.clear();
        let mut st = self.waiters.state.lock();
        st.active = st.active.saturating_sub(1);
        st.epoch = st.epoch.wrapping_add(1);
        self.waiters.changed.notify_all();
    }
}
