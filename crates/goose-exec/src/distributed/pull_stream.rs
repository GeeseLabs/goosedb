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

//! Consumer-side pull shuffle stream (`PullShuffleStream`) strictly bounded by
//! `max_inflight_fetch_bytes`.
//!
//! Replaces the push inbox + credit-grant state machine with demand-driven `FetchChunk` /
//! `FetchShuffleBatch` pulls:
//! - Same-worker slices bypass TCP and read directly from [`ShufflePartitionStore::fetch_local`]
//!   (zero-copy for [`LocalFetchItem::Rows`]).
//! - Remote slices targeting the same producer are coalesced into batched `FetchShuffleBatch` RPCs
//!   via [`ShuffleChunkFetcher::fetch_remote_batch`], cutting per-bucket round-trips from
//!   `O(buckets)` to `O(producers)`.
//! - Unsealed producers (pipelined-over-pull) return [`FetchStatus::Pending`], causing
//!   [`PullShuffleStream::poll_batch`] to yield `Poll::Pending` cleanly without blocking or needing
//!   credit grants.
//! - Multi-producer remote streams prefetch concurrently on the process-wide warm
//!   `ExecGlobalContext::pull_prefetch_pool` (zero per-stream OS thread spawns/joins) while keeping
//!   `buffered_wire_bytes + inflight_fetch_bytes <= max_inflight_fetch_bytes`.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::decode_row_vector_chunk;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::partition_store::DEFAULT_FETCH_BATCH_BYTES;
use super::partition_store::FetchChunkRequest;
use super::partition_store::FetchChunkResponse;
use super::partition_store::FetchStatus;
use super::partition_store::LocalFetchItem;
use super::partition_store::PartitionByteSlice;
use super::partition_store::ShufflePartitionStore;
use super::protocol::ChunkPayload;
use super::stage_sessions::StageSessions;
use crate::engine::ExchangeBatchStream;
use crate::error::ExecError;
use crate::global::PullPrefetchTask;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// Minimum in-flight fetch budget so every pull stream can make forward progress.
pub const MIN_INFLIGHT_FETCH_BYTES: usize = 64 * 1024;

/// Default maximum in-flight fetch budget on well-provisioned workers (`8 MiB` ready double-buffer
/// plus `4 x 4 MiB` concurrent remote `FetchShuffleBatch` RPCs across distinct peers).
pub const DEFAULT_MAX_INFLIGHT_FETCH_BYTES: usize = 24 * 1024 * 1024;

/// Maximum number of same-producer partition slices coalesced into a single `FetchShuffleBatch`.
const MAX_FETCH_BATCH_SLICES: usize = 64;

/// Remote chunk fetch backend for [`PullShuffleStream`].
pub trait ShuffleChunkFetcher: Send + Sync {
    /// Fetches framed wire chunks from producer `addr` according to `req`.
    fn fetch_remote(
        &self,
        addr: &str,
        req: FetchChunkRequest,
    ) -> exn::Result<FetchChunkResponse, ExecError>;

    /// Fetches a batch of slices from producer `addr` under a shared `max_total_bytes` cap.
    ///
    /// Returns responses for a processed prefix `resps[..k]` (`1 <= k <= reqs.len()` when
    /// `reqs` is non-empty). When `stop_on_incomplete` is `true`, stops immediately after the
    /// first slice whose reply is not [`FetchStatus::Eof`].
    fn fetch_remote_batch(
        &self,
        addr: &str,
        reqs: Vec<FetchChunkRequest>,
        max_total_bytes: u32,
        stop_on_incomplete: bool,
    ) -> exn::Result<Vec<FetchChunkResponse>, ExecError> {
        let cap = usize::try_from(max_total_bytes.max(1)).unwrap_or(usize::MAX);
        let mut used = 0usize;
        let mut resps = Vec::with_capacity(reqs.len());
        for (idx, mut req) in reqs.into_iter().enumerate() {
            if idx > 0 && used >= cap {
                break;
            }
            let avail = cap.saturating_sub(used).max(1);
            req.max_bytes = req
                .max_bytes
                .min(u32::try_from(avail).unwrap_or(u32::MAX))
                .max(1);
            let resp = self.fetch_remote(addr, req)?;
            let status = resp.status;
            let bytes: usize = resp
                .chunks
                .iter()
                .fold(0usize, |acc, c| acc.saturating_add(c.len()));
            used = used.saturating_add(bytes);
            resps.push(resp);
            if stop_on_incomplete && status != FetchStatus::Eof {
                break;
            }
        }
        Ok(resps)
    }
}

/// Configuration knobs for [`PullShuffleStream`].
#[derive(Debug, Clone, Copy)]
pub struct PullShuffleConfig {
    /// Strict ceiling on buffered unread wire bytes plus in-flight fetch budgets.
    pub max_inflight_fetch_bytes: usize,
    /// Maximum encoded chunk bytes requested per `FetchChunk` / `FetchShuffleBatch` RPC.
    pub max_batch_fetch_bytes: u32,
    /// Number of concurrent background prefetch batches (`0` for synchronous on-demand pulls).
    pub prefetch_workers: usize,
    /// Wait hint (ms) passed to producers when pulling from unsealed (pipelined) partitions.
    pub pipelined_wait_ms: u32,
    /// When `true`, slices are drained strictly in input order (e.g. `OrderedProducer`).
    pub preserve_order: bool,
    /// When `true`, producers may still be starting or unsealed (pipelined-over-pull).
    pub pipelined: bool,
}

impl PullShuffleConfig {
    /// Derives a safe pull configuration scaled to `pool`.
    pub fn for_pool(pool: &MemoryPool, prefetch_workers: usize, preserve_order: bool) -> Self {
        let limit = pool.limit_bytes();
        let max_inflight = if limit == usize::MAX {
            DEFAULT_MAX_INFLIGHT_FETCH_BYTES
        } else {
            (limit / 16).clamp(MIN_INFLIGHT_FETCH_BYTES, DEFAULT_MAX_INFLIGHT_FETCH_BYTES)
        };
        let batch = (DEFAULT_FETCH_BATCH_BYTES as usize)
            .min(max_inflight)
            .max(MIN_INFLIGHT_FETCH_BYTES);
        let effective_prefetch = if preserve_order || max_inflight < 2 * 1024 * 1024 {
            0
        } else {
            prefetch_workers.min(32)
        };
        Self {
            max_inflight_fetch_bytes: max_inflight,
            max_batch_fetch_bytes: u32::try_from(batch).unwrap_or(DEFAULT_FETCH_BATCH_BYTES),
            prefetch_workers: effective_prefetch,
            pipelined_wait_ms: 0,
            preserve_order,
            pipelined: false,
        }
    }

    /// Configures this stream for pipelined-over-pull execution against concurrently running
    /// producer stages.
    pub fn into_pipelined(mut self, wait_ms: u32) -> Self {
        self.pipelined = true;
        self.pipelined_wait_ms = wait_ms;
        // Synchronous round-robin drains every bucket evenly and avoids prefetch threads holding
        // stale backlogged buffers while another bucket needs memory reclaimed.
        self.prefetch_workers = 0;
        self
    }
}

/// Snapshot of runtime pull-shuffle counters for diagnostics and testing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PullShuffleStats {
    pub remote_fetches: u64,
    pub local_fetches: u64,
    pub wire_bytes_fetched: u64,
    pub local_zero_copy_batches: u64,
    pub pending_polls: u64,
    pub peak_inflight_bytes: usize,
}

#[derive(Default)]
struct PullCounters {
    remote_fetches: AtomicU64,
    local_fetches: AtomicU64,
    wire_bytes_fetched: AtomicU64,
    local_zero_copy_batches: AtomicU64,
    pending_polls: AtomicU64,
    peak_inflight_bytes: AtomicUsize,
}

impl PullCounters {
    fn observe_inflight(&self, bytes: usize) {
        self.peak_inflight_bytes.fetch_max(bytes, Ordering::Relaxed);
    }

    fn snapshot(&self) -> PullShuffleStats {
        PullShuffleStats {
            remote_fetches: self.remote_fetches.load(Ordering::Relaxed),
            local_fetches: self.local_fetches.load(Ordering::Relaxed),
            wire_bytes_fetched: self.wire_bytes_fetched.load(Ordering::Relaxed),
            local_zero_copy_batches: self.local_zero_copy_batches.load(Ordering::Relaxed),
            pending_polls: self.pending_polls.load(Ordering::Relaxed),
            peak_inflight_bytes: self.peak_inflight_bytes.load(Ordering::Relaxed),
        }
    }
}

struct ActiveSlice {
    slice: PartitionByteSlice,
    cursor: u64,
}

impl ActiveSlice {
    fn estimated_remaining_bytes(&self) -> Option<u64> {
        (self.slice.end_offset != u64::MAX)
            .then(|| self.slice.end_offset.saturating_sub(self.cursor))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SliceFilter {
    Any,
    RemoteOnly,
    LocalOnly,
}

type SliceOutcome = (FetchStatus, u64);
type BatchPrepared = (Vec<SliceOutcome>, Vec<ReadyItem>);

enum ReadyItem {
    LocalRows(RowVector),
    WireChunk {
        payload: ChunkPayload,
        charge_bytes: usize,
        _reservation: MemoryReservation,
    },
}

struct StreamState {
    slices: VecDeque<ActiveSlice>,
    ready_items: VecDeque<ReadyItem>,
    ready_batches: VecDeque<(RowVector, MemoryReservation)>,
    buffered_wire_bytes: usize,
    inflight_fetch_bytes: usize,
    inflight_requests: usize,
    fatal_error: Option<ExecError>,
}

impl StreamState {
    fn total_outstanding_bytes(&self) -> usize {
        self.buffered_wire_bytes
            .saturating_add(self.inflight_fetch_bytes)
    }

    fn is_drained(&self) -> bool {
        self.slices.is_empty()
            && self.inflight_requests == 0
            && self.ready_items.is_empty()
            && self.ready_batches.is_empty()
    }
}

struct InflightGuard<'a> {
    inner: &'a PullInner,
    reserved_inflight: usize,
    active: bool,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut st = self.inner.state.lock();
        st.inflight_fetch_bytes = st
            .inflight_fetch_bytes
            .saturating_sub(self.reserved_inflight);
        st.inflight_requests = st.inflight_requests.saturating_sub(1);
        self.inner.cv.notify_all();
        if let Some(sig) = &self.inner.signal {
            sig.notify();
        }
    }
}

struct PullInner {
    job_id: u64,
    config: PullShuffleConfig,
    pool: Arc<MemoryPool>,
    fetcher: Arc<dyn ShuffleChunkFetcher>,
    local: Option<(String, Arc<ShufflePartitionStore>)>,
    overflow_store: Option<Arc<dyn goose_vector::ShuffleStore>>,
    cancelled: Arc<AtomicBool>,
    stopped: AtomicBool,
    counters: PullCounters,
    state: Mutex<StreamState>,
    cv: Condvar,
    signal: Option<Arc<crate::pool::DriverSignal>>,
    prefetch_pool: Option<Arc<StageSessions<PullPrefetchTask>>>,
    host_context: Arc<goose_ir::GlobalContext>,
    deadline: QueryDeadline,
    tenant: goose_ir::TenantTag,
}

impl PullInner {
    fn check_cancelled(&self) -> exn::Result<(), ExecError> {
        if self.cancelled.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire) {
            exn::bail!(ExecError::cancelled("Pull shuffle stream cancelled"));
        }
        if QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline expired"));
        }
        Ok(())
    }

    fn is_local_slice(&self, slice: &PartitionByteSlice) -> Option<&Arc<ShufflePartitionStore>> {
        if slice.remote_block.is_some() {
            return None;
        }
        self.local.as_ref().and_then(|(local_addr, store)| {
            ((!local_addr.is_empty() && local_addr == &slice.producer_addr)
                || store.has_attempt(self.job_id, slice.attempt_id))
            .then_some(store)
        })
    }

    fn make_request(
        &self,
        active: &ActiveSlice,
        budget_bytes: u32,
        wait_ms: u32,
    ) -> FetchChunkRequest {
        FetchChunkRequest {
            job_id: self.job_id,
            exchange_id: active.slice.exchange_id,
            attempt_id: active.slice.attempt_id,
            partition_id: active.slice.partition_id,
            byte_offset: active.cursor,
            end_offset: active.slice.end_offset,
            max_bytes: budget_bytes.max(1),
            wait_ms,
            pipelined: self.config.pipelined,
        }
    }

    /// Computes how many bytes can be granted to a new fetch request under
    /// `max_inflight_fetch_bytes`. Returns `None` when the budget is currently full.
    fn next_fetch_budget(&self, st: &StreamState) -> Option<u32> {
        let used = st.total_outstanding_bytes();
        let cap = self.config.max_inflight_fetch_bytes.max(1);
        if used >= cap {
            // Always permit one fetch when nothing is buffered or in flight so oversized
            // chunks cannot starve progress.
            if st.ready_items.is_empty() && st.ready_batches.is_empty() && st.inflight_requests == 0
            {
                return Some(self.config.max_batch_fetch_bytes.max(1));
            }
            return None;
        }
        let avail = (cap - used).min(self.config.max_batch_fetch_bytes as usize);
        Some(u32::try_from(avail.max(1)).unwrap_or(u32::MAX))
    }

    /// Pops up to [`MAX_FETCH_BATCH_SLICES`] slices targeting the same producer that fit within
    /// `budget_bytes`, preserving strict slice ordering when `preserve_order` is enabled.
    fn pop_producer_batch(
        &self,
        st: &mut StreamState,
        budget_bytes: u32,
        filter: SliceFilter,
    ) -> Option<(bool, Vec<ActiveSlice>)> {
        let first_idx = match filter {
            SliceFilter::Any => (!st.slices.is_empty()).then_some(0),
            SliceFilter::RemoteOnly => st
                .slices
                .iter()
                .position(|a| self.is_local_slice(&a.slice).is_none()),
            SliceFilter::LocalOnly => st
                .slices
                .iter()
                .position(|a| self.is_local_slice(&a.slice).is_some()),
        }?;
        let first = st.slices.remove(first_idx)?;
        if first.slice.remote_block.is_some() {
            return Some((false, vec![first]));
        }
        let first_local = self.is_local_slice(&first.slice).is_some();
        let target_addr = first.slice.producer_addr.clone();
        let budget_u64 = u64::from(budget_bytes.max(1));
        let mut est_bytes = first.estimated_remaining_bytes().unwrap_or(0);
        let mut batch = vec![first];

        if est_bytes < budget_u64 {
            if self.config.preserve_order {
                while batch.len() < MAX_FETCH_BATCH_SLICES {
                    let Some(front) = st.slices.front() else {
                        break;
                    };
                    if front.slice.remote_block.is_some()
                        || front.slice.producer_addr != target_addr
                        || self.is_local_slice(&front.slice).is_some() != first_local
                    {
                        break;
                    }
                    let next_est = front.estimated_remaining_bytes().unwrap_or(0);
                    if est_bytes > 0 && est_bytes.saturating_add(next_est) > budget_u64 {
                        break;
                    }
                    let next = st.slices.pop_front().expect("checked front");
                    est_bytes = est_bytes.saturating_add(next_est);
                    batch.push(next);
                    if est_bytes >= budget_u64 {
                        break;
                    }
                }
            } else {
                let mut i = first_idx;
                while i < st.slices.len() && batch.len() < MAX_FETCH_BATCH_SLICES {
                    let cand = &st.slices[i];
                    if cand.slice.remote_block.is_none()
                        && cand.slice.producer_addr == target_addr
                        && self.is_local_slice(&cand.slice).is_some() == first_local
                    {
                        let next_est = cand.estimated_remaining_bytes().unwrap_or(0);
                        if est_bytes == 0 || est_bytes.saturating_add(next_est) <= budget_u64 {
                            let next = st.slices.remove(i).expect("checked index");
                            est_bytes = est_bytes.saturating_add(next_est);
                            batch.push(next);
                            if est_bytes >= budget_u64 {
                                break;
                            }
                            continue;
                        }
                    }
                    i += 1;
                }
            }
        }
        Some((first_local, batch))
    }

    fn reserve_single_wire_chunk(
        &self,
        payload: ChunkPayload,
    ) -> exn::Result<ReadyItem, ExecError> {
        let len = payload.len();
        let check_cancelled = || self.check_cancelled();
        let mut res = MemoryReservation::new(Some(self.pool.clone()), "PullShuffleWireChunk");
        self.pool
            .spill_arbiter
            .retry(|| res.try_grow(len), check_cancelled)?;
        self.counters
            .wire_bytes_fetched
            .fetch_add(len as u64, Ordering::Relaxed);
        Ok(ReadyItem::WireChunk {
            payload,
            charge_bytes: len,
            _reservation: res,
        })
    }

    fn reserve_wire_chunks(
        &self,
        chunks: Vec<ChunkPayload>,
    ) -> exn::Result<Vec<ReadyItem>, ExecError> {
        let mut items = Vec::with_capacity(chunks.len());
        for payload in chunks {
            items.push(self.reserve_single_wire_chunk(payload)?);
        }
        Ok(items)
    }

    fn push_reserved_wire_items(&self, st: &mut StreamState, items: Vec<ReadyItem>) {
        for item in items {
            if let ReadyItem::WireChunk { charge_bytes, .. } = &item {
                st.buffered_wire_bytes = st.buffered_wire_bytes.saturating_add(*charge_bytes);
            }
            st.ready_items.push_back(item);
        }
        self.counters.observe_inflight(st.total_outstanding_bytes());
    }

    /// Executes one producer batch (local zero-copy loop or single `FetchShuffleBatch` RPC),
    /// updating `state` on completion. Returns `(all_pending, processed_slice_count)`.
    fn execute_batch(
        &self,
        is_local: bool,
        batch: Vec<ActiveSlice>,
        budget_bytes: u32,
        reserved_inflight: usize,
        wait_ms: u32,
    ) -> exn::Result<(bool, usize), ExecError> {
        let mut guard = InflightGuard {
            inner: self,
            reserved_inflight,
            active: true,
        };

        // Reserve wire chunk memory (with SpillArbiter retry) BEFORE acquiring `self.state`
        // so forced operator spills never deadlock behind the stream mutex.
        let prepared: exn::Result<BatchPrepared, ExecError> = if is_local {
            let Some(store) = self.is_local_slice(&batch[0].slice) else {
                exn::bail!(ExecError::internal(
                    "Local pull shuffle batch missing local partition store"
                ));
            };
            let cap = usize::try_from(budget_bytes.max(1)).unwrap_or(usize::MAX);
            let mut used_bytes = 0usize;
            let mut outcomes = Vec::with_capacity(batch.len());
            let mut items = Vec::new();
            let mut local_err = None;
            for (idx, active) in batch.iter().enumerate() {
                if idx > 0 && used_bytes >= cap {
                    break;
                }
                let avail = cap.saturating_sub(used_bytes).max(1);
                let req =
                    self.make_request(active, u32::try_from(avail).unwrap_or(u32::MAX), wait_ms);
                self.counters.local_fetches.fetch_add(1, Ordering::Relaxed);
                let fetched = if idx == 0 {
                    store
                        .fetch_local(req)
                        .map(|resp| Some((resp, None)))
                        .map_err(exn::Exn::new)
                } else {
                    store
                        .try_fetch_local_non_blocking(req)
                        .map_err(exn::Exn::new)
                };
                match fetched {
                    Ok(Some((resp, pending_reclaim))) => {
                        let status = resp.status;
                        let next_offset = resp.next_offset;
                        let mut slice_items = Vec::with_capacity(resp.items.len());
                        let mut slice_bytes = 0usize;
                        let mut pool_full = false;
                        for item in resp.items {
                            match item {
                                LocalFetchItem::Rows(batch) => {
                                    slice_bytes =
                                        slice_bytes.saturating_add(batch.approx_memory_bytes());
                                    self.counters
                                        .local_zero_copy_batches
                                        .fetch_add(1, Ordering::Relaxed);
                                    slice_items.push(ReadyItem::LocalRows(batch));
                                }
                                LocalFetchItem::Wire(payload) => {
                                    let len = payload.len();
                                    slice_bytes = slice_bytes.saturating_add(len);
                                    if idx == 0 {
                                        match self.reserve_single_wire_chunk(payload) {
                                            Ok(ready) => slice_items.push(ready),
                                            Err(err) => {
                                                local_err = Some(err);
                                                break;
                                            }
                                        }
                                    } else {
                                        let mut res = MemoryReservation::new(
                                            Some(self.pool.clone()),
                                            "PullShuffleWireChunk",
                                        );
                                        if res.try_grow(len).is_ok() {
                                            self.counters
                                                .wire_bytes_fetched
                                                .fetch_add(len as u64, Ordering::Relaxed);
                                            slice_items.push(ReadyItem::WireChunk {
                                                payload,
                                                charge_bytes: len,
                                                _reservation: res,
                                            });
                                        } else {
                                            pool_full = true;
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        if local_err.is_some() || pool_full {
                            // Drop `pending_reclaim` without committing so the partition's chunks
                            // stay intact for the follow-up local pull once memory frees.
                            break;
                        }
                        used_bytes = used_bytes.saturating_add(slice_bytes);
                        items.extend(slice_items);
                        outcomes.push((status, next_offset));
                        if let Some(reclaim) = pending_reclaim {
                            store.commit_consume_once_reclaim(reclaim);
                        }
                        if self.config.preserve_order && status != FetchStatus::Eof {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        local_err = Some(err);
                        break;
                    }
                }
            }
            match local_err {
                Some(err) => Err(err),
                None => Ok((outcomes, items)),
            }
        } else if let Some(ext) = batch.first().and_then(|a| a.slice.remote_block) {
            self.counters.remote_fetches.fetch_add(1, Ordering::Relaxed);
            match self.overflow_store.as_ref() {
                None => Err(ExecError::internal(
                    "Hybrid pull shuffle slice requires an object ShuffleStore for remote overflow blocks",
                )
                .into()),
                Some(store) => {
                    let seg_id = goose_vector::ShuffleSegmentId {
                        job: self.job_id,
                        attempt: ext.segment_attempt,
                        fragment: ext.segment_fragment,
                    };
                    let raw = store
                        .segment_range(seg_id, false, 0, ext.wire_len as usize)
                        .map_err(ExecError::from_io);
                    match raw {
                        Ok(bytes) => {
                            let chunks = super::partition_store::decode_remote_block_slice(
                                bytes,
                                batch[0].cursor,
                                batch[0].slice.end_offset,
                            )
                            .map_err(exn::Exn::new);
                            match chunks {
                                Ok(chunks) => self.reserve_wire_chunks(chunks).map(|items| {
                                    (vec![(FetchStatus::Eof, batch[0].slice.end_offset)], items)
                                }),
                                Err(err) => Err(err),
                            }
                        }
                        Err(err) => Err(err),
                    }
                }
            }
        } else {
            let addr = batch[0].slice.producer_addr.clone();
            let reqs: Vec<FetchChunkRequest> = batch
                .iter()
                .map(|active| self.make_request(active, budget_bytes, wait_ms))
                .collect();
            self.counters.remote_fetches.fetch_add(1, Ordering::Relaxed);
            let resps = self.fetcher.fetch_remote_batch(
                &addr,
                reqs,
                budget_bytes,
                self.config.preserve_order,
            );
            match resps {
                Ok(resps) => {
                    if resps.is_empty() || resps.len() > batch.len() {
                        Err(ExecError::internal(format!(
                            "Producer {addr} returned {} responses for {} batched pull slices",
                            resps.len(),
                            batch.len()
                        ))
                        .into())
                    } else {
                        let mut outcomes = Vec::with_capacity(resps.len());
                        let mut items = Vec::new();
                        let mut reserve_err = None;
                        for resp in resps {
                            outcomes.push((resp.status, resp.next_offset));
                            match self.reserve_wire_chunks(resp.chunks) {
                                Ok(wire_items) => items.extend(wire_items),
                                Err(err) => {
                                    reserve_err = Some(err);
                                    break;
                                }
                            }
                        }
                        match reserve_err {
                            Some(err) => Err(err),
                            None => Ok((outcomes, items)),
                        }
                    }
                }
                Err(err) => Err(err),
            }
        };

        let mut st = self.state.lock();
        st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_sub(reserved_inflight);
        st.inflight_requests = st.inflight_requests.saturating_sub(1);
        guard.active = false;

        match prepared {
            Ok((outcomes, items)) => {
                let processed = outcomes.len();
                let mut pending_count = 0u64;
                for &(status, _) in &outcomes {
                    if status == FetchStatus::Pending {
                        pending_count += 1;
                    }
                }
                if pending_count > 0 {
                    self.counters
                        .pending_polls
                        .fetch_add(pending_count, Ordering::Relaxed);
                }
                let all_pending = processed > 0 && pending_count as usize == processed;

                self.push_reserved_wire_items(&mut st, items);

                let mut batch_iter = batch.into_iter();
                let mut processed_slices: Vec<(ActiveSlice, FetchStatus)> =
                    Vec::with_capacity(processed);
                for (status, next_offset) in outcomes {
                    let mut active = batch_iter.next().expect("checked outcomes <= batch");
                    active.cursor = next_offset;
                    processed_slices.push((active, status));
                }
                let unprocessed_tail: Vec<ActiveSlice> = batch_iter.collect();

                if self.config.preserve_order {
                    for slice in unprocessed_tail.into_iter().rev() {
                        st.slices.push_front(slice);
                    }
                    for (active, status) in processed_slices.into_iter().rev() {
                        match status {
                            FetchStatus::Eof => {}
                            FetchStatus::MoreData | FetchStatus::Pending => {
                                st.slices.push_front(active);
                            }
                        }
                    }
                } else {
                    // Keep unprocessed tail slices at the front so remaining slices from the
                    // same producer stay grouped for the next batch.
                    for slice in unprocessed_tail.into_iter().rev() {
                        st.slices.push_front(slice);
                    }
                    for (active, status) in processed_slices {
                        match status {
                            FetchStatus::Eof => {}
                            FetchStatus::MoreData | FetchStatus::Pending => {
                                st.slices.push_back(active);
                            }
                        }
                    }
                }

                self.cv.notify_all();
                if let Some(sig) = &self.signal {
                    sig.notify();
                }
                Ok((all_pending, processed))
            }
            Err(err) => {
                st.fatal_error.get_or_insert_with(|| (*err).clone());
                self.cv.notify_all();
                if let Some(sig) = &self.signal {
                    sig.notify();
                }
                Err(err)
            }
        }
    }

    fn schedule_prefetch(self: &Arc<Self>) {
        let Some(pool) = &self.prefetch_pool else {
            return;
        };
        if self.stopped.load(Ordering::Acquire) || self.cancelled.load(Ordering::Acquire) {
            return;
        }
        let max_concurrent = self.config.prefetch_workers.clamp(1, 32);
        let double_buffer_cap = (self.config.max_batch_fetch_bytes as usize)
            .saturating_mul(2)
            .min(self.config.max_inflight_fetch_bytes.max(1));
        loop {
            let work = {
                let mut st = self.state.lock();
                if st.fatal_error.is_some()
                    || st.inflight_requests >= max_concurrent
                    || st.slices.is_empty()
                    || st.buffered_wire_bytes >= double_buffer_cap
                {
                    None
                } else if let Some(budget) = self.next_fetch_budget(&st) {
                    self.pop_producer_batch(&mut st, budget, SliceFilter::RemoteOnly)
                        .map(|(is_local, batch)| {
                            let reserve = budget as usize;
                            st.inflight_fetch_bytes =
                                st.inflight_fetch_bytes.saturating_add(reserve);
                            st.inflight_requests += 1;
                            self.counters.observe_inflight(st.total_outstanding_bytes());
                            (is_local, batch, budget, reserve)
                        })
                } else {
                    None
                }
            };
            let Some((is_local, batch, budget, reserve)) = work else {
                break;
            };
            let inner = Arc::clone(self);
            let task: PullPrefetchTask = Box::new(move |execute: bool| {
                if !execute {
                    let mut st = inner.state.lock();
                    st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_sub(reserve);
                    st.inflight_requests = st.inflight_requests.saturating_sub(1);
                    for slice in batch.into_iter().rev() {
                        st.slices.push_front(slice);
                    }
                    drop(st);
                    inner.cv.notify_all();
                    if let Some(sig) = &inner.signal {
                        sig.notify();
                    }
                    return;
                }
                let _host = inner.host_context.enter();
                let _tenant = inner.tenant.enter();
                let _deadline = inner.deadline.enter();
                if inner.stopped.load(Ordering::Acquire) || inner.cancelled.load(Ordering::Acquire)
                {
                    let mut st = inner.state.lock();
                    st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_sub(reserve);
                    st.inflight_requests = st.inflight_requests.saturating_sub(1);
                    inner.cv.notify_all();
                    if let Some(sig) = &inner.signal {
                        sig.notify();
                    }
                    return;
                }
                let wait_ms = inner.config.pipelined_wait_ms;
                if inner
                    .execute_batch(is_local, batch, budget, reserve, wait_ms)
                    .is_ok()
                {
                    inner.schedule_prefetch();
                }
            });
            if let Err(rejected) = pool.push(task) {
                (rejected.into_item())(false);
                break;
            }
        }
    }

    fn try_pop_decoded(&self) -> exn::Result<Option<RowVector>, ExecError> {
        loop {
            let item = {
                let mut st = self.state.lock();
                if let Some((batch, _charge)) = st.ready_batches.pop_front() {
                    return Ok(Some(batch));
                }
                if let Some(err) = st.fatal_error.clone() {
                    return Err(exn::Exn::new(err));
                }
                let Some(next) = st.ready_items.pop_front() else {
                    return Ok(None);
                };
                if let ReadyItem::WireChunk { charge_bytes, .. } = &next {
                    st.buffered_wire_bytes = st.buffered_wire_bytes.saturating_sub(*charge_bytes);
                }
                next
            };
            match item {
                ReadyItem::LocalRows(batch) => {
                    if batch.num_rows > 0 {
                        return Ok(Some(batch));
                    }
                }
                ReadyItem::WireChunk {
                    payload,
                    _reservation,
                    ..
                } => {
                    let check_cancelled = || self.check_cancelled();
                    let decode_bytes = goose_vector::row_vector_chunk_decode_reservation(&payload)
                        .map_err(ExecError::from_vector)?;
                    let mut decode_charge =
                        MemoryReservation::new(Some(self.pool.clone()), "PullShuffleDecode");
                    self.pool
                        .spill_arbiter
                        .retry(|| decode_charge.try_grow(decode_bytes), check_cancelled)?;
                    let mut batches =
                        decode_row_vector_chunk(&payload).map_err(ExecError::from_vector)?;
                    drop(payload);
                    drop(_reservation);
                    batches.retain(|b| b.num_rows > 0);
                    let mut iter = batches.into_iter();
                    let Some(first) = iter.next() else {
                        continue;
                    };
                    let mut tail = VecDeque::with_capacity(iter.len());
                    for batch in iter {
                        let charge = self.pool.spill_arbiter.retry(
                            || {
                                crate::spill_buffer::charge_batch(
                                    &batch,
                                    Some(self.pool.clone()),
                                    "PullShuffleDecode",
                                    Some(&mut decode_charge),
                                )
                            },
                            check_cancelled,
                        )?;
                        tail.push_back((batch, charge));
                    }
                    self.state.lock().ready_batches.append(&mut tail);
                    return Ok(Some(first));
                }
            }
        }
    }
}

/// Data sources backing a [`PullShuffleStream`].
pub struct PullShuffleSources {
    pub fetcher: Arc<dyn ShuffleChunkFetcher>,
    pub local: Option<(String, Arc<ShufflePartitionStore>)>,
    pub overflow_store: Option<Arc<dyn goose_vector::ShuffleStore>>,
}

/// Demand-driven pull shuffle consumer implementing [`ExchangeBatchStream`].
pub struct PullShuffleStream {
    inner: Arc<PullInner>,
}

impl PullShuffleStream {
    /// Creates a new pull stream over `slices` using `fetcher` and an optional same-worker
    /// `local` `(worker_addr, ShufflePartitionStore)` zero-copy bypass.
    pub fn new(
        job_id: u64,
        slices: Vec<PartitionByteSlice>,
        pool: Arc<MemoryPool>,
        fetcher: Arc<dyn ShuffleChunkFetcher>,
        local: Option<(String, Arc<ShufflePartitionStore>)>,
        cancelled: Arc<AtomicBool>,
        config: PullShuffleConfig,
    ) -> Self {
        Self::with_sources(
            job_id,
            slices,
            pool,
            PullShuffleSources {
                fetcher,
                local,
                overflow_store: None,
            },
            cancelled,
            config,
        )
    }

    /// Creates a new hybrid pull stream able to read both local/TCP partition slices and
    /// remote object-store overflow blocks (`PartitionByteSlice::remote_block`).
    pub fn with_sources(
        job_id: u64,
        slices: Vec<PartitionByteSlice>,
        pool: Arc<MemoryPool>,
        sources: PullShuffleSources,
        cancelled: Arc<AtomicBool>,
        config: PullShuffleConfig,
    ) -> Self {
        let PullShuffleSources {
            fetcher,
            local,
            overflow_store,
        } = sources;
        let active_slices: VecDeque<ActiveSlice> = slices
            .into_iter()
            .filter(|s| s.start_offset < s.end_offset)
            .map(|slice| {
                let cursor = slice.start_offset;
                ActiveSlice { slice, cursor }
            })
            .collect();
        let has_remote = active_slices.iter().any(|active| {
            active.slice.remote_block.is_some()
                || local.as_ref().is_none_or(|(local_addr, store)| {
                    !((!local_addr.is_empty() && local_addr == &active.slice.producer_addr)
                        || store.has_attempt(job_id, active.slice.attempt_id))
                })
        });
        let use_prefetch = has_remote
            && config.prefetch_workers > 0
            && !config.preserve_order
            && !config.pipelined;
        let prefetch_pool =
            use_prefetch.then(|| crate::ExecGlobalContext::current().pull_prefetch_pool());
        let inner = Arc::new(PullInner {
            job_id,
            config,
            pool,
            fetcher,
            local,
            overflow_store,
            cancelled,
            stopped: AtomicBool::new(false),
            counters: PullCounters::default(),
            state: Mutex::new(StreamState {
                slices: active_slices,
                ready_items: VecDeque::new(),
                ready_batches: VecDeque::new(),
                buffered_wire_bytes: 0,
                inflight_fetch_bytes: 0,
                inflight_requests: 0,
                fatal_error: None,
            }),
            cv: Condvar::new(),
            signal: use_prefetch.then(|| Arc::new(crate::pool::DriverSignal::default())),
            prefetch_pool,
            host_context: goose_ir::GlobalContext::current(),
            deadline: QueryDeadline::current(),
            tenant: goose_ir::TenantTag::current(),
        });

        inner.schedule_prefetch();
        Self { inner }
    }

    /// Returns a snapshot of fetch/zero-copy/peak-inflight counters.
    pub fn stats(&self) -> PullShuffleStats {
        self.inner.counters.snapshot()
    }
}

impl Drop for PullShuffleStream {
    fn drop(&mut self) {
        self.inner.stopped.store(true, Ordering::Release);
        self.inner.cv.notify_all();
        if let Some(sig) = &self.inner.signal {
            sig.notify();
        }
        // Wait for any in-flight background prefetch task on the shared pool to release its
        // memory reservations before this stream drops. Zero-cost on normally drained streams.
        let mut st = self.inner.state.lock();
        while st.inflight_requests > 0 {
            self.inner.cv.wait(&mut st);
        }
    }
}

impl ExchangeBatchStream for PullShuffleStream {
    fn input_signal(&self) -> Option<&Arc<crate::pool::DriverSignal>> {
        self.inner.signal.as_ref()
    }

    fn poll_batch(&self) -> exn::Result<Poll<Option<RowVector>>, ExecError> {
        self.inner.check_cancelled()?;
        if let Some(batch) = self.inner.try_pop_decoded()? {
            self.inner.schedule_prefetch();
            return Ok(Poll::Ready(Some(batch)));
        }

        if self.inner.prefetch_pool.is_some() {
            loop {
                self.inner.check_cancelled()?;
                self.inner.schedule_prefetch();
                if let Some(batch) = self.inner.try_pop_decoded()? {
                    self.inner.schedule_prefetch();
                    return Ok(Poll::Ready(Some(batch)));
                }
                let inline_work = {
                    let mut st = self.inner.state.lock();
                    if let Some(err) = st.fatal_error.clone() {
                        return Err(exn::Exn::new(err));
                    }
                    if !st.ready_items.is_empty() || !st.ready_batches.is_empty() {
                        None
                    } else if st.is_drained() {
                        return Ok(Poll::Ready(None));
                    } else if let Some(budget) = self.inner.next_fetch_budget(&st) {
                        // Drain same-worker local zero-copy slices inline without parking while
                        // remote producer batches fly concurrently on the shared prefetch pool.
                        // Also fall back to inline execution if the global pool is saturated.
                        let filter = if st.inflight_requests == 0 {
                            SliceFilter::Any
                        } else {
                            SliceFilter::LocalOnly
                        };
                        self.inner.pop_producer_batch(&mut st, budget, filter).map(
                            |(is_local, batch)| {
                                let reserve = budget as usize;
                                st.inflight_fetch_bytes =
                                    st.inflight_fetch_bytes.saturating_add(reserve);
                                st.inflight_requests += 1;
                                self.inner
                                    .counters
                                    .observe_inflight(st.total_outstanding_bytes());
                                (is_local, batch, budget, reserve)
                            },
                        )
                    } else {
                        None
                    }
                };
                if let Some((is_local, batch, budget, reserve)) = inline_work {
                    self.inner
                        .execute_batch(is_local, batch, budget, reserve, 0)?;
                    self.inner.schedule_prefetch();
                    continue;
                }
                let st = self.inner.state.lock();
                if let Some(err) = st.fatal_error.clone() {
                    return Err(exn::Exn::new(err));
                }
                if !st.ready_items.is_empty() || !st.ready_batches.is_empty() {
                    drop(st);
                    continue;
                }
                if st.is_drained() {
                    return Ok(Poll::Ready(None));
                }
                return Ok(Poll::Pending);
            }
        }

        // Synchronous demand-driven fetch pass: probe at most one pass across currently queued
        // slices before yielding `Poll::Pending` so concurrent drivers on a pipelined stream
        // always relinquish their `MorselThreadPool` threads to the overlapping producer stage.
        let mut pending_probes = 0usize;
        let mut max_probes: Option<usize> = None;
        loop {
            self.inner.check_cancelled()?;
            let next_work = {
                let mut st = self.inner.state.lock();
                if let Some(err) = st.fatal_error.clone() {
                    return Err(exn::Exn::new(err));
                }
                if st.is_drained() {
                    return Ok(Poll::Ready(None));
                }
                let limit = *max_probes.get_or_insert_with(|| st.slices.len().max(1));
                if pending_probes >= limit {
                    return Ok(Poll::Pending);
                }
                let Some(budget) = self.inner.next_fetch_budget(&st) else {
                    break;
                };
                let Some((is_local, batch)) =
                    self.inner
                        .pop_producer_batch(&mut st, budget, SliceFilter::Any)
                else {
                    break;
                };
                let reserve = budget as usize;
                st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_add(reserve);
                st.inflight_requests += 1;
                self.inner
                    .counters
                    .observe_inflight(st.total_outstanding_bytes());
                (is_local, batch, budget, reserve)
            };
            // `poll_batch` is non-blocking; cooperative sleep happens in `MorselThreadPool`
            // (`UNNOTIFIED_POLL`) or `next_batch()` backoff.
            let (all_pending, processed) =
                self.inner
                    .execute_batch(next_work.0, next_work.1, next_work.2, next_work.3, 0)?;
            if all_pending {
                pending_probes = pending_probes.saturating_add(processed.max(1));
            } else {
                pending_probes = 0;
            }
            if let Some(batch) = self.inner.try_pop_decoded()? {
                return Ok(Poll::Ready(Some(batch)));
            }
        }
        let st = self.inner.state.lock();
        if let Some(err) = st.fatal_error.clone() {
            return Err(exn::Exn::new(err));
        }
        if st.is_drained() {
            Ok(Poll::Ready(None))
        } else {
            Ok(Poll::Pending)
        }
    }

    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let mut backoff_ms = 1u64;
        loop {
            match self.poll_batch()? {
                Poll::Ready(batch) => return Ok(batch),
                Poll::Pending => {
                    self.inner.check_cancelled()?;
                    let wait = QueryDeadline::current().cap(Duration::from_millis(backoff_ms));
                    if wait.is_zero() {
                        exn::bail!(ExecError::cancelled("Query deadline expired"));
                    }
                    let mut st = self.inner.state.lock();
                    if st.ready_items.is_empty()
                        && st.ready_batches.is_empty()
                        && st.fatal_error.is_none()
                        && !st.is_drained()
                    {
                        self.inner.cv.wait_for(&mut st, wait);
                    }
                    backoff_ms = (backoff_ms * 2).min(10);
                }
            }
        }
    }
}
