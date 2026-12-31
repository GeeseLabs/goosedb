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

//! Unified non-blocking scan cursor runtime shared across Parquet, `.goose`, Iceberg, and
//! generated-range readers.
//!
//! All cooperative [`MorselBatchCursor`] polling (`MorselPoll::PendingIo`), coalesced byte-range
//! fetching (`PreadFile` / `io_uring` / async `ObjectStore::get_ranges_coalesced`), background
//! prefetch waiting, windowed batch slicing, positional delete zero-column emission, and batch
//! adaptation live in this single module so format implementations only supply metadata and page
//! decoding hooks.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use exn::Exn;
use exn::Result;
use goose_ir::Schema;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::IoError;
use crate::coalesce::CoalescePolicy;
use crate::coalesce::CoalescedReadPlan;
use crate::io_channel::AsyncIoFutureSlot;
use crate::io_channel::PollAsyncSlot;
use crate::object_store::CoalesceOptions;
use crate::object_store::ObjectStore;
use crate::parquet_reader::morsel::flatten_decimal_dictionaries;
use crate::parquet_reader::prefetch::PrefetchMorselTicket;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::table_source::RowDeleteMask;
use crate::uring::ColumnRangeReq;
use crate::uring::PooledUring;

/// Computes the largest row count `n` in `1..=max_rows` starting at `offset` whose decoded byte
/// footprint stays within `max_bytes`.
pub fn take_window_rows(
    batch: &RowVector,
    offset: usize,
    max_rows: usize,
    max_bytes: usize,
) -> usize {
    let mut n = (batch.num_rows - offset).min(max_rows.max(1));
    if max_bytes < usize::MAX {
        while n > 1 {
            let bytes = batch.decoded_bytes_in_range(offset..offset + n);
            if bytes <= max_bytes {
                break;
            }
            n = (((n as u128 * max_bytes as u128) / bytes as u128) as usize).clamp(1, n - 1);
        }
    }
    n
}

/// Cursor that emits at most one prebuilt [`RowVector`] (e.g., footer-folded aggregates or instant
/// `COUNT(*)`) and drops its resource guard upon completion.
pub struct SingleBatchCursor<R = ()> {
    batch: Option<RowVector>,
    guard: Option<R>,
}

impl<R> SingleBatchCursor<R> {
    pub fn new(batch: RowVector, guard: R) -> Self {
        Self {
            batch: Some(batch),
            guard: Some(guard),
        }
    }
}

impl<R: Send> MorselBatchCursor for SingleBatchCursor<R> {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        match self.batch.take() {
            Some(b) => Ok(MorselPoll::Batch(b)),
            None => {
                self.guard.take();
                Ok(MorselPoll::Done)
            }
        }
    }
}

/// Zero-column cursor that emits row counts in `batch_size` windows while applying an optional
/// positional [`RowDeleteMask`].
pub struct ZeroColumnCursor<R = ()> {
    schema: Arc<Schema>,
    total_rows: usize,
    file_row_offset: u64,
    batch_size: usize,
    offset: usize,
    deletes: Option<Arc<dyn RowDeleteMask>>,
    guard: Option<R>,
}

impl<R> ZeroColumnCursor<R> {
    pub fn new(
        schema: Arc<Schema>,
        total_rows: usize,
        file_row_offset: u64,
        batch_size: usize,
        deletes: Option<Arc<dyn RowDeleteMask>>,
        guard: R,
    ) -> Self {
        Self {
            schema,
            total_rows,
            file_row_offset,
            batch_size: batch_size.max(1),
            offset: 0,
            deletes,
            guard: Some(guard),
        }
    }
}

impl<R: Send> MorselBatchCursor for ZeroColumnCursor<R> {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        while self.offset < self.total_rows {
            let take = (self.total_rows - self.offset).min(self.batch_size);
            let file_start = self.file_row_offset + self.offset as u64;
            self.offset += take;
            let live = match &self.deletes {
                Some(del) => take.saturating_sub(
                    del.range_cardinality(file_start, file_start + take as u64) as usize,
                ),
                None => take,
            };
            if live == 0 {
                continue;
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.schema), Vec::new(), live)
                .map_err(IoError::from_vector)?;
            return Ok(MorselPoll::Batch(batch));
        }
        self.guard.take();
        Ok(MorselPoll::Done)
    }
}

/// Cooperative cursor driven by a synchronous batch generator closure (`RangeTableSource`,
/// nested Arrow reader, or adapted Iceberg window reader).
pub struct GeneratorCursor<F, R = ()> {
    next_batch: F,
    guard: Option<R>,
}

impl<F, R> GeneratorCursor<F, R>
where
    F: FnMut() -> Result<Option<RowVector>, IoError> + Send,
    R: Send,
{
    pub fn new(next_batch: F, guard: R) -> Self {
        Self {
            next_batch,
            guard: Some(guard),
        }
    }
}

impl<F, R> MorselBatchCursor for GeneratorCursor<F, R>
where
    F: FnMut() -> Result<Option<RowVector>, IoError> + Send,
    R: Send,
{
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        match (self.next_batch)()? {
            Some(batch) => Ok(MorselPoll::Batch(batch)),
            None => {
                self.guard.take();
                Ok(MorselPoll::Done)
            }
        }
    }
}

/// Non-blocking cursor adapter that forwards [`MorselPoll::PendingIo`] / [`MorselPoll::Done`]
/// transparently and transforms or filters each emitted [`RowVector`].
pub struct MappingCursor<F> {
    inner: Box<dyn MorselBatchCursor>,
    map_batch: F,
}

impl<F> MappingCursor<F>
where
    F: FnMut(RowVector) -> Result<Option<RowVector>, IoError> + Send,
{
    pub fn new(inner: Box<dyn MorselBatchCursor>, map_batch: F) -> Self {
        Self { inner, map_batch }
    }
}

impl<F> MorselBatchCursor for MappingCursor<F>
where
    F: FnMut(RowVector) -> Result<Option<RowVector>, IoError> + Send,
{
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        loop {
            match self.inner.poll_next_batch()? {
                MorselPoll::PendingIo { signal, observed } => {
                    return Ok(MorselPoll::PendingIo { signal, observed });
                }
                MorselPoll::Done => return Ok(MorselPoll::Done),
                MorselPoll::Batch(batch) => {
                    if let Some(mapped) = (self.map_batch)(batch)? {
                        return Ok(MorselPoll::Batch(mapped));
                    }
                }
            }
        }
    }
}

/// Storage backend targeted by [`ScanDriverStep::FetchRanges`].
pub enum RangeFetchBackend {
    Local {
        pread: Arc<PreadFile>,
        ring: Option<Arc<Mutex<PooledUring>>>,
    },
    Remote {
        store: Arc<dyn ObjectStore>,
        location: String,
        coalesce: CoalesceOptions,
    },
}

/// Next action requested by a [`ScanFormatDriver`] from the shared non-blocking [`ScanCursor`].
pub enum ScanDriverStep<A = ()> {
    /// Advance immediately into another [`ScanFormatDriver::step`] call.
    Continue,
    /// Emit `batch` (automatically sliced into `max_rows` / `max_bytes` windows when needed).
    EmitBatch {
        batch: RowVector,
        max_rows: usize,
        max_bytes: usize,
        flatten_decimals: bool,
    },
    /// Yield until `ticket` finishes background prefetching, then invoke
    /// [`ScanFormatDriver::on_prefetch_ready`].
    WaitPrefetch(Arc<PrefetchMorselTicket>),
    /// Coalesce and fetch `spans` from `backend` (synchronously for local pread/`io_uring`,
    /// non-blockingly for remote object stores), then invoke [`ScanFormatDriver::on_ranges_ready`].
    FetchRanges {
        backend: RangeFetchBackend,
        spans: Vec<(u64, usize)>,
        policy: CoalescePolicy,
        max_window_bytes: usize,
    },
    /// Poll a format-initiated async I/O future without blocking, delivering the completed payload
    /// to [`ScanFormatDriver::on_async_ready`].
    AwaitSlot(AsyncIoFutureSlot<Result<A, IoError>>),
    /// Release driver resources and complete the cursor.
    Done,
}

/// Format-specific decoder state machine driven by the shared non-blocking [`ScanCursor`].
pub trait ScanFormatDriver: Send {
    /// Payload delivered by [`ScanDriverStep::AwaitSlot`] (defaults to `()` when unused).
    type AsyncPayload: Send + 'static;

    fn step(&mut self) -> Result<ScanDriverStep<Self::AsyncPayload>, IoError>;

    fn on_prefetch_ready(
        &mut self,
        _chunks: Option<Arc<HashMap<usize, ColumnChunkSlice>>>,
    ) -> Result<(), IoError> {
        Ok(())
    }

    fn on_ranges_ready(&mut self, _bytes: Vec<Bytes>, _physical_bytes: u64) -> Result<(), IoError> {
        Ok(())
    }

    fn on_async_ready(&mut self, _payload: Self::AsyncPayload) -> Result<(), IoError> {
        Ok(())
    }

    /// Releases any held prefetch tickets, shared stripe metadata leases, or memory budgets.
    fn release(&mut self) {}

    /// Optional error enrichment hook (e.g., attaching redacted URI context on data corruption).
    fn decorate_error(&self, err: Exn<IoError>) -> Exn<IoError> {
        err
    }
}

struct PendingRanges {
    plan: CoalescedReadPlan,
    slot: AsyncIoFutureSlot<Result<Vec<Bytes>, IoError>>,
}

struct PendingSlice {
    batch: RowVector,
    offset: usize,
    max_rows: usize,
    max_bytes: usize,
    flatten_decimals: bool,
}

enum CursorWait<A> {
    Idle,
    Prefetch(Arc<PrefetchMorselTicket>),
    Ranges(PendingRanges),
    Slot(AsyncIoFutureSlot<Result<A, IoError>>),
    Slice(PendingSlice),
    Done,
}

/// Single shared non-blocking [`MorselBatchCursor`] driving any [`ScanFormatDriver`].
pub struct ScanCursor<D: ScanFormatDriver> {
    driver: D,
    wait: CursorWait<D::AsyncPayload>,
}

impl<D: ScanFormatDriver> ScanCursor<D> {
    pub fn new(driver: D) -> Self {
        Self {
            driver,
            wait: CursorWait::Idle,
        }
    }

    fn execute_local_ranges(
        pread: &PreadFile,
        ring: Option<&Arc<Mutex<PooledUring>>>,
        plan: &CoalescedReadPlan,
        max_window_bytes: usize,
    ) -> Result<(Vec<Bytes>, u64), IoError> {
        let phys_slice = plan.physical_ranges();
        let mut fetched: Vec<Option<Bytes>> = vec![None; phys_slice.len()];
        if let Some(ring_arc) = ring {
            let first_off = phys_slice[0].start;
            let mut guard = ring_arc.lock();
            if guard.should_use_uring(pread, first_off) {
                let reqs: Vec<ColumnRangeReq> = phys_slice
                    .iter()
                    .enumerate()
                    .map(|(idx, br)| ColumnRangeReq {
                        col_idx: idx,
                        start: br.start,
                        len: br.len,
                    })
                    .collect();
                let budget = if max_window_bytes == usize::MAX {
                    0
                } else {
                    max_window_bytes
                };
                let map = guard.read_ranges_blocking(pread, reqs, budget, true)?;
                for (idx, slice) in map {
                    if idx < fetched.len() {
                        fetched[idx] = Some(slice.data().clone());
                    }
                }
            }
        }
        let mut out_phys = Vec::with_capacity(phys_slice.len());
        for (idx, br) in phys_slice.iter().enumerate() {
            if let Some(b) = fetched[idx].take() {
                out_phys.push(b);
            } else {
                out_phys.push(pread.read_column_chunk(br.start, br.len)?.data().clone());
            }
        }
        Ok((plan.scatter(&out_phys)?, plan.total_physical_bytes()))
    }

    fn poll_inner(&mut self) -> Result<MorselPoll, IoError> {
        loop {
            match std::mem::replace(&mut self.wait, CursorWait::Idle) {
                CursorWait::Done => {
                    self.wait = CursorWait::Done;
                    return Ok(MorselPoll::Done);
                }

                CursorWait::Prefetch(ticket) => match ticket.poll_chunks()? {
                    PollAsyncSlot::Pending { signal, observed } => {
                        self.wait = CursorWait::Prefetch(ticket);
                        return Ok(MorselPoll::PendingIo { signal, observed });
                    }
                    PollAsyncSlot::Ready(chunks) => {
                        self.driver.on_prefetch_ready(chunks)?;
                    }
                },

                CursorWait::Ranges(pending) => match pending.slot.poll() {
                    PollAsyncSlot::Pending { signal, observed } => {
                        self.wait = CursorWait::Ranges(pending);
                        return Ok(MorselPoll::PendingIo { signal, observed });
                    }
                    PollAsyncSlot::Ready(res) => {
                        let fetched = res?;
                        let actual_bytes: u64 = fetched.iter().map(|b| b.len() as u64).sum();
                        let scattered = pending.plan.scatter(&fetched)?;
                        self.driver.on_ranges_ready(scattered, actual_bytes)?;
                    }
                },

                CursorWait::Slot(slot) => match slot.poll() {
                    PollAsyncSlot::Pending { signal, observed } => {
                        self.wait = CursorWait::Slot(slot);
                        return Ok(MorselPoll::PendingIo { signal, observed });
                    }
                    PollAsyncSlot::Ready(res) => {
                        self.driver.on_async_ready(res?)?;
                    }
                },

                CursorWait::Slice(mut pending) => {
                    while pending.offset < pending.batch.num_rows {
                        let chunk = take_window_rows(
                            &pending.batch,
                            pending.offset,
                            pending.max_rows,
                            pending.max_bytes,
                        );
                        if pending.offset == 0 && chunk == pending.batch.num_rows {
                            let mut out = pending.batch;
                            if pending.flatten_decimals {
                                flatten_decimal_dictionaries(&mut out)?;
                            }
                            if out.active_rows() > 0 {
                                return Ok(MorselPoll::Batch(out));
                            }
                            break;
                        }
                        let mut slice = pending.batch.slice(pending.offset, chunk);
                        pending.offset += chunk;
                        if slice.active_rows() > 0 {
                            if pending.flatten_decimals {
                                flatten_decimal_dictionaries(&mut slice)?;
                            }
                            if pending.offset < pending.batch.num_rows {
                                self.wait = CursorWait::Slice(pending);
                            }
                            return Ok(MorselPoll::Batch(slice));
                        }
                    }
                }

                CursorWait::Idle => match self.driver.step()? {
                    ScanDriverStep::Continue => {}
                    ScanDriverStep::Done => {
                        self.driver.release();
                        self.wait = CursorWait::Done;
                        return Ok(MorselPoll::Done);
                    }
                    ScanDriverStep::WaitPrefetch(ticket) => {
                        self.wait = CursorWait::Prefetch(ticket);
                    }
                    ScanDriverStep::AwaitSlot(slot) => {
                        self.wait = CursorWait::Slot(slot);
                    }
                    ScanDriverStep::EmitBatch {
                        batch,
                        max_rows,
                        max_bytes,
                        flatten_decimals,
                    } => {
                        self.wait = CursorWait::Slice(PendingSlice {
                            batch,
                            offset: 0,
                            max_rows,
                            max_bytes,
                            flatten_decimals,
                        });
                    }
                    ScanDriverStep::FetchRanges {
                        backend,
                        spans,
                        policy,
                        max_window_bytes,
                    } => {
                        if spans.is_empty() {
                            self.driver.on_ranges_ready(Vec::new(), 0)?;
                            continue;
                        }
                        let plan = CoalescedReadPlan::build(&spans, policy)?;
                        let phys_slice = plan.physical_ranges();
                        if phys_slice.is_empty() {
                            self.driver
                                .on_ranges_ready(vec![Bytes::new(); spans.len()], 0)?;
                            continue;
                        }
                        match backend {
                            RangeFetchBackend::Local { pread, ring } => {
                                let (scattered, bytes_read) = Self::execute_local_ranges(
                                    &pread,
                                    ring.as_ref(),
                                    &plan,
                                    max_window_bytes,
                                )?;
                                self.driver.on_ranges_ready(scattered, bytes_read)?;
                            }
                            RangeFetchBackend::Remote {
                                store,
                                location,
                                coalesce,
                            } => {
                                let phys_ranges = phys_slice.to_vec();
                                let opts = CoalesceOptions {
                                    max_gap_bytes: 0,
                                    ..coalesce
                                };
                                let slot = AsyncIoFutureSlot::spawn(async move {
                                    store
                                        .get_ranges_coalesced(&location, &phys_ranges, opts)
                                        .await
                                });
                                self.wait = CursorWait::Ranges(PendingRanges { plan, slot });
                            }
                        }
                    }
                },
            }
        }
    }
}

impl<D: ScanFormatDriver> Drop for ScanCursor<D> {
    fn drop(&mut self) {
        self.driver.release();
    }
}

impl<D: ScanFormatDriver> MorselBatchCursor for ScanCursor<D> {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        self.poll_inner()
            .map_err(|err| self.driver.decorate_error(err))
    }
}
