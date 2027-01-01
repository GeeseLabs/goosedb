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

//! Order-preserving batch coalescing ([`BatchCoalescer`]) and spill-capable write buffers
//! ([`SpillableBatchBuffer`]).

use std::collections::VecDeque;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::hash::TableSet;
use goose_vector::RowVector;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::memory_pool::spill_buffer::BatchStream;
use crate::memory_pool::spill_buffer::BufferedBatch;
use crate::memory_pool::spill_buffer::PrechargedBatch;
use crate::memory_pool::spill_buffer::batch_private_bytes;
use crate::memory_pool::spill_buffer::classify_batch_allocations;
use crate::metrics::OperatorMetrics;

pub(crate) const DEFAULT_COALESCE_MAX_BYTES: usize = 4 * 1024 * 1024;

/// Single-source-of-truth batch coalescer that merges small incoming [`RowVector`]s into dense
/// target-sized batches while preserving row order and respecting [`MemoryPool`] bounds.
pub struct BatchCoalescer {
    target_rows: usize,
    max_bytes: usize,
    pending: Vec<RowVector>,
    pending_rows: usize,
    pending_bytes: usize,
    reservation: MemoryReservation,
}

impl BatchCoalescer {
    pub fn new(target_rows: usize, pool: Option<Arc<MemoryPool>>, label: &'static str) -> Self {
        let max_bytes = match pool.as_deref() {
            Some(p) if p.is_bounded() => {
                (p.limit_bytes() / 8).clamp(4 * 1024, DEFAULT_COALESCE_MAX_BYTES)
            }
            _ => DEFAULT_COALESCE_MAX_BYTES,
        };
        Self {
            target_rows: target_rows.max(1),
            max_bytes,
            pending: Vec::new(),
            pending_rows: 0,
            pending_bytes: 0,
            reservation: MemoryReservation::new(pool, label),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    #[inline]
    pub fn target_rows(&self) -> usize {
        self.target_rows
    }

    #[inline]
    pub fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }

    /// Flushes any buffered small batches into a single dense [`RowVector`].
    pub fn flush(&mut self) -> exn::Result<Option<RowVector>, ExecError> {
        if self.pending.is_empty() {
            return Ok(None);
        }
        self.pending_rows = 0;
        self.pending_bytes = 0;
        let out = if self.pending.len() == 1 {
            self.pending.pop().expect("single pending batch")
        } else {
            let schema = Arc::clone(&self.pending[0].schema);
            let merged =
                RowVector::concat(schema, &self.pending).map_err(ExecError::from_vector)?;
            self.pending.clear();
            merged
        };
        self.reservation.clear();
        Ok(Some(out))
    }

    /// Accepts `batch`, emitting zero, one, or two order-preserving dense batches through `emit`.
    ///
    /// - Already-dense batches (`active_rows >= target_rows` or `decoded_bytes >= max_bytes`) pass
    ///   through without copying after flushing any earlier small batches.
    /// - Sparse selections (`active_rows * 2 <= num_rows`) are compacted before buffering so a
    ///   handful of surviving rows never pin multi-MB parent slabs.
    /// - If reserving pending bytes hits `MemoryLimitExceeded`, pending batches are flushed first
    ///   and `batch` is passed through directly to `emit` so exact slab deduplication or spilling
    ///   can handle it without spurious OOM.
    pub fn push_with_emit(
        &mut self,
        batch: RowVector,
        allow_bypass_on_oom: bool,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        if rows == 0 {
            return Ok(());
        }
        let batch = if batch.selection.is_some() && rows.saturating_mul(2) <= batch.num_rows {
            batch.compact()
        } else {
            batch
        };
        let bytes = batch.decoded_bytes();
        if rows >= self.target_rows || bytes >= self.max_bytes {
            if let Some(flushed) = self.flush()? {
                emit(flushed)?;
            }
            return emit(batch);
        }
        if !self.pending.is_empty()
            && self.pending_bytes.saturating_add(bytes) > self.max_bytes
            && let Some(flushed) = self.flush()?
        {
            emit(flushed)?;
        }
        let next_bytes = self.pending_bytes.saturating_add(bytes);
        match self.reservation.try_resize(next_bytes) {
            Ok(()) => {}
            Err(err)
                if err.code == ErrorCode::MemoryLimitExceeded
                    && (allow_bypass_on_oom || !self.pending.is_empty()) =>
            {
                if let Some(flushed) = self.flush()? {
                    emit(flushed)?;
                }
                return emit(batch);
            }
            Err(err) => return Err(err),
        }
        self.pending.push(batch);
        self.pending_rows = self.pending_rows.saturating_add(rows);
        self.pending_bytes = next_bytes;
        if (self.pending_rows >= self.target_rows || self.pending_bytes >= self.max_bytes)
            && let Some(flushed) = self.flush()?
        {
            emit(flushed)?;
        }
        Ok(())
    }
}

#[derive(PartialEq)]
enum OutputMode {
    Collect,
    Boundary,
    Disk,
}

pub struct SpillableBatchBuffer {
    pool: Option<Arc<MemoryPool>>,
    runtime: Option<Arc<dyn SpillRuntime>>,
    metrics: Arc<OperatorMetrics>,
    label: &'static str,
    in_memory: VecDeque<BufferedBatch>,
    slabs: TableSet<(usize, usize)>,
    memory_bytes: usize,
    soft_limit: Option<usize>,
    mode: OutputMode,
    writer: Option<Box<dyn SpillFileWriter>>,
    coalescer: Option<BatchCoalescer>,
    batches: usize,
    rows: usize,
}

impl SpillableBatchBuffer {
    /// Total soft limit across the drivers of one spillable collection.
    pub(crate) fn collection_budget(pool: &MemoryPool) -> Option<usize> {
        pool.is_bounded().then(|| (pool.limit_bytes() / 4).max(1))
    }

    pub fn new(
        pool: Option<Arc<MemoryPool>>,
        runtime: Option<Arc<dyn SpillRuntime>>,
        metrics: Arc<OperatorMetrics>,
        label: &'static str,
    ) -> Self {
        let pool = pool.map(|pool| pool.for_operator(&metrics));
        let soft_limit = runtime
            .as_ref()
            .and(pool.as_deref())
            .and_then(Self::collection_budget);
        Self {
            pool,
            runtime,
            metrics,
            label,
            in_memory: VecDeque::new(),
            slabs: TableSet::default(),
            memory_bytes: 0,
            soft_limit,
            mode: OutputMode::Collect,
            writer: None,
            coalescer: None,
            batches: 0,
            rows: 0,
        }
    }

    /// Enables order-preserving coalescing of small batches up to `target_rows` before
    /// retaining them in memory or spilling them to disk.
    pub fn coalesce(mut self, target_rows: usize) -> Self {
        if target_rows > 1 {
            self.coalescer = Some(BatchCoalescer::new(
                target_rows,
                self.pool.clone(),
                self.label,
            ));
        }
        self
    }

    /// A blocking boundary can relinquish its entire resident prefix on pressure.
    pub(crate) fn boundary(mut self) -> Self {
        if self.soft_limit.is_some() {
            self.mode = OutputMode::Boundary;
            self.soft_limit = None;
        }
        self
    }

    /// Explicit disk output for operators already reclaiming memory.
    pub fn spill_output(mut self, force: bool) -> Self {
        if force && self.soft_limit.is_some() {
            self.mode = OutputMode::Disk;
            self.soft_limit = None;
        }
        self
    }

    pub fn split_budget(mut self, drivers: usize) -> Self {
        self.soft_limit = self.soft_limit.map(|limit| (limit / drivers.max(1)).max(1));
        self
    }

    pub fn is_spilling(&self) -> bool {
        self.writer.is_some()
    }

    pub fn soft_limit_headroom(&self) -> usize {
        if self.writer.is_some() || self.mode == OutputMode::Disk {
            return 0;
        }
        let held = self.memory_bytes.saturating_add(
            self.coalescer
                .as_ref()
                .map_or(0, BatchCoalescer::pending_bytes),
        );
        self.soft_limit
            .map_or(usize::MAX, |cap| cap.saturating_sub(held))
    }

    pub(crate) fn has_spill_runtime(&self) -> bool {
        self.runtime.is_some()
    }

    pub fn pool(&self) -> Option<Arc<MemoryPool>> {
        self.pool.clone()
    }

    pub(crate) fn label(&self) -> &'static str {
        self.label
    }

    pub fn push(&mut self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.push_with_charge(batch, None)
    }

    fn commit_or_spill_batch(
        &mut self,
        batch: RowVector,
        reservation: Option<MemoryReservation>,
        live_bytes: Option<usize>,
    ) -> exn::Result<(), ExecError> {
        let boundary = self.mode == OutputMode::Boundary;
        match reservation {
            Some(reservation)
                if !(boundary && self.pool.as_ref().is_some_and(|pool| pool.under_pressure())) =>
            {
                if let Some(live_bytes) = live_bytes {
                    self.memory_bytes = live_bytes;
                    self.slabs.extend(reservation.slab_keys());
                }
                self.in_memory.push_back(BufferedBatch {
                    batch,
                    reservation: Some(reservation),
                });
            }
            other => {
                drop(other);
                let runtime = self.runtime.as_ref().expect("spill requires a runtime");
                let mut writer = runtime
                    .create_spill_file(self.label)
                    .map_err(ExecError::from_io)?;
                if boundary {
                    for slot in self.in_memory.drain(..) {
                        let bytes = writer
                            .write_streaming_batch(&slot.batch)
                            .map_err(ExecError::from_io)?;
                        self.metrics.add_spilled_bytes(bytes);
                    }
                }
                let bytes = writer
                    .write_streaming_batch(&batch)
                    .map_err(ExecError::from_io)?;
                self.metrics.add_spill_files(1);
                self.metrics.add_spilled_bytes(bytes);
                self.writer = Some(writer);
            }
        }
        Ok(())
    }

    /// Relinquishes any resident prefix and coalescer tail of a boundary buffer to disk,
    /// preserving exact FIFO order and releasing all held pool reservations before the next
    /// branch or serial retry opens.
    pub(crate) fn flush_boundary_to_disk(&mut self) -> exn::Result<(), ExecError> {
        if self.mode != OutputMode::Boundary || self.runtime.is_none() {
            return Ok(());
        }
        let coalesced = if let Some(mut coalescer) = self.coalescer.take() {
            let res = coalescer.flush();
            self.coalescer = Some(coalescer);
            res?
        } else {
            None
        };
        if self.in_memory.is_empty() && coalesced.is_none() {
            return Ok(());
        }
        if self.writer.is_none() {
            let runtime = self.runtime.as_ref().expect("spill requires a runtime");
            let writer = runtime
                .create_spill_file(self.label)
                .map_err(ExecError::from_io)?;
            self.metrics.add_spill_files(1);
            self.writer = Some(writer);
        }
        if !self.in_memory.is_empty() {
            let writer = self.writer.as_mut().expect("spill writer initialized");
            for slot in self.in_memory.drain(..) {
                let bytes = writer
                    .write_streaming_batch(&slot.batch)
                    .map_err(ExecError::from_io)?;
                self.metrics.add_spilled_bytes(bytes);
            }
        }
        if let Some(batch) = coalesced {
            self.push_uncoalesced(batch, None)?;
        }
        Ok(())
    }

    /// Appends a batch whose `MemoryReservation` was pre-charged off-lock via
    /// [`crate::memory_pool::spill_buffer::try_precharge_batch`], preserving identical soft-limit
    /// and spill semantics.
    pub fn push_precharged(&mut self, item: PrechargedBatch) -> exn::Result<(), ExecError> {
        let PrechargedBatch { batch, precharged } = item;
        let rows = batch.active_rows();
        if rows == 0 {
            return Ok(());
        }
        if let Some(coalescer) = self.coalescer.as_ref()
            && (!coalescer.is_empty() || rows < coalescer.target_rows())
        {
            drop(precharged);
            return self.push(batch);
        }
        let Some((private, reservation)) = precharged else {
            return self.push_uncoalesced(batch, None);
        };
        if self.writer.is_some() {
            drop(reservation);
            return self.push_uncoalesced(batch, None);
        }
        let live_bytes = self.soft_limit.map(|_| {
            reservation
                .slab_keys()
                .filter(|key| !self.slabs.contains(key))
                .fold(
                    self.memory_bytes.saturating_add(private),
                    |sum, (_, size)| sum.saturating_add(size),
                )
        });
        let fits_soft_limit = live_bytes
            .zip(self.soft_limit)
            .is_none_or(|(live, cap)| live <= cap);
        let accepted = if fits_soft_limit && self.mode != OutputMode::Disk {
            Some(reservation)
        } else {
            drop(reservation);
            None
        };
        self.commit_or_spill_batch(batch, accepted, live_bytes)?;
        self.batches += 1;
        self.rows += rows;
        Ok(())
    }

    pub fn push_with_charge(
        &mut self,
        batch: RowVector,
        donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        if rows == 0 {
            return Ok(());
        }
        if let Some(mut coalescer) = self.coalescer.take() {
            if coalescer.is_empty() && rows >= coalescer.target_rows() {
                self.coalescer = Some(coalescer);
                return self.push_uncoalesced(batch, donor);
            }
            // Drop any donor charge only if the batch is buffered; if coalescing bypasses on
            // memory pressure, the uncoalesced path still has exact slab accounting and spill.
            let allow_bypass = self.runtime.is_some() || donor.is_some();
            let mut donor = donor;
            let res = coalescer.push_with_emit(batch, allow_bypass, |emitted| {
                self.push_uncoalesced(emitted, donor.as_deref_mut())
            });
            self.coalescer = Some(coalescer);
            return res;
        }
        self.push_uncoalesced(batch, donor)
    }

    fn push_uncoalesced(
        &mut self,
        batch: RowVector,
        donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        if rows == 0 {
            return Ok(());
        }
        if let Some(writer) = &mut self.writer {
            let bytes = writer
                .write_streaming_batch(&batch)
                .map_err(ExecError::from_io)?;
            self.metrics.add_spilled_bytes(bytes);
        } else {
            let private = batch_private_bytes(&batch);
            let (exclusive, slabs) = match self.pool.as_deref() {
                Some(pool) => classify_batch_allocations(&batch, pool),
                None => (0, SharedSlabs::default()),
            };
            let direct = private.saturating_add(exclusive);
            let live_bytes = self.soft_limit.map(|_| {
                slabs
                    .iter()
                    .filter(|(key, _)| !self.slabs.contains(key))
                    .fold(
                        self.memory_bytes.saturating_add(direct),
                        |sum, (_, size)| sum.saturating_add(*size),
                    )
            });
            let mut reservation = MemoryReservation::new(self.pool.clone(), self.label);
            let fits_soft_limit = live_bytes
                .zip(self.soft_limit)
                .is_none_or(|(live, cap)| live <= cap);
            let accepted = if fits_soft_limit && self.mode != OutputMode::Disk {
                match reservation.charge_batch_with_exclusive(private, exclusive, slabs, donor) {
                    Ok(()) => Some(reservation),
                    Err(err)
                        if err.code == ErrorCode::MemoryLimitExceeded && self.runtime.is_some() =>
                    {
                        None
                    }
                    Err(err) => return Err(err),
                }
            } else {
                None
            };
            self.commit_or_spill_batch(batch, accepted, live_bytes)?;
        }
        self.batches += 1;
        self.rows += rows;
        Ok(())
    }

    pub fn extend(
        &mut self,
        batches: impl IntoIterator<Item = RowVector>,
    ) -> exn::Result<(), ExecError> {
        for batch in batches {
            self.push(batch)?;
        }
        Ok(())
    }

    pub fn finish(mut self) -> exn::Result<BatchStream, ExecError> {
        if let Some(mut coalescer) = self.coalescer.take()
            && let Some(batch) = coalescer.flush()?
        {
            self.push_uncoalesced(batch, None)?;
        }
        let reader = self
            .writer
            .map(|writer| writer.finish())
            .transpose()
            .map_err(ExecError::from_io)?;
        Ok(BatchStream::from_parts(self.in_memory, reader, self.rows))
    }
}
