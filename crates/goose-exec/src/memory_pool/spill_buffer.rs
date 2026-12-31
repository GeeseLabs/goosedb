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

//! Charged batch queues for execution breakers and their downstream drivers.

mod accounting;
mod buffer;

use std::collections::VecDeque;
use std::sync::Arc;

use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use parking_lot::Mutex;
use parking_lot::RwLock;

pub use self::accounting::PartitionResult;
pub use self::accounting::PrechargedBatch;
pub(crate) use self::accounting::batch_private_bytes;
pub use self::accounting::charge_batch;
pub(crate) use self::accounting::charge_owned_batch_exclusive;
pub(crate) use self::accounting::classify_batch_allocations;
pub use self::accounting::finish_spill_partitions;
pub(crate) use self::accounting::reservation_matches_pool;
pub use self::accounting::try_precharge_batch;
pub use self::buffer::BatchCoalescer;
pub(crate) use self::buffer::DEFAULT_COALESCE_MAX_BYTES;
pub use self::buffer::SpillableBatchBuffer;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

pub(crate) struct BufferedBatch {
    pub(crate) batch: RowVector,
    pub(crate) reservation: Option<MemoryReservation>,
}

pub use crate::spill_arbiter::CheckCancelled;

/// Best-effort pre-reserved headroom released immediately before an operator transitions from
/// in-memory buffering into external spill partitioning/writing, ensuring 100%-full-pool spill
/// transitions retain working space for writers and 1-row slices without self-OOMing.
pub(crate) struct SpillHeadroomGuard(MemoryReservation);

impl SpillHeadroomGuard {
    pub(crate) fn acquire(pool: Option<Arc<MemoryPool>>, label: &'static str) -> Self {
        let mut res = MemoryReservation::new(pool.clone(), label);
        if let Some(pool) = pool.filter(|p| p.is_bounded()) {
            let target = (pool.limit_bytes() / 16).clamp(8 * 1024, 64 * 1024);
            let mut want = target.min(pool.available_bytes() / 2);
            while want >= 1024 {
                if res.try_resize(want).is_ok() {
                    break;
                }
                want /= 2;
            }
        }
        Self(res)
    }

    pub(crate) fn release(mut self) {
        self.0.clear();
        self.0.flush_slack();
    }
}
type PullBatch =
    Box<dyn FnMut(CheckCancelled<'_>) -> exn::Result<Option<RowVector>, ExecError> + Send>;
type SharedPullBatch =
    Arc<dyn Fn(CheckCancelled<'_>) -> exn::Result<Option<RowVector>, ExecError> + Send + Sync>;

enum Segment {
    Memory(VecDeque<BufferedBatch>),
    Pull(Mutex<PullBatch>),
    SharedPull(SharedPullBatch),
    Indexed(BatchCursor),
}

#[derive(Clone)]
enum BatchBacking {
    Resident(Arc<VecDeque<BufferedBatch>>),
    Disk(Arc<dyn SpillFileReader>),
}

#[derive(Clone)]
struct BatchCursor {
    backing: BatchBacking,
    // A shared reader owns its decoded frame even when the consumer only borrows input.
    replay_pool: Option<Arc<MemoryPool>>,
    next: usize,
}

impl BatchCursor {
    fn end(&self) -> usize {
        match &self.backing {
            BatchBacking::Resident(batches) => batches.len(),
            BatchBacking::Disk(input) => input.num_batches(),
        }
    }

    fn read(
        &self,
        index: usize,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<BufferedBatch, ExecError> {
        let pool = pool.or_else(|| self.replay_pool.clone());
        let mut decode = MemoryReservation::new(pool.clone(), label);
        let batch = match &self.backing {
            BatchBacking::Resident(batches) => batches[index].batch.clone(),
            BatchBacking::Disk(reader) => {
                let working_bytes = pool.as_ref().and_then(|_| reader.read_working_bytes(index));
                check_cancelled()?;
                if let Some(bytes) = working_bytes {
                    decode.try_grow(bytes)?;
                    check_cancelled()?;
                }
                reader.read_batch(index).map_err(ExecError::from_io)?
            }
        };
        let reservation = charge_owned_batch_exclusive(&batch, pool, label, Some(&mut decode))?;
        Ok(BufferedBatch {
            batch,
            reservation: Some(reservation),
        })
    }
}

#[derive(Clone, Default)]
pub(crate) struct BatchTransform {
    schema: Option<Arc<Schema>>,
}

impl BatchTransform {
    fn then(&self, after: &Self) -> Self {
        Self {
            schema: after.schema.clone().or_else(|| self.schema.clone()),
        }
    }

    pub(crate) fn apply(&self, batch: &mut RowVector) {
        if let Some(schema) = &self.schema {
            batch.schema = Arc::clone(schema);
        }
    }
}

/// Immutable CTE output. Each reference owns only its cursors and schema.
/// Resident slots retain their original pool reservations and disk extents are shared.
pub struct ReplayableBatches {
    parts: Vec<BatchCursor>,
    rows: usize,
    batches: usize,
}

impl ReplayableBatches {
    pub fn num_rows(&self) -> usize {
        self.rows
    }

    pub fn reader(&self, schema: Arc<Schema>) -> BatchStream {
        BatchStream {
            segments: RwLock::new(
                self.parts
                    .iter()
                    .cloned()
                    .map(|c| (Segment::Indexed(c), BatchTransform::default()))
                    .collect(),
            ),
            batches: self.batches,
            rows: self.rows,
            transform: BatchTransform {
                schema: Some(schema),
            },
        }
    }
}

/// Driver-safe queue. Reservations are owned by occupied memory slots and remain live
/// when streams are concatenated. The lock covers claiming an index, never reading it.
#[derive(Default)]
pub struct BatchStream {
    segments: RwLock<VecDeque<(Segment, BatchTransform)>>,
    batches: usize,
    rows: usize,
    pub(crate) transform: BatchTransform,
}

impl BatchStream {
    pub fn concat(streams: impl IntoIterator<Item = Self>) -> Self {
        let mut segments = VecDeque::new();
        let mut batches = 0usize;
        let mut rows = 0usize;
        for stream in streams {
            let stream_transform = stream.transform;
            segments.extend(
                stream
                    .segments
                    .into_inner()
                    .into_iter()
                    .map(|(segment, seg_transform)| {
                        (segment, seg_transform.then(&stream_transform))
                    }),
            );
            batches = batches.saturating_add(stream.batches);
            rows = rows.saturating_add(stream.rows);
        }
        Self {
            segments: RwLock::new(segments),
            batches,
            rows,
            transform: BatchTransform::default(),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn from_references(batches: Vec<RowVector>) -> Self {
        let rows = batches.iter().map(RowVector::active_rows).sum();
        let count = batches.len();
        let memory = batches
            .into_iter()
            .map(|batch| BufferedBatch {
                batch,
                reservation: None,
            })
            .collect();
        Self {
            segments: RwLock::new(VecDeque::from([(
                Segment::Memory(memory),
                BatchTransform::default(),
            )])),
            batches: count,
            rows,
            transform: BatchTransform::default(),
        }
    }

    pub(crate) fn into_buffer(
        self,
        mut buffer: SpillableBatchBuffer,
        check: CheckCancelled<'_>,
    ) -> exn::Result<Self, ExecError> {
        loop {
            check()?;
            let Some(BufferedBatch {
                mut batch,
                mut reservation,
            }) = self.pop_owned(buffer.pool(), buffer.label(), check)?
            else {
                break;
            };
            self.transform.apply(&mut batch);
            buffer.push_with_charge(batch, reservation.as_mut())?;
        }
        buffer.finish()
    }

    pub fn into_replayable(
        self,
        buffer: SpillableBatchBuffer,
        check: CheckCancelled<'_>,
    ) -> exn::Result<ReplayableBatches, ExecError> {
        check()?;
        let replay_pool = buffer.pool();
        let needs_materialize = self
            .segments
            .read()
            .iter()
            .any(|(s, _)| matches!(s, Segment::Pull(_) | Segment::SharedPull(_)));
        // Blocking operators already expose charged resident slots and immutable spill
        // files. Pull sources materialize into a spillable buffer.
        let stream = if needs_materialize {
            self.into_buffer(buffer, check)?
        } else {
            self
        };
        let mut parts = Vec::new();
        for (segment, _) in stream.segments.into_inner() {
            check()?;
            parts.push(match segment {
                Segment::Memory(mut slots) => {
                    for slot in &mut slots {
                        if let Some(res) = slot.reservation.as_mut() {
                            res.promote_exclusive_slabs(&slot.batch)?;
                        }
                    }
                    BatchCursor {
                        backing: BatchBacking::Resident(Arc::new(slots)),
                        replay_pool: replay_pool.clone(),
                        next: 0,
                    }
                }
                Segment::Indexed(cursor) => BatchCursor {
                    replay_pool: replay_pool.clone(),
                    ..cursor
                },
                Segment::Pull(_) | Segment::SharedPull(_) => {
                    unreachable!("pull source was materialized")
                }
            });
        }
        Ok(ReplayableBatches {
            parts,
            batches: stream.batches,
            rows: stream.rows,
        })
    }

    /// Divide resident input into contiguous ranges. Moving the occupied slots
    /// transfers their reservations; concatenating driver outputs restores order.
    pub fn into_ordered_ranges(self, drivers: usize) -> Vec<Self> {
        if drivers <= 1
            || self.batches <= 1
            || self
                .segments
                .read()
                .iter()
                .any(|(part, _)| !matches!(part, Segment::Memory(_)))
        {
            return vec![self];
        }
        let width = self.batches.div_ceil(drivers);
        let mut ranges = Vec::new();
        let mut slots = VecDeque::new();
        let mut rows = 0;
        let finish = |slots: &mut VecDeque<BufferedBatch>, rows: &mut usize| Self {
            batches: slots.len(),
            rows: std::mem::take(rows),
            segments: RwLock::new(VecDeque::from([(
                Segment::Memory(std::mem::take(slots)),
                BatchTransform::default(),
            )])),
            transform: BatchTransform::default(),
        };
        for (segment, seg_transform) in self.segments.into_inner() {
            let Segment::Memory(batches) = segment else {
                unreachable!()
            };
            let combined = seg_transform.then(&self.transform);
            for mut slot in batches {
                combined.apply(&mut slot.batch);
                rows += slot.batch.active_rows();
                slots.push_back(slot);
                if slots.len() == width {
                    ranges.push(finish(&mut slots, &mut rows));
                }
            }
        }
        if !slots.is_empty() || ranges.is_empty() {
            ranges.push(finish(&mut slots, &mut rows));
        }
        ranges
    }

    pub fn from_pull(next: PullBatch) -> Self {
        Self {
            segments: RwLock::new(VecDeque::from([(
                Segment::Pull(Mutex::new(next)),
                BatchTransform::default(),
            )])),
            // A pull stream is consumed by one driver and has unknown result cardinality.
            batches: 1,
            rows: 0,
            transform: BatchTransform::default(),
        }
    }

    /// Creates a pull stream whose producer callback is `Sync` and can be polled
    /// concurrently by multiple drivers with known batch/row counts.
    pub fn from_shared_pull(next: SharedPullBatch, batches: usize, rows: usize) -> Self {
        Self {
            segments: RwLock::new(VecDeque::from([(
                Segment::SharedPull(next),
                BatchTransform::default(),
            )])),
            batches,
            rows,
            transform: BatchTransform::default(),
        }
    }

    pub fn num_batches(&self) -> usize {
        self.batches
    }

    pub fn num_rows(&self) -> usize {
        self.rows
    }

    pub fn has_disk_segments(&self) -> bool {
        self.segments.read().iter().any(|(segment, _)| {
            matches!(
                segment,
                Segment::Indexed(BatchCursor {
                    backing: BatchBacking::Disk(_),
                    ..
                })
            )
        })
    }

    pub(crate) fn with_schema(mut self, schema: Arc<Schema>) -> Self {
        self.transform.schema = Some(schema);
        self
    }

    pub fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let Some(BufferedBatch {
            mut batch,
            reservation,
        }) = self.pop_owned(None, "BatchStream", &|| Ok(()))?
        else {
            return Ok(None);
        };
        drop(reservation);
        self.transform.apply(&mut batch);
        Ok(Some(batch))
    }

    /// Drains all remaining batches into a `Vec<RowVector>` while holding their pool reservations
    /// until collection completes, bounding any pressure-driven batch coalescing so merged
    /// batches never exceed `max_batch_rows` active rows.
    pub fn collect_bounded(
        &self,
        pool: &Arc<MemoryPool>,
        max_batch_rows: usize,
        label: &'static str,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        crate::memory_pool::collect_compact::collect_bounded(
            self,
            pool,
            max_batch_rows,
            label,
            check_cancelled,
        )
    }

    pub fn next_charged_batch(
        &self,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
    ) -> exn::Result<Option<(RowVector, MemoryReservation)>, ExecError> {
        self.next_charged_batch_checking(pool, label, &|| Ok(()))
    }

    pub fn next_charged_batch_checking(
        &self,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<Option<(RowVector, MemoryReservation)>, ExecError> {
        check_cancelled()?;
        let Some(BufferedBatch {
            mut batch,
            reservation,
        }) = self.pop_owned(pool.clone(), label, check_cancelled)?
        else {
            return Ok(None);
        };
        self.transform.apply(&mut batch);
        let reservation = match reservation {
            Some(mut reservation) if reservation_matches_pool(&reservation, pool.as_ref()) => {
                reservation.promote_exclusive_slabs(&batch)?;
                reservation
            }
            other => {
                drop(other);
                charge_batch(&batch, pool, label, None)?
            }
        };
        Ok(Some((batch, reservation)))
    }

    /// Pops the next batch without failing on destination-pool admission,
    /// returning its existing memory reservation when the batch came from a
    /// resident memory segment.
    pub(crate) fn next_batch_preserving_charge(
        &self,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<Option<(RowVector, Option<MemoryReservation>)>, ExecError> {
        check_cancelled()?;
        let Some(BufferedBatch {
            mut batch,
            mut reservation,
        }) = self.pop_owned(None, "BatchStream", check_cancelled)?
        else {
            return Ok(None);
        };
        self.transform.apply(&mut batch);
        if let Some(res) = reservation.as_mut() {
            res.promote_exclusive_slabs(&batch)?;
        }
        Ok(Some((batch, reservation)))
    }

    /// Returns `true` if this stream yields at least one active row, without consuming it.
    ///
    /// Materialized (`Memory`/`Indexed`) segments are inspected in place without popping or
    /// re-applying transforms. Lazy `Pull`/`SharedPull` segments pop raw batches via `pop_owned`
    /// (leaving `self.transform` unapplied) until the first non-empty batch and push it back to
    /// the front with its original memory reservation intact.
    pub(crate) fn has_any_rows(
        &mut self,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<bool, ExecError> {
        let mut saw_pull = false;
        for (seg, _) in self.segments.get_mut().iter() {
            match seg {
                Segment::Memory(slots) => {
                    if slots.iter().any(|s| s.batch.active_rows() > 0) {
                        return Ok(true);
                    }
                }
                Segment::Indexed(cursor) => {
                    let has_rows = match &cursor.backing {
                        BatchBacking::Resident(slots) => slots
                            .iter()
                            .skip(cursor.next)
                            .any(|s| s.batch.active_rows() > 0),
                        BatchBacking::Disk(reader) => (cursor.next..cursor.end())
                            .any(|i| reader.batch_rows(i).unwrap_or(1) > 0),
                    };
                    if has_rows {
                        return Ok(true);
                    }
                }
                Segment::Pull(_) | Segment::SharedPull(_) => {
                    saw_pull = true;
                    break;
                }
            }
        }
        if !saw_pull {
            return Ok(false);
        }
        loop {
            check_cancelled()?;
            let Some(buffered) = self.pop_owned(None, "BatchStream", check_cancelled)? else {
                self.batches = 0;
                self.rows = 0;
                return Ok(false);
            };
            let rows = buffered.batch.active_rows();
            if rows == 0 {
                continue;
            }
            let mut slot = VecDeque::with_capacity(1);
            slot.push_back(buffered);
            self.segments
                .get_mut()
                .push_front((Segment::Memory(slot), BatchTransform::default()));
            self.batches = self.batches.max(1);
            self.rows = self.rows.max(rows);
            return Ok(true);
        }
    }

    fn ensure_memory_slabs_shared(&self) -> exn::Result<(), ExecError> {
        let needs_promote = self.segments.read().iter().any(|(segment, _)| {
            matches!(segment, Segment::Memory(slots) if slots.iter().any(|s| {
                s.reservation
                    .as_ref()
                    .is_some_and(MemoryReservation::has_exclusive_slabs)
            }))
        });
        if !needs_promote {
            return Ok(());
        }
        let mut segments = self.segments.write();
        for (segment, _) in segments.iter_mut() {
            if let Segment::Memory(slots) = segment {
                for slot in slots.iter_mut() {
                    if let Some(res) = slot.reservation.as_mut() {
                        res.promote_exclusive_slabs(&slot.batch)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Borrow the backing vector allocations for parallel replay, leaving the live
    /// reservations with the stream. Disk and pull segments use sequential replay.
    pub fn memory_batches(&self) -> Option<Vec<RowVector>> {
        if self.ensure_memory_slabs_shared().is_err() {
            return None;
        }
        let segments = self.segments.read();
        let mut result = Vec::new();
        for (segment, seg_transform) in segments.iter() {
            let (slots, start) = match segment {
                Segment::Memory(slots) => (slots, 0),
                Segment::Indexed(BatchCursor {
                    backing: BatchBacking::Resident(slots),
                    next,
                    ..
                }) => (slots.as_ref(), *next),
                _ => return None,
            };
            let combined = seg_transform.then(&self.transform);
            for slot in slots.range(start..) {
                let mut batch = slot.batch.clone();
                combined.apply(&mut batch);
                result.push(batch);
            }
        }
        Some(result)
    }

    /// Replays share a read guard so concurrent visitors can pread independently.
    /// Destructive consumers wait until every visitor releases the live reservations.
    pub fn visit_batches(
        &self,
        pool: Option<&Arc<MemoryPool>>,
        visit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        self.visit_batches_checking(pool, &|| Ok(()), visit)
    }

    pub(crate) fn visit_batches_checking(
        &self,
        pool: Option<&Arc<MemoryPool>>,
        check_cancelled: CheckCancelled<'_>,
        mut visit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        check_cancelled()?;
        self.ensure_memory_slabs_shared()?;
        for (segment, seg_transform) in self.segments.read().iter() {
            let combined = seg_transform.then(&self.transform);
            let mut visit = |mut batch: RowVector| {
                check_cancelled()?;
                combined.apply(&mut batch);
                visit(batch)
            };
            match segment {
                Segment::Memory(batches) => {
                    for batch in batches {
                        visit(batch.batch.clone())?;
                    }
                }
                Segment::Pull(_) | Segment::SharedPull(_) => {
                    exn::bail!(ExecError::internal("Cannot replay a pull stream"))
                }
                Segment::Indexed(cursor) => {
                    for index in cursor.next..cursor.end() {
                        let BufferedBatch {
                            batch,
                            mut reservation,
                        } = cursor.read(
                            index,
                            pool.cloned(),
                            "BatchStream replay",
                            check_cancelled,
                        )?;
                        if let Some(res) = reservation.as_mut() {
                            res.promote_exclusive_slabs(&batch)?;
                        }
                        visit(batch)?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn pop_owned(
        &self,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<Option<BufferedBatch>, ExecError> {
        enum PopAction {
            Indexed(BatchCursor, BatchTransform),
            SharedPull(SharedPullBatch, BatchTransform),
        }

        loop {
            let action = loop {
                let mut segments = self.segments.write();
                match segments.front_mut() {
                    None => return Ok(None),
                    Some((Segment::Memory(batches), seg_transform)) => {
                        if let Some(mut buffered) = batches.pop_front() {
                            seg_transform.apply(&mut buffered.batch);
                            return Ok(Some(buffered));
                        }
                    }
                    Some((Segment::Pull(next), seg_transform)) => {
                        if let Some(mut batch) = next.get_mut()(check_cancelled)? {
                            seg_transform.apply(&mut batch);
                            return Ok(Some(BufferedBatch {
                                batch,
                                reservation: None,
                            }));
                        }
                    }
                    Some((Segment::SharedPull(next), seg_transform)) => {
                        break PopAction::SharedPull(Arc::clone(next), seg_transform.clone());
                    }
                    Some((Segment::Indexed(cursor), seg_transform))
                        if cursor.next < cursor.end() =>
                    {
                        let claimed = cursor.clone();
                        cursor.next += 1;
                        let seg_transform = seg_transform.clone();
                        if cursor.next == cursor.end() {
                            segments.pop_front();
                        }
                        break PopAction::Indexed(claimed, seg_transform);
                    }
                    Some((Segment::Indexed(_), _)) => {}
                }
                segments.pop_front();
            };

            match action {
                PopAction::SharedPull(next, seg_transform) => {
                    if let Some(mut batch) = next(check_cancelled)? {
                        seg_transform.apply(&mut batch);
                        return Ok(Some(BufferedBatch {
                            batch,
                            reservation: None,
                        }));
                    }
                    let mut segments = self.segments.write();
                    if matches!(
                        segments.front(),
                        Some((Segment::SharedPull(front), _)) if Arc::ptr_eq(front, &next)
                    ) {
                        segments.pop_front();
                    }
                }
                PopAction::Indexed(cursor, seg_transform) => {
                    // The shared cursor already points past this frame. Keep the claimed index
                    // until decoding succeeds, so reclaiming memory cannot duplicate or skip rows.
                    let read = || cursor.read(cursor.next, pool.clone(), label, check_cancelled);
                    let mut slot = match (
                        &cursor.backing,
                        pool.as_ref().or(cursor.replay_pool.as_ref()),
                    ) {
                        (BatchBacking::Disk(_), Some(owner)) => {
                            owner.spill_arbiter.retry(read, check_cancelled)?
                        }
                        _ => read()?,
                    };
                    seg_transform.apply(&mut slot.batch);
                    return Ok(Some(slot));
                }
            }
        }
    }

    pub fn into_batches(self) -> exn::Result<Vec<RowVector>, ExecError> {
        let mut out = Vec::with_capacity(self.num_batches());
        while let Some(batch) = self.next_batch()? {
            out.push(batch);
        }
        Ok(out)
    }
}

/// Upper-bound concurrent decoders using the on-disk index. A frame may need
/// both a compressed scratch buffer and its decoded allocation at the same time.
pub(crate) fn spill_decode_scratch(reader: &dyn SpillFileReader) -> Option<usize> {
    (0..reader.num_batches()).try_fold(0, |max_bytes: usize, index| {
        Some(max_bytes.max(reader.decoded_batch_bytes(index)?.saturating_mul(2)))
    })
}

/// Tables and materialized columns scale with the decoded volume; the decoder
/// itself additionally needs room for the largest frame and compressed scratch.
pub(crate) fn spill_working_bytes(reader: &dyn SpillFileReader, copies: usize) -> Option<usize> {
    let mut total = 0usize;
    let mut largest = 0usize;
    for i in 0..reader.num_batches() {
        let bytes = reader.decoded_batch_bytes(i)?;
        total = total.saturating_add(bytes);
        largest = largest.max(bytes);
    }
    Some(
        total
            .saturating_mul(copies)
            .saturating_add(largest.saturating_mul(2)),
    )
}

impl BatchStream {
    #[cfg(feature = "test-utils")]
    pub fn from_spill_reader(reader: Box<dyn SpillFileReader>, rows: usize) -> Self {
        Self::from_parts(VecDeque::new(), Some(reader), rows)
    }

    pub(crate) fn from_parts(
        memory: VecDeque<BufferedBatch>,
        reader: Option<Box<dyn SpillFileReader>>,
        rows: usize,
    ) -> Self {
        let mut segments = VecDeque::new();
        let mem_batches = memory.len();
        if !memory.is_empty() {
            segments.push_back((Segment::Memory(memory), BatchTransform::default()));
        }
        let mut disk_batches = 0usize;
        if let Some(reader) = reader {
            disk_batches = reader.num_batches();
            segments.push_back((
                Segment::Indexed(BatchCursor {
                    backing: BatchBacking::Disk(Arc::from(reader)),
                    // Single-pass consumers supply their own destination pool. Shared
                    // CTE cursors also carry a pool for borrowing consumers.
                    replay_pool: None,
                    next: 0,
                }),
                BatchTransform::default(),
            ));
        }
        Self {
            segments: RwLock::new(segments),
            batches: mem_batches.saturating_add(disk_batches),
            rows,
            transform: BatchTransform::default(),
        }
    }
}
