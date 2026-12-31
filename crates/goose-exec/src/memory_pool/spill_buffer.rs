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

use std::collections::VecDeque;
use std::mem::size_of;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::hash::TableSet;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::OperatorMetrics;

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
            }) = self.pop_owned(buffer.pool.clone(), buffer.label, check)?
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
        let replay_pool = buffer.pool.clone();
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

pub enum PartitionResult<T> {
    Complete(BatchStream),
    Retry(T),
}

/// Schedule independent partitions by their estimated working sets. Drivers claim
/// the next partition as they finish. Oversized partitions and unknown reader
/// sizes use the serial path, as do retries that need the full remaining budget.
/// A retry must return its input before committing any output.
pub fn finish_spill_partitions<T: Send + Sync>(
    partitions: Vec<T>,
    drivers: usize,
    pool: Option<&MemoryPool>,
    working_bytes: impl Fn(&T) -> Option<usize>,
    finish: impl Fn(T, bool) -> exn::Result<PartitionResult<T>, ExecError> + Sync,
) -> exn::Result<BatchStream, ExecError> {
    let n = partitions.len();
    let serial = |partition| match finish(partition, false)? {
        PartitionResult::Complete(out) => Ok(out),
        PartitionResult::Retry(_) => Err(exn::Exn::new(ExecError::internal(
            "Serial spill partition requested a retry",
        ))),
    };
    if drivers <= 1 || n <= 1 {
        return Ok(BatchStream::concat(
            partitions
                .into_iter()
                .map(serial)
                .collect::<exn::Result<Vec<_>, _>>()?,
        ));
    }
    let available = || pool.map_or(usize::MAX, |p| p.available_bytes());
    let capacity = |headroom: usize, bytes: usize| (headroom / bytes.max(1)).clamp(1, drivers);
    let headroom = available();
    let mut groups = std::collections::BTreeMap::<usize, Vec<_>>::new();
    for (idx, partition) in partitions.into_iter().enumerate() {
        let bytes = working_bytes(&partition).unwrap_or(usize::MAX);
        // Group similar working sets so small estimate differences do not split
        // otherwise parallel partitions into several singleton groups.
        let workers = capacity(headroom, bytes);
        let workers = 1usize << workers.ilog2();
        groups
            .entry(workers)
            .or_default()
            .push((idx, bytes, Mutex::new(Some(partition))));
    }
    let mut streams: Vec<_> = (0..n).map(|_| None).collect();
    for group in groups.into_values().rev() {
        let largest = group.iter().map(|(_, bytes, _)| *bytes).max().unwrap_or(1);
        let workers = capacity(available(), largest).min(group.len());
        if workers == 1 {
            for (idx, _, partition) in group {
                streams[idx] = Some(serial(
                    partition.into_inner().expect("unclaimed partition"),
                )?);
            }
            continue;
        }
        let results = crate::pool::MorselThreadPool::global().map(group.len(), workers, |i| {
            let part = group[i].2.lock().take().expect("partition claimed once");
            finish(part, true)
        });
        for ((idx, _, _), result) in group.into_iter().zip(results) {
            streams[idx] = Some(match result? {
                PartitionResult::Complete(out) => out,
                PartitionResult::Retry(part) => serial(part)?,
            });
        }
    }
    Ok(BatchStream::concat(streams.into_iter().flatten()))
}

/// Returns `true` when `reservation` satisfies the caller's `requested` pool requirement.
///
/// Passing `requested == None` preserves whatever pool reservation the batch already carries
/// (matching `BatchCursor::read`'s `pool.or_else(|| self.replay_pool.clone())`), so pipeline
/// replay paths that do not migrate pools keep live batches accounted on their source pool.
/// Passing `requested == Some(dst)` requires `reservation` to belong to `dst`.
pub(crate) fn reservation_matches_pool(
    reservation: &MemoryReservation,
    requested: Option<&Arc<MemoryPool>>,
) -> bool {
    match requested {
        None => true,
        Some(dst) => reservation.pool().is_some_and(|src| Arc::ptr_eq(src, dst)),
    }
}

fn classify_batch_allocations(batch: &RowVector, pool: &MemoryPool) -> (usize, SharedSlabs) {
    let mut exclusive = 0usize;
    let mut slabs = SharedSlabs::default();
    batch.visit_allocations_classified(|id, size, is_exclusive| {
        let key = (id, size);
        // Check `has_any_tracked_slabs()` AFTER observing `is_exclusive` (`Arc::strong_count == 1`,
        // Acquire) so any sibling thread that registered `key` in `pool.slabs` and then dropped
        // its `Arc` clone happens-before this check.
        if is_exclusive && (!pool.has_any_tracked_slabs() || !pool.has_tracked_slab(key)) {
            exclusive = exclusive.saturating_add(size);
        } else {
            slabs.insert(key, size);
        }
    });
    (exclusive, slabs)
}

/// Charges an owned batch whose `RowVector` remains encapsulated alongside its `MemoryReservation`
/// so no external caller can clone or re-charge its buffers while `exclusive_bytes` is held.
pub(crate) fn charge_owned_batch_exclusive(
    batch: &RowVector,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    donor: Option<&mut MemoryReservation>,
) -> exn::Result<MemoryReservation, ExecError> {
    let mut reservation = MemoryReservation::new(pool.clone(), label);
    if let Some(pool) = pool.as_deref() {
        let (exclusive, slabs) = classify_batch_allocations(batch, pool);
        reservation.charge_batch_with_exclusive(
            batch_private_bytes(batch),
            exclusive,
            slabs,
            donor,
        )?;
    }
    Ok(reservation)
}

/// Charges a borrowed batch against `pool`, registering all backing slabs in `pool.slabs` so
/// subsequent clones, slices, or concatenations charged against the same pool deduplicate without
/// double-charging.
pub fn charge_batch(
    batch: &RowVector,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    donor: Option<&mut MemoryReservation>,
) -> exn::Result<MemoryReservation, ExecError> {
    let mut reservation = MemoryReservation::new(pool.clone(), label);
    if pool.is_some() {
        let mut slabs = SharedSlabs::default();
        batch.visit_allocations(|id, size| {
            slabs.insert((id, size), size);
        });
        reservation.charge_batch(batch_private_bytes(batch), slabs, donor)?;
    }
    Ok(reservation)
}

/// An owned [`RowVector`] optionally paired with an off-lock pre-charged [`MemoryReservation`].
///
/// Encapsulating `batch` by value guarantees no external clone can be created while an exclusive
/// reservation bypasses `pool.slabs`, until [`SpillableBatchBuffer::push_precharged`] absorbs it.
pub struct PrechargedBatch {
    batch: RowVector,
    precharged: Option<(usize, MemoryReservation)>,
}

impl PrechargedBatch {
    pub fn uncharged(batch: RowVector) -> Self {
        Self {
            batch,
            precharged: None,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn is_precharged(&self) -> bool {
        self.precharged.is_some()
    }

    #[cfg(feature = "test-utils")]
    pub fn exclusive_bytes(&self) -> usize {
        self.precharged
            .as_ref()
            .map_or(0, |(_, res)| res.exclusive_bytes())
    }
}

pub fn try_precharge_batch(
    batch: RowVector,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    allow_spill: bool,
    wave_budget: Option<&std::sync::atomic::AtomicUsize>,
) -> exn::Result<PrechargedBatch, ExecError> {
    if batch.active_rows() == 0 {
        return Ok(PrechargedBatch::uncharged(batch));
    }
    let private = batch_private_bytes(&batch);
    let mut reservation = MemoryReservation::new(pool.clone(), label);
    let mut direct = private;
    if let Some(pool) = pool.as_deref() {
        let (exclusive, slabs) = classify_batch_allocations(&batch, pool);
        direct = private.saturating_add(exclusive);
        if let Some(budget) = wave_budget {
            let est = slabs
                .values()
                .fold(direct, |sum, &size| sum.saturating_add(size));
            let mut rem = budget.load(std::sync::atomic::Ordering::Relaxed);
            loop {
                let Some(next) = rem.checked_sub(est) else {
                    return Ok(PrechargedBatch::uncharged(batch));
                };
                match budget.compare_exchange_weak(
                    rem,
                    next,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(cur) => rem = cur,
                }
            }
        }
        match reservation.charge_batch_with_exclusive(private, exclusive, slabs, None) {
            Ok(()) => {}
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && allow_spill => {
                return Ok(PrechargedBatch::uncharged(batch));
            }
            Err(err) => return Err(err),
        }
    }
    Ok(PrechargedBatch {
        batch,
        precharged: Some((direct, reservation)),
    })
}

pub(crate) fn batch_private_bytes(batch: &RowVector) -> usize {
    size_of::<BufferedBatch>()
        .saturating_add(batch.columns.capacity().saturating_mul(size_of::<Vector>()))
}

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
    /// [`try_precharge_batch`], preserving identical soft-limit and spill semantics.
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

impl BatchStream {
    #[cfg(feature = "test-utils")]
    pub fn from_spill_reader(reader: Box<dyn SpillFileReader>, rows: usize) -> Self {
        Self::from_parts(VecDeque::new(), Some(reader), rows)
    }

    fn from_parts(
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
