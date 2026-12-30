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

//! Staged Grace hash-join partition writers and adaptive build spill collector.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::Expr;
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
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::KeyPrograms;
use crate::operators::hash_join::JoinKeys;
use crate::operators::hash_join::spill::SpillKeyRange;
#[cfg(feature = "test-utils")]
use crate::operators::hash_join::spill::check_cancelled;
use crate::operators::hash_join::spill::partition_batch_by_exprs_observed;
use crate::operators::hash_join::spill::partition_scratch;
#[cfg(feature = "test-utils")]
use crate::operators::subquery_join::BuildDomainFacts;
use crate::primitives::radix_scatter::SkewDetector;
use crate::primitives::radix_scatter::SkewReport;
use crate::primitives::radix_scatter::choose_level1_fanout;
use crate::spill_arbiter::CheckCancelled;
use crate::spill_arbiter::SpillWork;

/// Coalesce the radix slices of one partition into frames of about this many rows.
const STAGE_ROWS: usize = 2048;
/// Upper bound on the rows staged for one partition, in bytes.
const STAGE_BYTES: usize = 512 << 10;
/// Compact coalescing targets used under tight pool headroom (`available < limit / 4`) so
/// radix slices still merge into multi-kilobyte frames instead of flooding tiny 64-row frames.
const COMPACT_STAGE_ROWS: usize = 512;
const COMPACT_STAGE_BYTES: usize = 64 << 10;
/// Minimum bounded pool size (`16 MiB`) before compact staging activates below `limit / 4`
/// headroom; smaller pools (`1–8 MiB`) strictly preserve `limit / 4` for concurrent scan morsels
/// since `StagedSpillPartition` is not arbiter-evictable.
const COMPACT_STAGING_MIN_POOL_BYTES: usize = 16 << 20;
const COMPACT_HEADROOM_MIN_BYTES: usize = 2 << 20;
const COMPACT_HEADROOM_MAX_BYTES: usize = 4 << 20;
/// Minimum vectorized slice width attempted before backing off on genuine `MemoryLimitExceeded`.
const MIN_VECTORIZED_SLICE_ROWS: usize = 256;
/// Preferred prepaid slice width (~18 KiB for 64 partitions) reserved when pool capacity permits.
const PREFERRED_SLICE_ROWS: usize = 1024;
/// Minimum bounded pool size (`4 MiB`) before pre-reserving `PREFERRED_SLICE_ROWS` scratch.
const PREFERRED_SLICE_MIN_POOL_BYTES: usize = 4 << 20;

/// Detached staged slices ready to be concatenated and written outside the partition staging lock,
/// carrying their memory reservation so pool accounting stays exact until the write completes.
pub(crate) struct DetachedSpillFlush {
    staged: Vec<RowVector>,
    reservation: MemoryReservation,
}

impl DetachedSpillFlush {
    pub(crate) fn into_frame(
        mut self,
    ) -> exn::Result<Option<(RowVector, MemoryReservation)>, ExecError> {
        let frame = match self.staged.len() {
            0 => None,
            1 => self.staged.pop(),
            _ => Some(
                RowVector::concat(Arc::clone(&self.staged[0].schema), &self.staged)
                    .map_err(ExecError::from_vector)?,
            ),
        };
        drop(self.staged);
        Ok(frame.map(|frame| (frame, self.reservation)))
    }
}

/// One radix partition's spill file and the slices not yet written to it.
///
/// A 64-way split leaves about 64 rows of a 4,096-row batch in each partition,
/// and a recursive split leaves about one. Writing each slice as its own frame
/// multiplies frame headers and index entries, so slices accumulate until they
/// fill a frame. A pool charges the staged rows, and the partitions of one writer
/// set stage at most an eighth of its limit (stepping down to compact 64 KiB
/// staging under tight headroom). A refused charge writes at once.
pub struct StagedSpillPartition {
    pub(crate) writer: Option<Box<dyn SpillFileWriter>>,
    staged: Vec<RowVector>,
    staged_rows: usize,
    staged_bytes: usize,
    byte_target: usize,
    compact_byte_target: usize,
    rows: usize,
    label: &'static str,
    reservation: MemoryReservation,
}

/// Writes one coalesced frame, opening the partition's file on first use.
pub(crate) type WriteFrame<'a> =
    dyn FnMut(&mut Option<Box<dyn SpillFileWriter>>, &RowVector) -> exn::Result<(), ExecError> + 'a;

impl StagedSpillPartition {
    pub fn new(pool: Option<Arc<MemoryPool>>, parts: usize, label: &'static str) -> Self {
        let parts = parts.max(1);
        let byte_target = pool.as_deref().map_or(STAGE_BYTES, |pool| {
            (pool.limit_bytes() / parts / 8).min(STAGE_BYTES)
        });
        let compact_byte_target = pool.as_deref().map_or(COMPACT_STAGE_BYTES, |pool| {
            (pool.limit_bytes() / parts / 32)
                .min(COMPACT_STAGE_BYTES)
                .min(byte_target)
        });
        Self {
            writer: None,
            staged: Vec::new(),
            staged_rows: 0,
            staged_bytes: 0,
            byte_target,
            compact_byte_target,
            rows: 0,
            label,
            reservation: MemoryReservation::new(pool, label),
        }
    }

    /// Rows routed to this partition, staged or written.
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// Stages `rows` and detaches the accumulated slices when a flush is needed so callers
    /// can perform `RowVector::concat`, `SpillWorkspace` permit acquisition, and frame I/O
    /// without holding the partition staging mutex.
    pub(crate) fn stage_or_take(
        &mut self,
        rows: RowVector,
        direct: bool,
    ) -> exn::Result<Option<DetachedSpillFlush>, ExecError> {
        let bytes = rows.approx_memory_bytes();
        let target = (!direct).then(|| self.staging_target(bytes)).flatten();
        let charged = match target {
            Some(_) => match self.reservation.try_grow(bytes) {
                Ok(()) => true,
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded => false,
                Err(err) => return Err(err),
            },
            None => false,
        };
        self.rows += rows.num_rows;
        self.staged_rows += rows.num_rows;
        self.staged.push(rows);
        if charged && let Some((row_cap, byte_cap)) = target {
            self.staged_bytes += bytes;
            if self.staged_rows < row_cap && self.staged_bytes < byte_cap {
                return Ok(None);
            }
        }
        Ok(self.take_detached())
    }

    /// Detaches any currently staged slices together with their memory reservation.
    pub(crate) fn take_detached(&mut self) -> Option<DetachedSpillFlush> {
        if self.staged.is_empty() {
            return None;
        }
        let staged = std::mem::take(&mut self.staged);
        self.staged_rows = 0;
        self.staged_bytes = 0;
        let pool = self.reservation.pool().cloned();
        let reservation = std::mem::replace(
            &mut self.reservation,
            MemoryReservation::new(pool, self.label),
        );
        Some(DetachedSpillFlush {
            staged,
            reservation,
        })
    }

    /// Stages `rows`. A full frame, a refused charge or `direct` writes them
    /// together with the rows staged before them, preserving their order.
    pub fn push(
        &mut self,
        rows: RowVector,
        direct: bool,
        write: &mut WriteFrame<'_>,
    ) -> exn::Result<(), ExecError> {
        if let Some(flush) = self.stage_or_take(rows, direct)?
            && let Some((frame, _reservation)) = flush.into_frame()?
        {
            write(&mut self.writer, &frame)?;
        }
        Ok(())
    }

    /// Staging is opportunistic: it borrows up to `limit / 8` across all partitions
    /// while leaving a quarter of the query pool free, and on large pools (`>= 16 MiB`)
    /// falls back to compact per-partition staging (`<= 64 KiB`, `512` rows) while at
    /// least `(limit / 16).clamp(2 MiB, 4 MiB)` remains free so tight-memory spills still
    /// coalesce tiny 64-row slices without starving concurrent scan morsels.
    fn staging_target(&self, bytes: usize) -> Option<(usize, usize)> {
        let Some(pool) = self.reservation.pool().filter(|p| p.is_bounded()) else {
            return Some((STAGE_ROWS, self.byte_target));
        };
        let remaining = pool.available_bytes().saturating_sub(bytes);
        let limit = pool.limit_bytes();
        if remaining >= limit / 4 {
            Some((STAGE_ROWS, self.byte_target))
        } else if limit >= COMPACT_STAGING_MIN_POOL_BYTES {
            let compact_floor =
                (limit / 16).clamp(COMPACT_HEADROOM_MIN_BYTES, COMPACT_HEADROOM_MAX_BYTES);
            if remaining >= compact_floor && self.compact_byte_target > 0 {
                Some((COMPACT_STAGE_ROWS, self.compact_byte_target))
            } else {
                None
            }
        } else {
            None
        }
    }

    /// Writes the staged rows as one frame and releases their charge.
    pub fn flush(&mut self, write: &mut WriteFrame<'_>) -> exn::Result<(), ExecError> {
        if let Some(flush) = self.take_detached()
            && let Some((frame, _reservation)) = flush.into_frame()?
        {
            write(&mut self.writer, &frame)?;
        }
        Ok(())
    }
}

/// A sealed partition and the number of rows written to it.
type CountedPartition = (Option<Box<dyn SpillFileReader>>, usize);

/// Thread-safe radix spill writer set for one side (build or probe) of a Grace join.
pub struct GracePartitionWriters {
    tag_prefix: &'static str,
    pub key_exprs: JoinKeys,
    pub compiled: std::sync::OnceLock<KeyPrograms>,
    pub pool: Option<Arc<MemoryPool>>,
    spill_runtime: Arc<dyn SpillRuntime>,
    metrics: Arc<OperatorMetrics>,
    pub writers: Vec<Mutex<StagedSpillPartition>>,
    io_locks: Vec<Mutex<Option<Box<dyn SpillFileWriter>>>>,
    pub seed: u64,
    pub computed_retry_gate: RwLock<()>,
    pub publishing_scratch: RwLock<()>,
    pub first_partition: AtomicUsize,
    drivers: usize,
    filter: Option<Arc<SpillKeyRange>>,
    total_rows: AtomicUsize,
    saw_null_last_key: AtomicBool,
    skew: Mutex<SkewDetector>,
}

impl GracePartitionWriters {
    pub fn new(
        tag_prefix: &'static str,
        key_exprs: impl Into<JoinKeys>,
        spill_runtime: Arc<dyn SpillRuntime>,
        metrics: Arc<OperatorMetrics>,
        seed: u64,
        parts: usize,
    ) -> Self {
        Self {
            tag_prefix,
            key_exprs: key_exprs.into(),
            compiled: Default::default(),
            pool: None,
            spill_runtime,
            metrics,
            writers: Self::partitions(None, parts),
            io_locks: (0..parts).map(|_| Mutex::new(None)).collect(),
            seed,
            computed_retry_gate: RwLock::new(()),
            publishing_scratch: RwLock::new(()),
            first_partition: AtomicUsize::new(0),
            drivers: 1,
            filter: None,
            total_rows: AtomicUsize::new(0),
            saw_null_last_key: AtomicBool::new(false),
            skew: Mutex::new(SkewDetector::new()),
        }
    }

    /// Total active rows routed through this writer set across all partitions.
    #[cfg(feature = "test-utils")]
    pub fn observed_rows(&self) -> usize {
        self.total_rows.load(Ordering::Acquire)
    }

    /// Whether any active row routed through this writer set had a `NULL` last key column.
    #[cfg(feature = "test-utils")]
    pub fn observed_null_key(&self) -> bool {
        self.saw_null_last_key.load(Ordering::Acquire)
    }

    /// Global empty/NULL membership facts for spilled uncorrelated `LeftMarkIn` builds.
    #[cfg(feature = "test-utils")]
    pub fn subquery_facts(&self) -> BuildDomainFacts {
        BuildDomainFacts::from_counts(self.observed_rows() == 0, self.observed_null_key())
    }

    /// Snapshot of deterministic `Chao1` / `max_key_freq` skew statistics across written rows.
    pub fn skew_report(&self) -> SkewReport {
        self.skew.lock().report()
    }

    fn partitions(pool: Option<Arc<MemoryPool>>, parts: usize) -> Vec<Mutex<StagedSpillPartition>> {
        (0..parts)
            .map(|_| {
                Mutex::new(StagedSpillPartition::new(
                    pool.clone(),
                    parts,
                    "GraceSpillStaging",
                ))
            })
            .collect()
    }

    /// Charges rows staged for coalescing to `pool`. Call before the first write.
    pub fn with_memory_pool(mut self, pool: Option<Arc<MemoryPool>>) -> Self {
        self.pool = pool.clone();
        self.writers = Self::partitions(pool, self.writers.len());
        self
    }

    pub fn with_drivers(mut self, drivers: usize) -> Self {
        self.drivers = drivers.max(1);
        self
    }

    pub fn min_slice_scratch(&self) -> usize {
        partition_scratch(1, self.writers.len()).saturating_add(size_of::<u32>())
    }

    /// Vectorized slice scratch covering `PREFERRED_SLICE_ROWS` (about 18 KiB for 64 partitions),
    /// preventing full-pool spill transitions from collapsing to `len = 1` row per slice.
    pub fn preferred_slice_scratch(&self) -> usize {
        partition_scratch(PREFERRED_SLICE_ROWS, self.writers.len())
            .saturating_add(PREFERRED_SLICE_ROWS.saturating_mul(size_of::<u32>()))
    }

    pub(crate) fn initial_slice_scratch(&self, pool: &MemoryPool) -> usize {
        if pool.is_bounded() && pool.limit_bytes() >= PREFERRED_SLICE_MIN_POOL_BYTES {
            self.preferred_slice_scratch()
        } else {
            self.min_slice_scratch()
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn write_batch(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.write_batch_checking(batch, &|| check_cancelled(None, None))
    }

    pub fn write_batch_checking(
        &self,
        batch: RowVector,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let mut scratch = MemoryReservation::new(self.pool.clone(), "Grace partition scratch");
        self.write_batch_with_budget(batch, check, &mut scratch)
    }

    fn write_frame(
        &self,
        slot: &mut Option<Box<dyn SpillFileWriter>>,
        part: usize,
        frame: &RowVector,
        work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        let before = work
            .as_ref()
            .and(slot.as_ref())
            .map_or(0, |w| w.retained_bytes());
        if slot.is_none() {
            let tag = format!("{}_d{}_p{}", self.tag_prefix, self.seed, part);
            let w = self
                .spill_runtime
                .create_spill_file(&tag)
                .map_err(ExecError::from_io)?;
            self.metrics.add_spill_files(1);
            *slot = Some(w);
        }
        let writer = slot.as_mut().expect("spill writer initialized");
        let written = writer
            .write_streaming_batch(frame)
            .map_err(ExecError::from_io)?;
        self.metrics.add_spilled_bytes(written);
        if let Some(work) = work {
            work.record(written, before, writer.retained_bytes())?;
        }
        Ok(())
    }

    pub fn keys(&self, batch: &RowVector) -> &KeyPrograms {
        self.compiled.get_or_init(|| {
            KeyPrograms::new(&self.key_exprs, &batch.schema).with_pool(self.pool.as_ref())
        })
    }

    pub(crate) fn computed_keys(&self) -> bool {
        self.key_exprs
            .iter()
            .any(|e| !matches!(e, Expr::Column { .. }))
    }

    // Validate in key order before switching to slice-major hashing. A key
    // with competing errors of its own must stay whole.
    pub fn validate_key(
        &self,
        batch: &RowVector,
        i: usize,
        key: &Expr,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let pool = self.pool.as_ref();
        let ops = crate::operators::sort::count_fallible_ops(key, &batch.schema);
        if ops == 0 {
            return Ok(());
        }
        let mut start = 0;
        let mut len = batch.num_rows;
        while start < batch.num_rows {
            check()?;
            len = len.min(batch.num_rows - start);
            let (slice, _charge) =
                match crate::operators::sort::spill_slice(batch, start, len, pool) {
                    Err(err) if len > 1 && err.code == ErrorCode::MemoryLimitExceeded => {
                        len = len.div_ceil(2);
                        continue;
                    }
                    other => other?,
                };
            let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
            match self.keys(batch).eval_one(i, key, &slice) {
                Err(err) if ops == 1 && len > 1 && err.code == ErrorCode::MemoryLimitExceeded => {
                    len = len.div_ceil(2);
                }
                Err(err) => return Err(err),
                Ok(_) => start += len,
            }
        }
        Ok(())
    }

    // Check earlier keys across every buffered batch before switching to
    // batch-major (possibly parallel) partitioning.
    pub(crate) fn validate_batches<'a>(
        &self,
        batches: impl Iterator<Item = &'a RowVector> + Clone,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        // Even an infallible last key may need matcher admission. Only
        // the final key itself can wait for ordinary partition evaluation.
        let Some((_, prefix)) = self.key_exprs.split_last() else {
            return Ok(());
        };
        for (i, key) in prefix.iter().enumerate() {
            if matches!(key, Expr::Column { .. }) {
                continue;
            }
            for batch in batches.clone() {
                self.validate_key(batch, i, key, check)?;
            }
        }
        Ok(())
    }

    pub fn write_batch_with_budget(
        &self,
        batch: RowVector,
        check: CheckCancelled<'_>,
        scratch: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.write_partitions(batch, None, check, scratch, None)
    }

    /// A forced spill (`work`) must return memory, so it writes its slices at once.
    pub fn write_partitions(
        &self,
        batch: RowVector,
        mut work: Option<&mut SpillWork>,
        check: CheckCancelled<'_>,
        scratch: &mut MemoryReservation,
        mut wait_for_drain: Option<CheckCancelled<'_>>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        if batch.num_rows == 0 {
            return Ok(());
        }
        let t0 = Instant::now();
        let pool = self.pool.as_ref().filter(|p| p.is_bounded());
        let keys = self.keys(&batch);
        let parts = self.writers.len();
        let base = scratch.bytes();
        let broadcast = batch
            .columns
            .iter()
            .any(|col| matches!(col, Vector::Constant(_)) && col.data_type().is_variable_width());
        let mut start = 0;
        let mut step = batch.num_rows;
        let mut validated = false;
        let computed = pool.is_some() && self.computed_keys();
        let mut retry = false;
        while start < batch.num_rows {
            check()?;
            let mut len = if retry {
                1
            } else {
                step.min(batch.num_rows - start)
            };
            if let Some(pool) = pool {
                // Leave room for sibling writers and the next scan morsel, while crediting
                // the caller's already-reserved `base` permit and enforcing a non-retry
                // vectorized row floor so transient zero-headroom pressure never collapses
                // straight into `len = 1` per-row slicing.
                let budget = (pool.available_bytes() / self.drivers.saturating_add(2))
                    .saturating_add(base)
                    .max(self.min_slice_scratch());
                let per_row = size_of::<u64>() + size_of::<u32>() * (1 + usize::from(broadcast));
                let rows = budget.saturating_sub(partition_scratch(0, parts)) / per_row;
                let floor = if retry || pool.limit_bytes() < PREFERRED_SLICE_MIN_POOL_BYTES {
                    1
                } else {
                    MIN_VECTORIZED_SLICE_ROWS
                };
                len = len.min(rows.max(floor));
            }
            let mut attempt = || -> exn::Result<_, ExecError> {
                if len < batch.num_rows && !validated {
                    if self
                        .key_exprs
                        .iter()
                        .map(|key| crate::operators::sort::count_fallible_ops(key, &batch.schema))
                        .sum::<usize>()
                        > 1
                    {
                        for (i, key) in self.key_exprs.iter().enumerate() {
                            self.validate_key(&batch, i, key, check)?;
                        }
                    }
                    validated = true;
                }
                let slice = crate::operators::sort::spill_slice_with_budget(
                    &batch,
                    start,
                    len,
                    scratch,
                    partition_scratch(len, parts),
                )?;
                let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
                let mut local_skew = SkewDetector::new();
                let (buckets, saw_null_last) = partition_batch_by_exprs_observed(
                    &slice,
                    (keys, &self.key_exprs),
                    self.seed,
                    self.filter.as_deref(),
                    parts,
                    Some(&mut local_skew),
                )?;
                if saw_null_last {
                    self.saw_null_last_key.store(true, Ordering::Release);
                }
                if local_skew.total_rows() > 0 {
                    self.skew.lock().merge_from(&local_skew);
                }
                Ok((slice, buckets))
            };
            // Lock order is retry gate -> publication. Register a successful
            // slice before releasing the gate. Publishers never reacquire it,
            // and neither writer callbacks nor drain waits run under it.
            let result = {
                let _exclusive = retry.then(|| self.computed_retry_gate.write());
                let _shared = (computed && !retry).then(|| self.computed_retry_gate.read());
                if retry {
                    // No new publisher can enter while this attempt is exclusive.
                    drop(self.publishing_scratch.write());
                    check()?;
                }
                match attempt() {
                    Ok((slice, buckets)) => {
                        // Only bucket storage and any shared broadcast indices
                        // survive partitioning. Preserve the worker's permit.
                        let retired = len * size_of::<u64>() + parts * size_of::<usize>();
                        scratch.shrink(retired.min(scratch.bytes() - base));
                        Ok((
                            slice,
                            buckets,
                            computed.then(|| self.publishing_scratch.read()),
                        ))
                    }
                    Err(err) => {
                        scratch.shrink(scratch.bytes() - base);
                        Err(err)
                    }
                }
            };
            // Only the unpublished slice may retry. A writer error can
            // follow partial publication and must remain terminal.
            match result {
                Ok((slice, buckets, publication)) => {
                    let slice_rows = slice.num_rows;
                    let written = self.write_buckets(slice, buckets, work.as_deref_mut());
                    scratch.shrink(scratch.bytes() - base);
                    drop(publication);
                    written?;
                    self.total_rows.fetch_add(slice_rows, Ordering::Release);
                    retry = false;
                    start += len;
                    if step < batch.num_rows {
                        step = step.saturating_mul(2).min(batch.num_rows);
                    }
                }
                Err(e) if pool.is_some() && e.code == ErrorCode::MemoryLimitExceeded => {
                    if len > 1 {
                        step = len.div_ceil(2);
                    } else if let Some(wait) = wait_for_drain.take() {
                        wait()?;
                    } else if computed && !retry {
                        retry = true;
                    } else {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        }
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(())
    }

    fn write_buckets(
        &self,
        batch: RowVector,
        buckets: Vec<Vec<u32>>,
        mut work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        // Drivers enter the partition writers at different points to avoid a convoy on shard 0.
        let first = self.first_partition.fetch_add(1, Ordering::Relaxed) % buckets.len();
        let direct = work.is_some();
        for (part, rows) in buckets
            .iter()
            .enumerate()
            .skip(first)
            .chain(buckets.iter().enumerate().take(first))
        {
            if rows.is_empty() {
                continue;
            }
            let sub = if rows.len() == batch.num_rows {
                batch.clone()
            } else {
                batch.take(rows)
            };
            let detached = self.writers[part].lock().stage_or_take(sub, direct)?;
            if let Some(flush) = detached
                && let Some((frame, _reservation)) = flush.into_frame()?
            {
                let mut io = self.io_locks[part].lock();
                self.write_frame(&mut io, part, &frame, work.as_deref_mut())?;
            }
        }
        Ok(())
    }

    pub fn finish(self) -> exn::Result<Vec<Option<Box<dyn SpillFileReader>>>, ExecError> {
        Ok(self
            .finish_counted()?
            .into_iter()
            .map(|(reader, _)| reader)
            .collect())
    }

    /// Writes the staged rows and seals every partition, also returning its row count.
    pub fn finish_counted(mut self) -> exn::Result<Vec<CountedPartition>, ExecError> {
        let slots = std::mem::take(&mut self.writers);
        let io_slots = std::mem::take(&mut self.io_locks);
        let mut readers = Vec::with_capacity(slots.len());
        for (part, (slot, io_slot)) in slots.into_iter().zip(io_slots).enumerate() {
            let mut slot = slot.into_inner();
            let mut writer = io_slot.into_inner();
            if let Some(flush) = slot.take_detached()
                && let Some((frame, _reservation)) = flush.into_frame()?
            {
                self.write_frame(&mut writer, part, &frame, None)?;
            }
            let reader = writer
                .take()
                .map(|writer| writer.finish().map_err(ExecError::from_io))
                .transpose()?;
            readers.push((reader, slot.rows()));
        }
        Ok(readers)
    }
}

enum CollectorState {
    InMemory {
        batches: Vec<RowVector>,
        seen_allocs: goose_ir::hash::TableSet<usize>,
        reservation: MemoryReservation,
        scratch: MemoryReservation,
    },
    Spilled,
    Failed(ExecError),
}

impl CollectorState {
    fn check_live(&self) -> exn::Result<(), ExecError> {
        match self {
            Self::Failed(error) => Err(exn::Exn::new(error.clone())),
            _ => Ok(()),
        }
    }
}

/// Outcome of collecting the build side through [`GraceBuildCollector`].
pub enum GraceBuildOutcome {
    InMemory {
        batches: Vec<RowVector>,
        writers: Box<GracePartitionWriters>,
        reservation: MemoryReservation,
        scratch: MemoryReservation,
    },
    Spilled(Vec<Option<Box<dyn SpillFileReader>>>),
}

/// Streaming build-side collector that stays in RAM when within `MemoryPool` and transitions
/// smoothly into 16-way radix spill files the moment the build side exceeds memory.
pub struct GraceBuildCollector {
    spilled: AtomicBool,
    state: Mutex<CollectorState>,
    // Arbitration must observe the old charge released; new input may write concurrently.
    drain: Mutex<()>,
    pub writers: GracePartitionWriters,
}

impl crate::spill_arbiter::SpillConsumer for GraceBuildCollector {
    fn reclaimable_bytes(&self) -> usize {
        let _drain = self.drain.lock();
        match &*self.state.lock() {
            CollectorState::InMemory {
                batches,
                reservation,
                ..
            } => reservation.releasable_batch_bytes(batches),
            CollectorState::Spilled | CollectorState::Failed(_) => 0,
        }
    }
    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let check = work.cancellation();
        self.spill_buffered(Some(work), None, check)
    }
}

impl GraceBuildCollector {
    pub fn new(
        build_keys: impl Into<JoinKeys>,
        spill_runtime: Arc<dyn SpillRuntime>,
        metrics: Arc<OperatorMetrics>,
        memory_pool: Option<Arc<MemoryPool>>,
        volume: usize,
        drivers: usize,
    ) -> Self {
        let parts = choose_level1_fanout(volume, memory_pool.as_deref(), drivers);
        Self {
            spilled: AtomicBool::new(false),
            drain: Mutex::new(()),
            state: Mutex::new(CollectorState::InMemory {
                batches: Vec::new(),
                seen_allocs: goose_ir::hash::TableSet::default(),
                reservation: MemoryReservation::new(memory_pool.clone(), "HashJoinBuildCollect"),
                scratch: MemoryReservation::new(memory_pool.clone(), "Grace partition scratch"),
            }),
            writers: GracePartitionWriters::new(
                "grace_build",
                build_keys,
                spill_runtime,
                metrics,
                0,
                parts,
            )
            .with_memory_pool(memory_pool)
            .with_drivers(drivers),
        }
    }

    /// Global empty/NULL membership facts observed across spilled build rows.
    #[cfg(feature = "test-utils")]
    pub fn subquery_facts(&self) -> BuildDomainFacts {
        self.writers.subquery_facts()
    }

    /// Snapshot of deterministic `Chao1` / `max_key_freq` skew statistics on spilled rows.
    #[cfg(feature = "test-utils")]
    pub fn skew_report(&self) -> SkewReport {
        self.writers.skew_report()
    }

    pub(crate) fn with_spill_filter(mut self, filter: Option<Arc<SpillKeyRange>>) -> Self {
        self.writers.filter = filter;
        self
    }

    pub fn write_spilled_batch(
        &self,
        batch: RowVector,
        work: Option<&mut SpillWork>,
        check: CheckCancelled<'_>,
        drain_scratch: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.state.lock().check_live()?;
        let wait = || {
            drop(self.drain.lock());
            self.state.lock().check_live()
        };
        let concurrent = drain_scratch.is_none() && self.drain.is_locked();
        let mut local =
            MemoryReservation::new(self.writers.pool.clone(), "Grace partition scratch");
        let result = self.writers.write_partitions(
            batch,
            work,
            check,
            drain_scratch.unwrap_or(&mut local),
            concurrent.then_some(&wait as CheckCancelled<'_>),
        );
        let mut state = self.state.lock();
        state.check_live()?;
        if let Err(error) = result {
            *state = CollectorState::Failed((*error).clone());
            return Err(error);
        }
        Ok(())
    }

    #[cfg(feature = "test-utils")]
    pub fn ingest_batch(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.ingest_batch_checking(batch, 0, &|| check_cancelled(None, None))
    }

    pub fn ingest_batch_checking(
        &self,
        batch: RowVector,
        input_overhead: usize,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        if batch.num_rows == 0 {
            return self.state.lock().check_live();
        }
        if self.spilled.load(Ordering::Acquire) {
            return self.write_spilled_batch(batch, None, check, None);
        }
        // The first spill must not compile a matcher against an already full pool.
        if self.writers.computed_keys() {
            self.writers.keys(&batch).prepare(&self.writers.key_exprs)?;
        }
        // Visiting nested dictionary buffers can be expensive. Collect their unique sizes
        // outside the lock; only publication and deduplication across batches must serialize.
        let mut allocations = Vec::new();
        batch.visit_allocations(|id, bytes| allocations.push((id, bytes)));
        allocations.sort_unstable_by_key(|entry| entry.0);
        allocations.dedup_by_key(|entry| entry.0);
        let mut guard = self.state.lock();
        match &mut *guard {
            CollectorState::Failed(error) => return Err(exn::Exn::new(error.clone())),
            CollectorState::Spilled => {
                drop(guard);
                return self.write_spilled_batch(batch, None, check, None);
            }
            CollectorState::InMemory {
                batches,
                seen_allocs,
                reservation,
                scratch,
            } => {
                let mut bytes = std::mem::size_of::<RowVector>().saturating_add(
                    batch
                        .columns
                        .capacity()
                        .saturating_mul(std::mem::size_of::<Vector>()),
                );
                allocations.retain(|(id, _)| !seen_allocs.contains(id));
                for (_, size) in &allocations {
                    bytes = bytes.saturating_add(*size);
                }
                // Leave room for a Boolean matcher result and DAG bookkeeping.
                let headroom = if self.writers.computed_keys() {
                    batch
                        .num_rows
                        .div_ceil(8)
                        .saturating_mul(2)
                        .saturating_add(4096)
                } else {
                    0
                };
                // The scan may need more than its prepaid decoder slot. Allow
                // sibling drivers the same excess while retaining this batch.
                let headroom = headroom.saturating_add(
                    input_overhead
                        .saturating_add(self.writers.min_slice_scratch())
                        .saturating_mul(self.writers.drivers),
                );
                let min_keep =
                    if batches.is_empty() && reservation.pool().is_some_and(|p| p.is_bounded()) {
                        self.writers.min_slice_scratch()
                    } else {
                        0
                    };
                let preferred_keep = if min_keep > 0 {
                    reservation
                        .pool()
                        .map_or(min_keep, |p| self.writers.initial_slice_scratch(p))
                } else {
                    0
                };
                let grown = match reservation.try_grow(
                    bytes
                        .saturating_add(headroom)
                        .saturating_add(preferred_keep),
                ) {
                    Ok(()) => Ok(preferred_keep),
                    Err(err)
                        if preferred_keep > min_keep
                            && err.code == ErrorCode::MemoryLimitExceeded =>
                    {
                        reservation
                            .try_grow(bytes.saturating_add(headroom).saturating_add(min_keep))
                            .map(|()| min_keep)
                    }
                    Err(err) => Err(err),
                };
                match grown {
                    Ok(keep) => {
                        scratch.take_charge(reservation, keep)?;
                        reservation.shrink(headroom);
                        seen_allocs.extend(allocations.into_iter().map(|(id, _)| id));
                        batches.push(batch);
                        return Ok(());
                    }
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {}
                    Err(err) => return Err(err),
                }
            }
        }
        drop(guard);
        self.spill_buffered(None, Some(&batch), check)?;
        self.write_spilled_batch(batch, None, check, None)
    }

    /// Move the retained build input to its existing partition writers. Wait for any
    /// concurrent transition to finish releasing its input reservations.
    pub fn spill_buffered(
        &self,
        mut work: Option<&mut SpillWork>,
        pending: Option<&RowVector>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<usize, ExecError> {
        let _drain = self.drain.lock();
        let mut guard = self.state.lock();
        guard.check_live()?;
        let CollectorState::InMemory {
            batches,
            mut reservation,
            mut seen_allocs,
            mut scratch,
        } = std::mem::replace(&mut *guard, CollectorState::Spilled)
        else {
            return Ok(0);
        };
        // Don't publish the transition until validation finishes. Otherwise
        // a concurrent writer could compile a later matcher first.
        if let Err(err) = self
            .writers
            .validate_batches(batches.iter().chain(pending), check)
        {
            *guard = CollectorState::Failed((*err).clone());
            return Err(err);
        }
        self.spilled.store(true, Ordering::Release);
        drop(guard);
        let freed = reservation
            .releasable_charge()
            .saturating_add(scratch.bytes());
        // Assign each shared slab to its last consumer without reordering rows.
        let mut release = vec![0usize; batches.len()];
        for (batch, bytes) in batches.iter().zip(&mut release).rev() {
            *bytes = size_of::<RowVector>() + batch.columns.capacity() * size_of::<Vector>();
            batch.visit_allocations(|id, size| {
                if seen_allocs.remove(&id) {
                    *bytes = bytes.saturating_add(size);
                }
            });
        }
        for (batch, bytes) in batches.into_iter().zip(release) {
            self.write_spilled_batch(batch, work.as_deref_mut(), check, Some(&mut scratch))?;
            reservation.shrink(bytes);
        }
        drop(reservation);
        Ok(freed)
    }

    pub fn into_outcome(self) -> exn::Result<GraceBuildOutcome, ExecError> {
        match self.state.into_inner() {
            CollectorState::Failed(error) => Err(exn::Exn::new(error)),
            CollectorState::InMemory {
                batches,
                reservation,
                scratch,
                ..
            } => Ok(GraceBuildOutcome::InMemory {
                batches,
                writers: Box::new(self.writers),
                reservation,
                scratch,
            }),
            CollectorState::Spilled => Ok(GraceBuildOutcome::Spilled(self.writers.finish()?)),
        }
    }
}
