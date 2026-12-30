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

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::ColumnBuilder;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::metrics::OperatorMetrics;
use crate::operators::ordering::comparator;
pub(crate) use crate::operators::ordering::compare_flat_rows;
use crate::operators::sort::SortPrograms;
#[cfg(feature = "test-utils")]
pub use crate::operators::sort::kway_merge::MergeCursor;
pub use crate::operators::sort::kway_merge::MergeGroupSpec;
pub use crate::operators::sort::kway_merge::finish_kway_merge;
pub use crate::operators::sort::kway_merge::merge_run_group_into_sink;
use crate::operators::sort::sort_batches_parallel_with_reservation;
use crate::spill_arbiter::SpillConsumer;
use crate::spill_arbiter::SpillWork;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub(crate) const FRAME_BYTES: usize = 2 << 20;

pub const MAX_SORT_MERGE_FAN_IN: usize = 128;

pub(crate) fn max_sort_merge_fan_in(host: &goose_ir::GlobalContext) -> usize {
    host.open_file_limit()
        .map_or(MAX_SORT_MERGE_FAN_IN, |limit| {
            (limit / 8).clamp(16, MAX_SORT_MERGE_FAN_IN)
        })
}

pub(crate) fn sort_overhead_bytes(num_rows: usize, num_sort_exprs: usize) -> usize {
    num_rows.saturating_mul(num_sort_exprs.saturating_mul(8).saturating_add(8))
}

pub(crate) struct BatchRowBuilder {
    pub(crate) schema: Arc<Schema>,
    pub(crate) cols: Vec<ColumnBuilder>,
    pub(crate) len: usize,
}

impl BatchRowBuilder {
    pub fn allocated_bytes(&self) -> usize {
        self.cols.iter().map(ColumnBuilder::allocated_bytes).sum()
    }

    pub(crate) fn with_capacity(schema: Arc<Schema>, cap: usize) -> Self {
        let cols = schema
            .fields
            .iter()
            .map(|f| ColumnBuilder::with_capacity(&f.data_type, cap))
            .collect();
        Self {
            schema,
            cols,
            len: 0,
        }
    }

    #[inline]
    pub(crate) fn push_range(
        &mut self,
        flat_cols: &[FlatVector],
        start: usize,
        count: usize,
    ) -> exn::Result<(), ExecError> {
        for (builder, col) in self.cols.iter_mut().zip(flat_cols) {
            builder
                .append_rows(col, start..start + count)
                .map_err(ExecError::from_vector)?;
        }
        self.len += count;
        Ok(())
    }

    pub fn finish(self) -> exn::Result<RowVector, ExecError> {
        let vectors = self.cols.into_iter().map(|c| c.finish()).collect();
        RowVector::new_with_rows(self.schema, vectors, self.len).map_err(ExecError::from_vector)
    }
}

pub(crate) struct SortRunCursor {
    pub(crate) reader: Box<dyn SpillFileReader>,
    pub(crate) next_batch_idx: usize,
    pub(crate) flat_cols: Vec<FlatVector>,
    pub(crate) key_cols: Vec<FlatVector>,
    pub(crate) num_rows: usize,
    pub(crate) row_idx: usize,
    pub(crate) batch_bytes: usize,
}

pub(crate) fn try_resize_with_arbiter(
    charge: &mut MemoryReservation,
    target: usize,
    check_cancelled: impl Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let arbiter = charge.pool().map(|p| Arc::clone(&p.spill_arbiter));
    match arbiter {
        Some(arbiter) => arbiter.retry(|| charge.try_resize(target), check_cancelled),
        None => charge.try_resize(target),
    }
}

impl SortRunCursor {
    pub fn open(
        reader: Box<dyn SpillFileReader>,
        compiled: &SortPrograms,
        charge: &mut MemoryReservation,
        check_cancelled: impl Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Option<Self>, ExecError> {
        let mut cursor = Self {
            reader,
            next_batch_idx: 0,
            flat_cols: Vec::new(),
            key_cols: Vec::new(),
            num_rows: 0,
            row_idx: 0,
            batch_bytes: 0,
        };
        if cursor.load_next_batch(compiled, charge, check_cancelled)? {
            Ok(Some(cursor))
        } else {
            Ok(None)
        }
    }

    pub(crate) fn load_next_batch(
        &mut self,
        compiled: &SortPrograms,
        charge: &mut MemoryReservation,
        check_cancelled: impl Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<bool, ExecError> {
        while self.next_batch_idx < self.reader.num_batches() {
            check_cancelled()?;
            let batch_idx = self.next_batch_idx;
            let before = charge.bytes();
            // Pre-reserve the minimum working memory (decompressed slab + compressed scratch)
            // BEFORE allocating/reading from disk so pinned memory fails fast or triggers
            // sibling reclamation without overshooting the query memory pool.
            let pre_reserve = self
                .reader
                .read_working_bytes(batch_idx)
                .or_else(|| self.reader.decoded_batch_bytes(batch_idx))
                .unwrap_or(0);
            if pre_reserve > 0 {
                try_resize_with_arbiter(
                    charge,
                    before.saturating_add(pre_reserve),
                    &check_cancelled,
                )?;
            }
            let batch = match self
                .reader
                .read_batch(batch_idx)
                .map_err(ExecError::from_io)
            {
                Ok(batch) => batch,
                Err(err) => {
                    charge.shrink(charge.bytes().saturating_sub(before));
                    return Err(err);
                }
            };
            self.next_batch_idx += 1;
            let compact = batch.compact();
            if compact.num_rows == 0 {
                charge.shrink(charge.bytes().saturating_sub(before));
                continue;
            }
            self.num_rows = compact.num_rows;
            self.flat_cols = compact.columns.iter().map(|c| c.to_flat()).collect();
            let mut seen = goose_ir::hash::TableSet::default();
            self.batch_bytes = 0;
            for col in &self.flat_cols {
                col.visit_allocations(&mut |id, bytes| {
                    if seen.insert(id) {
                        self.batch_bytes += bytes;
                    }
                });
            }
            if let Err(err) = try_resize_with_arbiter(
                charge,
                before.saturating_add(self.batch_bytes),
                &check_cancelled,
            ) {
                self.flat_cols.clear();
                self.num_rows = 0;
                self.batch_bytes = 0;
                charge.shrink(charge.bytes().saturating_sub(before));
                return Err(err);
            }
            let live = charge.bytes();
            self.key_cols = match compiled.flat(&compact, 1, charge, live, seen) {
                Ok(keys) => keys,
                Err(err) => {
                    self.flat_cols.clear();
                    self.num_rows = 0;
                    self.batch_bytes = 0;
                    charge.shrink(charge.bytes().saturating_sub(before));
                    return Err(err);
                }
            };
            self.batch_bytes = charge.bytes().saturating_sub(before);
            self.row_idx = 0;
            return Ok(true);
        }
        self.flat_cols.clear();
        self.key_cols.clear();
        self.num_rows = 0;
        self.row_idx = 0;
        self.batch_bytes = 0;
        Ok(false)
    }
}

#[inline]
pub(crate) fn cmp_cursor_row(
    a: &SortRunCursor,
    row: usize,
    b: &SortRunCursor,
    sort_exprs: &[SortExpr],
) -> Ordering {
    for (i, se) in sort_exprs.iter().enumerate() {
        let ord = compare_flat_rows(&a.key_cols[i], row, &b.key_cols[i], b.row_idx, se);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

pub(crate) struct RunMinHeap {
    pub(crate) items: Vec<usize>,
}

impl RunMinHeap {
    pub(crate) fn with_capacity(cap: usize) -> Self {
        Self {
            items: Vec::with_capacity(cap),
        }
    }

    #[inline]
    fn cmp_slots(
        &self,
        a: usize,
        b: usize,
        cursors: &[Option<SortRunCursor>],
        sort_exprs: &[SortExpr],
    ) -> Ordering {
        let ra = self.items[a];
        let rb = self.items[b];
        cmp_cursor_row(
            cursors[ra].as_ref().unwrap(),
            cursors[ra].as_ref().unwrap().row_idx,
            cursors[rb].as_ref().unwrap(),
            sort_exprs,
        )
        .then_with(|| ra.cmp(&rb))
    }

    pub fn push(
        &mut self,
        run_idx: usize,
        cursors: &[Option<SortRunCursor>],
        sort_exprs: &[SortExpr],
    ) {
        self.items.push(run_idx);
        let mut idx = self.items.len() - 1;
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if self.cmp_slots(idx, parent, cursors, sort_exprs) == Ordering::Less {
                self.items.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    /// Rows from the winning run that precede the next run's smallest key.
    pub(crate) fn winning_range(
        &self,
        cursors: &[Option<SortRunCursor>],
        exprs: &[SortExpr],
        cap: usize,
    ) -> usize {
        let winner = self.items[0];
        let cursor = cursors[winner].as_ref().unwrap();
        let cap = cap.min(cursor.num_rows - cursor.row_idx);
        if cap <= 1 || self.items.len() == 1 {
            return cap;
        }
        let second = if self.items.len() > 2 && self.cmp_slots(2, 1, cursors, exprs).is_lt() {
            self.items[2]
        } else {
            self.items[1]
        };
        let runner = cursors[second].as_ref().unwrap();
        let precedes = |delta| {
            cmp_cursor_row(cursor, cursor.row_idx + delta, runner, exprs)
                .then_with(|| winner.cmp(&second))
                .is_le()
        };
        if !precedes(1) {
            return 1;
        }
        if precedes(cap - 1) {
            return cap;
        }
        let (mut lo, mut hi) = (2, cap - 1);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if precedes(mid) {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
        lo
    }

    /// Only the winning run advances. Its replacement key can only move down.
    pub(crate) fn repair_root(
        &mut self,
        cursors: &[Option<SortRunCursor>],
        sort_exprs: &[SortExpr],
    ) {
        let mut idx = 0;
        loop {
            let left = idx * 2 + 1;
            if left >= self.items.len() {
                break;
            }
            let right = left + 1;
            let smaller = if right < self.items.len()
                && self.cmp_slots(right, left, cursors, sort_exprs) == Ordering::Less
            {
                right
            } else {
                left
            };
            if self.cmp_slots(smaller, idx, cursors, sort_exprs) != Ordering::Less {
                break;
            }
            self.items.swap(idx, smaller);
            idx = smaller;
        }
    }
}

pub fn merge_layout(
    schema: &Schema,
    batch_size: usize,
    pool: Option<&Arc<MemoryPool>>,
) -> (usize, usize) {
    match pool.and_then(|p| p.host()) {
        Some(host) => merge_layout_for_host(schema, batch_size, pool, host),
        None => merge_layout_for_host(
            schema,
            batch_size,
            pool,
            &goose_ir::GlobalContext::current(),
        ),
    }
}

pub(crate) fn merge_layout_for_host(
    schema: &Schema,
    batch_size: usize,
    pool: Option<&Arc<MemoryPool>>,
    host: &goose_ir::GlobalContext,
) -> (usize, usize) {
    let bytes = pool.map_or(usize::MAX, |p| p.available_bytes());
    let width = schema
        .fields
        .iter()
        .map(|f| {
            f.data_type.nominal_byte_width()
                + if f.data_type.is_variable_width() {
                    128
                } else {
                    1
                }
        })
        .sum::<usize>()
        .max(1);
    let rows = batch_size.clamp(1, 2048).min((bytes / 12 / width).max(1));
    let cursor_bytes = rows
        .saturating_mul(width)
        .saturating_add(schema.len().saturating_mul(128))
        .max(1);
    let max_fan = if bytes < 16 << 20 {
        32.min(max_sort_merge_fan_in(host))
    } else {
        max_sort_merge_fan_in(host)
    };
    let fan_in = (bytes / cursor_bytes / 2).clamp(2, max_fan);
    (rows, fan_in)
}

/// Lifecycle state of deferred unsorted sort input when an upstream stage
/// leaves no headroom to sort slices immediately.
pub enum DeferState {
    Disabled,
    Armed,
    Active(Box<dyn SpillFileWriter>),
}

impl DeferState {
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Active(_))
    }

    fn can_defer(&self) -> bool {
        !matches!(self, Self::Disabled)
    }

    fn take_writer(&mut self) -> Option<Box<dyn SpillFileWriter>> {
        match std::mem::replace(self, Self::Disabled) {
            Self::Active(w) => Some(w),
            other => {
                *self = other;
                None
            }
        }
    }
}

/// Per-driver streaming sort accumulator that spills sorted LZ4 `GooseFrame` runs whenever
/// `MemoryReservation` hits `MemoryLimitExceeded` and `spill_runtime` is configured.
pub struct LocalSortState {
    pub compiled: Arc<SortPrograms>,
    schema: Arc<Schema>,
    spill_batch_size: usize,
    pub buffered: Vec<RowVector>,
    // Operator metrics are shared, but arbitration charges only this driver.
    written_bytes: u64,
    seen_allocs: goose_ir::hash::TableSet<usize>,
    pub spilled_runs: Vec<Box<dyn SpillFileReader>>,
    pub defer: DeferState,
    pub reservation: MemoryReservation,
    memory_pool: Option<Arc<MemoryPool>>,
    spill_runtime: Option<Arc<dyn SpillRuntime>>,
    /// The query's cancellation flag, checked between spilled slices of one input.
    cancelled: Option<Arc<AtomicBool>>,
    /// Terminal error left by a failed arbiter-triggered eviction after taking `buffered`.
    spill_error: Option<ExecError>,
    pub(crate) metrics: Arc<OperatorMetrics>,
}

impl SpillConsumer for Mutex<LocalSortState> {
    fn reclaimable_bytes(&self) -> usize {
        let state = self.lock();
        if state.spill_error.is_none() && !state.buffered.is_empty() {
            state.reservation.releasable_charge()
        } else {
            0
        }
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let mut state = self.lock();
        state.check_spill_error()?;
        if state.buffered.is_empty() {
            return Ok(0);
        }
        (work.cancellation())()?;
        let before = state.written_bytes;
        let released = state.reservation.releasable_charge();
        let cancelled = state.cancelled.clone();
        if let Err(err) = state.flush_buffered_to_disk_with(cancelled.as_deref(), None) {
            state.spill_error = Some((*err).clone());
            return Err(err);
        }
        work.record(state.written_bytes - before, 0, 0)?;
        Ok(released)
    }
}

impl LocalSortState {
    pub fn new(
        schema: Arc<Schema>,
        sort_exprs: Arc<Vec<SortExpr>>,
        batch_size: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        spill_runtime: Option<Arc<dyn SpillRuntime>>,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        Self::with_programs(
            schema,
            SortPrograms::new(sort_exprs),
            batch_size,
            memory_pool,
            spill_runtime,
            metrics,
        )
    }

    pub fn with_programs(
        schema: Arc<Schema>,
        compiled: Arc<SortPrograms>,
        batch_size: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        spill_runtime: Option<Arc<dyn SpillRuntime>>,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        let (spill_batch_size, _) = merge_layout(&schema, batch_size, memory_pool.as_ref());
        Self {
            schema,
            compiled,
            spill_batch_size,
            buffered: Vec::new(),
            written_bytes: 0,
            seen_allocs: goose_ir::hash::TableSet::default(),
            spilled_runs: Vec::new(),
            defer: DeferState::Armed,
            reservation: MemoryReservation::new(memory_pool.clone(), "SortExec"),
            memory_pool,
            spill_runtime,
            cancelled: None,
            spill_error: None,
            metrics,
        }
    }

    pub(crate) fn check_spill_error(&self) -> exn::Result<(), ExecError> {
        if let Some(err) = &self.spill_error {
            return Err(exn::Exn::new(err.clone()));
        }
        Ok(())
    }

    /// Stops spilling a large input between slices once `cancelled` is set.
    pub fn with_cancellation(mut self, cancelled: Option<Arc<AtomicBool>>) -> Self {
        self.cancelled = cancelled;
        self
    }

    pub fn flush_buffered_to_disk_with(
        &mut self,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        if self.buffered.is_empty() {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.buffered);
        self.seen_allocs.clear();
        let sorted = sort_batches_parallel_with_reservation(
            &batches,
            self.schema.clone(),
            &self.compiled,
            self.spill_batch_size,
            1,
            0..usize::MAX,
            &mut self.reservation,
        );
        match sorted {
            Ok(sorted) => {
                drop(batches);
                self.spill_ordered_batches(
                    sorted.into_iter().map(Ok),
                    cancelled,
                    parent_cancelled,
                )?;
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                // Keep the entire source charged: a late slice can retain an early
                // batch's backing slab even after its own rows have been written.
                let retained = estimate_batches_bytes(&batches);
                let competing = batches.len() > 1
                    && self
                        .compiled
                        .exprs
                        .iter()
                        .map(|s| crate::operators::sort::count_fallible_ops(&s.expr, &self.schema))
                        .sum::<usize>()
                        > 1;
                if competing {
                    // The merged evaluation ran key-major. Discard its workspace
                    // and check competing keys before publishing any single run.
                    self.reservation.try_resize(retained)?;
                    let referenced = crate::operators::sort::exprs_referenced_columns(
                        self.compiled.exprs.iter().map(|s| &s.expr),
                        &self.schema,
                    );
                    let mut validated = 0;
                    crate::operators::sort::validate_fallible_keys_in_order(
                        &self.compiled,
                        &batches,
                        &mut validated,
                        self.memory_pool.as_ref(),
                        &referenced,
                        cancelled.or(self.cancelled.as_deref()),
                        parent_cancelled,
                    )?;
                }
                for batch in &batches {
                    if self.defer.is_active() {
                        self.defer_input_with(
                            batch,
                            0,
                            competing,
                            None,
                            cancelled,
                            parent_cancelled,
                        )?;
                    } else {
                        self.spill_batch_slices_with(
                            batch,
                            retained,
                            competing,
                            cancelled,
                            parent_cancelled,
                        )?;
                    }
                }
            }
            Err(err) => return Err(err),
        }
        self.reservation.clear();
        Ok(())
    }

    /// An upstream build table can leave too little space for even one sorted
    /// row. Append the unsorted suffix to one replayable file until that stage
    /// releases its reservations. The final merge only sees sorted runs.
    fn defer_input_with(
        &mut self,
        batch: &RowVector,
        start_row: usize,
        already_safe: bool,
        validate_from: Option<usize>,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        if start_row >= batch.num_rows {
            return Ok(());
        }
        let fallible_ops: Vec<usize> = self
            .compiled
            .exprs
            .iter()
            .map(|s| crate::operators::sort::count_fallible_ops(&s.expr, &batch.schema))
            .collect();
        let mut allow_split = already_safe || fallible_ops.iter().sum::<usize>() <= 1;
        // Preserve error precedence across deferred batches: never validate a later batch ahead of
        // an earlier deferred batch whose keys have not been validated yet, and never restart
        // validation from key 0 when the caller already validated a prefix or exhausted budget.
        if !allow_split
            && start_row == 0
            && !self.defer.is_active()
            && let Some(mut start_key) = validate_from
        {
            let referenced = crate::operators::sort::exprs_referenced_columns(
                self.compiled.exprs.iter().map(|s| &s.expr),
                &batch.schema,
            );
            match crate::operators::sort::validate_fallible_keys_in_order(
                &self.compiled,
                std::slice::from_ref(batch),
                &mut start_key,
                self.memory_pool.as_ref(),
                &referenced,
                cancelled.or(self.cancelled.as_deref()),
                parent_cancelled,
            ) {
                Ok(()) => allow_split = true,
                Err(err) if err.code != ErrorCode::MemoryLimitExceeded => return Err(err),
                Err(_) => {}
            }
        }
        if !self.defer.is_active() {
            self.defer = DeferState::Active(
                self.spill_runtime
                    .as_ref()
                    .expect("spill runtime")
                    .create_spill_file("sort_input")
                    .map_err(ExecError::from_io)?,
            );
            self.metrics.add_spill_files(1);
        }
        let DeferState::Active(writer) = &mut self.defer else {
            unreachable!("initialized deferred input");
        };
        let max_bytes = self
            .memory_pool
            .as_ref()
            .map_or(FRAME_BYTES, |p| FRAME_BYTES.min(p.limit_bytes() / 8));
        let mut start = start_row;
        let mut chunk = if allow_split {
            self.spill_batch_size
        } else {
            (batch.num_rows - start_row).max(1)
        };
        while start < batch.num_rows {
            check_sort_cancelled(cancelled.or(self.cancelled.as_deref()), parent_cancelled)?;
            let len = chunk.min(batch.num_rows - start);
            if allow_split
                && len > 1
                && batch.decoded_bytes_in_range(start..start + len) > max_bytes
            {
                chunk = len.div_ceil(2);
                continue;
            }
            let (slice, _charge) = match crate::operators::sort::spill_slice(
                batch,
                start,
                len,
                self.memory_pool.as_ref(),
            ) {
                Ok(sliced) => sliced,
                Err(err)
                    if err.code == ErrorCode::MemoryLimitExceeded && allow_split && len > 1 =>
                {
                    chunk = len.div_ceil(2);
                    continue;
                }
                Err(err) => return Err(err),
            };
            let bytes = writer.write_batch(&slice).map_err(ExecError::from_io)?;
            self.written_bytes += bytes;
            self.metrics.add_spilled_bytes(bytes);
            start += len;
            chunk = if allow_split {
                len.saturating_mul(2).min(self.spill_batch_size)
            } else {
                (batch.num_rows - start).max(1)
            };
        }
        Ok(())
    }

    /// Sort one bounded logical slice at a time. Permuting indices avoids
    /// concatenating retained slabs merely to split an oversized input.
    fn spill_batch_slices_with(
        &mut self,
        batch: &RowVector,
        retained_bytes: usize,
        already_validated: bool,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let fallible_ops: Vec<usize> = self
            .compiled
            .exprs
            .iter()
            .map(|s| crate::operators::sort::count_fallible_ops(&s.expr, &batch.schema))
            .collect();
        let referenced = crate::operators::sort::exprs_referenced_columns(
            self.compiled.exprs.iter().map(|s| &s.expr),
            &batch.schema,
        );
        let mut slice_safe = already_validated || fallible_ops.iter().sum::<usize>() <= 1;
        let mut start = 0;
        let mut next = batch.num_rows;
        while start < batch.num_rows {
            check_sort_cancelled(cancelled.or(self.cancelled.as_deref()), parent_cancelled)?;
            let len = next.min(batch.num_rows - start);
            let is_full = start == 0 && len == batch.num_rows;
            let decoded = batch.decoded_bytes_in_range(start..start + len);
            let scratch = decoded
                .saturating_mul(3)
                .saturating_add(sort_overhead_bytes(len, self.compiled.exprs.len()))
                .saturating_add(if is_full {
                    0
                } else {
                    len.saturating_mul(size_of::<u32>())
                })
                .saturating_add(self.schema.len().saturating_mul(128));
            let live = retained_bytes.saturating_add(scratch);
            let mut evaluated_keys = 0;
            let keys = match self.reservation.try_resize(live).and_then(|()| {
                let slice = crate::operators::window::slice_referenced_columns(
                    batch,
                    start,
                    len,
                    &referenced,
                    &mut self.reservation,
                )?;
                let live = self.reservation.bytes();
                self.compiled.flat_tracking(
                    &slice,
                    1,
                    &mut self.reservation,
                    live,
                    crate::operators::sort::input_allocations(&slice),
                    &mut evaluated_keys,
                )
            }) {
                Ok(keys) => keys,
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && len > 1 => {
                    let mut validation_oomed = false;
                    if !slice_safe && is_full {
                        let remaining_ops: usize = fallible_ops[evaluated_keys..].iter().sum();
                        if remaining_ops <= 1 {
                            slice_safe = true;
                        } else {
                            // The caller may not have charged the resident input yet, so
                            // this can grow. Without room for the input there is none to
                            // validate its keys either: defer the batch unvalidated.
                            let validated =
                                self.reservation.try_resize(retained_bytes).and_then(|()| {
                                    crate::operators::sort::validate_fallible_keys_in_order(
                                        &self.compiled,
                                        std::slice::from_ref(batch),
                                        &mut evaluated_keys,
                                        self.memory_pool.as_ref(),
                                        &referenced,
                                        cancelled.or(self.cancelled.as_deref()),
                                        parent_cancelled,
                                    )
                                });
                            match validated {
                                Ok(()) => slice_safe = true,
                                Err(val_err) if val_err.code != ErrorCode::MemoryLimitExceeded => {
                                    return Err(val_err);
                                }
                                Err(_) => validation_oomed = true,
                            }
                        }
                    }
                    if slice_safe {
                        next = len.div_ceil(2);
                        continue;
                    }
                    if self.defer.can_defer() {
                        let next_validate = if validation_oomed {
                            None
                        } else {
                            Some(evaluated_keys)
                        };
                        return self.defer_input_with(
                            batch,
                            start,
                            slice_safe,
                            next_validate,
                            cancelled,
                            parent_cancelled,
                        );
                    }
                    return Err(err);
                }
                Err(err)
                    if err.code == ErrorCode::MemoryLimitExceeded && self.defer.can_defer() =>
                {
                    return self.defer_input_with(
                        batch,
                        start,
                        slice_safe,
                        Some(evaluated_keys),
                        cancelled,
                        parent_cancelled,
                    );
                }
                Err(err) => return Err(err),
            };
            let n = u32::try_from(len)
                .map_err(|_| ExecError::internal("Sort input exceeds vector row limit"))?;
            let compare = comparator(&keys, &self.compiled.exprs);
            let order = crate::operators::sort::radix::try_radix_sort_single_batch(
                &keys,
                &self.compiled.exprs,
                len,
                crate::operators::sort::radix::RadixSortRange {
                    start: 0,
                    end: len,
                    drivers: 1,
                },
                &mut self.reservation,
                &|a, b| compare(a as usize, b as usize),
            )
            .unwrap_or_else(|| {
                let mut order: Vec<u32> = (0..n).collect();
                order.sort_unstable_by(|a, b| {
                    compare(*a as usize, *b as usize).then_with(|| a.cmp(b))
                });
                order
            });
            drop(compare);
            drop(keys);
            // Keep the gathered columns and writer workspace admitted until
            // the writer finishes. Only the sort keys have died at this point.
            self.reservation.try_resize(live)?;
            let (slice, _charge) = crate::operators::sort::spill_slice(batch, start, len, None)?;
            let sorted = order
                .chunks(self.spill_batch_size)
                .map(|rows| slice.take(rows));
            self.spill_ordered_batches(sorted.map(Ok), cancelled, parent_cancelled)?;
            drop((slice, order));
            self.reservation.try_resize(retained_bytes)?;
            start += len;
            next = len.saturating_mul(2);
        }
        Ok(())
    }

    pub fn ingest(&mut self, batch: RowVector) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        if rows > 0 {
            self.metrics.add_rows_in(rows as u64);
            self.metrics.add_batches_in(1);
        }
        self.ingest_unmetered(batch)
    }

    pub(crate) fn spill_batch_size(&self) -> usize {
        self.spill_batch_size
    }

    pub fn spill_ordered_batches(
        &mut self,
        batches: impl IntoIterator<Item = exn::Result<RowVector, ExecError>>,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        check_sort_cancelled(cancelled, parent_cancelled)?;
        let mut batches = batches
            .into_iter()
            .filter(|batch| !batch.as_ref().is_ok_and(|batch| batch.active_rows() == 0))
            .peekable();
        if batches.peek().is_none() {
            return Ok(());
        }
        let runtime = self
            .spill_runtime
            .as_ref()
            .ok_or_else(|| ExecError::internal("Spilling ordered rows requires SpillRuntime"))?;
        let mut writer = runtime
            .create_spill_file("sort_run")
            .map_err(ExecError::from_io)?;
        for batch in batches {
            check_sort_cancelled(cancelled, parent_cancelled)?;
            let batch = batch?;
            let mut offset = 0;
            let mut rows = batch.num_rows;
            while offset < batch.num_rows {
                check_sort_cancelled(cancelled, parent_cancelled)?;
                while rows > 1 && batch.decoded_bytes_in_range(offset..offset + rows) > FRAME_BYTES
                {
                    rows = rows.div_ceil(2);
                }
                let slice;
                let frame = if rows == batch.num_rows {
                    &batch
                } else {
                    slice = batch.slice(offset, rows);
                    &slice
                };
                let bytes = writer.write_batch(frame).map_err(ExecError::from_io)?;
                self.written_bytes += bytes;
                self.metrics.add_spilled_bytes(bytes);
                offset += rows;
                rows = (rows * 2).min(batch.num_rows - offset);
            }
        }
        self.spilled_runs
            .push(writer.finish().map_err(ExecError::from_io)?);
        self.metrics.add_spill_files(1);
        Ok(())
    }

    pub fn ingest_unmetered(&mut self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.ingest_unmetered_with(batch, None, None)
    }

    pub(crate) fn ingest_unmetered_with(
        &mut self,
        batch: RowVector,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        self.check_spill_error()?;
        let compact = batch.compact();
        if compact.num_rows == 0 {
            return Ok(());
        }

        if self.defer.is_active() {
            return self.defer_input_with(&compact, 0, false, None, cancelled, parent_cancelled);
        }

        // Deduplicate shared backing allocations (e.g. sliced batches) across buffered inputs.
        let mut new_alloc_ids = Vec::new();
        let mut unique_bytes = std::mem::size_of::<RowVector>().saturating_add(
            compact
                .columns
                .capacity()
                .saturating_mul(std::mem::size_of::<Vector>()),
        );
        compact.visit_allocations(|id, bytes| {
            if !self.seen_allocs.contains(&id) && !new_alloc_ids.contains(&id) {
                new_alloc_ids.push(id);
                unique_bytes = unique_bytes.saturating_add(bytes);
            }
        });
        let overhead = sort_overhead_bytes(compact.num_rows, self.compiled.exprs.len());
        // A buffered external run must be able to flush under concurrent pressure.
        // Input, concatenation and gather can coexist while sorting the run.
        let overhead = if self.spill_runtime.is_some() {
            let copied = compact.decoded_bytes().max(
                compact
                    .num_rows
                    .saturating_mul(self.schema.nominal_row_bytes()),
            );
            overhead.saturating_add(copied.saturating_mul(2))
        } else {
            overhead
        };
        let add_bytes = unique_bytes.saturating_add(overhead);

        match self.reservation.try_grow(add_bytes) {
            Ok(()) => {
                self.seen_allocs.extend(new_alloc_ids);
                self.buffered.push(compact);
                Ok(())
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                if self.spill_runtime.is_none() {
                    return Err(err);
                }
                if !self.buffered.is_empty() {
                    self.flush_buffered_to_disk_with(cancelled, parent_cancelled)?;
                    if self.defer.is_active() {
                        return self.defer_input_with(
                            &compact,
                            0,
                            false,
                            None,
                            cancelled,
                            parent_cancelled,
                        );
                    }
                }
                let fresh_bytes = compact.approx_memory_bytes().saturating_add(overhead);
                match self.reservation.try_grow(fresh_bytes) {
                    Ok(()) => {
                        compact.visit_allocations(|id, _| {
                            self.seen_allocs.insert(id);
                        });
                        self.buffered.push(compact);
                        Ok(())
                    }
                    Err(e2) if e2.code == ErrorCode::MemoryLimitExceeded => {
                        // Upstream may supply one indivisible slab larger than the limit.
                        // Account for the resident input and leave room to sort its slices.
                        let retained = self.memory_pool.as_ref().map_or(0, |pool| {
                            let headroom = pool.available_bytes();
                            compact
                                .approx_memory_bytes()
                                .min(headroom.saturating_sub(headroom / 4))
                        });
                        self.spill_batch_slices_with(
                            &compact,
                            retained,
                            false,
                            cancelled,
                            parent_cancelled,
                        )?;
                        self.reservation.clear();
                        Ok(())
                    }
                    Err(other) => Err(other),
                }
            }
            Err(other) => Err(other),
        }
    }
}

/// Configuration for finalizing streamed [`LocalSortState`]s (in-memory parallel sort or external
/// k-way merge sort).
#[derive(Clone)]
pub struct FinishSortParams<'a> {
    pub schema: Arc<Schema>,
    pub sort_exprs: &'a [SortExpr],
    pub batch_size: usize,
    pub drivers: usize,
    pub fetch: Option<usize>,
    /// Count of globally sorted rows to skip before materializing output. Fetch includes this
    /// prefix.
    pub skip: usize,
    pub memory_pool: Option<Arc<MemoryPool>>,
    pub spill_runtime: Option<Arc<dyn SpillRuntime>>,
    pub cancelled: Option<&'a AtomicBool>,
    pub parent_cancelled: Option<&'a AtomicBool>,
    pub metrics: &'a Arc<OperatorMetrics>,
}

pub(crate) fn check_sort_cancelled(
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
) -> exn::Result<(), ExecError> {
    crate::operators::check_cancelled(cancelled, parent_cancelled, "Sort cancelled")
}

/// Finalizes all per-driver [`LocalSortState`]s, using fast in-memory parallel sort when no spills
/// occurred and streaming k-way merge when runs were spilled to disk.
pub fn finish_sort_states(
    states: Vec<LocalSortState>,
    params: FinishSortParams<'_>,
) -> exn::Result<BatchStream, ExecError> {
    finish_sort_states_with_spill_output(states, params, false)
}

pub(crate) fn finish_sort_states_with_spill_output(
    states: Vec<LocalSortState>,
    params: FinishSortParams<'_>,
    spill_output: bool,
) -> exn::Result<BatchStream, ExecError> {
    finish_sort_states_for_output(
        states,
        params,
        if spill_output {
            SortOutput::Spill
        } else {
            SortOutput::Buffer
        },
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SortOutput {
    Buffer,
    Spill,
    Pull,
}

pub(crate) fn finish_sort_states_for_output(
    states: Vec<LocalSortState>,
    params: FinishSortParams<'_>,
    output: SortOutput,
) -> exn::Result<BatchStream, ExecError> {
    let t0 = Instant::now();
    let Some(first) = states.first() else {
        params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        return Ok(BatchStream::default());
    };
    let compiled = first.compiled.clone();
    debug_assert_eq!(compiled.exprs.len(), params.sort_exprs.len());
    let any_spilled = states
        .iter()
        .any(|s| !s.spilled_runs.is_empty() || s.defer.is_active());
    let states = if !any_spilled {
        let mut all_batches = Vec::new();
        let mut probe_res = MemoryReservation::new(params.memory_pool.clone(), "SortExec");
        for mut state in states {
            all_batches.append(&mut state.buffered);
            let bytes = state.reservation.bytes();
            probe_res.take_charge(&mut state.reservation, bytes)?;
        }
        if all_batches.is_empty() {
            params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(BatchStream::default());
        }
        // The input is still owned and charged if unified sorting needs to fall back.
        match sort_batches_parallel_with_reservation(
            &all_batches,
            Arc::clone(&params.schema),
            &compiled,
            params.batch_size,
            params.drivers,
            params.skip..params.fetch.unwrap_or(usize::MAX),
            &mut probe_res,
        ) {
            Ok(sorted) => {
                drop(all_batches);
                let sorted_bytes = estimate_batches_bytes(&sorted);
                probe_res.shrink(probe_res.bytes().saturating_sub(sorted_bytes));
                // Only force-spill an already-in-memory sorted result when it consumes a material
                // share of the bounded pool (> limit / 8) or pool headroom is below half; small
                // sorted inputs on large hosts stay in memory instead of writing kilobytes to disk.
                let force_spill = output == SortOutput::Spill
                    && params.memory_pool.as_ref().is_some_and(|pool| {
                        pool.is_bounded()
                            && (sorted_bytes > pool.limit_bytes() / 8
                                || pool.available_bytes() < pool.limit_bytes() / 2)
                    });
                let mut out = SpillableBatchBuffer::new(
                    params.memory_pool,
                    params.spill_runtime,
                    Arc::clone(params.metrics),
                    "SortOutput",
                )
                .spill_output(force_spill);
                for batch in sorted {
                    if crate::flow::is_active() {
                        params
                            .metrics
                            .add_output_bytes(batch.decoded_bytes() as u64);
                    }
                    out.push_with_charge(batch, Some(&mut probe_res))?;
                }
                let stream = out.finish()?;
                params.metrics.add_rows_out(stream.num_rows() as u64);
                params.metrics.add_batches_out(stream.num_batches() as u64);
                params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                return Ok(stream);
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                if params.spill_runtime.is_none() {
                    return Err(err);
                }
                let mut state = LocalSortState::with_programs(
                    params.schema.clone(),
                    compiled.clone(),
                    params.batch_size,
                    params.memory_pool.clone(),
                    params.spill_runtime.clone(),
                    params.metrics.clone(),
                );
                state.buffered = all_batches;
                state.reservation = probe_res;
                vec![state]
            }
            Err(other) => return Err(other),
        }
    } else {
        states
    };

    let mut inputs = Vec::with_capacity(states.len());
    for mut state in states {
        state.flush_buffered_to_disk_with(params.cancelled, params.parent_cancelled)?;
        let deferred = state
            .defer
            .take_writer()
            .map(|w| w.finish().map_err(ExecError::from_io))
            .transpose()?;
        inputs.push((state.spilled_runs, deferred));
    }
    let mut runs = Vec::new();
    for (sorted, deferred) in inputs {
        runs.extend(sorted);
        if let Some(reader) = deferred {
            let mut replay = LocalSortState::with_programs(
                params.schema.clone(),
                compiled.clone(),
                params.batch_size,
                params.memory_pool.clone(),
                params.spill_runtime.clone(),
                params.metrics.clone(),
            );
            // The producer is gone. An unrepresentable row must report its limit.
            replay.defer = DeferState::Disabled;
            for i in 0..reader.num_batches() {
                check_sort_cancelled(params.cancelled, params.parent_cancelled)?;
                replay.ingest_unmetered_with(
                    reader.read_batch(i).map_err(ExecError::from_io)?,
                    params.cancelled,
                    params.parent_cancelled,
                )?;
            }
            replay.flush_buffered_to_disk_with(params.cancelled, params.parent_cancelled)?;
            runs.extend(replay.spilled_runs);
        }
    }
    finish_kway_merge(runs, compiled, params, t0, output)
}
