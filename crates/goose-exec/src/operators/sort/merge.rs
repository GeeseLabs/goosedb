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
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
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

use super::super::ordering::comparator;
use super::super::ordering::sql_cmp_f32;
use super::super::ordering::sql_cmp_f64;
use super::SortPrograms;
use super::compare_scalars_with_sort;
use super::merge_ranges as ranges;
use super::sort_batches_parallel_with_reservation;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::metrics::OperatorMetrics;
use crate::pool::MorselThreadPool;
use crate::spill_arbiter::SpillConsumer;
use crate::spill_arbiter::SpillWork;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::spill_buffer::spill_decode_scratch;

const FRAME_BYTES: usize = 2 << 20;

pub const MAX_SORT_MERGE_FAN_IN: usize = 128;

fn max_sort_merge_fan_in() -> usize {
    goose_ir::GlobalContext::current()
        .open_file_limit()
        .map_or(MAX_SORT_MERGE_FAN_IN, |limit| {
            (limit / 8).clamp(16, MAX_SORT_MERGE_FAN_IN)
        })
}

fn sort_overhead_bytes(num_rows: usize, num_sort_exprs: usize) -> usize {
    num_rows.saturating_mul(num_sort_exprs.saturating_mul(8).saturating_add(8))
}

pub(super) fn compare_flat_rows(
    a: &FlatVector,
    row_a: usize,
    b: &FlatVector,
    row_b: usize,
    spec: &SortExpr,
) -> Ordering {
    match (a.is_null(row_a), b.is_null(row_b)) {
        (true, true) => return Ordering::Equal,
        (true, false) => {
            return if spec.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        (false, true) => {
            return if spec.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            };
        }
        (false, false) => {}
    }
    let base = goose_vector::for_each_ord_int_flat_pair!(
        (a, b),
        |va, vb| va[row_a].cmp(&vb[row_b]),
        match (a, b) {
            (
                FlatVector::Decimal128 {
                    values: va,
                    scale: sa,
                    ..
                },
                FlatVector::Decimal128 {
                    values: vb,
                    scale: sb,
                    ..
                },
            ) => {
                if sa == sb {
                    va[row_a].cmp(&vb[row_b])
                } else {
                    goose_ir::decimal::compare(va[row_a], *sa, vb[row_b], *sb)
                }
            }
            (FlatVector::Float32 { values: va, .. }, FlatVector::Float32 { values: vb, .. }) => {
                sql_cmp_f32(va[row_a], vb[row_b])
            }
            (FlatVector::Float64 { values: va, .. }, FlatVector::Float64 { values: vb, .. }) => {
                sql_cmp_f64(va[row_a], vb[row_b])
            }
            (FlatVector::Boolean { values: va, .. }, FlatVector::Boolean { values: vb, .. }) => {
                va.is_set(row_a).cmp(&vb.is_set(row_b))
            }
            (
                FlatVector::Utf8 {
                    views: va,
                    buffers: bufs_a,
                    ..
                },
                FlatVector::Utf8 {
                    views: vb,
                    buffers: bufs_b,
                    ..
                },
            ) => va[row_a].cmp_view(&vb[row_b], bufs_a, bufs_b),
            (
                FlatVector::Binary {
                    views: va,
                    buffers: bufs_a,
                    ..
                },
                FlatVector::Binary {
                    views: vb,
                    buffers: bufs_b,
                    ..
                },
            ) => va[row_a].0.cmp_view(&vb[row_b].0, bufs_a, bufs_b),
            (
                FlatVector::Variant {
                    slices: sa,
                    arena: aa,
                    ..
                },
                FlatVector::Variant {
                    slices: sb,
                    arena: ab,
                    ..
                },
            ) => sa[row_a]
                .as_variant(aa.as_slice())
                .cmp(&sb[row_b].as_variant(ab.as_slice())),
            _ => {
                let sa = a.get_scalar(row_a);
                let sb = b.get_scalar(row_b);
                return compare_scalars_with_sort(&sa, &sb, spec);
            }
        }
    );
    if spec.asc { base } else { base.reverse() }
}

struct BatchRowBuilder {
    schema: Arc<Schema>,
    cols: Vec<ColumnBuilder>,
    len: usize,
}

impl BatchRowBuilder {
    pub fn allocated_bytes(&self) -> usize {
        self.cols.iter().map(ColumnBuilder::allocated_bytes).sum()
    }

    fn with_capacity(schema: Arc<Schema>, cap: usize) -> Self {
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
    fn push_range(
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

struct SortRunCursor {
    reader: Box<dyn SpillFileReader>,
    next_batch_idx: usize,
    flat_cols: Vec<FlatVector>,
    key_cols: Vec<FlatVector>,
    num_rows: usize,
    row_idx: usize,
    batch_bytes: usize,
}

fn try_resize_with_arbiter(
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

    fn load_next_batch(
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
fn cmp_cursor_row(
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

struct RunMinHeap {
    items: Vec<usize>,
}

impl RunMinHeap {
    fn with_capacity(cap: usize) -> Self {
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
    fn winning_range(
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
    fn repair_root(&mut self, cursors: &[Option<SortRunCursor>], sort_exprs: &[SortExpr]) {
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
        32.min(max_sort_merge_fan_in())
    } else {
        max_sort_merge_fan_in()
    };
    let fan_in = (bytes / cursor_bytes / 2).clamp(2, max_fan);
    (rows, fan_in)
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
    pub deferred: Option<Box<dyn SpillFileWriter>>,
    can_defer: bool,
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
            deferred: None,
            can_defer: true,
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
                        .map(|s| super::count_fallible_ops(&s.expr, &self.schema))
                        .sum::<usize>()
                        > 1;
                if competing {
                    // The merged evaluation ran key-major. Discard its workspace
                    // and check competing keys before publishing any single run.
                    self.reservation.try_resize(retained)?;
                    let referenced = super::exprs_referenced_columns(
                        self.compiled.exprs.iter().map(|s| &s.expr),
                        &self.schema,
                    );
                    let mut validated = 0;
                    super::validate_fallible_keys_in_order(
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
                    if self.deferred.is_some() {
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
            .map(|s| super::count_fallible_ops(&s.expr, &batch.schema))
            .collect();
        let mut allow_split = already_safe || fallible_ops.iter().sum::<usize>() <= 1;
        // Preserve error precedence across deferred batches: never validate a later batch ahead of
        // an earlier deferred batch whose keys have not been validated yet, and never restart
        // validation from key 0 when the caller already validated a prefix or exhausted budget.
        if !allow_split
            && start_row == 0
            && self.deferred.is_none()
            && let Some(mut start_key) = validate_from
        {
            let referenced = super::exprs_referenced_columns(
                self.compiled.exprs.iter().map(|s| &s.expr),
                &batch.schema,
            );
            match super::validate_fallible_keys_in_order(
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
        if self.deferred.is_none() {
            self.deferred = Some(
                self.spill_runtime
                    .as_ref()
                    .expect("spill runtime")
                    .create_spill_file("sort_input")
                    .map_err(ExecError::from_io)?,
            );
            self.metrics.add_spill_files(1);
        }
        let writer = self.deferred.as_mut().expect("initialized deferred input");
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
            let (slice, _charge) =
                match super::spill_slice(batch, start, len, self.memory_pool.as_ref()) {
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
            .map(|s| super::count_fallible_ops(&s.expr, &batch.schema))
            .collect();
        let referenced = super::exprs_referenced_columns(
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
                let slice = super::super::window::slice_referenced_columns(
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
                    super::input_allocations(&slice),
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
                                    super::validate_fallible_keys_in_order(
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
                    if self.can_defer {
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
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && self.can_defer => {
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
            let order = super::radix::try_radix_sort_single_batch(
                &keys,
                &self.compiled.exprs,
                len,
                0,
                len,
                1,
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
            let (slice, _charge) = super::spill_slice(batch, start, len, None)?;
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

    pub(super) fn spill_batch_size(&self) -> usize {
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

    pub(super) fn ingest_unmetered_with(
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

        if self.deferred.is_some() {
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
                    if self.deferred.is_some() {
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

pub(super) fn check_sort_cancelled(
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
) -> exn::Result<(), ExecError> {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        || parent_cancelled.is_some_and(|f| f.load(std::sync::atomic::Ordering::Acquire))
        || cancelled.is_some_and(|f| f.load(std::sync::atomic::Ordering::Acquire))
    {
        exn::bail!(ExecError::cancelled("Sort cancelled"));
    }
    Ok(())
}

pub struct MergeGroupSpec<'a> {
    pub compiled: Arc<SortPrograms>,
    pub pool: Option<Arc<MemoryPool>>,
    pub schema: Arc<Schema>,
    pub out_batch_size: usize,
    pub fetch: Option<usize>,
    pub skip: usize,
    pub cancelled: Option<&'a AtomicBool>,
    pub parent_cancelled: Option<&'a AtomicBool>,
}

/// Suspends the final merge between output batches while retaining only the current
/// input frames, heap and their reservation. A reader advances only on demand.
pub struct MergeCursor {
    compiled: Arc<SortPrograms>,
    cursors: Vec<Option<SortRunCursor>>,
    heap: RunMinHeap,
    charge: MemoryReservation,
    live: usize,
    schema: Arc<Schema>,
    batch_size: usize,
    skip: usize,
    fetch: usize,
    visited: usize,
    reload: Option<usize>,
    variable_width: bool,
    #[cfg(feature = "test-utils")]
    pub copied_ranges: usize,
}

impl MergeCursor {
    pub fn open(
        runs: Vec<Box<dyn SpillFileReader>>,
        spec: &MergeGroupSpec<'_>,
    ) -> exn::Result<Self, ExecError> {
        let mut charge = MemoryReservation::new(spec.pool.clone(), "SortMerge");
        let mut live = 0usize;
        let mut cursors = Vec::with_capacity(runs.len());
        for reader in runs {
            check_sort_cancelled(spec.cancelled, spec.parent_cancelled)?;
            if let Some(cursor) = SortRunCursor::open(reader, &spec.compiled, &mut charge, || {
                check_sort_cancelled(spec.cancelled, spec.parent_cancelled)
            })? {
                live = live.saturating_add(cursor.batch_bytes);
                cursors.push(Some(cursor));
            }
        }
        let mut heap = RunMinHeap::with_capacity(cursors.len());
        for i in 0..cursors.len() {
            heap.push(i, &cursors, &spec.compiled.exprs);
        }
        Ok(Self {
            cursors,
            heap,
            charge,
            live,
            schema: spec.schema.clone(),
            compiled: spec.compiled.clone(),
            batch_size: spec.out_batch_size.max(1),
            skip: spec.skip,
            fetch: spec.fetch.unwrap_or(usize::MAX),
            visited: 0,
            reload: None,
            #[cfg(feature = "test-utils")]
            copied_ranges: 0,
            variable_width: spec
                .schema
                .fields
                .iter()
                .any(|f| f.data_type.is_variable_width()),
        })
    }

    pub fn next(
        &mut self,
        check: crate::spill_buffer::CheckCancelled<'_>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        check()?;
        if self.heap.items.is_empty() || self.visited >= self.fetch {
            return Ok(None);
        }
        let mut builder = BatchRowBuilder::with_capacity(self.schema.clone(), self.batch_size);
        try_resize_with_arbiter(
            &mut self.charge,
            self.live.saturating_add(builder.allocated_bytes()),
            check,
        )?;
        loop {
            if let Some(idx) = self.reload.take() {
                check()?;
                let cursor = self.cursors[idx].as_mut().expect("pending reader");
                if cursor.load_next_batch(&self.compiled, &mut self.charge, check)? {
                    self.live = self.live.saturating_add(cursor.batch_bytes);
                } else {
                    self.cursors[idx] = None;
                    self.heap.items.swap_remove(0);
                }
                self.heap.repair_root(&self.cursors, &self.compiled.exprs);
            }
            let Some(&idx) = self.heap.items.first() else {
                break;
            };
            if self.visited >= self.fetch {
                break;
            }
            let skip = self.skip.saturating_sub(self.visited);
            let capacity = if skip > 0 {
                skip
            } else {
                self.batch_size - builder.len
            };
            let cap = capacity.min(self.fetch - self.visited);
            let count = self
                .heap
                .winning_range(&self.cursors, &self.compiled.exprs, cap);
            let cursor = self.cursors[idx].as_mut().unwrap();
            let direct = skip == 0 && builder.len == 0 && count == cursor.num_rows;
            let batch = if direct {
                let cols = cursor
                    .flat_cols
                    .iter()
                    .take(self.schema.len())
                    .cloned()
                    .map(Vector::Flat)
                    .collect();
                Some(
                    RowVector::new_with_rows(self.schema.clone(), cols, count)
                        .map_err(ExecError::from_vector)?,
                )
            } else {
                if skip == 0 {
                    #[cfg(feature = "test-utils")]
                    {
                        self.copied_ranges += 1;
                    }
                    builder.push_range(&cursor.flat_cols, cursor.row_idx, count)?;
                }
                None
            };
            self.visited += count;
            cursor.row_idx += count;
            let exhausted = cursor.row_idx == cursor.num_rows || self.visited == self.fetch;
            if exhausted {
                check()?;
                self.live -= cursor.batch_bytes;
                if self.visited < self.fetch && cursor.next_batch_idx < cursor.reader.num_batches()
                {
                    cursor.flat_cols.clear();
                    cursor.key_cols.clear();
                    self.reload = Some(idx);
                } else {
                    self.cursors[idx] = None;
                    self.heap.items.swap_remove(0);
                }
            }
            if self.reload.is_none() {
                self.heap.repair_root(&self.cursors, &self.compiled.exprs);
            }
            if self.variable_width || exhausted {
                self.charge
                    .try_resize(self.live.saturating_add(builder.allocated_bytes()))?;
            }
            if let Some(batch) = batch {
                self.charge.try_resize(self.live)?;
                return Ok(Some(batch));
            }
            if builder.len == self.batch_size
                || self.visited == self.fetch
                || (builder.len > 0
                    && self.variable_width
                    && builder.allocated_bytes() >= FRAME_BYTES)
            {
                break;
            }
        }
        self.charge.try_resize(self.live)?;
        if builder.len > 0 {
            Ok(Some(builder.finish()?))
        } else {
            Ok(None)
        }
    }
}

pub fn merge_run_group_into_sink(
    runs: Vec<Box<dyn SpillFileReader>>,
    spec: &MergeGroupSpec<'_>,
    mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<usize, ExecError> {
    let mut cursor = MergeCursor::open(runs, spec)?;
    let mut rows = 0;
    while let Some(batch) =
        cursor.next(&|| check_sort_cancelled(spec.cancelled, spec.parent_cancelled))?
    {
        rows += batch.num_rows;
        emit(batch)?;
    }
    Ok(rows)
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
        .any(|s| !s.spilled_runs.is_empty() || s.deferred.is_some());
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
            .deferred
            .take()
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
            replay.can_defer = false;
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

struct RankedReader {
    reader: Box<dyn SpillFileReader>,
    rank: usize,
    schema: Arc<Schema>,
}

impl SpillFileReader for RankedReader {
    fn num_batches(&self) -> usize {
        self.reader.num_batches()
    }

    fn batch_rows(&self, idx: usize) -> Option<usize> {
        self.reader.batch_rows(idx)
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        Some(
            self.reader
                .decoded_batch_bytes(idx)?
                .saturating_add(self.batch_rows(idx)?.saturating_mul(8)),
        )
    }

    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        Some(
            self.reader
                .read_working_bytes(idx)?
                .saturating_add(self.batch_rows(idx)?.saturating_mul(8)),
        )
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
        let mut batch = self.reader.read_batch(idx)?;
        batch.schema = self.schema.clone();
        batch.columns.push(Vector::new_constant(
            ScalarValue::UInt64(self.rank as u64),
            batch.num_rows,
        ));
        Ok(batch)
    }
}

fn merge_passes(
    runs: Vec<Box<dyn SpillFileReader>>,
    fan: usize,
    drivers: usize,
    spec: &MergeGroupSpec<'_>,
    rt: &dyn SpillRuntime,
    metrics: &OperatorMetrics,
) -> exn::Result<Vec<Box<dyn SpillFileReader>>, ExecError> {
    let weight = |r: &dyn SpillFileReader| {
        (0..r.num_batches())
            .try_fold(0usize, |n, i| {
                Some(n.saturating_add(r.decoded_batch_bytes(i)?))
            })
            .unwrap_or(
                r.num_batches()
                    .saturating_mul(spec.out_batch_size)
                    .saturating_mul(spec.schema.nominal_row_bytes()),
            )
    };
    let mut pending = runs
        .into_iter()
        .map(|r| (weight(r.as_ref()), r))
        .collect::<Vec<_>>();
    while pending.len() > fan {
        pending.sort_unstable_by_key(|(weight, _)| std::cmp::Reverse(*weight));
        let mut groups = Vec::new();
        let mut lightest_output = usize::MAX;
        while pending.len() + groups.len() > fan {
            let count = (pending.len() + groups.len() - fan + 1).min(fan);
            if count > pending.len() || pending[pending.len() - count].0 > lightest_output {
                break;
            }
            let entries = pending.split_off(pending.len() - count);
            lightest_output = lightest_output.min(
                entries
                    .iter()
                    .fold(0usize, |sum, (n, _)| sum.saturating_add(*n)),
            );
            let group = entries.into_iter().map(|(_, r)| r).collect::<Vec<_>>();
            groups.push(group);
        }
        let largest = groups
            .iter()
            .map(|group| {
                group
                    .iter()
                    .try_fold(0usize, |sum, r| {
                        Some(sum.saturating_add(spill_decode_scratch(r.as_ref())?))
                    })
                    .unwrap_or(usize::MAX)
            })
            .max()
            .unwrap_or(1);
        let available = spec
            .pool
            .as_ref()
            .map_or(usize::MAX, |p| p.available_bytes());
        let workers = (available / largest.saturating_mul(2).max(1)).clamp(1, drivers.max(1));
        let merge = |group| -> exn::Result<_, ExecError> {
            let mut writer = rt
                .create_spill_file("sort_merge")
                .map_err(ExecError::from_io)?;
            merge_run_group_into_sink(group, spec, |batch| {
                metrics.add_spilled_bytes(writer.write_batch(&batch).map_err(ExecError::from_io)?);
                Ok(())
            })?;
            let run = writer.finish().map_err(ExecError::from_io)?;
            metrics.add_spill_files(1);
            Ok((weight(run.as_ref()), run))
        };
        if workers == 1 || groups.len() == 1 {
            for group in groups {
                pending.push(merge(group)?);
            }
        } else {
            let groups: Vec<Vec<_>> = groups
                .into_iter()
                .map(|group| group.into_iter().map(ranges::RangeReader::full).collect())
                .collect();
            let attempt = |i: usize| {
                merge(
                    groups[i]
                        .iter()
                        .cloned()
                        .map(|r| Box::new(r) as Box<dyn SpillFileReader>)
                        .collect(),
                )
            };
            let results = MorselThreadPool::global().map(groups.len(), workers, attempt);
            for (i, result) in results.into_iter().enumerate() {
                pending.push(match result {
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => attempt(i)?,
                    other => other?,
                });
            }
        }
    }
    Ok(pending.into_iter().map(|(_, r)| r).collect())
}

pub fn finish_kway_merge(
    mut runs: Vec<Box<dyn SpillFileReader>>,
    compiled: Arc<SortPrograms>,
    params: FinishSortParams<'_>,
    t0: Instant,
    output: SortOutput,
) -> exn::Result<BatchStream, ExecError> {
    // Size cursors from real frames, including decompression scratch. Leave
    // half the available pool for key evaluation, output and downstream writers.
    let mut fan = merge_layout(
        &params.schema,
        params.batch_size,
        params.memory_pool.as_ref(),
    )
    .1
    .min(runs.len().max(2));
    if let Some(pool) = &params.memory_pool {
        let largest = runs
            .iter()
            .flat_map(|run| {
                (0..run.num_batches()).filter_map(|i| {
                    run.read_working_bytes(i)
                        .or_else(|| run.decoded_batch_bytes(i))
                })
            })
            .max()
            .unwrap_or(0);
        fan = fan.min((pool.available_bytes() / 2 / largest.max(1)).max(2));
    }
    if fan == 2 || params.spill_runtime.is_none() || params.memory_pool.is_none() {
        return merge_attempt(runs, compiled, params, t0, output, fan);
    }
    // Keep handles, not decoded frames, until the output is ready. Never
    // restart a pull cursor once a consumer may have observed a row.
    let original: Vec<_> = runs.drain(..).map(ranges::RangeReader::full).collect();
    loop {
        let attempt = original
            .iter()
            .cloned()
            .map(|r| Box::new(r) as Box<dyn SpillFileReader>)
            .collect();
        match merge_attempt(attempt, compiled.clone(), params.clone(), t0, output, fan) {
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && fan > 2 => {
                fan = (fan / 2).max(2)
            }
            result => return result,
        }
    }
}

fn merge_attempt(
    mut runs: Vec<Box<dyn SpillFileReader>>,
    mut compiled: Arc<SortPrograms>,
    params: FinishSortParams<'_>,
    t0: Instant,
    output: SortOutput,
    max_fan: usize,
) -> exn::Result<BatchStream, ExecError> {
    let FinishSortParams {
        schema,
        batch_size,
        fetch,
        skip,
        memory_pool,
        spill_runtime,
        cancelled,
        parent_cancelled,
        metrics,
        ..
    } = params;
    let discarded = ranges::prune_run_prefixes(&mut runs, skip);
    let skip = skip.saturating_sub(discarded);
    let fetch = fetch.map(|n| n.saturating_sub(discarded));
    let (mut spill_bs, mut fan_in) = merge_layout(&schema, batch_size, memory_pool.as_ref());
    fan_in = fan_in.min(max_fan);
    if runs.len() > fan_in {
        let rt = spill_runtime.as_deref().ok_or_else(|| {
            ExecError::internal("Multi-pass external sort merge requires SpillRuntime")
        })?;
        // Size-based grouping can mix nonadjacent runs. Carry their original rank
        // as the last sort key until the final merge projects the public schema.
        let mut intermediate = schema.as_ref().clone();
        let mut name = "__sort_run".to_owned();
        while intermediate.index_of(&name).is_some() {
            name.push('_');
        }
        intermediate
            .fields
            .push(goose_ir::Field::new(&name, DataType::UInt64, false));
        // The augmented input has a different schema and one additional key.
        let mut merge_keys = compiled.exprs.as_ref().clone();
        merge_keys.push(SortExpr::new(goose_ir::col(&name), true, false));
        compiled = SortPrograms::new(Arc::new(merge_keys));
        // The ordinal occupies cursor and builder space throughout every pass.
        (spill_bs, fan_in) = merge_layout(&intermediate, batch_size, memory_pool.as_ref());
        fan_in = fan_in.min(max_fan);
        let intermediate = Arc::new(intermediate);
        runs = runs
            .into_iter()
            .enumerate()
            .map(|(rank, reader)| {
                Box::new(RankedReader {
                    reader,
                    rank,
                    schema: intermediate.clone(),
                }) as Box<dyn SpillFileReader>
            })
            .collect();
        let spec = MergeGroupSpec {
            compiled: compiled.clone(),
            pool: memory_pool.clone(),
            schema: intermediate,
            out_batch_size: spill_bs,
            fetch,
            skip: 0,
            cancelled,
            parent_cancelled,
        };
        runs = merge_passes(runs, fan_in, params.drivers, &spec, rt, metrics)?;
    }

    let final_spec = MergeGroupSpec {
        compiled,
        pool: memory_pool.clone(),
        schema,
        out_batch_size: spill_bs,
        fetch,
        skip,
        cancelled,
        parent_cancelled,
    };
    if output == SortOutput::Pull {
        let mut cursor = MergeCursor::open(runs, &final_spec)?;
        let metrics = metrics.clone();
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        return Ok(BatchStream::from_pull(Box::new(move |check| {
            let start = Instant::now();
            let batch = cursor.next(check)?;
            if let Some(b) = &batch {
                if crate::flow::is_active() {
                    metrics.add_output_bytes(b.decoded_bytes() as u64);
                }
                metrics.add_rows_out(b.num_rows as u64);
                metrics.add_batches_out(1);
            }
            metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
            Ok(batch)
        })));
    }
    let spill_output = output == SortOutput::Spill;
    if let Some(stream) = ranges::try_merge(
        &mut runs,
        &final_spec,
        params.drivers,
        spill_runtime.clone(),
        metrics,
        spill_output,
    )? {
        metrics.add_rows_out(stream.num_rows() as u64);
        metrics.add_batches_out(stream.num_batches() as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        return Ok(stream);
    }
    let mut out = SpillableBatchBuffer::new(
        memory_pool.clone(),
        spill_runtime,
        Arc::clone(metrics),
        "SortMergeOutput",
    )
    .spill_output(spill_output);
    let out_rows = merge_run_group_into_sink(runs, &final_spec, |batch| {
        if crate::flow::is_active() {
            metrics.add_output_bytes(batch.decoded_bytes() as u64);
        }
        out.push(batch)
    })?;
    let stream = out.finish()?;
    metrics.add_rows_out(out_rows as u64);
    metrics.add_batches_out(stream.num_batches() as u64);
    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(stream)
}
