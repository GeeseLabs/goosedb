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

//! Heap-backed and columnar TopN state, spill fallback, and global TopN merging.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::TopNCounters;
use crate::operators::ordering::comparator;
use crate::operators::ordering::compare_scalars_with_sort;
use crate::operators::ordering::compare_vector_row_to_scalar;
use crate::operators::sort::SortPrograms;
use crate::operators::sort::compact_dictionary_columns;
use crate::operators::sort::count_fallible_ops;
use crate::operators::sort::cutoff;
use crate::operators::sort::cutoff::TopNCutoff;
use crate::operators::sort::exprs_referenced_columns;
use crate::operators::sort::input_allocations;
use crate::operators::sort::merge;
use crate::operators::sort::merge::FinishSortParams;
use crate::operators::sort::merge::LocalSortState;
use crate::operators::sort::merge::finish_sort_states;
use crate::operators::sort::spill_slice;
use crate::operators::sort::topn;
use crate::operators::sort::validate_fallible_keys_in_order;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

#[derive(Clone)]
pub struct HeapItem {
    pub keys: Vec<ScalarValue>,
    pub row: Vec<ScalarValue>,
    sort_exprs: Arc<Vec<SortExpr>>,
    pub bytes: usize,
}

/// A candidate's slot in a heap's backing allocation, counted in its `bytes`.
pub const HEAP_SLOT: usize = std::mem::size_of::<HeapItem>();

/// Heap bytes `get_scalar(row)` allocates for a variable-width value, read from the vector
/// without copying the value.
pub(crate) fn value_heap_bytes(vector: &Vector, row: usize) -> usize {
    match vector.decoded_row(row) {
        Some(goose_vector::DecodedRow::Constant(constant)) => {
            scalar_slice_bytes(std::slice::from_ref(constant))
                .saturating_sub(std::mem::size_of::<ScalarValue>())
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i)) => {
            views[i].len as usize
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, i)) => {
            views[i].0.len as usize
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, .. }, i)) => {
            slices[i].len as usize
        }
        _ => 0,
    }
}

/// Marks a refused charge as one a smaller input slice may avoid.
pub(crate) fn note_key_oom<T>(
    result: exn::Result<T, ExecError>,
    key_oom: &mut bool,
) -> exn::Result<T, ExecError> {
    if let Err(err) = &result
        && err.code == ErrorCode::MemoryLimitExceeded
    {
        *key_oom = true;
    }
    result
}

/// Sorts candidates best first in place, checking `check` every 256 steps so a large fetch
/// stops promptly once the query is cancelled.
pub fn sort_candidates(
    heap: BinaryHeap<HeapItem>,
    check: &dyn Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<Vec<HeapItem>, ExecError> {
    fn sift_down(items: &mut [HeapItem], mut root: usize) {
        loop {
            let mut child = 2 * root + 1;
            if child >= items.len() {
                return;
            }
            if child + 1 < items.len() && items[child] < items[child + 1] {
                child += 1;
            }
            if items[root] >= items[child] {
                return;
            }
            items.swap(root, child);
            root = child;
        }
    }
    check()?;
    let mut items = heap.into_vec();
    let len = items.len();
    for (step, root) in (0..len / 2).rev().enumerate() {
        if step % 256 == 255 {
            check()?;
        }
        sift_down(&mut items, root);
    }
    for (step, end) in (1..len).rev().enumerate() {
        if step % 256 == 255 {
            check()?;
        }
        items.swap(0, end);
        sift_down(&mut items[..end], 0);
    }
    Ok(items)
}

/// Heap candidates own both their output row and their ordering keys as scalar values.
pub fn heap_candidate_bytes(columns: usize, keys: usize) -> usize {
    std::mem::size_of::<HeapItem>().saturating_add(
        columns
            .saturating_add(keys)
            .saturating_mul(std::mem::size_of::<ScalarValue>()),
    )
}

pub fn scalar_slice_bytes(vals: &[ScalarValue]) -> usize {
    let base = vals
        .len()
        .saturating_mul(std::mem::size_of::<ScalarValue>());
    let heap = vals.iter().fold(0usize, |acc, v| match v {
        ScalarValue::Utf8(s) => acc.saturating_add(s.capacity()),
        ScalarValue::Variant(value) => acc.saturating_add(value.as_bytes().len()),
        ScalarValue::Binary(value) => acc.saturating_add(value.capacity()),
        _ => acc,
    });
    base.saturating_add(heap)
}

impl HeapItem {
    pub fn new(
        keys: Vec<ScalarValue>,
        row: Vec<ScalarValue>,
        sort_exprs: Arc<Vec<SortExpr>>,
    ) -> Self {
        let bytes = std::mem::size_of::<Self>()
            .saturating_add(scalar_slice_bytes(&keys))
            .saturating_add(scalar_slice_bytes(&row));
        Self {
            keys,
            row,
            sort_exprs,
            bytes,
        }
    }
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Max-heap ordering: largest (worst) element sits at root so we can evict in O(log K).
impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        for (i, se) in self.sort_exprs.iter().enumerate() {
            let ord = compare_scalars_with_sort(&self.keys[i], &other.keys[i], se);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }
}

/// Per-driver bounded Top-K heap merged across drivers at the end of the pipeline.
pub struct LocalTopNState {
    compiled: Arc<SortPrograms>,
    fetch: usize,
    pub heap: BinaryHeap<HeapItem>,
    columnar: Option<topn::ColumnarTopN>,
    /// Every retained candidate's `bytes`, its heap slot included.
    pub reservation: MemoryReservation,
    /// The heap allocation's unused slots.
    pub slots: MemoryReservation,
    /// With a spill fallback, room to convert the largest candidate alone, so spilling
    /// the candidates can always proceed.
    headroom: MemoryReservation,
    fallback: Option<Box<LocalSortState>>,
    pub sorting: bool,
    cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    cutoff: Option<Arc<TopNCutoff>>,
    /// The shared cutoff as of `cutoff_version`, cached to avoid locking per batch.
    pub global: Option<Arc<cutoff::PublishedCutoff>>,
    cutoff_version: u64,
    pub counters: TopNCounters,
}

impl LocalTopNState {
    #[cfg(feature = "test-utils")]
    pub fn new(fetch: usize, sort_exprs: Arc<Vec<SortExpr>>) -> Self {
        Self::new_inner(fetch, SortPrograms::new(sort_exprs), None, false)
    }

    pub fn new_with_pool(
        fetch: usize,
        compiled: Arc<SortPrograms>,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let use_columnar = fetch > 64
            && !compiled.exprs.is_empty()
            && memory_pool
                .as_ref()
                .is_none_or(|p| !p.is_bounded() || p.limit_bytes() >= 256 << 10);
        Self::new_inner(fetch, compiled, memory_pool, use_columnar)
    }

    /// Creates a `LocalTopNState` backed by the unboxed columnar candidate buffer regardless of
    /// `fetch` size.
    #[cfg(feature = "test-utils")]
    pub fn new_columnar_with_pool(
        fetch: usize,
        compiled: Arc<SortPrograms>,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let use_columnar = !compiled.exprs.is_empty();
        Self::new_inner(fetch, compiled, memory_pool, use_columnar)
    }

    fn new_inner(
        fetch: usize,
        compiled: Arc<SortPrograms>,
        memory_pool: Option<Arc<MemoryPool>>,
        use_columnar: bool,
    ) -> Self {
        Self {
            fetch,
            compiled,
            heap: BinaryHeap::new(),
            columnar: use_columnar.then(topn::ColumnarTopN::new),
            slots: MemoryReservation::new(memory_pool.clone(), "TopN heap slots"),
            headroom: MemoryReservation::new(memory_pool.clone(), "TopN spill headroom"),
            reservation: MemoryReservation::new(memory_pool, "TopNExec"),
            fallback: None,
            sorting: false,
            cancelled: None,
            cutoff: None,
            global: None,
            cutoff_version: 0,
            counters: TopNCounters::default(),
        }
    }

    pub fn with_cancellation(
        mut self,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Self {
        self.cancelled = cancelled;
        self
    }

    pub fn with_fallback(mut self, sort: Option<LocalSortState>) -> Self {
        self.fallback = sort.map(Box::new);
        self
    }

    /// Share this driver's `fetch`-th primary key with the other drivers and scans of the
    /// same TopN, and skip rows that sort after theirs.
    pub fn with_cutoff(mut self, cutoff: Option<Arc<TopNCutoff>>) -> Self {
        self.cutoff = cutoff;
        self
    }

    fn refresh_global_cutoff(&mut self) {
        if let Some(cutoff) = &self.cutoff {
            let version = cutoff.version();
            if version != self.cutoff_version {
                self.cutoff_version = version;
                self.global = cutoff.current();
            }
        }
    }

    /// Ingestion is over: drop this driver's handles on the shared cutoff so the published
    /// value's charge is released before the final merge.
    fn release_cutoff(&mut self) {
        self.cutoff = None;
        self.global = None;
    }

    /// Grows the heap's allocation to hold `needed` candidates. The new allocation is
    /// charged before it exists, while the old one is still charged, since both are live
    /// while the heap moves.
    fn reserve_heap(&mut self, needed: usize) -> exn::Result<(), ExecError> {
        let capacity = self.heap.capacity();
        if needed <= capacity {
            return Ok(());
        }
        let target = needed.max(capacity.saturating_mul(2).min(self.fetch));
        self.slots.try_grow(target.saturating_mul(HEAP_SLOT))?;
        self.heap.reserve_exact(target - self.heap.len());
        self.slots
            .try_resize((self.heap.capacity() - self.heap.len()).saturating_mul(HEAP_SLOT))
    }

    /// Releases the charge of heap slots that candidates now occupy.
    fn release_used_slots(&mut self) {
        let free = (self.heap.capacity() - self.heap.len()).saturating_mul(HEAP_SLOT);
        self.slots.shrink(self.slots.bytes().saturating_sub(free));
    }

    /// Selects this slice's winners before copying any row. Rows that sort after the shared
    /// cutoff or the retained `fetch`-th row are rejected by their keys alone, compared in
    /// place. At most `fetch` survivors are selected, then copied into the heap while the
    /// rows they evict stay charged.
    ///
    /// Memory is charged before it is allocated: each key is evaluated under the pool's
    /// bounded evaluation scope, and its flattening workspace is charged before it is
    /// flattened; the candidate and eviction lists and any heap growth are charged before
    /// they grow; the fixed size of every entering row is charged before any is copied, and
    /// each row's variable-width bytes, read from the vectors without copying, before that
    /// row is copied. A refused charge leaves the heap and its reservations exactly as before
    /// the slice, so the caller can retry a smaller slice or spill.
    pub fn ingest_heap(
        &mut self,
        input: (&RowVector, usize, usize),
        preserve_dictionaries: bool,
        referenced: &[bool],
        evaluated_keys: &mut usize,
        key_oom: &mut bool,
    ) -> exn::Result<(), ExecError> {
        let mut scratch = MemoryReservation::new(self.reservation.pool().cloned(), "TopN keys");
        let (source, start, len) = input;
        let slice;
        let batch = if len == source.num_rows {
            source
        } else {
            slice = crate::operators::window::slice_referenced_columns(
                source,
                start,
                len,
                referenced,
                &mut scratch,
            )?;
            &slice
        };
        let mut seen = input_allocations(batch);
        let compacted;
        let eval_batch = if preserve_dictionaries {
            compacted = note_key_oom(
                compact_dictionary_columns(
                    batch,
                    batch.selection.as_ref(),
                    referenced,
                    &mut scratch,
                    &mut seen,
                    None,
                ),
                key_oom,
            )?;
            &compacted
        } else {
            batch
        };
        let exprs = Arc::clone(&self.compiled.exprs);
        let mut flat: Vec<FlatVector> = Vec::with_capacity(exprs.len());
        for index in 0..exprs.len() {
            let live = scratch.bytes();
            let eval_scope = scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
            let value = note_key_oom(
                self.compiled
                    .eval_one(index, eval_batch, preserve_dictionaries),
                key_oom,
            )?;
            *evaluated_keys = index + 1;
            let mut temporary = goose_ir::hash::TableSet::default();
            let mut peak = live;
            value.visit_allocations(&mut |id, bytes| {
                if !seen.contains(&id) && temporary.insert(id) {
                    peak = peak.saturating_add(bytes);
                }
            });
            note_key_oom(scratch.absorb_eval_scope_resize(eval_scope, peak), key_oom)?;
            // A constant flattens to one copy of its value plus a view per row.
            note_key_oom(
                scratch.try_grow(crate::operators::window::flatten_workspace_bytes(&value)),
                key_oom,
            )?;
            let key = value.try_to_flat_shared().map_err(ExecError::from_vector)?;
            drop(value);
            let mut retained = live;
            key.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    retained = retained.saturating_add(bytes);
                }
            });
            note_key_oom(scratch.try_resize(retained), key_oom)?;
            flat.push(key);
        }

        let active = batch.active_rows();
        note_key_oom(
            scratch.try_grow(
                active
                    .saturating_mul(std::mem::size_of::<usize>())
                    .saturating_add(exprs.len().saturating_mul(std::mem::size_of::<Vector>())),
            ),
            key_oom,
        )?;
        let keys: Vec<Vector> = flat.iter().cloned().map(Vector::Flat).collect();
        self.refresh_global_cutoff();
        let global = self.global.as_deref().zip(exprs.first());
        let ties = exprs.len() > 1;
        let below = |row: usize, item: &HeapItem| {
            exprs
                .iter()
                .enumerate()
                .map(|(i, se)| compare_vector_row_to_scalar(&keys[i], row, &item.keys[i], se))
                .find(|order| !order.is_eq())
                .unwrap_or(Ordering::Equal)
                .is_lt()
        };

        let worst = (self.heap.len() == self.fetch)
            .then(|| self.heap.peek())
            .flatten();
        let mut candidates: Vec<usize> = Vec::with_capacity(active);
        // Every comparison made is counted, including a row tested against both thresholds.
        let mut comparisons = 0u64;
        let all = goose_vector::SelectivityVector::all(batch.num_rows);
        for row in batch.selection.as_ref().unwrap_or(&all).iter_selected() {
            if let Some((global, primary)) = global {
                comparisons += 1;
                let order = compare_vector_row_to_scalar(&keys[0], row, global.value(), primary);
                if order.is_gt() || (order.is_eq() && !ties) {
                    continue;
                }
            }
            if let Some(worst) = worst {
                comparisons += 1;
                if !below(row, worst) {
                    continue;
                }
            }
            candidates.push(row);
        }
        if !candidates.is_empty() {
            // Equal keys keep input order, so an earlier row wins a tie as it would row by
            // row.
            let order = comparator(&flat, &exprs);
            let calls = std::cell::Cell::new(0u64);
            let cmp = |a: &usize, b: &usize| {
                calls.set(calls.get() + 1);
                order(*a, *b).then_with(|| a.cmp(b))
            };
            if candidates.len() > self.fetch {
                candidates.select_nth_unstable_by(self.fetch - 1, cmp);
                candidates.truncate(self.fetch);
            }
            candidates.sort_unstable_by(cmp);
            comparisons += calls.get();
        }
        self.counters.comparisons = self.counters.comparisons.saturating_add(comparisons);

        // Candidates enter best first. Each one that finds the heap full replaces the
        // current root; an earlier candidate is never evicted by a later one.
        let room = self.fetch - self.heap.len();
        let mut entering = candidates.len().min(room);
        let contenders = candidates.len() - entering;
        let mut evicted: Vec<HeapItem> = Vec::new();
        if contenders > 0 {
            note_key_oom(
                scratch.try_grow(contenders.saturating_mul(HEAP_SLOT)),
                key_oom,
            )?;
            evicted.reserve_exact(contenders);
        }
        let mut entry_comparisons = 0u64;
        for &row in &candidates[entering..] {
            let Some(root) = self.heap.peek() else {
                break;
            };
            entry_comparisons += 1;
            if !below(row, root) {
                break;
            }
            evicted.push(self.heap.pop().expect("peeked TopN root"));
            entering += 1;
        }
        self.counters.comparisons = self.counters.comparisons.saturating_add(entry_comparisons);
        if entering == 0 {
            return Ok(());
        }

        let before = self.reservation.bytes();
        let headroom_before = self.headroom.bytes();
        let spills = self.fallback.is_some();
        let columns = source.schema.len();
        let fixed = heap_candidate_bytes(columns, exprs.len());
        let mut items: Vec<HeapItem> = Vec::new();
        let mut copies = 0u64;
        let charged = (|| -> exn::Result<(), ExecError> {
            scratch.try_grow(entering.saturating_mul(HEAP_SLOT))?;
            self.reserve_heap(self.heap.len() + entering)?;
            self.reservation.try_grow(entering.saturating_mul(fixed))?;
            items.reserve_exact(entering);
            for &row in &candidates[..entering] {
                let variable = keys
                    .iter()
                    .map(|key| value_heap_bytes(key, row))
                    .chain(
                        source
                            .columns
                            .iter()
                            .map(|column| value_heap_bytes(column, start + row)),
                    )
                    .fold(0usize, usize::saturating_add);
                self.reservation.try_grow(variable)?;
                if spills {
                    let room = topn_row_workspace(fixed.saturating_add(variable), columns);
                    if room > self.headroom.bytes() {
                        self.headroom.try_resize(room)?;
                    }
                }
                let item = HeapItem::new(
                    keys.iter().map(|key| key.get_scalar(row)).collect(),
                    source.get_row(start + row),
                    Arc::clone(&exprs),
                );
                copies += 1;
                // Charged sizes are exact for every supported type; cover any excess.
                let excess = item.bytes.saturating_sub(fixed.saturating_add(variable));
                let room = topn_row_workspace(item.bytes, columns);
                items.push(item);
                self.reservation.try_grow(excess)?;
                if spills && room > self.headroom.bytes() {
                    self.headroom.try_resize(room)?;
                }
            }
            Ok(())
        })();
        // Copies made before a refusal still happened.
        self.counters.payload_copies = self.counters.payload_copies.saturating_add(copies);
        if let Err(error) = charged {
            drop(items);
            let grown = self.reservation.bytes().saturating_sub(before);
            self.reservation.shrink(grown);
            let grown = self.headroom.bytes().saturating_sub(headroom_before);
            self.headroom.shrink(grown);
            self.heap.extend(evicted);
            self.release_used_slots();
            // A smaller slice needs less of every charge but the heap's own.
            if error.code == ErrorCode::MemoryLimitExceeded && scratch.bytes() > 0 {
                *key_oom = true;
            }
            return Err(error);
        }
        let removed: usize = evicted.iter().map(|item| item.bytes).sum();
        self.counters.replacements = self
            .counters
            .replacements
            .saturating_add(evicted.len() as u64);
        self.heap.extend(items);
        drop(evicted);
        self.reservation.shrink(removed);
        self.release_used_slots();
        if self.heap.len() == self.fetch
            && let (Some(cutoff), Some(primary)) = (
                &self.cutoff,
                self.heap.peek().and_then(|root| root.keys.first()),
            )
        {
            cutoff.publish(primary);
        }
        Ok(())
    }

    pub fn ingest(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        self.ingest_with(batch, None, None)
    }

    pub(crate) fn ingest_with(
        &mut self,
        batch: &RowVector,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        if self.fetch == 0 || batch.active_rows() == 0 {
            return Ok(());
        }
        let start = Instant::now();
        let result = self.ingest_timed(batch, cancelled, parent_cancelled);
        self.counters.ingest_ns = self
            .counters
            .ingest_ns
            .saturating_add(start.elapsed().as_nanos() as u64);
        result
    }

    /// Moves every candidate to the spill fallback, which takes the rest of the input.
    fn switch_to_sort(
        &mut self,
        schema: &Arc<Schema>,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let sort = self.fallback.as_mut().expect("spill fallback");
        if let Some(columnar) = &mut self.columnar {
            columnar.drain_to_sort(sort, &mut self.reservation, cancelled, parent_cancelled)?;
            self.headroom.clear();
            self.slots.clear();
            self.sorting = true;
            return Ok(());
        }
        let candidates = sort_candidates(std::mem::take(&mut self.heap), &|| {
            merge::check_sort_cancelled(cancelled, parent_cancelled)
        })?;
        let headroom = std::mem::replace(
            &mut self.headroom,
            MemoryReservation::new(self.reservation.pool().cloned(), "TopN spill headroom"),
        );
        spill_topn_candidates(
            sort,
            schema,
            candidates,
            &mut self.reservation,
            headroom,
            cancelled,
            parent_cancelled,
        )?;
        self.slots.clear();
        self.sorting = true;
        Ok(())
    }

    fn ingest_timed(
        &mut self,
        batch: &RowVector,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let self_cancelled = self.cancelled.clone();
        let eff_cancelled = cancelled.or(self_cancelled.as_deref());
        merge::check_sort_cancelled(eff_cancelled, parent_cancelled)?;
        if self.sorting {
            return self
                .fallback
                .as_mut()
                .expect("TopN switched to Sort")
                .ingest_unmetered_with(batch.clone(), eff_cancelled, parent_cancelled);
        }

        let fallible_ops: Vec<usize> = self
            .compiled
            .exprs
            .iter()
            .map(|s| count_fallible_ops(&s.expr, &batch.schema))
            .collect();
        let compact;
        let batch = if batch.selection.is_some() && fallible_ops.iter().any(|&c| c > 0) {
            compact = batch.compact();
            &compact
        } else {
            batch
        };
        let referenced =
            exprs_referenced_columns(self.compiled.exprs.iter().map(|s| &s.expr), &batch.schema);
        let bounded = self.reservation.pool().is_some_and(|p| p.is_bounded());
        let mut slice_safe = fallible_ops.iter().sum::<usize>() <= 1;
        let mut start = 0;
        let mut step = batch.num_rows;
        while start < batch.num_rows {
            merge::check_sort_cancelled(eff_cancelled, parent_cancelled)?;
            let len = step.min(batch.num_rows - start);
            let is_full = start == 0 && len == batch.num_rows;
            let mut evaluated_keys = 0;
            let mut key_oom = false;
            // A refused slice leaves the heap as it was, so the fallback resumes at `start`.
            let slice_result = if self.columnar.is_some() {
                self.refresh_global_cutoff();
                let global = self.global.clone();
                let cutoff_out = self.cutoff.clone();
                let compiled = Arc::clone(&self.compiled);
                let fetch = self.fetch;
                let columnar = self.columnar.as_mut().expect("checked columnar");
                columnar.ingest_slice(
                    (batch, start, len),
                    &topn::TopNIngestSpec {
                        fetch,
                        compiled: &compiled,
                        preserve_dictionaries: bounded || !is_full,
                        referenced: &referenced,
                        global: global.as_deref(),
                        cutoff_out: cutoff_out.as_ref(),
                    },
                    &mut self.reservation,
                    &mut topn::TopNIngestStats {
                        counters: &mut self.counters,
                        evaluated_keys: &mut evaluated_keys,
                        key_oom: &mut key_oom,
                    },
                )
            } else {
                self.ingest_heap(
                    (batch, start, len),
                    bounded || !is_full,
                    &referenced,
                    &mut evaluated_keys,
                    &mut key_oom,
                )
            };
            match slice_result {
                Ok(()) => {
                    start += len;
                    step = len;
                }
                Err(error)
                    if error.code == ErrorCode::MemoryLimitExceeded && key_oom && len > 1 =>
                {
                    if !slice_safe && is_full {
                        let remaining_ops: usize = fallible_ops[evaluated_keys..].iter().sum();
                        if remaining_ops <= 1 {
                            slice_safe = true;
                        } else {
                            let mut validated = evaluated_keys;
                            match validate_fallible_keys_in_order(
                                &self.compiled,
                                std::slice::from_ref(batch),
                                &mut validated,
                                self.reservation.pool(),
                                &referenced,
                                eff_cancelled,
                                parent_cancelled,
                            ) {
                                Ok(()) => slice_safe = true,
                                Err(err) if err.code != ErrorCode::MemoryLimitExceeded => {
                                    return Err(err);
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    if slice_safe {
                        step = (len / 2).max(1);
                    } else if self.fallback.is_some() {
                        self.switch_to_sort(&batch.schema, eff_cancelled, parent_cancelled)?;
                        return ingest_fallback_suffix(
                            self.fallback.as_mut().expect("spill fallback"),
                            batch,
                            start,
                            self.reservation.pool(),
                            eff_cancelled,
                            parent_cancelled,
                        );
                    } else {
                        return Err(error);
                    }
                }
                Err(error)
                    if error.code == ErrorCode::MemoryLimitExceeded && self.fallback.is_some() =>
                {
                    self.switch_to_sort(&batch.schema, eff_cancelled, parent_cancelled)?;
                    return ingest_fallback_suffix(
                        self.fallback.as_mut().expect("spill fallback"),
                        batch,
                        start,
                        self.reservation.pool(),
                        eff_cancelled,
                        parent_cancelled,
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// Builds a batch from candidates' output rows, moving each value out of its candidate
/// rather than copying it.
fn topn_batch(items: &mut [HeapItem], schema: &Arc<Schema>) -> exn::Result<RowVector, ExecError> {
    let mut cols = Vec::with_capacity(schema.len());
    for (index, field) in schema.fields.iter().enumerate() {
        let scalars: Vec<ScalarValue> = items
            .iter_mut()
            .map(|item| {
                std::mem::replace(
                    &mut item.row[index],
                    ScalarValue::Null(field.data_type.clone()),
                )
            })
            .collect();
        let column =
            Vector::from_scalars(&field.data_type, &scalars).map_err(ExecError::from_vector)?;
        cols.push(column);
    }
    RowVector::new_with_rows(Arc::clone(schema), cols, items.len()).map_err(ExecError::from_vector)
}

/// Memory converting `items` to a batch needs beyond the candidates themselves: their
/// slots in the chunk being converted, one column's scalar list, and the output vectors,
/// which hold no more than the candidates' own bytes plus each column's handles.
pub fn topn_batch_workspace(items: &[HeapItem]) -> usize {
    let columns = items.first().map_or(0, |item| item.row.len());
    items
        .iter()
        .map(|item| item.bytes)
        .fold(0usize, usize::saturating_add)
        .saturating_add(
            items
                .len()
                .saturating_mul(HEAP_SLOT + std::mem::size_of::<ScalarValue>()),
        )
        .saturating_add(columns.saturating_mul(TOPN_COLUMN_HANDLE))
}

/// A converted column's handles: its vector and the shared pointer holding it.
const TOPN_COLUMN_HANDLE: usize = std::mem::size_of::<Vector>() + 4 * std::mem::size_of::<usize>();

/// The conversion workspace of a one-row chunk of a candidate of `bytes` over `columns`.
fn topn_row_workspace(bytes: usize, columns: usize) -> usize {
    bytes
        .saturating_add(HEAP_SLOT + std::mem::size_of::<ScalarValue>())
        .saturating_add(columns.saturating_mul(TOPN_COLUMN_HANDLE))
}

fn ingest_fallback_suffix(
    sort: &mut LocalSortState,
    batch: &RowVector,
    resume: usize,
    pool: Option<&Arc<MemoryPool>>,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    if resume >= batch.num_rows {
        return Ok(());
    }
    if resume == 0 {
        return sort.ingest_unmetered_with(batch.clone(), cancelled, parent_cancelled);
    }
    // `resume > 0` only happens after every key on the full batch has already
    // been validated (or `slice_safe` is true), so chunking the remaining suffix
    // preserves error precedence while bounding the broadcast zero-index buffer.
    let budget_rows = pool
        .map(|p| (p.limit_bytes() / 8 / size_of::<u32>()).max(1))
        .unwrap_or(usize::MAX);
    let max_chunk = sort.spill_batch_size().max(1).min(budget_rows);
    let mut pos = resume;
    let mut chunk = max_chunk;
    while pos < batch.num_rows {
        merge::check_sort_cancelled(cancelled, parent_cancelled)?;
        let len = chunk.min(batch.num_rows - pos);
        let (slice, _charge) = match spill_slice(batch, pos, len, pool) {
            Ok(sliced) => sliced,
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && len > 1 => {
                chunk = len.div_ceil(2);
                continue;
            }
            Err(err) => return Err(err),
        };
        sort.ingest_unmetered_with(slice, cancelled, parent_cancelled)?;
        pos += len;
        chunk = len.saturating_mul(2).min(max_chunk);
    }
    Ok(())
}

/// Writes candidates, sorted best first, as one ordered spill run. Each chunk's conversion
/// workspace is charged before the chunk is converted, halving the chunk while the charge
/// is refused, and the candidates' own bytes are released once their chunk is converted.
/// `reservation` holds every candidate's `bytes`; their slots in `sorted` stay charged until
/// the whole run is written, since that allocation lives until then. `headroom`, held for
/// the largest candidate's one-row conversion while the candidates were collected, is kept
/// as the workspace's floor, so the run can always proceed a row at a time.
fn spill_topn_candidates(
    sort: &mut LocalSortState,
    schema: &Arc<Schema>,
    sorted: Vec<HeapItem>,
    reservation: &mut MemoryReservation,
    headroom: MemoryReservation,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    let mut workspace = headroom;
    let floor = workspace.bytes();
    let max_rows = sort.spill_batch_size().max(1);
    let mut items = sorted.into_iter();
    let batches = std::iter::from_fn(|| {
        // The previous batch has been written and dropped by now.
        let remaining = items.as_mut_slice();
        if remaining.is_empty() {
            return None;
        }
        let mut rows = max_rows.min(remaining.len());
        loop {
            let need = topn_batch_workspace(&remaining[..rows]).max(floor);
            match workspace.try_resize(need) {
                Ok(()) => break,
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && rows > 1 => {
                    rows /= 2;
                }
                Err(err) => return Some(Err(err)),
            }
        }
        let batch = topn_batch(&mut remaining[..rows], schema);
        let converted = remaining[..rows]
            .iter()
            .map(|item| item.bytes - HEAP_SLOT)
            .fold(0usize, usize::saturating_add);
        items.by_ref().take(rows).for_each(drop);
        reservation.shrink(converted);
        Some(batch)
    });
    sort.spill_ordered_batches(batches, cancelled, parent_cancelled)?;
    reservation.clear();
    Ok(())
}

pub(crate) fn topn_sort_fallback(
    params: &FinishSortParams<'_>,
    runtime: Arc<dyn SpillRuntime>,
    compiled: Arc<SortPrograms>,
) -> LocalSortState {
    LocalSortState::with_programs(
        params.schema.clone(),
        compiled,
        params.batch_size,
        params.memory_pool.clone(),
        Some(runtime),
        params.metrics.clone(),
    )
}

/// The merged candidates, or sorts that finish a merge that spilled.
pub(crate) enum MergedTopN {
    Done(BatchStream),
    Spilled(Vec<LocalSortState>),
}

/// Merges the driver candidates and records the TopN work counters on `params.metrics`.
///
/// Driver ingestion and the merge, up to any spilled sort that finishes it, are this
/// operator's wall time, and the merge is measured once for both. A spilled merge adds the
/// time of the sort that finishes it.
pub fn merge_topn_states(
    mut states: Vec<LocalTopNState>,
    params: FinishSortParams<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let start = crate::engine::ProfileStart::now();
    let metrics = Arc::clone(params.metrics);
    let mut counters = TopNCounters::default();
    for state in &mut states {
        counters.merge(&state.counters);
        state.release_cutoff();
    }
    let merged = merge_topn_candidates(states, &params, &mut counters);
    counters.merge_ns = start.elapsed_ns();
    metrics.add_wall_ns(counters.ingest_ns.saturating_add(counters.merge_ns));
    metrics.record_topn(&counters);
    match merged? {
        MergedTopN::Done(stream) => Ok(stream),
        MergedTopN::Spilled(sorts) => finish_sort_states(sorts, params),
    }
}

fn spill_topn_states(
    states: Vec<LocalTopNState>,
    params: &FinishSortParams<'_>,
    runtime: Option<&Arc<dyn SpillRuntime>>,
    compiled: &Arc<SortPrograms>,
    check: &impl Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<MergedTopN, ExecError> {
    let mut sort_states = Vec::with_capacity(states.len());
    for state in states {
        let LocalTopNState {
            heap,
            mut columnar,
            fallback,
            mut reservation,
            mut slots,
            headroom,
            ..
        } = state;
        let mut sort = match fallback {
            Some(sort) => *sort,
            None => {
                let runtime = runtime.expect("spilling TopN states requires a spill runtime");
                topn_sort_fallback(params, Arc::clone(runtime), Arc::clone(compiled))
            }
        };
        if let Some(col) = &mut columnar {
            col.drain_to_sort(
                &mut sort,
                &mut reservation,
                params.cancelled,
                params.parent_cancelled,
            )?;
            drop(headroom);
        } else {
            spill_topn_candidates(
                &mut sort,
                &params.schema,
                sort_candidates(heap, check)?,
                &mut reservation,
                headroom,
                params.cancelled,
                params.parent_cancelled,
            )?;
        }
        slots.clear();
        sort_states.push(sort);
    }
    Ok(MergedTopN::Spilled(sort_states))
}

fn merge_topn_candidates(
    states: Vec<LocalTopNState>,
    params: &FinishSortParams<'_>,
    counters: &mut TopNCounters,
) -> exn::Result<MergedTopN, ExecError> {
    let fetch = params.fetch.expect("TopN always has a fetch bound");
    if fetch == 0 || states.is_empty() {
        return Ok(MergedTopN::Done(BatchStream::default()));
    }
    let check = || merge::check_sort_cancelled(params.cancelled, params.parent_cancelled);
    let compiled = states[0].compiled.clone();
    if states.iter().any(|state| state.sorting) {
        return spill_topn_states(
            states,
            params,
            params.spill_runtime.as_ref(),
            &compiled,
            &check,
        );
    }

    let mut charge = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
    if states.iter().all(|state| state.columnar.is_some()) {
        let mut chunks = Vec::new();
        for mut state in states {
            let bytes = state.reservation.bytes();
            charge.take_charge(&mut state.reservation, bytes)?;
            if let Some(col) = &mut state.columnar
                && !col.is_empty()
            {
                chunks.extend(col.take_chunks());
            }
        }
        return topn::merge_columnar_chunks(chunks, charge, compiled, params, counters, &check);
    }

    // Release empty driver states before charging merge memory so their free heap slots
    // and headroom cannot crowd out a tight query memory pool.
    let mut non_empty: Vec<LocalTopNState> = states
        .into_iter()
        .filter(|state| !state.heap.is_empty())
        .collect();
    if non_empty.is_empty() {
        return Ok(MergedTopN::Done(BatchStream::default()));
    }

    let (combined, headroom) = if non_empty.len() == 1 {
        // Single non-empty driver heap: reuse its backing allocation in place instead of
        // allocating a duplicate `capacity * HEAP_SLOT` merge heap.
        check()?;
        let LocalTopNState {
            heap,
            mut reservation,
            mut slots,
            headroom,
            ..
        } = non_empty.pop().expect("single non-empty driver state");
        let res_bytes = reservation.bytes();
        let slot_bytes = slots.bytes();
        charge.take_charge(&mut reservation, res_bytes)?;
        charge.take_charge(&mut slots, slot_bytes)?;
        (heap, headroom)
    } else {
        // `charge` holds the merged heap's whole allocation, charged before it exists, plus
        // each merged candidate's bytes apart from its slot.
        let capacity = non_empty
            .iter()
            .map(|state| state.heap.len())
            .fold(0usize, usize::saturating_add)
            .min(fetch);
        if let Err(error) = charge.try_grow(capacity.saturating_mul(HEAP_SLOT)) {
            if error.code == ErrorCode::MemoryLimitExceeded
                && let Some(runtime) = params.spill_runtime.as_ref()
            {
                drop(charge);
                return spill_topn_states(non_empty, params, Some(runtime), &compiled, &check);
            }
            return Err(error);
        }
        let mut combined: BinaryHeap<HeapItem> = BinaryHeap::with_capacity(capacity);
        let mut steps = 0usize;
        // The largest driver headroom covers converting any one candidate.
        let mut headroom =
            MemoryReservation::new(params.memory_pool.clone(), "TopN spill headroom");
        for state in non_empty {
            // A driver heap's allocation lives until all its candidates have moved out, so each
            // candidate's slot there stays charged to `reservation` and the free ones to `_slots`.
            let LocalTopNState {
                heap,
                mut reservation,
                slots: _slots,
                headroom: driver_headroom,
                ..
            } = state;
            if driver_headroom.bytes() > headroom.bytes() {
                headroom = driver_headroom;
            }
            for item in heap {
                steps += 1;
                if steps.is_multiple_of(256) {
                    check()?;
                }
                let payload = item.bytes - HEAP_SLOT;
                if combined.len() == fetch {
                    let worst = combined.peek().expect("full TopN heap");
                    counters.comparisons = counters.comparisons.saturating_add(1);
                    if !item.cmp(worst).is_lt() {
                        reservation.shrink(payload);
                        continue;
                    }
                    counters.replacements = counters.replacements.saturating_add(1);
                    let worst = combined.pop().expect("full TopN heap");
                    charge.shrink(worst.bytes - HEAP_SLOT);
                }
                charge.take_charge(&mut reservation, payload)?;
                combined.push(item);
            }
        }
        (combined, headroom)
    };

    let sorted = sort_candidates(combined, &check)?;
    let chunk_rows = params.batch_size.max(1);
    let skip = params.skip.min(sorted.len());
    let workspace = sorted[skip..]
        .chunks(chunk_rows)
        .map(topn_batch_workspace)
        .max()
        .unwrap_or_default();
    let mut workspace_reservation = headroom;
    let floor = workspace_reservation.bytes();
    if let Err(error) = workspace_reservation.try_resize(workspace.max(floor)) {
        if error.code != ErrorCode::MemoryLimitExceeded {
            return Err(error);
        }
        let Some(runtime) = params.spill_runtime.clone() else {
            return Err(error);
        };
        let mut sort = topn_sort_fallback(params, runtime, compiled);
        spill_topn_candidates(
            &mut sort,
            &params.schema,
            sorted,
            &mut charge,
            workspace_reservation,
            params.cancelled,
            params.parent_cancelled,
        )?;
        return Ok(MergedTopN::Spilled(vec![sort]));
    }

    let mut out = SpillableBatchBuffer::new(
        params.memory_pool.clone(),
        params.spill_runtime.clone(),
        params.metrics.clone(),
        "TopNOutput",
    );
    let mut items = sorted.into_iter();
    let skipped_bytes = items
        .by_ref()
        .take(skip)
        .map(|item| item.bytes - HEAP_SLOT)
        .fold(0usize, usize::saturating_add);
    charge.shrink(skipped_bytes);
    let mut batch = Vec::with_capacity(chunk_rows.min(fetch));
    loop {
        check()?;
        batch.extend(items.by_ref().take(chunk_rows));
        if batch.is_empty() {
            break;
        }
        let values = topn_batch(&mut batch, &params.schema)?;
        if crate::flow::is_active() {
            params
                .metrics
                .add_output_bytes(values.decoded_bytes() as u64);
        }
        let released = batch
            .iter()
            .map(|item| item.bytes - HEAP_SLOT)
            .fold(0usize, usize::saturating_add);
        batch.clear();
        charge.shrink(released);
        out.push(values)?;
    }
    let out = out.finish()?;
    params.metrics.add_rows_out(out.num_rows() as u64);
    params.metrics.add_batches_out(out.num_batches() as u64);
    Ok(MergedTopN::Done(out))
}
