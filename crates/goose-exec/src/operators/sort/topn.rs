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

//! Unboxed columnar `TopN` candidate buffer.
//!
//! Surviving candidates are kept in compact columnar [`RowVector`] chunks alongside their flat
//! sort-key columns. Incoming batches are filtered in place against both the shared `TopNCutoff`
//! and the local `fetch`-th boundary (using a lossless `u64` normalized key when available, or
//! direct flat-column comparison otherwise). Buffered chunks are compacted down to at most `fetch`
//! sorted rows whenever buffered rows reach the compaction threshold (which scales with `fetch`
//! under bounded memory pools), keeping memory bounded without per-row scalar boxing.

use std::cmp::Ordering;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::TopNCounters;
use crate::operators::ordering::comparator;
use crate::operators::sort::FinishSortParams;
use crate::operators::sort::LocalSortState;
use crate::operators::sort::SortPrograms;
use crate::operators::sort::compare_vector_row_to_scalar;
use crate::operators::sort::cutoff;
use crate::operators::sort::gather_chunk_from_batches;
use crate::operators::sort::input_allocations;
use crate::operators::sort::merge;
use crate::operators::sort::note_key_oom;
use crate::operators::sort::programs::FlatKeyEvalState;
use crate::operators::sort::radix;
use crate::primitives::workspace::slice_referenced_columns;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub(crate) struct TopNIngestSpec<'a> {
    pub(crate) fetch: usize,
    pub(crate) compiled: &'a SortPrograms,
    pub(crate) preserve_dictionaries: bool,
    pub(crate) referenced: &'a [bool],
    pub(crate) global: Option<&'a cutoff::PublishedCutoff>,
    pub(crate) cutoff_out: Option<&'a Arc<cutoff::TopNCutoff>>,
}

pub(crate) struct TopNIngestStats<'a> {
    pub(crate) counters: &'a mut TopNCounters,
    pub(crate) evaluated_keys: &'a mut usize,
    pub(crate) key_oom: &'a mut bool,
}

/// One retained columnar chunk of TopN candidates with its evaluated flat sort keys.
pub(crate) struct RetainedChunk {
    pub(crate) rows: RowVector,
    pub(crate) keys: Vec<FlatVector>,
    pub(crate) bytes: usize,
}

impl RetainedChunk {
    fn unique_bytes(rows: &RowVector, keys: &[FlatVector]) -> usize {
        let mut seen = goose_ir::hash::TableSet::default();
        let mut total = size_of::<Self>()
            .saturating_add(rows.columns.capacity().saturating_mul(size_of::<Vector>()))
            .saturating_add(keys.len().saturating_mul(size_of::<FlatVector>()));
        rows.visit_allocations(|id, bytes| {
            if seen.insert(id) {
                total = total.saturating_add(bytes);
            }
        });
        for key in keys {
            key.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    total = total.saturating_add(bytes);
                }
            });
        }
        total
    }
}

/// Columnar TopN state owned by a single pipeline driver.
pub(crate) struct ColumnarTopN {
    chunks: Vec<RetainedChunk>,
    total_rows: usize,
    /// True when `chunks[0]` is compacted and sorted best-first with exact length `fetch`, so
    /// row `fetch - 1` of `chunks[0]` is a valid local pruning boundary.
    has_local_cutoff: bool,
    /// Cached lossless `u64` boundary key for fixed-width non-null sort keys (`<= 8` bytes).
    cutoff_u64: Option<(radix::KeyLayout, u64)>,
}

impl ColumnarTopN {
    pub(crate) fn new() -> Self {
        Self {
            chunks: Vec::new(),
            total_rows: 0,
            has_local_cutoff: false,
            cutoff_u64: None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.total_rows == 0
    }

    pub(crate) fn is_single_sorted_chunk(&self) -> bool {
        self.chunks.len() == 1 && self.has_local_cutoff
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn total_rows(&self) -> usize {
        self.total_rows
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.chunks.iter().map(|c| c.bytes).sum()
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn chunks(&self) -> &[RetainedChunk] {
        &self.chunks
    }

    pub(crate) fn take_chunks(&mut self) -> Vec<RetainedChunk> {
        self.total_rows = 0;
        self.has_local_cutoff = false;
        self.cutoff_u64 = None;
        std::mem::take(&mut self.chunks)
    }

    /// Compacts retained chunks to at most `fetch` rows sorted best-first, refreshing the local
    /// cutoff and returning the primary key of the `fetch`-th row when full.
    fn compact(
        &mut self,
        fetch: usize,
        exprs: &[SortExpr],
        reservation: &mut MemoryReservation,
        counters: &mut TopNCounters,
    ) -> exn::Result<Option<ScalarValue>, ExecError> {
        if self.chunks.is_empty() || self.total_rows == 0 {
            return Ok(None);
        }
        let total = self.total_rows;
        let keep = total.min(fetch);
        let schema = Arc::clone(&self.chunks[0].rows.schema);
        let (rows_vec, keys_vec, offsets) = Self::build_multi_views(&self.chunks);
        let selections: Vec<Option<Vec<u32>>> = vec![None; self.chunks.len()];
        let tie_cmp = |a: u32, b: u32| compare_multi_keys(&keys_vec, &offsets, a, b, exprs);

        let selected = match radix::try_radix_sort_multi_batch(
            &radix::MultiBatchRadixKeys {
                batch_keys: &keys_vec,
                batch_selections: &selections,
                batch_offsets: &offsets,
                total_rows: total,
            },
            exprs,
            radix::RadixSortRange {
                start: 0,
                end: keep,
                drivers: 1,
            },
            reservation,
            &tie_cmp,
        )? {
            Some(sel) => sel,
            None => select_multi_fallback(&keys_vec, &offsets, total, keep, exprs, counters),
        };

        // Fast path: if every selected row is already the exact contiguous contents of a single
        // existing chunk in order (always true for `fetch == 1` and for any sorted full-batch
        // replacement), keep that chunk in place and drop all losers with zero extra allocation.
        if let Some(bi) = self.chunks.iter().enumerate().find_map(|(bi, chunk)| {
            let base = offsets[bi] as u32;
            (chunk.rows.num_rows == keep
                && selected
                    .iter()
                    .enumerate()
                    .all(|(i, &g)| g == base + i as u32))
            .then_some(bi)
        }) {
            let survivor = self.chunks.swap_remove(bi);
            let old_bytes: usize = self.chunks.iter().map(|c| c.bytes).sum();
            self.chunks.clear();
            self.chunks.push(survivor);
            reservation.shrink(old_bytes.min(reservation.bytes()));
        } else {
            let bounded = reservation.pool().is_some_and(|p| p.is_bounded());
            let gathered =
                gather_chunk_from_batches(&rows_vec, &schema, &offsets, &selections, &selected)?;
            let compacted_rows = if bounded {
                gathered.into_detached_slabs()
            } else {
                gathered.into_compact()
            };
            let compacted_keys = gather_keys_from_chunks(&keys_vec, &offsets, &selected)?;
            let new_bytes = RetainedChunk::unique_bytes(&compacted_rows, &compacted_keys);
            // Both old and new chunks are live briefly while replacing; charge `new_bytes` before
            // releasing old chunks so peak pool accounting remains conservative.
            reservation.try_grow(new_bytes)?;
            let old_bytes: usize = self.chunks.iter().map(|c| c.bytes).sum();
            self.chunks.clear();
            self.chunks.push(RetainedChunk {
                rows: compacted_rows,
                keys: compacted_keys,
                bytes: new_bytes,
            });
            reservation.shrink(old_bytes.min(reservation.bytes()));
        }
        self.total_rows = keep;
        self.has_local_cutoff = keep == fetch;
        counters.replacements = counters.replacements.saturating_add((total - keep) as u64);
        self.refresh_local_cutoff_u64(fetch, exprs);
        let published = self
            .has_local_cutoff
            .then(|| self.chunks[0].keys.first().map(|k| k.get_scalar(fetch - 1)))
            .flatten();
        Ok(published)
    }

    fn refresh_local_cutoff_u64(&mut self, fetch: usize, exprs: &[SortExpr]) {
        self.cutoff_u64 = None;
        if !self.has_local_cutoff || exprs.is_empty() {
            return;
        }
        let keys = &self.chunks[0].keys;
        if let Some(layout) = radix::KeyLayout::plan_with_cap(keys, exprs, 8)
            && layout.exact
            && layout.cols.iter().all(|c| {
                !c.has_nulls
                    && !matches!(
                        c.encoding,
                        radix::ColEncoding::BytesExact { .. }
                            | radix::ColEncoding::BytesPrefix { .. }
                    )
            })
        {
            let key = layout.encode_row_u64(keys, fetch - 1);
            self.cutoff_u64 = Some((layout, key));
        }
    }

    fn build_multi_views(
        chunks: &[RetainedChunk],
    ) -> (Vec<RowVector>, Vec<Vec<FlatVector>>, Vec<usize>) {
        let mut rows_vec = Vec::with_capacity(chunks.len());
        let mut keys_vec = Vec::with_capacity(chunks.len());
        let mut offsets = Vec::with_capacity(chunks.len() + 1);
        offsets.push(0usize);
        for chunk in chunks {
            rows_vec.push(chunk.rows.clone());
            keys_vec.push(chunk.keys.clone());
            offsets.push(offsets.last().unwrap() + chunk.rows.num_rows);
        }
        (rows_vec, keys_vec, offsets)
    }

    /// Ingests one slice of `source`, filtering out dominated rows in place and retaining only
    /// surviving rows in columnar form.
    pub(crate) fn ingest_slice(
        &mut self,
        input: (&RowVector, usize, usize),
        spec: &TopNIngestSpec<'_>,
        reservation: &mut MemoryReservation,
        stats: &mut TopNIngestStats<'_>,
    ) -> exn::Result<(), ExecError> {
        let TopNIngestSpec {
            fetch,
            compiled,
            preserve_dictionaries,
            referenced,
            global,
            cutoff_out,
        } = *spec;
        let counters = &mut *stats.counters;
        let evaluated_keys = &mut *stats.evaluated_keys;
        let key_oom = &mut *stats.key_oom;
        let exprs = Arc::clone(&compiled.exprs);
        if exprs.is_empty() && self.has_local_cutoff {
            return Ok(());
        }

        let bounded = reservation.pool().is_some_and(|p| p.is_bounded());
        let mut scratch = MemoryReservation::new(reservation.pool().cloned(), "TopN keys");
        let (source, start, len) = input;
        let slice;
        let batch = if len == source.num_rows {
            source
        } else {
            slice = slice_referenced_columns(source, start, len, referenced, &mut scratch)?;
            &slice
        };
        let mut live = scratch.bytes();
        let mut seen = input_allocations(batch);
        let flat = note_key_oom(
            compiled.flat_tracking_in(
                batch,
                1,
                &mut scratch,
                FlatKeyEvalState {
                    live: &mut live,
                    seen: &mut seen,
                    evaluated_keys,
                    preserve_dictionaries,
                    referenced: Some(referenced),
                },
            ),
            key_oom,
        )?;

        let active = batch.active_rows();
        note_key_oom(
            scratch.try_grow(
                active
                    .saturating_mul(size_of::<u32>())
                    .saturating_add(exprs.len().saturating_mul(size_of::<Vector>())),
            ),
            key_oom,
        )?;
        let global_primary = global.zip(exprs.first());
        let global_vec = global_primary.map(|_| Vector::Flat(flat[0].clone()));
        let ties = exprs.len() > 1;

        // Check whether the ultra-fast fixed-width u64 local cutoff applies to this batch.
        let fast_u64 = self.cutoff_u64.as_ref().and_then(|(layout, cutoff_key)| {
            let compatible = layout
                .cols
                .iter()
                .all(|c| flat[c.col_index].nulls().is_none());
            compatible.then_some((layout, *cutoff_key))
        });

        let mut candidates: Vec<u32> = Vec::with_capacity(active);
        let mut comparisons = 0u64;
        let all = goose_vector::SelectivityVector::all(batch.num_rows);
        let selected_iter = batch.selection.as_ref().unwrap_or(&all).iter_selected();
        if let Some((layout, cutoff_key)) = fast_u64 {
            for row in selected_iter {
                if let Some((g, primary)) = global_primary {
                    comparisons += 1;
                    let ord = compare_vector_row_to_scalar(
                        global_vec.as_ref().unwrap(),
                        row,
                        g.value(),
                        primary,
                    );
                    if ord.is_gt() || (ord.is_eq() && !ties) {
                        continue;
                    }
                }
                comparisons += 1;
                if layout.encode_row_u64(&flat, row) < cutoff_key {
                    candidates.push(row as u32);
                }
            }
        } else if self.has_local_cutoff {
            let boundary_keys = &self.chunks[0].keys;
            let boundary_row = fetch - 1;
            for row in selected_iter {
                if let Some((g, primary)) = global_primary {
                    comparisons += 1;
                    let ord = compare_vector_row_to_scalar(
                        global_vec.as_ref().unwrap(),
                        row,
                        g.value(),
                        primary,
                    );
                    if ord.is_gt() || (ord.is_eq() && !ties) {
                        continue;
                    }
                }
                comparisons += 1;
                let mut better = false;
                for (i, se) in exprs.iter().enumerate() {
                    let ord = merge::compare_flat_rows(
                        &flat[i],
                        row,
                        &boundary_keys[i],
                        boundary_row,
                        se,
                    );
                    if !ord.is_eq() {
                        better = ord.is_lt();
                        break;
                    }
                }
                if better {
                    candidates.push(row as u32);
                }
            }
        } else {
            for row in selected_iter {
                if let Some((g, primary)) = global_primary {
                    comparisons += 1;
                    let ord = compare_vector_row_to_scalar(
                        global_vec.as_ref().unwrap(),
                        row,
                        g.value(),
                        primary,
                    );
                    if ord.is_gt() || (ord.is_eq() && !ties) {
                        continue;
                    }
                }
                candidates.push(row as u32);
            }
        }
        counters.comparisons = counters.comparisons.saturating_add(comparisons);

        if candidates.is_empty() {
            return Ok(());
        }

        // Never retain more than `fetch` candidates from one batch. When keeping a full `fetch`
        // rows from this batch, sort them in best-first key order so `compact()` can adopt the
        // chunk in place with zero extra copy when it dominates earlier chunks.
        let mut sorted_by_key = false;
        if candidates.len() > fetch {
            if let Some(layout) = radix::KeyLayout::plan_with_cap(&flat, &exprs, 8)
                && layout.exact
            {
                note_key_oom(
                    select_packed(&mut candidates, fetch, &mut scratch, |r| {
                        layout.encode_row_u64(&flat, r)
                    }),
                    key_oom,
                )?;
                sorted_by_key = true;
            } else if let Some(layout) = radix::KeyLayout::plan_with_cap(&flat, &exprs, 16)
                && layout.exact
            {
                note_key_oom(
                    select_packed(&mut candidates, fetch, &mut scratch, |r| {
                        layout.encode_row_u128(&flat, r)
                    }),
                    key_oom,
                )?;
                sorted_by_key = true;
            } else if exprs.is_empty() {
                candidates.truncate(fetch);
                sorted_by_key = true;
            } else {
                let order = comparator(&flat, &exprs);
                let calls = std::cell::Cell::new(0u64);
                let cmp = |a: &u32, b: &u32| {
                    calls.set(calls.get() + 1);
                    order(*a as usize, *b as usize).then_with(|| a.cmp(b))
                };
                candidates.select_nth_unstable_by(fetch - 1, cmp);
                candidates.truncate(fetch);
                candidates.sort_unstable_by(cmp);
                counters.comparisons = counters.comparisons.saturating_add(calls.get());
                sorted_by_key = true;
            }
        } else if candidates.len() == fetch && fetch > 1 && !exprs.is_empty() {
            let order = comparator(&flat, &exprs);
            let calls = std::cell::Cell::new(0u64);
            let cmp = |a: &u32, b: &u32| {
                calls.set(calls.get() + 1);
                order(*a as usize, *b as usize).then_with(|| a.cmp(b))
            };
            candidates.sort_unstable_by(cmp);
            counters.comparisons = counters.comparisons.saturating_add(calls.get());
            sorted_by_key = true;
        }

        if !sorted_by_key {
            // Preserve original row order inside partial chunks so tie stability is deterministic.
            candidates.sort_unstable();
        }
        let kept_len = candidates.len();
        let est_chunk_bytes = source
            .decoded_bytes()
            .saturating_mul(kept_len)
            .div_ceil(source.num_rows.max(1))
            .max(kept_len.saturating_mul(source.schema.nominal_row_bytes()));
        let before = reservation.bytes();
        if let Err(err) = reservation.try_grow(est_chunk_bytes) {
            if err.code == ErrorCode::MemoryLimitExceeded && scratch.bytes() > 0 {
                *key_oom = true;
            }
            return Err(err);
        }

        let identity_full = kept_len == source.num_rows
            && source.selection.is_none()
            && (!sorted_by_key || candidates.iter().enumerate().all(|(i, &r)| r == i as u32));
        let kept_rows = {
            let taken = if identity_full {
                source.clone()
            } else if start == 0 {
                source.take(&candidates)
            } else {
                let source_indices: Vec<u32> =
                    candidates.iter().map(|&r| r + start as u32).collect();
                source.take(&source_indices)
            };
            if bounded {
                taken.into_detached_slabs()
            } else {
                taken.into_compact()
            }
        };
        let identity_batch = kept_len == batch.num_rows
            && batch.selection.is_none()
            && (!sorted_by_key || candidates.iter().enumerate().all(|(i, &r)| r == i as u32));
        let kept_keys: Vec<FlatVector> = if identity_batch {
            flat.into_iter()
                .map(|k| {
                    if bounded {
                        k.detach_oversized_slabs_opt().unwrap_or(k)
                    } else {
                        k.repack_sparse_slabs_opt().unwrap_or(k)
                    }
                })
                .collect()
        } else {
            flat.iter()
                .map(|k| {
                    let taken = k.take(&candidates);
                    if bounded {
                        taken.detach_oversized_slabs_opt().unwrap_or(taken)
                    } else {
                        taken
                    }
                })
                .collect()
        };
        let exact_bytes = RetainedChunk::unique_bytes(&kept_rows, &kept_keys);
        if exact_bytes > est_chunk_bytes
            && let Err(err) = reservation.try_grow(exact_bytes - est_chunk_bytes)
        {
            reservation.shrink(reservation.bytes().saturating_sub(before));
            if err.code == ErrorCode::MemoryLimitExceeded && scratch.bytes() > 0 {
                *key_oom = true;
            }
            return Err(err);
        } else if exact_bytes < est_chunk_bytes {
            reservation.shrink(est_chunk_bytes - exact_bytes);
        }

        counters.payload_copies = counters.payload_copies.saturating_add(kept_len as u64);
        self.total_rows += kept_len;
        self.chunks.push(RetainedChunk {
            rows: kept_rows,
            keys: kept_keys,
            bytes: exact_bytes,
        });

        let compact_threshold = if bounded {
            fetch.saturating_mul(2).max(1)
        } else {
            fetch.saturating_mul(2).max(4096)
        };
        let max_chunks = if bounded { 4 } else { 16 };
        let should_compact = (!self.has_local_cutoff && self.total_rows >= fetch)
            || self.total_rows >= compact_threshold
            || self.chunks.len() >= max_chunks;
        if should_compact {
            drop(scratch);
            match self.compact(fetch, &exprs, reservation, counters) {
                Ok(primary) => {
                    if let Some(primary) = primary
                        && let Some(cutoff) = cutoff_out
                    {
                        cutoff.publish(&primary);
                    }
                }
                Err(err) => {
                    // Roll back the just-appended chunk so `LocalTopNState`'s slice retry or
                    // external-sort fallback re-ingests `source[start..]` without duplicating rows
                    // or leaking reserved bytes.
                    if let Some(rolled_back) = self.chunks.pop() {
                        let dropped = rolled_back.rows.num_rows;
                        self.total_rows = self.total_rows.saturating_sub(dropped);
                        counters.payload_copies =
                            counters.payload_copies.saturating_sub(dropped as u64);
                        reservation.shrink(reservation.bytes().saturating_sub(before));
                    }
                    if err.code == ErrorCode::MemoryLimitExceeded && len > 1 {
                        *key_oom = true;
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    /// Moves all retained columnar chunks into the external sort fallback without scalar boxing.
    pub(crate) fn drain_to_sort(
        &mut self,
        sort: &mut LocalSortState,
        reservation: &mut MemoryReservation,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let chunks = self.take_chunks();
        reservation.clear();
        for chunk in chunks {
            sort.ingest_unmetered_with(chunk.rows, cancelled, parent_cancelled)?;
        }
        Ok(())
    }
}

fn select_packed<K: Ord>(
    candidates: &mut Vec<u32>,
    fetch: usize,
    scratch: &mut MemoryReservation,
    encode: impl Fn(usize) -> K,
) -> exn::Result<(), ExecError> {
    let bytes = candidates.len().saturating_mul(size_of::<(K, u32)>());
    scratch.try_grow(bytes)?;
    let mut packed: Vec<_> = candidates
        .iter()
        .map(|&r| (encode(r as usize), r))
        .collect();
    packed.select_nth_unstable(fetch - 1);
    packed.truncate(fetch);
    packed.sort_unstable();
    candidates.clear();
    candidates.extend(packed.into_iter().map(|(_, r)| r));
    scratch.shrink(bytes);
    Ok(())
}

fn compare_multi_keys(
    keys_vec: &[Vec<FlatVector>],
    offsets: &[usize],
    a: u32,
    b: u32,
    exprs: &[SortExpr],
) -> Ordering {
    let batch_a = offsets
        .partition_point(|&off| off <= a as usize)
        .saturating_sub(1);
    let la = a as usize - offsets[batch_a];
    let batch_b = offsets
        .partition_point(|&off| off <= b as usize)
        .saturating_sub(1);
    let lb = b as usize - offsets[batch_b];
    for (i, spec) in exprs.iter().enumerate() {
        let ord =
            merge::compare_flat_rows(&keys_vec[batch_a][i], la, &keys_vec[batch_b][i], lb, spec);
        if !ord.is_eq() {
            return ord;
        }
    }
    Ordering::Equal
}

fn select_multi_fallback(
    keys_vec: &[Vec<FlatVector>],
    offsets: &[usize],
    total: usize,
    keep: usize,
    exprs: &[SortExpr],
    counters: &mut TopNCounters,
) -> Vec<u32> {
    if exprs.is_empty() {
        return (0..keep as u32).collect();
    }
    let mut indices: Vec<u32> = (0..total as u32).collect();
    let calls = std::cell::Cell::new(0u64);
    let cmp = |a: &u32, b: &u32| {
        calls.set(calls.get() + 1);
        compare_multi_keys(keys_vec, offsets, *a, *b, exprs).then_with(|| a.cmp(b))
    };
    if keep < total {
        indices.select_nth_unstable_by(keep - 1, cmp);
        indices.truncate(keep);
    }
    indices.sort_unstable_by(cmp);
    counters.comparisons = counters.comparisons.saturating_add(calls.get());
    indices
}

fn gather_keys_from_chunks(
    keys_vec: &[Vec<FlatVector>],
    offsets: &[usize],
    selected: &[u32],
) -> exn::Result<Vec<FlatVector>, ExecError> {
    if keys_vec.is_empty() || keys_vec[0].is_empty() {
        return Ok(Vec::new());
    }
    let key_count = keys_vec[0].len();
    let n = selected.len();
    let mut coords: Vec<(u32, u32)> = Vec::with_capacity(n);
    for &g in selected {
        let bi = offsets
            .partition_point(|&off| off <= g as usize)
            .saturating_sub(1);
        coords.push((bi as u32, (g as usize - offsets[bi]) as u32));
    }
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_unstable_by_key(|&i| coords[i].0);
    let mut inverse = vec![0u32; n];
    let mut runs: Vec<(usize, Vec<u32>)> = Vec::new();
    let mut pos = 0;
    while pos < n {
        let bi = coords[order[pos]].0;
        let mut end = pos + 1;
        while end < n && coords[order[end]].0 == bi {
            end += 1;
        }
        let mut take = Vec::with_capacity(end - pos);
        for (j, &orig_idx) in order[pos..end].iter().enumerate() {
            inverse[orig_idx] = (pos + j) as u32;
            take.push(coords[orig_idx].1);
        }
        runs.push((bi as usize, take));
        pos = end;
    }
    let mut out = Vec::with_capacity(key_count);
    for (k, first_key) in keys_vec[0].iter().enumerate() {
        let dt = first_key.data_type();
        let pieces: Vec<Vector> = runs
            .iter()
            .map(|(bi, take)| Vector::Flat(keys_vec[*bi][k].take(take)))
            .collect();
        let refs: Vec<&Vector> = pieces.iter().collect();
        let joined = Vector::concat(&dt, &refs).map_err(ExecError::from_vector)?;
        let flat_out = joined.take(&inverse).to_flat();
        out.push(flat_out.repack_sparse_slabs_opt().unwrap_or(flat_out));
    }
    Ok(out)
}

/// Final multi-driver columnar merge for `merge_topn_candidates`.
pub(crate) fn merge_columnar_chunks(
    mut chunks: Vec<RetainedChunk>,
    single_sorted: bool,
    mut charge: MemoryReservation,
    compiled: Arc<SortPrograms>,
    params: &FinishSortParams<'_>,
    counters: &mut TopNCounters,
    check: &impl Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<crate::operators::sort::MergedTopN, ExecError> {
    let fetch = params.fetch.expect("TopN always has a fetch bound");
    let total_rows: usize = chunks.iter().map(|c| c.rows.num_rows).sum();
    let keep_end = total_rows.min(fetch);
    let skip = params.skip.min(keep_end);
    if skip >= keep_end {
        return Ok(crate::operators::sort::MergedTopN::Done(
            BatchStream::default(),
        ));
    }
    check()?;
    if single_sorted && chunks.len() == 1 {
        let chunk = chunks.pop().expect("checked single chunk");
        let rows = chunk.rows;
        drop(chunk.keys);
        let chunk_rows = params.batch_size.max(1);
        let mut out = SpillableBatchBuffer::new(
            params.memory_pool.clone(),
            params.spill_runtime.clone(),
            params.metrics.clone(),
            "TopNOutput",
        );
        if skip == 0 && keep_end == rows.num_rows && rows.num_rows <= chunk_rows {
            if crate::flow::is_active() {
                params.metrics.add_output_bytes(rows.decoded_bytes() as u64);
            }
            // Ownership transfers directly into `out`, avoiding a transient 2x peak charge.
            charge.clear();
            out.push(rows)?;
        } else {
            let rows_bytes = rows.approx_memory_bytes();
            charge.shrink(charge.bytes().saturating_sub(rows_bytes));
            let mut offset = skip;
            while offset < keep_end {
                check()?;
                let len = (keep_end - offset).min(chunk_rows);
                let batch = rows.slice(offset, len);
                if crate::flow::is_active() {
                    params
                        .metrics
                        .add_output_bytes(batch.decoded_bytes() as u64);
                }
                out.push(batch)?;
                offset += len;
            }
            drop(rows);
            charge.clear();
        }
        let stream = out.finish()?;
        params.metrics.add_rows_out(stream.num_rows() as u64);
        params.metrics.add_batches_out(stream.num_batches() as u64);
        return Ok(crate::operators::sort::MergedTopN::Done(stream));
    }

    let out = match gather_columnar_chunks(
        &chunks,
        &mut charge,
        params,
        skip..keep_end,
        counters,
        check,
    ) {
        Ok(out) => out,
        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
            let Some(runtime) = params.spill_runtime.clone() else {
                return Err(err);
            };
            charge.clear();
            let mut sort = crate::operators::sort::topn_sort_fallback(params, runtime, compiled);
            for chunk in chunks {
                sort.ingest_unmetered_with(chunk.rows, params.cancelled, params.parent_cancelled)?;
            }
            return Ok(crate::operators::sort::MergedTopN::Spilled(vec![sort]));
        }
        Err(err) => return Err(err),
    };
    drop(chunks);
    charge.clear();
    let stream = out.finish()?;
    params.metrics.add_rows_out(stream.num_rows() as u64);
    params.metrics.add_batches_out(stream.num_batches() as u64);
    Ok(crate::operators::sort::MergedTopN::Done(stream))
}

fn gather_columnar_chunks(
    chunks: &[RetainedChunk],
    charge: &mut MemoryReservation,
    params: &FinishSortParams<'_>,
    range: std::ops::Range<usize>,
    counters: &mut TopNCounters,
    check: &impl Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<SpillableBatchBuffer, ExecError> {
    check()?;
    let (rows_vec, keys_vec, offsets) = ColumnarTopN::build_multi_views(chunks);
    let selections: Vec<Option<Vec<u32>>> = vec![None; chunks.len()];
    let total_rows = *offsets.last().unwrap();
    let tie_cmp = |a: u32, b: u32| compare_multi_keys(&keys_vec, &offsets, a, b, params.sort_exprs);
    let selected = match radix::try_radix_sort_multi_batch(
        &radix::MultiBatchRadixKeys {
            batch_keys: &keys_vec,
            batch_selections: &selections,
            batch_offsets: &offsets,
            total_rows,
        },
        params.sort_exprs,
        radix::RadixSortRange {
            start: range.start,
            end: range.end,
            drivers: params.drivers.max(1),
        },
        charge,
        &tie_cmp,
    )? {
        Some(sel) => sel,
        None => {
            let idx_bytes = total_rows.saturating_mul(size_of::<u32>());
            charge.try_grow(idx_bytes)?;
            let all = select_multi_fallback(
                &keys_vec,
                &offsets,
                total_rows,
                range.end,
                params.sort_exprs,
                counters,
            );
            charge.shrink(idx_bytes);
            all[range].to_vec()
        }
    };
    drop(keys_vec);

    let chunk_rows = params.batch_size.max(1);
    let mut out = SpillableBatchBuffer::new(
        params.memory_pool.clone(),
        params.spill_runtime.clone(),
        params.metrics.clone(),
        "TopNOutput",
    );
    for slice in selected.chunks(chunk_rows) {
        check()?;
        let batch =
            gather_chunk_from_batches(&rows_vec, &params.schema, &offsets, &selections, slice)?;
        if crate::flow::is_active() {
            params
                .metrics
                .add_output_bytes(batch.decoded_bytes() as u64);
        }
        out.push(batch)?;
    }
    Ok(out)
}
