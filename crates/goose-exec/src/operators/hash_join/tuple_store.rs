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

//! Paged row-store build tuple container for hash joins.
//!
//! Packs fixed-width payload columns, null bitmaps, and inline/shared-buffer variable
//! descriptors contiguously inside each row slot across power-of-two sized pages so build
//! batches stream into bounded pages without a full-table columnar concat and probe hits
//! scatter all requested build columns from L1-resident row slots.

mod gather;
mod pack;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::BinaryView;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;
use parking_lot::RwLock;

use self::pack::PackColSpec;
use self::pack::PagePackDest;
use self::pack::SharedVarMap;
use self::pack::SrcRows;
use self::pack::VarHeapBuilder;
use self::pack::VariantHeapBuilder;
use self::pack::pack_column_into_page;
use self::pack::rebase_local_page_heaps;
use self::pack::register_shared_var_buffers;
use crate::error::ExecError;
use crate::memory_pool::SharedSlabs;
use crate::operators::row_layout::PagedRowGeometry;
pub(crate) use crate::operators::row_layout::RowColKind as ColKind;
use crate::pool::MorselThreadPool;
use crate::primitives::tuple_arena::PagedRowBlocks;
use crate::primitives::tuple_arena::bitmap_bytes;
use crate::primitives::tuple_arena::buffer_bytes;
use crate::primitives::tuple_arena::paged_bytes_allocated;
use crate::primitives::tuple_arena::read_bit as is_valid_bit;

/// Sparse dictionary slabs above this size are repacked instead of retained whole.
pub(crate) const SPARSE_DICT_SLAB_LIMIT: usize = 64 * 1024;
/// Minimum total rows before engaging parallel page-sharded packing.
const PARALLEL_PACK_MIN_ROWS: usize = 16_384;

const _: () = assert!(std::mem::size_of::<BinaryView>() == 16);

/// Physical row-slot layout for `TupleContainer`.
#[derive(Clone, Debug)]
pub(crate) struct TupleLayout {
    pub(crate) schema: Arc<Schema>,
    pub(crate) kinds: Vec<ColKind>,
    pub(crate) col_offsets: Vec<usize>,
    pub(crate) geom: PagedRowGeometry,
    pub(crate) has_var_cols: bool,
    pub(crate) has_variant_cols: bool,
}

impl TupleLayout {
    pub(crate) fn new(schema: Arc<Schema>) -> Self {
        let num_cols = schema.len();
        let null_bytes = bitmap_bytes(num_cols);
        let mut kinds = Vec::with_capacity(num_cols);
        let mut col_offsets = Vec::with_capacity(num_cols);
        let mut offset = null_bytes;
        let mut has_var_cols = false;
        let mut has_variant_cols = false;
        for f in &schema.fields {
            let kind = ColKind::from_data_type(&f.data_type);
            if matches!(kind, ColKind::Utf8 | ColKind::Binary) {
                has_var_cols = true;
            } else if matches!(kind, ColKind::Variant) {
                has_variant_cols = true;
            }
            col_offsets.push(offset);
            offset += kind.slot_width(12);
            kinds.push(kind);
        }
        let geom = PagedRowGeometry::compute(offset, false);
        Self {
            schema,
            kinds,
            col_offsets,
            geom,
            has_var_cols,
            has_variant_cols,
        }
    }

    /// Exact byte size of the fixed-width row pages for `num_rows`.
    pub(crate) fn fixed_bytes(&self, num_rows: usize) -> usize {
        num_rows.saturating_mul(self.geom.row_width)
    }
}

/// Returns the backing `StringBuffer` slice when `col` is eligible for zero-copy slab sharing
/// rather than repacking (single source of truth for both estimation and buffer registration).
pub(crate) fn shareable_var_buffers(
    col: &Vector,
    active: usize,
    filtered_sparse: bool,
) -> Option<&[StringBuffer]> {
    match col {
        Vector::Flat(FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. }) => {
            let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
            (!(filtered_sparse && slab_bytes > SPARSE_DICT_SLAB_LIMIT))
                .then_some(buffers.as_slice())
        }
        Vector::Dictionary(dict) => match dict.values.as_ref() {
            FlatVector::Utf8 { views, buffers, .. } => {
                let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                (!(slab_bytes > SPARSE_DICT_SLAB_LIMIT && active < views.len()))
                    .then_some(buffers.as_slice())
            }
            FlatVector::Binary { views, buffers, .. } => {
                let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                (!(slab_bytes > SPARSE_DICT_SLAB_LIMIT && active < views.len()))
                    .then_some(buffers.as_slice())
            }
            _ => None,
        },
        Vector::Constant(_) | Vector::Flat(_) => None,
    }
}

/// Paged row-oriented build tuple store.
pub(crate) struct TupleContainer {
    pub(crate) layout: TupleLayout,
    pub(crate) rows: PagedRowBlocks,
    pub(crate) var_buffers: Arc<Vec<StringBuffer>>,
    /// Prefix of `var_buffers` zero-copy shared from input batches (for accurate
    /// memory accounting when the caller retains input batches for Grace fallback).
    pub(crate) shared_var_count: usize,
    pub(crate) variant_buffers: Vec<Vec<u8>>,
    pub(crate) col_has_nulls: Vec<bool>,
}

/// Estimates NEW heap bytes allocated by `TupleContainer` (excluding zero-copy shared
/// input `StringBuffer`s when `exclude_shared_strings` is true).
pub(crate) fn estimate_tuple_container_bytes(
    batches: &[RowVector],
    kept_orig: &[usize],
    layout: &TupleLayout,
    total_rows: usize,
    exclude_shared_strings: bool,
) -> usize {
    let mut bytes = layout.fixed_bytes(total_rows);
    if !layout.has_var_cols && !layout.has_variant_cols {
        return bytes;
    }
    let mut seen_slabs = SharedSlabs::default();
    for batch in batches {
        let active = batch.active_rows();
        if active == 0 {
            continue;
        }
        let filtered_sparse =
            batch.selection.is_some() && active.saturating_mul(4) < batch.num_rows;
        for (slot, &orig) in kept_orig.iter().enumerate() {
            match layout.kinds[slot] {
                ColKind::Utf8 | ColKind::Binary => {
                    let col = &batch.columns[orig];
                    let shared = shareable_var_buffers(col, active, filtered_sparse).is_some();
                    match col {
                        Vector::Flat(
                            FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                        ) => {
                            if !(exclude_shared_strings && shared) {
                                bytes =
                                    bytes.saturating_add(buffer_bytes(buffers, &mut seen_slabs));
                            }
                        }
                        Vector::Dictionary(dict) => {
                            if let FlatVector::Utf8 { buffers, .. }
                            | FlatVector::Binary { buffers, .. } = dict.values.as_ref()
                                && !(exclude_shared_strings && shared)
                                && !dict.values.is_empty()
                            {
                                let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                                let avg = slab_bytes.div_ceil(dict.values.len());
                                bytes = bytes.saturating_add(active.saturating_mul(avg));
                            }
                        }
                        Vector::Constant(cv) => match cv.value() {
                            ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => {
                                bytes = bytes.saturating_add(s.len());
                            }
                            ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => {
                                bytes = bytes.saturating_add(b.len());
                            }
                            _ => {}
                        },
                        _ => {}
                    }
                }
                ColKind::Variant => {
                    if let Vector::Flat(FlatVector::Variant { arena, .. }) = &batch.columns[orig] {
                        bytes = bytes.saturating_add(arena.len());
                    }
                }
                _ => {}
            }
        }
    }
    bytes
}

struct SharedBatchSlot {
    batch: RwLock<Option<RowVector>>,
    remaining: AtomicUsize,
}

impl SharedBatchSlot {
    fn new(batch: RowVector, readers: usize) -> Self {
        Self {
            batch: RwLock::new(Some(batch)),
            remaining: AtomicUsize::new(readers),
        }
    }

    fn release_reader(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            *self.batch.write() = None;
        }
    }
}

fn append_extracted_key_cols(
    batch: &RowVector,
    active_indices: Option<&[usize]>,
    extract_keys: &[usize],
    key_cols: &mut [Vec<Vector>],
) {
    if extract_keys.is_empty() {
        return;
    }
    let sel_u32: Option<Vec<u32>> = active_indices.map(|v| v.iter().map(|&r| r as u32).collect());
    for (ki, &orig) in extract_keys.iter().enumerate() {
        let col = match &sel_u32 {
            Some(idxs) => batch.columns[orig].take_shared(idxs),
            None => batch.columns[orig].clone(),
        };
        key_cols[ki].push(col);
    }
}

struct BatchPackState<'a> {
    layout: &'a TupleLayout,
    kept_orig: &'a [usize],
    batch_var_maps: Option<&'a [Option<SharedVarMap>]>,
    page_base: usize,
    total_rows: usize,
    var_heap: &'a mut VarHeapBuilder,
    variant_heap: &'a mut VariantHeapBuilder,
    col_has_nulls: &'a mut [bool],
}

fn pack_batch_range_into_pages(
    batch: &RowVector,
    active_indices: Option<&[usize]>,
    batch_rows: std::ops::Range<usize>,
    cur_row: &mut usize,
    pages: &mut Vec<Vec<u8>>,
    state: &mut BatchPackState<'_>,
) -> exn::Result<(), ExecError> {
    let geom = state.layout.geom;
    let mut b_pos = batch_rows.start;
    let b_end = batch_rows.end;
    while b_pos < b_end {
        let page_idx = *cur_row >> geom.page_shift;
        let dst_row = *cur_row & geom.page_mask;
        let local_idx = page_idx - state.page_base;
        if local_idx == pages.len() {
            let p_rows = (state.total_rows - page_idx * geom.rows_per_page).min(geom.rows_per_page);
            pages.push(vec![0u8; p_rows * geom.row_width]);
        }
        let step = (b_end - b_pos).min(geom.rows_per_page - dst_row);
        let src_rows = match active_indices {
            Some(active) => SrcRows::Indexed(&active[b_pos..b_pos + step]),
            None => SrcRows::Contiguous(b_pos..b_pos + step),
        };
        let dst_page = &mut pages[local_idx];
        for (slot, &orig) in state.kept_orig.iter().enumerate() {
            let sv_map = state.batch_var_maps.and_then(|m| m[slot].as_ref());
            pack_column_into_page(
                &batch.columns[orig],
                PackColSpec {
                    kind: state.layout.kinds[slot],
                    col_idx: slot,
                    col_offset: state.layout.col_offsets[slot],
                    row_width: geom.row_width,
                    tag_local_var: true,
                },
                &src_rows,
                &mut PagePackDest {
                    dst_page,
                    dst_row_start: dst_row,
                    shared_var: sv_map,
                    var_heap: state.var_heap,
                    variant_heap: state.variant_heap,
                    has_null: &mut state.col_has_nulls[slot],
                },
            )?;
        }
        b_pos += step;
        *cur_row += step;
    }
    Ok(())
}

impl TupleContainer {
    /// Streams `batches` directly into bounded paged row-store blocks, sharing non-sparse
    /// `StringBuffer`s zero-copy and dropping each input batch as soon as its rows are packed.
    pub(crate) fn build_from_batches(
        batches: Vec<RowVector>,
        kept_orig: &[usize],
        kept_schema: Arc<Schema>,
        extract_keys: &[usize],
        drivers: usize,
    ) -> exn::Result<(Self, Vec<Vec<Vector>>), ExecError> {
        let layout = TupleLayout::new(kept_schema);
        let non_empty: Vec<RowVector> = batches
            .into_iter()
            .filter(|b| b.active_rows() > 0)
            .collect();
        let num_batches = non_empty.len();
        let mut batch_starts = Vec::with_capacity(num_batches + 1);
        batch_starts.push(0usize);
        for b in &non_empty {
            let next = batch_starts[batch_starts.len() - 1]
                .checked_add(b.active_rows())
                .ok_or_else(|| ExecError::overflow("Hash join tuple store row count overflow"))?;
            batch_starts.push(next);
        }
        let total_rows = batch_starts[num_batches];
        if total_rows == 0 {
            let empty_keys = vec![Vec::new(); extract_keys.len()];
            let rows = PagedRowBlocks::new(layout.geom);
            return Ok((
                Self {
                    col_has_nulls: vec![false; layout.kinds.len()],
                    layout,
                    rows,
                    var_buffers: Arc::new(Vec::new()),
                    shared_var_count: 0,
                    variant_buffers: Vec::new(),
                },
                empty_keys,
            ));
        }

        let (mut shared_var_buffers, var_maps) =
            register_shared_var_buffers(&non_empty, kept_orig, &layout)?;
        let shared_var_count = shared_var_buffers.len();

        let num_pages = total_rows.div_ceil(layout.geom.rows_per_page);
        let workers =
            MorselThreadPool::effective_workers(total_rows, layout.geom.row_width, drivers)
                .min(num_pages);
        if workers <= 1 || total_rows < PARALLEL_PACK_MIN_ROWS {
            return Self::build_serial(
                non_empty,
                kept_orig,
                layout,
                extract_keys,
                total_rows,
                shared_var_buffers,
                var_maps,
            );
        }

        // Extract compact key columns first (typically 1-2 narrow columns) so workers
        // can immediately drop each full input batch once its payload rows are packed.
        let mut key_cols: Vec<Vec<Vector>> = extract_keys
            .iter()
            .map(|_| Vec::with_capacity(num_batches))
            .collect();
        if !extract_keys.is_empty() {
            for b in &non_empty {
                let active: Option<Vec<usize>> = b
                    .selection
                    .as_ref()
                    .map(|sel| sel.iter_selected().collect());
                append_extracted_key_cols(b, active.as_deref(), extract_keys, &mut key_cols);
            }
        }

        // Assign contiguous page ranges to workers and count how many workers read each batch.
        let pages_per_worker = num_pages.div_ceil(workers);
        let mut worker_ranges: Vec<(usize, usize)> = Vec::with_capacity(workers);
        let mut p = 0usize;
        while p < num_pages {
            let p_end = (p + pages_per_worker).min(num_pages);
            worker_ranges.push((p, p_end));
            p = p_end;
        }
        let actual_workers = worker_ranges.len();
        let mut batch_readers = vec![0usize; num_batches];
        for &(p_start, p_end) in &worker_ranges {
            let row_start = p_start * layout.geom.rows_per_page;
            let row_end = (p_end * layout.geom.rows_per_page).min(total_rows);
            let first_b = batch_starts.partition_point(|&s| s <= row_start) - 1;
            let mut bi = first_b;
            while bi < num_batches && batch_starts[bi] < row_end {
                batch_readers[bi] += 1;
                bi += 1;
            }
        }
        let shared_batches: Vec<SharedBatchSlot> = non_empty
            .into_iter()
            .zip(batch_readers)
            .map(|(b, readers)| SharedBatchSlot::new(b, readers))
            .collect();

        let _phase = goose_ir::timeline::phase("pack build tuple pages");
        let results: Vec<exn::Result<WorkerPackResult, ExecError>> = MorselThreadPool::global()
            .map(actual_workers, actual_workers, |wid| {
                let (p_start, p_end) = worker_ranges[wid];
                let row_start = p_start * layout.geom.rows_per_page;
                let row_end = (p_end * layout.geom.rows_per_page).min(total_rows);
                let mut local_pages =
                    PagedRowBlocks::alloc_page_range(layout.geom, p_start, p_end, total_rows);
                let mut var_heap = VarHeapBuilder::new();
                let mut variant_heap = VariantHeapBuilder::new();
                let mut local_nulls = vec![false; layout.kinds.len()];

                let first_b = batch_starts.partition_point(|&s| s <= row_start) - 1;
                let mut cur_row = row_start;
                let mut bi = first_b;
                while cur_row < row_end && bi < num_batches {
                    let b_start = batch_starts[bi];
                    let b_end = batch_starts[bi + 1];
                    let take_start = cur_row - b_start;
                    let take_end = row_end.min(b_end) - b_start;
                    {
                        let guard = shared_batches[bi].batch.read();
                        let batch = guard.as_ref().expect("batch alive for assigned worker");
                        let all_active: Option<Vec<usize>> = batch
                            .selection
                            .as_ref()
                            .map(|sel| sel.iter_selected().collect());
                        let mut state = BatchPackState {
                            layout: &layout,
                            kept_orig,
                            batch_var_maps: var_maps.get(bi).map(Vec::as_slice),
                            page_base: p_start,
                            total_rows,
                            var_heap: &mut var_heap,
                            variant_heap: &mut variant_heap,
                            col_has_nulls: &mut local_nulls,
                        };
                        pack_batch_range_into_pages(
                            batch,
                            all_active.as_deref(),
                            take_start..take_end,
                            &mut cur_row,
                            &mut local_pages,
                            &mut state,
                        )?;
                    }
                    shared_batches[bi].release_reader();
                    bi += 1;
                }
                Ok(WorkerPackResult {
                    pages: local_pages,
                    var_buffers: var_heap.finish(),
                    variant_buffers: variant_heap.finish(),
                    col_has_nulls: local_nulls,
                })
            });

        let mut pages = Vec::with_capacity(num_pages);
        let mut variant_buffers = Vec::new();
        let mut col_has_nulls = vec![false; layout.kinds.len()];
        for res in results {
            let mut part = res?;
            let has_local_var = !part.var_buffers.is_empty();
            let var_base = u32::try_from(shared_var_buffers.len())
                .map_err(|_| ExecError::overflow("Too many variable-length build heap pages"))?;
            let variant_base = u32::try_from(variant_buffers.len())
                .map_err(|_| ExecError::overflow("Too many variant build heap pages"))?;
            rebase_local_page_heaps(
                &mut part.pages,
                &layout,
                has_local_var,
                var_base,
                variant_base,
            );
            pages.extend(part.pages);
            shared_var_buffers.extend(part.var_buffers);
            variant_buffers.extend(part.variant_buffers);
            for (dst, src) in col_has_nulls.iter_mut().zip(part.col_has_nulls) {
                *dst |= src;
            }
        }
        let rows = PagedRowBlocks::from_pages(layout.geom, pages, total_rows);
        Ok((
            Self {
                layout,
                rows,
                var_buffers: Arc::new(shared_var_buffers),
                shared_var_count,
                variant_buffers,
                col_has_nulls,
            },
            key_cols,
        ))
    }

    fn build_serial(
        batches: Vec<RowVector>,
        kept_orig: &[usize],
        layout: TupleLayout,
        extract_keys: &[usize],
        total_rows: usize,
        mut shared_var_buffers: Vec<StringBuffer>,
        var_maps: Vec<Vec<Option<SharedVarMap>>>,
    ) -> exn::Result<(Self, Vec<Vec<Vector>>), ExecError> {
        let shared_var_count = shared_var_buffers.len();
        let num_pages = total_rows.div_ceil(layout.geom.rows_per_page);
        let mut pages = Vec::with_capacity(num_pages);
        let mut var_heap = VarHeapBuilder::new();
        let mut variant_heap = VariantHeapBuilder::new();
        let mut col_has_nulls = vec![false; layout.kinds.len()];
        let mut key_cols: Vec<Vec<Vector>> = extract_keys
            .iter()
            .map(|_| Vec::with_capacity(batches.len()))
            .collect();
        let mut cur_row = 0usize;

        for (bi, batch) in batches.into_iter().enumerate() {
            let active_indices: Option<Vec<usize>> = batch
                .selection
                .as_ref()
                .map(|sel| sel.iter_selected().collect());
            append_extracted_key_cols(
                &batch,
                active_indices.as_deref(),
                extract_keys,
                &mut key_cols,
            );
            let active = active_indices.as_ref().map_or(batch.num_rows, Vec::len);
            let mut state = BatchPackState {
                layout: &layout,
                kept_orig,
                batch_var_maps: var_maps.get(bi).map(Vec::as_slice),
                page_base: 0,
                total_rows,
                var_heap: &mut var_heap,
                variant_heap: &mut variant_heap,
                col_has_nulls: &mut col_has_nulls,
            };
            pack_batch_range_into_pages(
                &batch,
                active_indices.as_deref(),
                0..active,
                &mut cur_row,
                &mut pages,
                &mut state,
            )?;
        }
        debug_assert_eq!(cur_row, total_rows);
        let local_var = var_heap.finish();
        if !local_var.is_empty() {
            let var_base = u32::try_from(shared_var_buffers.len())
                .map_err(|_| ExecError::overflow("Too many variable-length build heap pages"))?;
            rebase_local_page_heaps(&mut pages, &layout, true, var_base, 0);
            shared_var_buffers.extend(local_var);
        }
        let rows = PagedRowBlocks::from_pages(layout.geom, pages, total_rows);
        Ok((
            Self {
                layout,
                rows,
                var_buffers: Arc::new(shared_var_buffers),
                shared_var_count,
                variant_buffers: variant_heap.finish(),
                col_has_nulls,
            },
            key_cols,
        ))
    }

    pub(crate) fn approx_memory_bytes(&self) -> usize {
        let fixed = self.rows.allocated_bytes();
        let var = buffer_bytes(&self.var_buffers, &mut Default::default())
            .saturating_add(self.var_buffers.capacity() * size_of::<StringBuffer>());
        let variant = paged_bytes_allocated(&self.variant_buffers, self.variant_buffers.capacity());
        fixed.saturating_add(var).saturating_add(variant)
    }

    /// Visits all zero-copy shared `StringBuffer` allocations owned by this container
    /// (deduplicated against caller-pinned input batches on Grace fallback).
    pub(crate) fn visit_shared_string_buffers(&self, visit: &mut impl FnMut(usize, usize)) {
        for buf in &self.var_buffers[..self.shared_var_count] {
            buf.visit_allocation(visit);
        }
    }

    /// Computes `(min, max, valid_count)` over an integer/date/timestamp column stored
    /// in this container (used by residual inequality bound runtime filters).
    pub(crate) fn int_column_min_max(&self, slot: usize) -> Option<(i64, i64, usize)> {
        let kind = *self.layout.kinds.get(slot)?;
        if !matches!(
            kind,
            ColKind::Int32 | ColKind::Date32 | ColKind::Int64 | ColKind::TimestampMicros
        ) {
            return None;
        }
        let off = self.layout.col_offsets[slot];
        let rw = self.layout.geom.row_width;
        let has_nulls = self.col_has_nulls[slot];
        let (mut lo, mut hi, mut cnt) = (i64::MAX, i64::MIN, 0usize);
        for page in self.rows.pages() {
            for row in page.chunks_exact(rw) {
                if has_nulls && !is_valid_bit(row, slot) {
                    continue;
                }
                let v = match kind {
                    ColKind::Int32 | ColKind::Date32 => {
                        i64::from(i32::from_le_bytes(row[off..off + 4].try_into().unwrap()))
                    }
                    ColKind::Int64 | ColKind::TimestampMicros => {
                        i64::from_le_bytes(row[off..off + 8].try_into().unwrap())
                    }
                    _ => unreachable!(),
                };
                lo = lo.min(v);
                hi = hi.max(v);
                cnt += 1;
            }
        }
        Some((lo, hi, cnt))
    }
}

struct WorkerPackResult {
    pages: Vec<Vec<u8>>,
    var_buffers: Vec<StringBuffer>,
    variant_buffers: Vec<Vec<u8>>,
    col_has_nulls: Vec<bool>,
}
