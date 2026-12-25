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

#[cfg(feature = "test-utils")]
use std::collections::HashMap;
#[cfg(feature = "test-utils")]
use std::sync::Arc;
#[cfg(feature = "test-utils")]
use std::sync::atomic::Ordering;

use bytes::Bytes;
use exn::Result;
use goose_function::predicate::EarlyPredicate;
#[cfg(feature = "test-utils")]
use goose_ir::Schema;

use super::GooseFilterStage;
#[cfg(feature = "test-utils")]
use super::GooseTableSource;
#[cfg(feature = "test-utils")]
use super::SharedColMeta;
#[cfg(feature = "test-utils")]
use super::SharedStripeMeta;
use super::extract_ordered_i128_bounds;
use super::scalar_to_ordered_i128;
use crate::IoError;
use crate::goose_db::catalog;
#[cfg(feature = "test-utils")]
use crate::goose_db::fsst::FsstTable;
#[cfg(feature = "test-utils")]
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::PagedColumnMeta;
#[cfg(feature = "test-utils")]
use crate::goose_db::paged::SharedDict;
#[cfg(feature = "test-utils")]
use crate::goose_db::paged::decode_dict_vector;
use crate::goose_db::skip_index::predicates_reject_nulls;
use crate::goose_db::stripe;
use crate::goose_db::stripe::BlockSpan;
use crate::goose_db::stripe::ColumnChunkMeta;
#[cfg(feature = "test-utils")]
use crate::pread::ColumnChunkSlice;

/// Validates that a paged column's data and its optional dict/FSST/Zstd dict spans exactly tile
/// one byte window that starts at `data_offset` and ends with the page index, and returns the
/// window's length. Overlapping, out-of-window, or gapped spans are read separately instead.
pub fn check_coalesce_whole_col(p: &PagedColumnMeta) -> Option<usize> {
    let span = |s: &BlockSpan| Some((s.offset, u64::from(s.compressed_len)));
    let mut spans = [
        Some((p.data_offset, p.data_len)),
        span(&p.page_index),
        p.dict.as_ref().and_then(span),
        p.fsst.as_ref().and_then(span),
        p.zstd_dict.as_ref().and_then(span),
    ];
    spans.sort_unstable();
    let mut end = p.data_offset;
    for (offset, len) in spans.into_iter().flatten() {
        if offset != end {
            return None;
        }
        end = offset.checked_add(len)?;
    }
    let index_end = p
        .page_index
        .offset
        .checked_add(u64::from(p.page_index.compressed_len))?;
    let contiguous_len = end.checked_sub(p.data_offset)?;
    if end == index_end && contiguous_len == p.storage_bytes() {
        usize::try_from(contiguous_len).ok()
    } else {
        None
    }
}

/// Metadata read slot kind of a page-level dictionary bitmap. Kinds `0..=4` are the page index,
/// dictionary, FSST table, Zstd dictionary and a whole contiguous column.
pub(super) const PAGE_DICT_MASK_SLOT: u8 = 5;

/// Data-area span of `chunk`'s page-level dictionary bitmap when a filter stage on `local_col`
/// could skip pages with it: the chunk has a dictionary and more than one page, and the stage's
/// predicates reject NULL. Scans load the bitmap in the same read as the column's dictionary and
/// page index, so unfiltered scans, `COUNT(*)` and NULL-selecting predicates never read it.
pub(super) fn wanted_page_dict_mask(
    chunk: &ColumnChunkMeta,
    local_col: usize,
    stages: &[GooseFilterStage],
) -> Option<BlockSpan> {
    let p = &chunk.paged;
    let filtered = || {
        stages
            .iter()
            .any(|st| st.local_col == local_col && predicates_reject_nulls(&st.preds))
    };
    chunk
        .page_dict_mask
        .filter(|_| p.dict.is_some() && p.page_count > 1 && filtered())
}

/// Keeps a fetched page-level dictionary bitmap only when it matches its checksum: the bitmap is
/// advisory, so a corrupt one reads as absent instead of failing the scan.
pub(super) fn verified_page_dict_mask(span: Option<&BlockSpan>, bytes: Bytes) -> Option<Bytes> {
    span.is_some_and(|s| s.verify(&bytes).is_ok())
        .then_some(bytes)
}

type CoalescedColSlices = (Bytes, Bytes, Option<Bytes>, Option<Bytes>, Option<Bytes>);

/// Splits a coalesced `[data .. page_index]` byte slice into verified `(data, idx, dict, fsst,
/// zdict)`.
pub fn slice_coalesced_paged_col(
    p: &PagedColumnMeta,
    bytes: &Bytes,
) -> Result<CoalescedColSlices, IoError> {
    let base = p.data_offset;
    let data_len = usize::try_from(p.data_len)
        .ok()
        .filter(|&dl| dl <= bytes.len())
        .ok_or_else(|| {
            IoError::data_corruption("Coalesced Goose column data span out of bounds")
        })?;
    let slice_span = |s: &BlockSpan| -> Result<Bytes, IoError> {
        let rel = s
            .offset
            .checked_sub(base)
            .and_then(|r| usize::try_from(r).ok())
            .ok_or_else(|| {
                IoError::data_corruption("Coalesced Goose metadata offset out of range")
            })?;
        let end = rel
            .checked_add(s.compressed_len as usize)
            .filter(|&e| e <= bytes.len())
            .ok_or_else(|| {
                IoError::data_corruption("Coalesced Goose metadata span out of bounds")
            })?;
        let sub = bytes.slice(rel..end);
        s.verify(&sub)?;
        Ok(sub)
    };
    let data = bytes.slice(0..data_len);
    let idx = slice_span(&p.page_index)?;
    let dict = p.dict.as_ref().map(slice_span).transpose()?;
    let fsst = p.fsst.as_ref().map(slice_span).transpose()?;
    let zdict = p.zstd_dict.as_ref().map(slice_span).transpose()?;
    Ok((data, idx, dict, fsst, zdict))
}

/// Estimates expected surviving rows in one stripe from resident catalog min/max/distinct stats
/// so remote object-store prefetch matches Parquet's adaptive column prefetch policy:
/// - `>= 1.0`: prefetch all predicate + projected columns together in ONE coalesced GET per stripe.
/// - `< 1.0` (ultra-selective point lookup on high-cardinality key): prefetch predicate column(s)
///   only and withhold payload columns until rows actually match.
pub(super) fn estimate_col_selectivity(
    sv: catalog::StripeView<'_>,
    orig_col: usize,
    col_type: &goose_ir::DataType,
    preds: &[EarlyPredicate],
) -> f64 {
    let col_view = sv.column(orig_col).ok();
    let col_stats = col_view.as_ref().and_then(|c| c.stats(col_type).ok());
    let col_ndv = col_view
        .as_ref()
        .and_then(|c| c.distinct_count())
        .map_or(0, |d| match d {
            stripe::DistinctCount::Exact(n) | stripe::DistinctCount::Approximate(n) => n,
        }) as f64;
    let mut col_sel = 1.0f64;
    // Fast exact ordered range/equality selectivity from stripe min/max bounds.
    if let (Some((lo_b, hi_b)), Some(st)) = (
        extract_ordered_i128_bounds(preds, col_type),
        col_stats.as_ref(),
    ) {
        if let (Some(mn), Some(mx)) = (
            st.min.as_ref().and_then(scalar_to_ordered_i128),
            st.max.as_ref().and_then(scalar_to_ordered_i128),
        ) && mn <= mx
        {
            let eff_lo = lo_b.map_or(mn, |l| l.max(mn));
            let eff_hi = hi_b.map_or(mx, |h| h.min(mx));
            if eff_lo > eff_hi {
                return 0.0;
            }
            let domain_span = mx.abs_diff(mn) as f64 + 1.0;
            let match_span = eff_hi.abs_diff(eff_lo) as f64 + 1.0;
            let denom = domain_span.max(col_ndv).max(1.0);
            col_sel = col_sel.min((match_span / denom).clamp(1e-9, 1.0));
        }
    } else {
        // Non-ordered predicates (e.g. Utf8 Eq/InList/Like): use NDV for Eq/InList,
        // conservative selectivity for Like/other so range/string filters still coalesce.
        for p in preds {
            match p {
                EarlyPredicate::Cmp {
                    op: goose_ir::BinaryOp::Eq,
                    ..
                } => {
                    if col_ndv > 0.0 {
                        col_sel = col_sel.min((1.0 / col_ndv).clamp(1e-9, 1.0));
                    } else {
                        col_sel = col_sel.min(0.05);
                    }
                }
                EarlyPredicate::InSet(set) => {
                    if col_ndv > 0.0 {
                        col_sel = col_sel.min((set.len() as f64 / col_ndv).clamp(1e-9, 1.0));
                    } else {
                        col_sel = col_sel.min(0.10);
                    }
                }
                EarlyPredicate::Runtime(rf) => {
                    col_sel = col_sel.min(rf.estimated_selectivity.clamp(1e-9, 1.0));
                }
                _ => {
                    col_sel = col_sel.min(0.25);
                }
            }
        }
    }
    col_sel
}

#[cfg(feature = "test-utils")]
impl GooseTableSource {
    /// Loads any uncached `Paged` column metadata for `col_indices` into `shared` using a single
    /// coalesced range read, returning shared handles for all requested paged columns.
    #[cfg(feature = "test-utils")]
    pub(crate) fn load_shared_v2_col_metas(
        &self,
        shared: &SharedStripeMeta,
        col_indices: &[usize],
        columns: &[ColumnChunkMeta],
        schema: &Schema,
        prefetch_data: bool,
        prefetched: Option<&HashMap<usize, ColumnChunkSlice>>,
    ) -> Result<Vec<(usize, Arc<SharedColMeta>)>, IoError> {
        let identity: Vec<usize> = (0..columns.len()).collect();
        self.load_shared_v2_col_metas_mapped(
            shared,
            col_indices,
            &identity,
            columns,
            schema,
            &[],
            prefetch_data,
            prefetched,
        )
    }

    /// Loads any uncached `Paged` column metadata for `col_indices` into `shared`, mapping
    /// `local_col -> needed_cols[local_col]` when consulting cross-stripe `prefetched` chunks.
    /// A column that one of `stages` filters also loads its page-level dictionary bitmap when
    /// `wanted_page_dict_mask` allows.
    #[cfg(feature = "test-utils")]
    #[expect(
        clippy::too_many_arguments,
        reason = "Maps local morsel column slots to physical stripe column indices for prefetched chunks"
    )]
    pub(in crate::goose_db) fn load_shared_v2_col_metas_mapped(
        &self,
        shared: &SharedStripeMeta,
        col_indices: &[usize],
        needed_cols: &[usize],
        columns: &[ColumnChunkMeta],
        schema: &Schema,
        stages: &[GooseFilterStage],
        prefetch_data: bool,
        prefetched: Option<&HashMap<usize, ColumnChunkSlice>>,
    ) -> Result<Vec<(usize, Arc<SharedColMeta>)>, IoError> {
        let mut guard = shared.cols.lock();
        let mut missing = Vec::new();
        for &i in col_indices {
            if guard[i].is_none() {
                missing.push(i);
            }
        }
        if !missing.is_empty() {
            let mut ranges: Vec<(u64, usize)> = Vec::new();
            let mut slots: Vec<(usize, u8, Option<BlockSpan>)> = Vec::new();
            let mut raw_idx: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_dict: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_fsst: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_zdict: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_data: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_masks: Vec<Option<Bytes>> = vec![None; columns.len()];

            for &i in &missing {
                let p = &columns[i].paged;
                let orig_col = needed_cols[i];
                if let Some(pre_slice) = prefetched.and_then(|m| m.get(&orig_col)) {
                    let (_data, idx, dict, fsst, zdict) =
                        slice_coalesced_paged_col(p, pre_slice.data())?;
                    // Do not pin `PrefetchedBytes` inside `SharedColMeta`; each morsel slices
                    // data directly from its own `prefetched` handle while holding its ticket.
                    raw_idx[i] = Some(idx);
                    raw_dict[i] = dict;
                    raw_fsst[i] = fsst;
                    raw_zdict[i] = zdict.map(|b| Bytes::copy_from_slice(&b));
                    self.scan_metrics
                        .bytes_read
                        .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                    continue;
                }
                if let Some(contiguous_len) =
                    check_coalesce_whole_col(p).filter(|_| prefetch_data && p.data_len <= (4 << 20))
                {
                    ranges.push((p.data_offset, contiguous_len));
                    slots.push((i, 4, None));
                } else {
                    if let Some(d) = p.dict {
                        ranges.push((d.offset, d.compressed_len as usize));
                        slots.push((i, 1, Some(d)));
                    }
                    if let Some(f) = p.fsst {
                        ranges.push((f.offset, f.compressed_len as usize));
                        slots.push((i, 2, Some(f)));
                    }
                    if let Some(z) = p.zstd_dict {
                        ranges.push((z.offset, z.compressed_len as usize));
                        slots.push((i, 3, Some(z)));
                    }
                    ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                    slots.push((i, 0, Some(p.page_index)));
                }
                if let Some(m) = wanted_page_dict_mask(&columns[i], i, stages) {
                    ranges.push((m.offset, m.compressed_len as usize));
                    slots.push((i, PAGE_DICT_MASK_SLOT, Some(m)));
                }
            }
            if !ranges.is_empty() {
                let opened = &self.files[0];
                let (raw_bytes, read_bytes) = opened.reader.read_ranges_coalesced_with_gap(
                    &opened.location,
                    &ranges,
                    self.coalesce_gap_for(&opened.reader, false),
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_bytes, Ordering::Relaxed);
                for ((col_i, kind, span), bytes) in slots.into_iter().zip(raw_bytes) {
                    if kind == PAGE_DICT_MASK_SLOT {
                        raw_masks[col_i] = verified_page_dict_mask(span.as_ref(), bytes);
                    } else if kind == 4 {
                        let p = &columns[col_i].paged;
                        let (data, idx, dict, fsst, zdict) = slice_coalesced_paged_col(p, &bytes)?;
                        raw_data[col_i] = Some(data);
                        raw_idx[col_i] = Some(idx);
                        raw_dict[col_i] = dict;
                        raw_fsst[col_i] = fsst;
                        raw_zdict[col_i] = zdict;
                    } else {
                        span.as_ref().unwrap().verify(&bytes)?;
                        match kind {
                            0 => raw_idx[col_i] = Some(bytes),
                            1 => raw_dict[col_i] = Some(bytes),
                            2 => raw_fsst[col_i] = Some(bytes),
                            3 => raw_zdict[col_i] = Some(bytes),
                            _ => {}
                        }
                    }
                }
            }
            for &i in &missing {
                let p = &columns[i].paged;
                let field = schema.field(i);
                let narrow_dec = p.is_narrow_decimal(&field.data_type);
                let index =
                    PageIndex::decode(raw_idx[i].as_ref().unwrap(), p.page_count, p.data_len)?;
                let dict = match &raw_dict[i] {
                    Some(b) => Some(SharedDict::from_vector(decode_dict_vector(
                        b,
                        &field.data_type,
                        narrow_dec,
                    )?)),
                    None => None,
                };
                let fsst = match &raw_fsst[i] {
                    Some(b) => Some(Arc::new(FsstTable::deserialize(b)?)),
                    None => None,
                };
                guard[i] = Some(Arc::new(SharedColMeta {
                    index,
                    dict,
                    fsst,
                    raw_zdict: raw_zdict[i].take(),
                    narrow_decimal_i64: narrow_dec,
                    prefetched_data: raw_data[i].take(),
                    page_dict_masks: raw_masks[i].take(),
                }));
            }
        }
        let mut out = Vec::with_capacity(col_indices.len());
        for &i in col_indices {
            if let Some(meta) = &guard[i] {
                out.push((i, Arc::clone(meta)));
            }
        }
        Ok(out)
    }
}
