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

use crate::IoError;
use crate::goose_db::catalog;
use crate::goose_db::catalog::ColumnViewStatsExt as _;
use crate::goose_db::codec::schema::FormatResultExt as _;
#[cfg(feature = "test-utils")]
use crate::goose_db::fsst::FsstTable;
#[cfg(feature = "test-utils")]
use crate::goose_db::paged::OffsetsBlock;
#[cfg(feature = "test-utils")]
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::PagedColumnMeta;
#[cfg(feature = "test-utils")]
use crate::goose_db::paged::PagedColumnMetaExt as _;
#[cfg(feature = "test-utils")]
use crate::goose_db::paged::SharedDict;
#[cfg(feature = "test-utils")]
use crate::goose_db::paged::decode_dict_vector;
use crate::goose_db::scan::GooseFilterStage;
#[cfg(feature = "test-utils")]
use crate::goose_db::scan::GooseTableSource;
#[cfg(feature = "test-utils")]
use crate::goose_db::scan::SharedColMeta;
#[cfg(feature = "test-utils")]
use crate::goose_db::scan::SharedStripeMeta;
use crate::goose_db::scan::extract_ordered_i128_bounds;
use crate::goose_db::scan::scalar_to_ordered_i128;
use crate::goose_db::skip_index::predicates_reject_nulls;
use crate::goose_db::stripe;
use crate::goose_db::stripe::BlockSpan;
use crate::goose_db::stripe::ColumnChunkMeta;
#[cfg(feature = "test-utils")]
use crate::pread::ColumnChunkSlice;

/// Validates that a paged column's in-stripe data and optional dict/FSST/Zstd dict/offsets spans
/// exactly tile one contiguous byte window starting at `data_offset`, and returns the window's
/// length. Overlapping, out-of-window, or gapped spans are read separately instead. (`page_index`
/// lives in the file's trailing contiguous `PGI1` region right before the footer.)
pub fn check_coalesce_whole_col(p: &PagedColumnMeta) -> Option<usize> {
    let span = |s: &BlockSpan| Some((s.offset, u64::from(s.compressed_len)));
    let mut spans = [
        Some((p.data_offset, p.data_len)),
        p.dict.as_ref().and_then(span),
        p.fsst.as_ref().and_then(span),
        p.zstd_dict.as_ref().and_then(span),
        p.offsets.as_ref().and_then(span),
    ];
    spans.sort_unstable();
    let mut end = p.data_offset;
    for (offset, len) in spans.into_iter().flatten() {
        if offset != end {
            return None;
        }
        end = offset.checked_add(len)?;
    }
    let contiguous_len = end.checked_sub(p.data_offset)?;
    let expected = p
        .storage_bytes()
        .checked_sub(u64::from(p.page_index.compressed_len))?;
    if contiguous_len == expected {
        usize::try_from(contiguous_len).ok()
    } else {
        None
    }
}

/// Typed metadata fetch slot replacing raw discriminant tags.
pub(crate) enum MetaSlotKind {
    PageIndex(BlockSpan),
    Dict(BlockSpan),
    Fsst(BlockSpan),
    ZstdDict(BlockSpan),
    Offsets(BlockSpan),
    WholeCol,
    PageDictMask(BlockSpan),
}

pub(crate) struct MetaSlotSpec {
    pub(crate) col: usize,
    pub(crate) kind: MetaSlotKind,
}

/// Data-area span of `chunk`'s page-level dictionary bitmap when a filter stage on `local_col`
/// could skip pages with it: the chunk has a dictionary and more than one page, and the stage's
/// predicates reject NULL. Scans load the bitmap in the same read as the column's dictionary and
/// page index, so unfiltered scans, `COUNT(*)` and NULL-selecting predicates never read it.
pub(crate) fn wanted_page_dict_mask(
    chunk: &ColumnChunkMeta,
    local_col: usize,
    stages: &[GooseFilterStage],
) -> Option<BlockSpan> {
    let p = &chunk.paged;
    let filtered = || {
        stages.iter().any(|st| {
            st.local_col == local_col
                && st.projection != goose_ir::ColumnProjection::IsValid
                && predicates_reject_nulls(&st.preds)
        })
    };
    chunk
        .page_dict_mask
        .filter(|_| p.dict.is_some() && p.page_count > 1 && filtered())
}

/// Keeps a fetched page-level dictionary bitmap only when it matches its checksum: the bitmap is
/// advisory, so a corrupt one reads as absent instead of failing the scan.
pub(crate) fn verified_page_dict_mask(span: &BlockSpan, bytes: Bytes) -> Option<Bytes> {
    span.verify(&bytes).is_ok().then_some(bytes)
}

#[derive(Debug)]
pub struct CoalescedColSlices {
    pub data: Bytes,
    pub dict: Option<Bytes>,
    pub fsst: Option<Bytes>,
    pub zdict: Option<Bytes>,
    pub offsets: Option<Bytes>,
}

/// Splits a coalesced in-stripe column slice (`[data .. sidecars]`) into verified components.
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
        s.verify(&sub).into_io()?;
        Ok(sub)
    };
    let data = bytes.slice(0..data_len);
    let dict = p.dict.as_ref().map(slice_span).transpose()?;
    let fsst = p.fsst.as_ref().map(slice_span).transpose()?;
    let zdict = p.zstd_dict.as_ref().map(slice_span).transpose()?;
    let offsets = p.offsets.as_ref().map(slice_span).transpose()?;
    Ok(CoalescedColSlices {
        data,
        dict,
        fsst,
        zdict,
        offsets,
    })
}

/// Estimates expected surviving rows in one stripe from resident catalog min/max/distinct stats
/// so remote object-store prefetch matches Parquet's adaptive column prefetch policy:
/// - `>= 1.0`: prefetch all predicate + projected columns together in ONE coalesced GET per stripe.
/// - `< 1.0` (ultra-selective point lookup on high-cardinality key): prefetch predicate column(s)
///   only and withhold payload columns until rows actually match.
pub(crate) fn estimate_col_selectivity(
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
        let mut guard = shared.cols.lock();
        let mut missing = Vec::new();
        for &i in col_indices {
            if guard[i].is_none() {
                missing.push(i);
            }
        }
        if !missing.is_empty() {
            let mut ranges: Vec<(u64, usize)> = Vec::new();
            let mut slots: Vec<MetaSlotSpec> = Vec::new();
            let mut raw_idx: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_dict: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_fsst: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_zdict: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_offsets: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_data: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_masks: Vec<Option<Bytes>> = vec![None; columns.len()];

            let opened = &self.files[0];
            for &i in &missing {
                let p = &columns[i].paged;
                if let Some(cached) = opened.file.cached_page_index_bytes(&p.page_index)? {
                    raw_idx[i] = Some(cached);
                } else {
                    ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                    slots.push(MetaSlotSpec {
                        col: i,
                        kind: MetaSlotKind::PageIndex(p.page_index),
                    });
                }
                if let Some(pre_slice) = prefetched.and_then(|m| m.get(&i)) {
                    let sliced = slice_coalesced_paged_col(p, pre_slice.data())?;
                    raw_dict[i] = sliced.dict;
                    raw_fsst[i] = sliced.fsst;
                    raw_zdict[i] = sliced.zdict.map(|b| Bytes::copy_from_slice(&b));
                    raw_offsets[i] = sliced.offsets;
                    self.scan_metrics
                        .bytes_read
                        .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                    continue;
                }
                if let Some(contiguous_len) =
                    check_coalesce_whole_col(p).filter(|_| prefetch_data && p.data_len <= (4 << 20))
                {
                    ranges.push((p.data_offset, contiguous_len));
                    slots.push(MetaSlotSpec {
                        col: i,
                        kind: MetaSlotKind::WholeCol,
                    });
                } else {
                    if let Some(d) = p.dict {
                        ranges.push((d.offset, d.compressed_len as usize));
                        slots.push(MetaSlotSpec {
                            col: i,
                            kind: MetaSlotKind::Dict(d),
                        });
                    }
                    if let Some(f) = p.fsst {
                        ranges.push((f.offset, f.compressed_len as usize));
                        slots.push(MetaSlotSpec {
                            col: i,
                            kind: MetaSlotKind::Fsst(f),
                        });
                    }
                    if let Some(z) = p.zstd_dict {
                        ranges.push((z.offset, z.compressed_len as usize));
                        slots.push(MetaSlotSpec {
                            col: i,
                            kind: MetaSlotKind::ZstdDict(z),
                        });
                    }
                    if let Some(o) = p.offsets {
                        ranges.push((o.offset, o.compressed_len as usize));
                        slots.push(MetaSlotSpec {
                            col: i,
                            kind: MetaSlotKind::Offsets(o),
                        });
                    }
                }
            }
            if !ranges.is_empty() {
                let (raw_bytes, read_bytes) = opened.reader.read_ranges_coalesced_with_gap(
                    &opened.location,
                    &ranges,
                    self.coalesce_gap_for(&opened.reader, false),
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_bytes, Ordering::Relaxed);
                for (slot, bytes) in slots.into_iter().zip(raw_bytes) {
                    let col_i = slot.col;
                    match slot.kind {
                        MetaSlotKind::PageDictMask(span) => {
                            raw_masks[col_i] = verified_page_dict_mask(&span, bytes);
                        }
                        MetaSlotKind::WholeCol => {
                            let p = &columns[col_i].paged;
                            let sliced = slice_coalesced_paged_col(p, &bytes)?;
                            raw_data[col_i] = Some(sliced.data);
                            raw_dict[col_i] = sliced.dict;
                            raw_fsst[col_i] = sliced.fsst;
                            raw_zdict[col_i] = sliced.zdict;
                            raw_offsets[col_i] = sliced.offsets;
                        }
                        MetaSlotKind::PageIndex(span) => {
                            span.verify(&bytes).into_io()?;
                            raw_idx[col_i] = Some(bytes);
                        }
                        MetaSlotKind::Dict(span) => {
                            span.verify(&bytes).into_io()?;
                            raw_dict[col_i] = Some(bytes);
                        }
                        MetaSlotKind::Fsst(span) => {
                            span.verify(&bytes).into_io()?;
                            raw_fsst[col_i] = Some(bytes);
                        }
                        MetaSlotKind::ZstdDict(span) => {
                            span.verify(&bytes).into_io()?;
                            raw_zdict[col_i] = Some(bytes);
                        }
                        MetaSlotKind::Offsets(span) => {
                            span.verify(&bytes).into_io()?;
                            raw_offsets[col_i] = Some(bytes);
                        }
                    }
                }
            }
            for &i in &missing {
                let p = &columns[i].paged;
                let field = schema.field(i);
                let narrow_dec = p.is_narrow_decimal(&field.data_type);
                let index =
                    PageIndex::decode(raw_idx[i].as_ref().unwrap(), p.page_count, p.data_len)
                        .into_io()?;
                if index.split_offsets != p.offsets.is_some() {
                    exn::bail!(IoError::data_corruption(
                        "Goose page index split-offsets flag disagrees with offsets block span"
                    ));
                }
                let dict = match &raw_dict[i] {
                    Some(b) => Some(SharedDict::from_vector(decode_dict_vector(
                        b,
                        &field.data_type,
                        narrow_dec,
                    )?)),
                    None => None,
                };
                let fsst = match &raw_fsst[i] {
                    Some(b) => Some(Arc::new(FsstTable::deserialize(b).into_io()?)),
                    None => None,
                };
                let offsets = match raw_offsets[i].take() {
                    Some(b) => Some(Arc::new(
                        OffsetsBlock::decode(
                            b,
                            p.page_count,
                            field.data_type == goose_ir::DataType::Utf8,
                        )
                        .into_io()?,
                    )),
                    None => None,
                };
                guard[i] = Some(Arc::new(SharedColMeta {
                    index,
                    dict,
                    fsst,
                    raw_zdict: raw_zdict[i].take(),
                    offsets,
                    physical_type: p.physical_type,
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
