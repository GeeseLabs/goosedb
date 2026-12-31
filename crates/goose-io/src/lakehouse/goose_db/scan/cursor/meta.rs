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

//! Column metadata fetching, page layout registration, and surviving page initialization
//! for [`GooseMorselCursor`].

use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use exn::Result;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::IoError;
use crate::decoded_cache::Cache;
use crate::decoded_cache::Key;
use crate::goose_db::fsst::FsstTable;
use crate::goose_db::paged::PageDecompressor;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::SharedDict;
use crate::goose_db::paged::decode_dict_vector;
use crate::goose_db::paged::page_pruned_by_predicates;
use crate::goose_db::paged::precompute_dict_pred_mask;
use crate::goose_db::root::LocationReader;
use crate::goose_db::scan::SharedColMeta;
use crate::goose_db::scan::coalesce::CoalescePolicy;
use crate::goose_db::scan::coalesce::CoalescedReadPlan;
use crate::goose_db::scan::cursor::DecodedColMetaBytes;
use crate::goose_db::scan::cursor::FetchStep;
use crate::goose_db::scan::cursor::GooseMorselCursor;
use crate::goose_db::scan::cursor::MIN_CACHED_DICT_BYTES;
use crate::goose_db::scan::cursor::PendingAsyncRanges;
use crate::goose_db::scan::cursor::PlannedMetaFetch;
use crate::goose_db::scan::cursor::PrefetchedColData;
use crate::goose_db::scan::cursor::V2ColMeta;
use crate::goose_db::scan::prefetch::MetaSlotKind;
use crate::goose_db::scan::prefetch::MetaSlotSpec;
use crate::goose_db::scan::prefetch::check_coalesce_whole_col;
use crate::goose_db::scan::prefetch::slice_coalesced_paged_col;
use crate::goose_db::scan::prefetch::verified_page_dict_mask;
use crate::goose_db::scan::prefetch::wanted_page_dict_mask;
use crate::goose_db::skip_index::pages_with_selected_codes;
use crate::goose_db::skip_index::predicates_reject_nulls;
use crate::io_channel::AsyncIoFutureSlot;
use crate::io_channel::PollAsyncSlot;
use crate::object_store::CoalesceOptions;
use crate::uring::ColumnRangeReq;

impl GooseMorselCursor {
    pub(crate) fn register_page_layout(&mut self, index: &PageIndex) -> Result<(), IoError> {
        if self.page_row_starts.is_empty() {
            let mut row_cursor = 0usize;
            self.page_row_starts.reserve(index.pages.len());
            for entry in &index.pages {
                self.page_row_starts
                    .push((row_cursor, entry.num_rows as usize));
                row_cursor = row_cursor
                    .checked_add(entry.num_rows as usize)
                    .ok_or_else(|| IoError::data_corruption("Goose page row offset overflow"))?;
            }
            if row_cursor != self.morsel.num_rows {
                exn::bail!(IoError::data_corruption(
                    "Goose page row counts do not sum to stripe num_rows"
                ));
            }
        } else if index.pages.len() != self.page_row_starts.len()
            || index
                .pages
                .iter()
                .zip(self.page_row_starts.iter())
                .any(|(entry, &(_, expected_rows))| entry.num_rows as usize != expected_rows)
        {
            exn::bail!(IoError::data_corruption(
                "Mismatched Goose page layout across columns"
            ));
        }
        Ok(())
    }

    pub(crate) fn fetch_ranges(
        &self,
        spans: &[(u64, usize)],
        split_morsel: bool,
        pending_slot: &mut Option<PendingAsyncRanges>,
    ) -> Result<FetchStep, IoError> {
        if let Some(pending) = pending_slot.as_ref() {
            return match pending.slot.poll() {
                PollAsyncSlot::Pending { signal, observed } => {
                    Ok(FetchStep::Pending { signal, observed })
                }
                PollAsyncSlot::Ready(res) => {
                    let done = pending_slot.take().expect("pending slot");
                    let fetched = res?;
                    let actual_bytes: u64 = fetched.iter().map(|b| b.len() as u64).sum();
                    self.morsel
                        .source_ctx
                        .scan_metrics
                        .bytes_read
                        .fetch_add(actual_bytes, Ordering::Relaxed);
                    Ok(FetchStep::Ready(done.plan.scatter(&fetched)?))
                }
            };
        }

        if spans.is_empty() {
            return Ok(FetchStep::Ready(Vec::new()));
        }
        let policy = match &self.morsel.source_ctx.reader {
            LocationReader::Remote(_) => CoalescePolicy::remote_object_store(
                self.morsel.source_ctx.scan_options.coalesce.max_gap_bytes,
            ),
            LocationReader::Local(_) => CoalescePolicy::local_nvme(split_morsel),
        };
        let plan = CoalescedReadPlan::build(spans, policy)?;
        let phys_slice = plan.physical_ranges();
        if phys_slice.is_empty() {
            return Ok(FetchStep::Ready(vec![Bytes::new(); spans.len()]));
        }

        match &self.morsel.source_ctx.reader {
            LocationReader::Local(pread) => {
                let mut fetched: Vec<Option<Bytes>> = vec![None; phys_slice.len()];
                if let Some(ring_arc) = &self.local_uring {
                    let first_off = phys_slice[0].start;
                    let mut ring = ring_arc.lock();
                    if ring.should_use_uring(pread, first_off) {
                        let reqs: Vec<ColumnRangeReq> = phys_slice
                            .iter()
                            .enumerate()
                            .map(|(idx, br)| ColumnRangeReq {
                                col_idx: idx,
                                start: br.start,
                                len: br.len,
                            })
                            .collect();
                        let budget = if self.max_window_bytes == usize::MAX {
                            0
                        } else {
                            self.max_window_bytes
                        };
                        let map = ring.read_ranges_blocking(pread, reqs, budget, true)?;
                        for (idx, slice) in map {
                            if idx < fetched.len() {
                                fetched[idx] = Some(slice.data().clone());
                            }
                        }
                    }
                }
                let mut out_phys = Vec::with_capacity(phys_slice.len());
                for (idx, br) in phys_slice.iter().enumerate() {
                    if let Some(b) = fetched[idx].take() {
                        out_phys.push(b);
                    } else {
                        out_phys.push(pread.read_column_chunk(br.start, br.len)?.data().clone());
                    }
                }
                self.morsel
                    .source_ctx
                    .scan_metrics
                    .bytes_read
                    .fetch_add(plan.total_physical_bytes(), Ordering::Relaxed);
                Ok(FetchStep::Ready(plan.scatter(&out_phys)?))
            }
            LocationReader::Remote(store) => {
                let store = Arc::clone(store);
                let key = self.morsel.location.clone();
                let phys_ranges = phys_slice.to_vec();
                let opts = CoalesceOptions {
                    max_gap_bytes: 0,
                    ..self.morsel.source_ctx.scan_options.coalesce
                };
                let slot = AsyncIoFutureSlot::spawn(async move {
                    store.get_ranges_coalesced(&key, &phys_ranges, opts).await
                });
                match slot.poll() {
                    PollAsyncSlot::Ready(res) => {
                        let fetched = res?;
                        let actual_bytes: u64 = fetched.iter().map(|b| b.len() as u64).sum();
                        self.morsel
                            .source_ctx
                            .scan_metrics
                            .bytes_read
                            .fetch_add(actual_bytes, Ordering::Relaxed);
                        Ok(FetchStep::Ready(plan.scatter(&fetched)?))
                    }
                    PollAsyncSlot::Pending { signal, observed } => {
                        *pending_slot = Some(PendingAsyncRanges { plan, slot });
                        Ok(FetchStep::Pending { signal, observed })
                    }
                }
            }
        }
    }

    pub(crate) fn plan_missing_col_metas(
        &mut self,
        target_cols: &[usize],
        allow_whole_coalesce: bool,
    ) -> Result<PlannedMetaFetch, IoError> {
        let mut to_fetch = Vec::new();
        if let Some(shared_stripe) = self.morsel.shared_meta() {
            let guard = shared_stripe.cols.lock();
            for &i in target_cols {
                if self.cols[i].meta.is_some() {
                    continue;
                }
                if let Some(shared) = &guard[i] {
                    let shared = Arc::clone(shared);
                    let decomp = PageDecompressor::new(shared.raw_zdict.as_deref())?;
                    let prefetched_data = shared.prefetched_data.clone().or_else(|| {
                        let slice = self.get_prefetched_slice(i)?;
                        let dl = usize::try_from(self.cols[i].chunk.paged.data_len).ok()?;
                        (dl <= slice.data().len()).then(|| slice.data().slice(0..dl))
                    });
                    self.cols[i].meta = Some(V2ColMeta {
                        shared,
                        decomp,
                        prefetched_data,
                    });
                } else {
                    to_fetch.push(i);
                }
            }
        } else {
            for &i in target_cols {
                if self.cols[i].meta.is_none() {
                    to_fetch.push(i);
                }
            }
        }
        for &i in target_cols {
            let idx_ref = self.cols[i].meta.as_ref().map(|m| m.shared.index.clone());
            if let Some(idx) = idx_ref {
                self.register_page_layout(&idx)?;
            }
        }

        let mut meta_ranges: Vec<(u64, usize)> = Vec::new();
        let mut meta_slots: Vec<MetaSlotSpec> = Vec::new();
        let has_shared = self.morsel.shared_meta().is_some();

        for i in to_fetch {
            let p = &self.cols[i].chunk.paged;
            let is_layout_only =
                !self.cols[i].output_needed && !self.stages.iter().any(|st| st.local_col == i);
            if !is_layout_only && let Some(pre_slice) = self.get_prefetched_slice(i).cloned() {
                let (data, idx, dict, fsst, zdict) =
                    slice_coalesced_paged_col(p, pre_slice.data())?;
                self.morsel
                    .source_ctx
                    .scan_metrics
                    .bytes_read
                    .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                let prefetched = if has_shared {
                    Some(PrefetchedColData::Shared(data))
                } else {
                    Some(PrefetchedColData::Local(data))
                };
                self.install_decoded_col_meta(
                    i,
                    DecodedColMetaBytes {
                        idx,
                        dict,
                        fsst,
                        zdict: zdict.map(|b| Bytes::copy_from_slice(&b)),
                        page_dict_masks: None,
                        prefetched,
                    },
                )?;
                continue;
            }
            let can_whole = allow_whole_coalesce
                && self.morsel.pushed_agg.is_none()
                && !is_layout_only
                && (self.morsel.page_range.is_none() || has_shared)
                && p.data_len <= (4 << 20);
            if let Some(contiguous_len) = check_coalesce_whole_col(p).filter(|_| can_whole) {
                meta_ranges.push((p.data_offset, contiguous_len));
                meta_slots.push(MetaSlotSpec {
                    col: i,
                    kind: MetaSlotKind::WholeCol,
                });
            } else {
                if !is_layout_only {
                    if let Some(d) = p.dict {
                        meta_ranges.push((d.offset, d.compressed_len as usize));
                        meta_slots.push(MetaSlotSpec {
                            col: i,
                            kind: MetaSlotKind::Dict(d),
                        });
                    }
                    if let Some(f) = p.fsst {
                        meta_ranges.push((f.offset, f.compressed_len as usize));
                        meta_slots.push(MetaSlotSpec {
                            col: i,
                            kind: MetaSlotKind::Fsst(f),
                        });
                    }
                    if let Some(z) = p.zstd_dict {
                        meta_ranges.push((z.offset, z.compressed_len as usize));
                        meta_slots.push(MetaSlotSpec {
                            col: i,
                            kind: MetaSlotKind::ZstdDict(z),
                        });
                    }
                }
                meta_ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                meta_slots.push(MetaSlotSpec {
                    col: i,
                    kind: MetaSlotKind::PageIndex(p.page_index),
                });
            }
            // The bitmap immediately follows `page_index`, contiguous with `[dict .. page_index]`
            // so a filtered scan fetches all three in one range read without bridging other
            // columns.
            if let Some(m) = wanted_page_dict_mask(&self.cols[i].chunk, i, &self.stages) {
                meta_ranges.push((m.offset, m.compressed_len as usize));
                meta_slots.push(MetaSlotSpec {
                    col: i,
                    kind: MetaSlotKind::PageDictMask(m),
                });
            }
        }
        Ok((meta_ranges, meta_slots))
    }

    fn install_decoded_col_meta(
        &mut self,
        col_i: usize,
        raw: DecodedColMetaBytes,
    ) -> Result<(), IoError> {
        let DecodedColMetaBytes {
            idx: idx_bytes,
            dict: dict_bytes,
            fsst: fsst_bytes,
            zdict: zdict_bytes,
            page_dict_masks,
            prefetched,
        } = raw;
        let (shared_prefetched_data, local_prefetched_data) = match prefetched {
            Some(PrefetchedColData::Shared(b)) => (Some(b), None),
            Some(PrefetchedColData::Local(b)) => (None, Some(b)),
            None => (None, None),
        };
        let field_dt = self.morsel.schema.field(col_i).data_type.clone();
        let (page_count, data_len, physical_type, narrow_dec) = {
            let p = &self.cols[col_i].chunk.paged;
            (
                p.page_count,
                p.data_len,
                p.physical_type,
                p.is_narrow_decimal(&field_dt),
            )
        };
        let index = PageIndex::decode(&idx_bytes, page_count, data_len)?;
        self.register_page_layout(&index)?;
        let dict = if let Some(bytes) = dict_bytes {
            let values = if bytes.len() <= MIN_CACHED_DICT_BYTES {
                decode_dict_vector(&bytes, &field_dt, narrow_dec)?
            } else {
                let m = &self.morsel;
                let context = (m.stripe_idx, m.needed_cols[col_i], &field_dt, narrow_dec);
                let key = Key::new(&m.location, m.file.file_len, &bytes, ("goose", context));
                match Cache::<Vector>::current().get(key) {
                    Some(hit) => hit,
                    None => {
                        let values = decode_dict_vector(&bytes, &field_dt, narrow_dec)?;
                        crate::decoded_cache::insert_dictionary(key, &values);
                        values
                    }
                }
            };
            Some(SharedDict::from_vector(values))
        } else {
            None
        };
        // A valid FSST symbol table has at most 255 symbols of 1..=8 bytes (<= 2,296 bytes) and
        // deserializes linearly in nanoseconds without encoder tables, so decode directly rather
        // than paying BLAKE3 hashing and global decoded_cache mutex contention per stripe.
        let fsst = match &fsst_bytes {
            Some(bytes) => Some(Arc::new(FsstTable::deserialize(bytes)?)),
            None => None,
        };
        let decomp = PageDecompressor::new(zdict_bytes.as_deref())?;
        let shared = Arc::new(SharedColMeta {
            index,
            dict,
            fsst,
            raw_zdict: zdict_bytes,
            physical_type,
            narrow_decimal_i64: narrow_dec,
            prefetched_data: shared_prefetched_data,
            page_dict_masks,
        });
        if let Some(shared_stripe) = self.morsel.shared_meta() {
            let mut guard = shared_stripe.cols.lock();
            if guard[col_i].is_none() {
                guard[col_i] = Some(Arc::clone(&shared));
            }
        }
        let prefetched_data = local_prefetched_data
            .or_else(|| shared.prefetched_data.clone())
            .or_else(|| {
                let slice = self.get_prefetched_slice(col_i)?;
                let dl = usize::try_from(data_len).ok()?;
                (dl <= slice.data().len()).then(|| slice.data().slice(0..dl))
            });
        self.cols[col_i].meta = Some(V2ColMeta {
            shared,
            decomp,
            prefetched_data,
        });
        Ok(())
    }

    pub(crate) fn apply_fetched_col_metas(
        &mut self,
        target_cols: &[usize],
        slots: Vec<MetaSlotSpec>,
        bytes_list: Vec<Bytes>,
    ) -> Result<(), IoError> {
        let col_count = self.cols.len();
        let mut raw_idx: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_dict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_fsst: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_zdict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_data: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_masks: Vec<Option<Bytes>> = vec![None; col_count];

        for (slot, bytes) in slots.into_iter().zip(bytes_list) {
            let col_i = slot.col;
            match slot.kind {
                MetaSlotKind::PageDictMask(span) => {
                    raw_masks[col_i] = verified_page_dict_mask(&span, bytes);
                }
                MetaSlotKind::WholeCol => {
                    let p = &self.cols[col_i].chunk.paged;
                    let (data, idx, dict, fsst, zdict) = slice_coalesced_paged_col(p, &bytes)?;
                    raw_data[col_i] = Some(data);
                    raw_idx[col_i] = Some(idx);
                    raw_dict[col_i] = dict;
                    raw_fsst[col_i] = fsst;
                    raw_zdict[col_i] = zdict;
                }
                MetaSlotKind::PageIndex(span) => {
                    span.verify(&bytes)?;
                    raw_idx[col_i] = Some(bytes);
                }
                MetaSlotKind::Dict(span) => {
                    span.verify(&bytes)?;
                    raw_dict[col_i] = Some(bytes);
                }
                MetaSlotKind::Fsst(span) => {
                    span.verify(&bytes)?;
                    raw_fsst[col_i] = Some(bytes);
                }
                MetaSlotKind::ZstdDict(span) => {
                    span.verify(&bytes)?;
                    raw_zdict[col_i] = Some(bytes);
                }
            }
        }
        let has_shared = self.morsel.shared_meta().is_some();
        for &i in target_cols {
            if self.cols[i].meta.is_some() {
                continue;
            }
            if let Some(idx) = raw_idx[i].take() {
                let prefetched = raw_data[i].take().map(|data| {
                    if has_shared {
                        PrefetchedColData::Shared(data)
                    } else {
                        PrefetchedColData::Local(data)
                    }
                });
                self.install_decoded_col_meta(
                    i,
                    DecodedColMetaBytes {
                        idx,
                        dict: raw_dict[i].take(),
                        fsst: raw_fsst[i].take(),
                        zdict: raw_zdict[i].take(),
                        page_dict_masks: raw_masks[i].take(),
                        prefetched,
                    },
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn init_surviving_pages(&mut self) -> Result<(), IoError> {
        let page_count = self.page_row_starts.len();
        if page_count == 0 {
            self.active_pages.clear();
            return Ok(());
        }
        let (p_start, p_end) = match self.morsel.page_range {
            Some((s, e)) => (s.min(page_count), e.min(page_count)),
            None => (0, page_count),
        };
        self.p_start = p_start;
        self.p_end = p_end;
        if p_start >= p_end {
            self.active_pages.clear();
            return Ok(());
        }
        let assigned_pages = p_end - p_start;
        self.morsel
            .source_ctx
            .scan_metrics
            .total_pages
            .fetch_add(assigned_pages as u64, Ordering::Relaxed);

        self.pred_dict_masks = Vec::with_capacity(self.stages.len());
        self.pred_dict_pages = Vec::with_capacity(self.stages.len());
        for stage in &self.stages {
            let meta = self.cols[stage.local_col].meta.as_ref();
            let dict_mask = match meta.and_then(|m| m.shared.dict.as_ref()) {
                Some(dv) => {
                    // A dictionary decoded under another type cannot answer this field's
                    // predicates.
                    if dv.data_type() != self.morsel.schema.field(stage.local_col).data_type {
                        None
                    } else {
                        precompute_dict_pred_mask(dv.vector(), &stage.preds)?
                    }
                }
                None => None,
            };
            let pages = match (
                meta,
                dict_mask.as_deref(),
                meta.and_then(|m| m.shared.page_dict_masks.as_deref()),
            ) {
                (Some(meta), Some(mask), Some(bitmap)) if predicates_reject_nulls(&stage.preds) => {
                    pages_with_selected_codes(bitmap, mask, meta.shared.index.pages.len())
                }
                _ => None,
            };
            self.pred_dict_masks.push(dict_mask);
            self.pred_dict_pages.push(pages);
        }

        let col_count = self.cols.len();
        let mut surviving = Vec::with_capacity(assigned_pages);
        for p_idx in p_start..p_end {
            if let Some(del_set) = &self.morsel.delete_positions {
                let (row_off, p_rows) = self.page_row_starts[p_idx];
                let f_start = self.morsel.stripe_row_offset + row_off as u64;
                let f_end = f_start + p_rows as u64;
                if del_set.range_cardinality(f_start..f_end) == p_rows as u64 {
                    continue;
                }
            }
            let mut pruned = false;
            for (entry_idx, stage) in self.stages.iter().enumerate() {
                if let Some(meta) = &self.cols[stage.local_col].meta {
                    let page = &meta.shared.index.pages[p_idx];
                    let no_selected_code = page.encoding() == PageEncoding::DictBitPack
                        && self.pred_dict_pages[entry_idx]
                            .as_ref()
                            .is_some_and(|pages| !pages[p_idx]);
                    if no_selected_code
                        || page_pruned_by_predicates(
                            page,
                            &self.morsel.schema.field(stage.local_col).data_type,
                            &stage.preds,
                        )
                    {
                        pruned = true;
                        break;
                    }
                }
            }
            if !pruned {
                surviving.push((p_idx, None, vec![None; col_count]));
            }
        }
        let zm_pruned = (assigned_pages - surviving.len()) as u64;
        if zm_pruned > 0 {
            self.morsel
                .source_ctx
                .scan_metrics
                .pruned_pages
                .fetch_add(zm_pruned, Ordering::Relaxed);
        }
        self.active_pages = surviving;
        Ok(())
    }

    pub(crate) fn apply_deletes_to_active_pages(&mut self) {
        let Some(del_set) = self.morsel.delete_positions.clone() else {
            return;
        };
        let mut next = Vec::with_capacity(self.active_pages.len());
        for (p_idx, cur_sel, cols) in std::mem::take(&mut self.active_pages) {
            let (row_off, p_rows) = self.page_row_starts[p_idx];
            let f_start = self.morsel.stripe_row_offset + row_off as u64;
            let Some(del_sel) =
                crate::table_source::build_delete_selectivity(p_rows, f_start, &del_set)
            else {
                next.push((p_idx, cur_sel, cols));
                continue;
            };
            if del_sel.active_count() == 0 {
                continue;
            }
            let combined = match cur_sel {
                None => del_sel,
                Some(existing) => {
                    let mut bits = MutableBitmap::with_capacity(p_rows);
                    for r in 0..p_rows {
                        bits.push(existing.is_selected(r) && del_sel.is_selected(r));
                    }
                    SelectivityVector::from_bitmap(bits.freeze())
                }
            };
            if combined.active_count() > 0 {
                next.push((p_idx, Some(combined), cols));
            }
        }
        self.active_pages = next;
    }
}
