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

//! Payload page loading, decoding, and batch emission for [`GooseMorselCursor`].

use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_ir::ColumnProjection;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::ConstantVector;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::eval_sub_column;

use crate::IoError;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::paged::ColumnDecodeContext;
use crate::goose_db::paged::DecodedPageOffsets;
use crate::goose_db::paged::DecodedPageOffsetsExt as _;
use crate::goose_db::paged::PageCodec;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::StripeDecomp;
use crate::goose_db::paged::decode_dict_sub_column_page;
use crate::goose_db::paged::decode_null_header_is_valid;
use crate::goose_db::paged::decode_page;
use crate::goose_db::paged::decode_page_selected;
use crate::goose_db::paged::decode_plain_bytes_owned;
use crate::goose_db::paged::decode_sub_block_raw;
use crate::goose_db::paged::decode_sub_blocks;
use crate::goose_db::scan::cursor::FetchStep;
use crate::goose_db::scan::cursor::GooseCursorPhase;
use crate::goose_db::scan::cursor::GooseMorselCursor;
use crate::goose_db::scan::cursor::PayloadSlotData;
use crate::goose_db::scan::cursor::PendingAsyncRanges;
use crate::goose_db::scan::cursor::aggregate;
use crate::goose_db::scan::cursor::take_retained_slots;
use crate::goose_db::stripe::READ_BATCH_ROWS;

pub(crate) fn reject_unexpected_nulls(vec: &Vector, nullable: bool) -> Result<(), IoError> {
    if !nullable && vec.may_have_nulls() && (0..vec.len()).any(|r| vec.is_null(r)) {
        exn::bail!(IoError::data_corruption(
            "Invalid null in a nonnullable Goose column"
        ));
    }
    Ok(())
}

impl GooseMorselCursor {
    pub(crate) fn decode_payload_page_for_col(
        &mut self,
        col_idx: usize,
        slot: usize,
        p_idx: usize,
        sparse_indices: Option<&[u32]>,
        scratch: &mut PageDecodeScratch,
        decomp_ctx: &mut StripeDecomp,
    ) -> Result<Vector, IoError> {
        let field = self.morsel.schema.field(col_idx).clone();
        let col = &mut self.cols[col_idx];
        let meta = col
            .meta
            .as_mut()
            .ok_or_else(|| IoError::internal("Missing Goose column page metadata"))?;
        let emit_narrow_i64 = meta.shared.narrow_decimal_i64
            && (self.morsel.pushed_agg.is_some() && field.data_type.is_narrow_decimal()
                || self.morsel.narrow_decimal_cols.get(col_idx) == Some(&true));
        let entry = &meta.shared.index.pages[p_idx];
        let page_offsets = match meta.shared.offsets.as_deref() {
            Some(offsets_block) => Some(
                offsets_block
                    .decode_page(
                        p_idx,
                        entry.num_rows as usize,
                        entry.null_count,
                        &mut meta.decomp,
                        decomp_ctx,
                        &mut scratch.tmp_u64,
                    )
                    .into_io()?,
            ),
            None => None,
        };
        let decode_ctx = ColumnDecodeContext {
            field: &field,
            physical_type: meta.shared.physical_type,
            emit_narrow_i64,
            dict: meta.shared.dict.as_ref(),
            fsst: meta.shared.fsst.as_deref(),
            page_offsets: page_offsets.as_ref(),
        };
        let vec = match &col.payload_raw.as_ref().expect("loaded payload slots")[slot] {
            PayloadSlotData::Decompressed(raw) => {
                let vec = match sparse_indices {
                    Some(active_rows) => {
                        decode_page_selected(raw, entry, decode_ctx, active_rows, scratch)?
                    }
                    None => decode_page(raw, entry, decode_ctx, scratch)?,
                };
                reject_unexpected_nulls(&vec, field.nullable)?;
                vec
            }
            PayloadSlotData::FullPage(bytes) => {
                if crc32fast::hash(bytes) != entry.crc32 {
                    exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                }
                let vec = if entry.encoding() == PageEncoding::SubBlocks {
                    let full = decode_sub_blocks(
                        bytes,
                        entry,
                        &field,
                        page_offsets.as_ref(),
                        &mut meta.decomp,
                        decomp_ctx,
                        scratch,
                    )?;
                    match sparse_indices {
                        Some(active_rows) => full.take(active_rows),
                        None => full,
                    }
                } else if let Some(active_rows) = sparse_indices {
                    let raw = meta
                        .decomp
                        .decompress(
                            bytes,
                            entry.uncompressed_len as usize,
                            entry.codec(),
                            decomp_ctx,
                        )
                        .into_io()?;
                    decode_page_selected(raw, entry, decode_ctx, active_rows, scratch)?
                } else if entry.encoding() == PageEncoding::Plain
                    && matches!(field.data_type, DataType::Utf8 | DataType::Binary)
                    && entry.codec() != PageCodec::None
                {
                    let owned = meta
                        .decomp
                        .decompress_owned(
                            bytes,
                            entry.uncompressed_len as usize,
                            entry.codec(),
                            decomp_ctx,
                        )
                        .into_io()?;
                    if let Some(po) = page_offsets.as_ref() {
                        po.decode_plain_payload_owned(owned)?
                    } else {
                        decode_plain_bytes_owned(
                            owned,
                            entry.num_rows as usize,
                            &field.data_type,
                            scratch,
                        )?
                    }
                } else {
                    let raw = meta
                        .decomp
                        .decompress(
                            bytes,
                            entry.uncompressed_len as usize,
                            entry.codec(),
                            decomp_ctx,
                        )
                        .into_io()?;
                    decode_page(raw, entry, decode_ctx, scratch)?
                };
                reject_unexpected_nulls(&vec, field.nullable)?;
                vec
            }
            PayloadSlotData::SubBlocks(sb_bytes) => {
                let mut sb_iter = sb_bytes.iter().peekable();
                let sub_blocks = entry.sub_blocks();
                let mut parts = Vec::with_capacity(sub_blocks.len());
                let mut row_start = 0usize;
                for (sb_idx, sb) in sub_blocks.iter().enumerate() {
                    if let Some((_, bytes)) = sb_iter.next_if(|&&(idx, _)| idx == sb_idx) {
                        let part = decode_sub_block_raw(
                            bytes,
                            sb,
                            &field,
                            page_offsets.as_ref().map(|po| (po, row_start)),
                            &mut meta.decomp,
                            decomp_ctx,
                            scratch,
                        )?;
                        if !field.nullable
                            && part.may_have_nulls()
                            && (0..sb.num_rows as usize).any(|r| part.is_null(r))
                        {
                            exn::bail!(IoError::data_corruption(
                                "Invalid null in a nonnullable Goose column"
                            ));
                        }
                        parts.push(part);
                    } else {
                        parts.push(Vector::Constant(ConstantVector::new(
                            ScalarValue::Null(field.data_type.clone()),
                            sb.num_rows as usize,
                        )));
                    }
                    row_start = row_start.saturating_add(sb.num_rows as usize);
                }
                let combined = if parts.len() == 1 {
                    parts.pop().expect("single sub-block")
                } else {
                    let refs: Vec<&Vector> = parts.iter().collect();
                    Vector::concat(&field.data_type, &refs).map_err(IoError::from_vector)?
                };
                if let Some(active_rows) = sparse_indices {
                    combined.take(active_rows)
                } else {
                    combined
                }
            }
        };
        Ok(vec)
    }

    pub(crate) fn step_load_payload_data(
        &mut self,
        payload_cols: Vec<usize>,
        mut range_targets: Vec<(usize, usize, Option<usize>)>,
        mut pending: Option<PendingAsyncRanges>,
    ) -> Result<Option<MorselPoll>, IoError> {
        let ranges =
            if pending.is_none() {
                let mut all_p_ranges: Vec<(u64, usize)> = Vec::new();
                for &col_idx in &payload_cols {
                    let has_offsets = self.cols[col_idx]
                        .meta
                        .as_ref()
                        .is_some_and(|m| m.shared.offsets.is_some());
                    if self.morsel.is_col_offsets_only(col_idx, has_offsets) {
                        self.cols[col_idx].payload_raw = None;
                        continue;
                    }
                    if let Some(slots) = self.cols[col_idx]
                        .retained_pages
                        .take()
                        .and_then(|kept| take_retained_slots(kept, &self.active_pages))
                    {
                        self.cols[col_idx].payload_raw = Some(slots);
                        continue;
                    }
                    if let Some(meta) = &self.cols[col_idx].meta {
                        if let Some(pre) = &meta.prefetched_data {
                            let slices: Vec<PayloadSlotData> = self
                                .active_pages
                                .iter()
                                .map(|page| {
                                    let e = &meta.shared.index.pages[page.page_idx];
                                    let s = e.rel_offset as usize;
                                    PayloadSlotData::FullPage(
                                        pre.slice(s..s + e.compressed_len as usize),
                                    )
                                })
                                .collect();
                            self.cols[col_idx].payload_raw = Some(slices);
                        } else {
                            let paged_meta = &self.cols[col_idx].chunk.paged;
                            let mut slots = Vec::with_capacity(self.active_pages.len());
                            for (slot, page) in self.active_pages.iter().enumerate() {
                                let p_idx = page.page_idx;
                                let sel = &page.sel;
                                let e = &meta.shared.index.pages[p_idx];
                                if !self.col_needs_payload_for_page(col_idx, e, has_offsets) {
                                    slots.push(PayloadSlotData::FullPage(Bytes::new()));
                                    continue;
                                }
                                if sel.is_none()
                                    && self.morsel.pushed_agg.as_ref().is_some_and(|plan| {
                                        !aggregate::needs_payload(plan, col_idx, e)
                                    })
                                {
                                    slots.push(PayloadSlotData::FullPage(Bytes::new()));
                                    continue;
                                }
                                let use_selective_sb = e.encoding() == PageEncoding::SubBlocks
                                    && sel
                                        .as_ref()
                                        .is_some_and(|s| s.active_count() < e.num_rows as usize);
                                if use_selective_sb {
                                    let s = sel.as_ref().expect("selective sub-blocks");
                                    let mut sb_row_start = 0usize;
                                    for (sb_idx, sb) in e.sub_blocks().iter().enumerate() {
                                        let sb_rows = sb.num_rows as usize;
                                        let any_hit = (sb_row_start..sb_row_start + sb_rows)
                                            .any(|r| s.is_selected(r));
                                        if any_hit {
                                            all_p_ranges.push((
                                                paged_meta.data_offset
                                                    + u64::from(e.rel_offset)
                                                    + u64::from(sb.rel_offset),
                                                sb.compressed_len as usize,
                                            ));
                                            range_targets.push((col_idx, slot, Some(sb_idx)));
                                        }
                                        sb_row_start += sb_rows;
                                    }
                                    slots.push(PayloadSlotData::SubBlocks(Vec::new()));
                                } else {
                                    all_p_ranges.push((
                                        paged_meta.data_offset + u64::from(e.rel_offset),
                                        e.compressed_len as usize,
                                    ));
                                    range_targets.push((col_idx, slot, None));
                                    slots.push(PayloadSlotData::FullPage(Bytes::new()));
                                }
                            }
                            self.cols[col_idx].payload_raw = Some(slots);
                        }
                    }
                }
                all_p_ranges
            } else {
                Vec::new()
            };

        let split_morsel = self.morsel.page_range.is_some();
        match self.fetch_ranges(&ranges, split_morsel, &mut pending)? {
            FetchStep::Pending { signal, observed } => {
                self.phase = GooseCursorPhase::LoadPayloadData {
                    payload_cols,
                    range_targets,
                    pending,
                };
                Ok(Some(MorselPoll::PendingIo { signal, observed }))
            }
            FetchStep::Ready(all_bytes) => {
                for ((col_idx, slot, sb_opt), bytes) in range_targets.into_iter().zip(all_bytes) {
                    let slots = self.cols[col_idx]
                        .payload_raw
                        .as_mut()
                        .expect("payload slots");
                    match (&mut slots[slot], sb_opt) {
                        (PayloadSlotData::FullPage(dst), None) => *dst = bytes,
                        (PayloadSlotData::SubBlocks(vec), Some(sb_idx)) => {
                            vec.push((sb_idx, bytes));
                        }
                        _ => unreachable!("mismatched payload slot kind"),
                    }
                }
                self.phase = if self.morsel.pushed_agg.is_some() {
                    GooseCursorPhase::EmitPushedAgg { payload_cols }
                } else {
                    GooseCursorPhase::EmitPages {
                        payload_cols,
                        slot_cursor: 0,
                    }
                };
                Ok(None)
            }
        }
    }

    pub(crate) fn step_emit_pages(
        &mut self,
        payload_cols: Vec<usize>,
        mut slot_cursor: usize,
    ) -> Result<MorselPoll, IoError> {
        if slot_cursor >= self.active_pages.len() {
            self.lease.release_now();
            return Ok(MorselPoll::Done);
        }

        let target_batch_rows = self.b_size.clamp(1, READ_BATCH_ROWS);
        let mut pending_batches: Vec<RowVector> = Vec::new();
        let mut pending_rows = 0usize;
        let mut direct_after_pending: Option<RowVector> = None;

        let mut pooled = self
            .morsel
            .source_ctx
            .scratch_pool
            .lock()
            .pop()
            .unwrap_or_else(|| (PageDecodeScratch::new(), StripeDecomp::new()));

        let has_sub_columns = self.morsel.has_sub_columns();
        while slot_cursor < self.active_pages.len() {
            let slot = slot_cursor;
            slot_cursor += 1;
            let p_idx = self.active_pages[slot].page_idx;
            let sel = self.active_pages[slot].sel.take();
            let mut decoded_cols = std::mem::take(&mut self.active_pages[slot].decoded_cols);
            let mut decoded_sub_outputs =
                std::mem::take(&mut self.active_pages[slot].decoded_sub_outputs);
            let (_, p_rows) = self.page_row_starts[p_idx];
            if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
                continue;
            }
            let sparse_indices: Option<Vec<u32>> = sel.as_ref().and_then(|s| {
                let active = s.active_count();
                (active < p_rows && active.saturating_mul(4) < p_rows).then(|| s.to_indices())
            });

            let page_batch_res: Result<(RowVector, bool), IoError> = if !has_sub_columns {
                (|| {
                    for &col_idx in &payload_cols {
                        let v = self.decode_payload_page_for_col(
                            col_idx,
                            slot,
                            p_idx,
                            sparse_indices.as_deref(),
                            &mut pooled.0,
                            &mut pooled.1,
                        )?;
                        decoded_cols[col_idx] = Some(v);
                    }
                    if let Some(active_rows) = sparse_indices.as_deref() {
                        let cols = self
                            .morsel
                            .projection
                            .iter()
                            .map(|&i| {
                                let col = decoded_cols[i].as_ref().expect("decoded column");
                                if self.cols[i].evaluated {
                                    col.take(active_rows)
                                } else {
                                    col.clone()
                                }
                            })
                            .collect();
                        let dense = RowVector::new_with_rows(
                            Arc::clone(&self.morsel.output_schema),
                            cols,
                            active_rows.len(),
                        )
                        .map_err(IoError::from_vector)?;
                        Ok((dense, false))
                    } else {
                        let cols = self
                            .morsel
                            .projection
                            .iter()
                            .map(|&i| decoded_cols[i].as_ref().expect("decoded column").clone())
                            .collect();
                        let mut batch = RowVector::new_with_rows(
                            Arc::clone(&self.morsel.output_schema),
                            cols,
                            p_rows,
                        )
                        .map_err(IoError::from_vector)?;
                        let mut direct = false;
                        if let Some(s) = sel
                            && s.active_count() < p_rows
                        {
                            batch = batch.with_selection(s);
                            direct = true;
                        }
                        Ok((batch, direct))
                    }
                })()
            } else {
                (|| {
                    let out_rows = sparse_indices.as_deref().map_or(p_rows, <[u32]>::len);
                    let mut page_offsets_cache: Vec<Option<DecodedPageOffsets>> =
                        vec![None; self.cols.len()];
                    let mut cols = Vec::with_capacity(self.morsel.projection.len());
                    for out_slot in 0..self.morsel.projection.len() {
                        let col_idx = self.morsel.projection[out_slot];
                        let proj = self.morsel.output_projection(out_slot);
                        let vec = match proj {
                            ColumnProjection::Full => {
                                if decoded_cols[col_idx].is_none() {
                                    let v = self.decode_payload_page_for_col(
                                        col_idx,
                                        slot,
                                        p_idx,
                                        sparse_indices.as_deref(),
                                        &mut pooled.0,
                                        &mut pooled.1,
                                    )?;
                                    decoded_cols[col_idx] = Some(v);
                                }
                                let col = decoded_cols[col_idx].as_ref().expect("decoded column");
                                match sparse_indices.as_deref() {
                                    Some(active_rows) if self.cols[col_idx].evaluated => {
                                        col.take(active_rows)
                                    }
                                    _ => col.clone(),
                                }
                            }
                            _ if self
                                .sub_output_evaluated
                                .get(out_slot)
                                .copied()
                                .unwrap_or(false) =>
                            {
                                let v = decoded_sub_outputs[out_slot]
                                    .take()
                                    .expect("evaluated sub-column output");
                                match sparse_indices.as_deref() {
                                    Some(active_rows) => v.take(active_rows),
                                    None => v,
                                }
                            }
                            _ => self.decode_sub_column_output_for_page(
                                col_idx,
                                proj,
                                slot,
                                p_idx,
                                out_rows,
                                sparse_indices.as_deref(),
                                &mut decoded_cols,
                                &mut page_offsets_cache,
                                &mut pooled.0,
                                &mut pooled.1,
                            )?,
                        };
                        cols.push(vec);
                    }
                    if let Some(active_rows) = sparse_indices.as_deref() {
                        let dense = RowVector::new_with_rows(
                            Arc::clone(&self.morsel.output_schema),
                            cols,
                            active_rows.len(),
                        )
                        .map_err(IoError::from_vector)?;
                        Ok((dense, false))
                    } else {
                        let mut batch = RowVector::new_with_rows(
                            Arc::clone(&self.morsel.output_schema),
                            cols,
                            p_rows,
                        )
                        .map_err(IoError::from_vector)?;
                        let mut direct = false;
                        if let Some(s) = sel
                            && s.active_count() < p_rows
                        {
                            batch = batch.with_selection(s);
                            direct = true;
                        }
                        Ok((batch, direct))
                    }
                })()
            };

            let (page_batch, emit_direct) = match page_batch_res {
                Ok(pair) => pair,
                Err(err) => {
                    self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                    return Err(err);
                }
            };

            if page_batch.active_rows() == 0 {
                continue;
            }
            if emit_direct
                || (pending_batches.is_empty() && page_batch.num_rows >= target_batch_rows)
            {
                if pending_batches.is_empty() {
                    pending_batches.push(page_batch);
                } else {
                    direct_after_pending = Some(page_batch);
                }
                break;
            }
            pending_rows += page_batch.num_rows;
            pending_batches.push(page_batch);
            if pending_rows >= target_batch_rows {
                break;
            }
        }

        self.morsel.source_ctx.scratch_pool.lock().push(pooled);

        if pending_batches.is_empty() {
            self.lease.release_now();
            return Ok(MorselPoll::Done);
        }

        let combined = if pending_batches.len() == 1 {
            pending_batches.pop().expect("single batch")
        } else {
            self.concat_projected_batches(&pending_batches)?
        };

        if let Some(direct_batch) = direct_after_pending {
            if combined.num_rows <= self.b_size {
                self.phase = GooseCursorPhase::EmitSlice {
                    payload_cols,
                    next_slot_cursor: slot_cursor,
                    batch: direct_batch,
                    offset: 0,
                };
                return Ok(MorselPoll::Batch(combined));
            }
            let compacted_all =
                self.concat_projected_batches(&[combined.compact(), direct_batch.compact()])?;
            let first = compacted_all.slice(0, self.b_size);
            self.phase = GooseCursorPhase::EmitSlice {
                payload_cols,
                next_slot_cursor: slot_cursor,
                batch: compacted_all,
                offset: self.b_size,
            };
            return Ok(MorselPoll::Batch(first));
        }

        if combined.num_rows <= self.b_size {
            self.phase = GooseCursorPhase::EmitPages {
                payload_cols,
                slot_cursor,
            };
            return Ok(MorselPoll::Batch(combined));
        }
        let first = combined.slice(0, self.b_size);
        self.phase = GooseCursorPhase::EmitSlice {
            payload_cols,
            next_slot_cursor: slot_cursor,
            batch: combined,
            offset: self.b_size,
        };
        Ok(MorselPoll::Batch(first))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Page-level sub-column decoder shares scratch, decompressor, and per-page caches without extra allocation"
    )]
    pub(crate) fn decode_sub_column_output_for_page(
        &mut self,
        col_idx: usize,
        proj: ColumnProjection,
        slot: usize,
        p_idx: usize,
        out_rows: usize,
        sparse_indices: Option<&[u32]>,
        decoded_cols: &mut [Option<Vector>],
        page_offsets_cache: &mut [Option<DecodedPageOffsets>],
        scratch: &mut PageDecodeScratch,
        decomp_ctx: &mut StripeDecomp,
    ) -> Result<Vector, IoError> {
        // Fast path 1: O(1) PageIndex null_count answers IsValid with zero I/O and zero decode.
        if proj == ColumnProjection::IsValid {
            let entry = &self.cols[col_idx]
                .meta
                .as_ref()
                .ok_or_else(|| IoError::internal("Missing Goose column page metadata"))?
                .shared
                .index
                .pages[p_idx];
            if entry.null_count == 0 || entry.null_count == entry.num_rows {
                return Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Boolean(entry.null_count == 0),
                    out_rows,
                )));
            }
        }

        // Fast path 2: Split VarlenOffsets answers ByteLen/CharLen/IsValid with zero payload I/O.
        let has_offsets = self.cols[col_idx]
            .meta
            .as_ref()
            .is_some_and(|m| m.shared.offsets.is_some());
        if has_offsets {
            if page_offsets_cache[col_idx].is_none() {
                let meta = self.cols[col_idx]
                    .meta
                    .as_mut()
                    .ok_or_else(|| IoError::internal("Missing Goose column page metadata"))?;
                let entry = &meta.shared.index.pages[p_idx];
                let offsets_block = meta.shared.offsets.as_deref().expect("offsets block");
                let po = offsets_block
                    .decode_page(
                        p_idx,
                        entry.num_rows as usize,
                        entry.null_count,
                        &mut meta.decomp,
                        decomp_ctx,
                        &mut scratch.tmp_u64,
                    )
                    .into_io()?;
                page_offsets_cache[col_idx] = Some(po);
            }
            let po = page_offsets_cache[col_idx]
                .as_ref()
                .expect("cached page offsets");
            return match proj {
                ColumnProjection::ByteLen => po.eval_length_vector(false, sparse_indices),
                ColumnProjection::CharLen => po.eval_length_vector(true, sparse_indices),
                ColumnProjection::IsValid => Ok(po.eval_is_null_vector(true, sparse_indices)),
                ColumnProjection::Full => unreachable!("handled by caller"),
            };
        }

        // Fast path 3: DictBitPack O(|D|) cached length table + compact code gather (zero string
        // materialization), or null-header-only IsValid without decoding values.
        let (encoding, has_dict) = {
            let meta = self.cols[col_idx]
                .meta
                .as_ref()
                .ok_or_else(|| IoError::internal("Missing Goose column page metadata"))?;
            (
                meta.shared.index.pages[p_idx].encoding(),
                meta.shared.dict.is_some(),
            )
        };
        let can_dict_len = encoding == PageEncoding::DictBitPack
            && has_dict
            && matches!(proj, ColumnProjection::ByteLen | ColumnProjection::CharLen);
        let can_null_header = proj == ColumnProjection::IsValid
            && matches!(
                encoding,
                PageEncoding::DictBitPack
                    | PageEncoding::Plain
                    | PageEncoding::ForBitPack
                    | PageEncoding::PforFastLanes1024
                    | PageEncoding::Fsst
                    | PageEncoding::ByteStreamSplit
            );
        if (can_dict_len || can_null_header)
            && let Some(payload_slots) = self.cols[col_idx].payload_raw.as_ref()
            && !matches!(payload_slots[slot], PayloadSlotData::SubBlocks(_))
        {
            let col = &mut self.cols[col_idx];
            let meta = col.meta.as_mut().expect("column meta");
            let entry = meta.shared.index.pages[p_idx].clone();
            let raw: &[u8] = match &col.payload_raw.as_ref().expect("payload slots")[slot] {
                PayloadSlotData::Decompressed(raw) => raw.as_ref(),
                PayloadSlotData::FullPage(bytes) => {
                    if crc32fast::hash(bytes) != entry.crc32 {
                        exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                    }
                    meta.decomp
                        .decompress(
                            bytes,
                            entry.uncompressed_len as usize,
                            entry.codec(),
                            decomp_ctx,
                        )
                        .into_io()?
                }
                PayloadSlotData::SubBlocks(_) => unreachable!(),
            };
            if can_dict_len {
                let dict = meta.shared.dict.as_ref().expect("dict");
                return decode_dict_sub_column_page(
                    raw,
                    &entry,
                    dict,
                    proj == ColumnProjection::CharLen,
                    sparse_indices,
                );
            }
            return decode_null_header_is_valid(raw, entry.num_rows as usize, sparse_indices);
        }

        // General lossless fallback: decode base column once and derive sub-column projection.
        if decoded_cols[col_idx].is_none() {
            let base = self.decode_payload_page_for_col(
                col_idx,
                slot,
                p_idx,
                sparse_indices,
                scratch,
                decomp_ctx,
            )?;
            decoded_cols[col_idx] = Some(base);
        }
        let base = decoded_cols[col_idx].as_ref().expect("decoded base column");
        let base_for_rows;
        let target = match sparse_indices {
            Some(active_rows) if self.cols[col_idx].evaluated => {
                base_for_rows = base.take(active_rows);
                &base_for_rows
            }
            _ => base,
        };
        eval_sub_column(target, proj)
    }
}
