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
use goose_ir::DataType;
use goose_ir::LengthKind;
use goose_ir::ScalarValue;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::MorselPoll;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::FetchStep;
use super::GooseCursorPhase;
use super::GooseMorselCursor;
use super::PayloadSlotData;
use super::PendingAsyncRanges;
use super::aggregate;
use super::take_retained_slots;
use crate::IoError;
use crate::goose_db::paged::ColumnDecodeContext;
use crate::goose_db::paged::LengthRegion;
use crate::goose_db::paged::PageCodec;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::StripeDecomp;
use crate::goose_db::paged::decode_page;
use crate::goose_db::paged::decode_page_selected;
use crate::goose_db::paged::decode_plain_bytes_owned;
use crate::goose_db::paged::decode_sub_block_raw;
use crate::goose_db::paged::decode_sub_blocks;
use crate::goose_db::stripe::READ_BATCH_ROWS;

pub(super) fn reject_unexpected_nulls(vec: &Vector, nullable: bool) -> Result<(), IoError> {
    if !nullable && vec.may_have_nulls() && (0..vec.len()).any(|r| vec.is_null(r)) {
        exn::bail!(IoError::data_corruption(
            "Invalid null in a nonnullable Goose column"
        ));
    }
    Ok(())
}

impl GooseMorselCursor {
    pub(super) fn decode_payload_page_for_col(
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
        let decode_ctx = ColumnDecodeContext {
            field: &field,
            narrow_decimal_i64: meta.shared.narrow_decimal_i64,
            emit_narrow_i64,
            dict: meta.shared.dict.as_ref(),
            fsst: meta.shared.fsst.as_deref(),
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
                        &mut meta.decomp,
                        decomp_ctx,
                        scratch,
                    )?;
                    match sparse_indices {
                        Some(active_rows) => full.take(active_rows),
                        None => full,
                    }
                } else if let Some(active_rows) = sparse_indices {
                    let raw = meta.decomp.decompress(
                        bytes,
                        entry.uncompressed_len as usize,
                        entry.codec(),
                        decomp_ctx,
                    )?;
                    decode_page_selected(raw, entry, decode_ctx, active_rows, scratch)?
                } else if entry.encoding() == PageEncoding::Plain
                    && matches!(field.data_type, DataType::Utf8 | DataType::Binary)
                    && entry.codec() != PageCodec::None
                {
                    let owned = meta.decomp.decompress_owned(
                        bytes,
                        entry.uncompressed_len as usize,
                        entry.codec(),
                        decomp_ctx,
                    )?;
                    decode_plain_bytes_owned(
                        owned,
                        entry.num_rows as usize,
                        &field.data_type,
                        scratch,
                    )?
                } else {
                    let raw = meta.decomp.decompress(
                        bytes,
                        entry.uncompressed_len as usize,
                        entry.codec(),
                        decomp_ctx,
                    )?;
                    decode_page(raw, entry, decode_ctx, scratch)?
                };
                reject_unexpected_nulls(&vec, field.nullable)?;
                vec
            }
            PayloadSlotData::SubBlocks(sb_bytes) => {
                let mut sb_iter = sb_bytes.iter().peekable();
                let sub_blocks = entry.sub_blocks();
                let mut parts = Vec::with_capacity(sub_blocks.len());
                for (sb_idx, sb) in sub_blocks.iter().enumerate() {
                    if let Some((_, bytes)) = sb_iter.next_if(|&&(idx, _)| idx == sb_idx) {
                        let part = decode_sub_block_raw(
                            bytes,
                            sb,
                            &field,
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

    pub(super) fn step_load_payload_data(
        &mut self,
        payload_cols: Vec<usize>,
        mut range_targets: Vec<(usize, usize, Option<usize>)>,
        mut pending: Option<PendingAsyncRanges>,
    ) -> Result<Option<MorselPoll>, IoError> {
        let ranges =
            if pending.is_none() {
                let mut all_p_ranges: Vec<(u64, usize)> = Vec::new();
                for &col_idx in &payload_cols {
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
                                .map(|(p_idx, _, _)| {
                                    let e = &meta.shared.index.pages[*p_idx];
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
                            for (slot, (p_idx, sel, _)) in self.active_pages.iter().enumerate() {
                                let e = &meta.shared.index.pages[*p_idx];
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

    /// Decodes one virtual length output for `p_idx`; sparse selections return dense values.
    pub(super) fn decode_length_output_page(
        &self,
        out_idx: usize,
        p_idx: usize,
        p_rows: usize,
        sparse_indices: Option<&[u32]>,
        decoded_cols: &[Option<Vector>],
    ) -> Result<Vector, IoError> {
        let out = self
            .morsel
            .length_outputs
            .get(out_idx)
            .ok_or_else(|| IoError::internal("Missing Goose length output"))?;
        let vec = if let Some(bytes) = &self.length_loaded[out_idx] {
            let region = LengthRegion::parse_header(bytes)?;
            let decoded = match sparse_indices {
                Some(active_rows) => {
                    region.decode_page_selected(p_idx, p_rows, active_rows, out.kind)?
                }
                None => region.decode_page(p_idx, p_rows, out.kind)?,
            };
            Vector::Flat(FlatVector::Int32 {
                values: decoded.values,
                nulls: decoded.nulls,
            })
        } else {
            let local = out.fallback_local_col.ok_or_else(|| {
                IoError::internal("Goose length output has neither a length region nor a fallback")
            })?;
            let raw = decoded_cols
                .get(local)
                .and_then(|v| v.as_ref())
                .ok_or_else(|| IoError::internal("Missing Goose fallback length column"))?;
            lengths_from_string_vector(raw, out.kind)?
        };
        if !out.nullable && vec.may_have_nulls() && (0..vec.len()).any(|r| vec.is_null(r)) {
            exn::bail!(IoError::data_corruption(
                "Invalid null in a nonnullable Goose length column"
            ));
        }
        Ok(vec)
    }

    pub(super) fn step_emit_pages(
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

        while slot_cursor < self.active_pages.len() {
            let slot = slot_cursor;
            slot_cursor += 1;
            let p_idx = self.active_pages[slot].0;
            let sel = self.active_pages[slot].1.take();
            let mut decoded_cols = std::mem::take(&mut self.active_pages[slot].2);
            let (_, p_rows) = self.page_row_starts[p_idx];
            if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
                continue;
            }
            let sparse_indices: Option<Vec<u32>> = sel.as_ref().and_then(|s| {
                let active = s.active_count();
                (active < p_rows && active.saturating_mul(4) < p_rows).then(|| s.to_indices())
            });
            for &col_idx in &payload_cols {
                let res = self.decode_payload_page_for_col(
                    col_idx,
                    slot,
                    p_idx,
                    sparse_indices.as_deref(),
                    &mut pooled.0,
                    &mut pooled.1,
                );
                match res {
                    Ok(v) => decoded_cols[col_idx] = Some(v),
                    Err(err) => {
                        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                        return Err(err);
                    }
                }
            }
            let mut length_cols = Vec::with_capacity(self.morsel.length_outputs.len());
            for out_idx in 0..self.morsel.length_outputs.len() {
                match self.decode_length_output_page(
                    out_idx,
                    p_idx,
                    p_rows,
                    sparse_indices.as_deref(),
                    &decoded_cols,
                ) {
                    Ok(v) => length_cols.push(v),
                    Err(err) => {
                        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                        return Err(err);
                    }
                }
            }

            let (page_batch, emit_direct) = if let Some(active_rows) = sparse_indices.as_deref() {
                let mut cols: Vec<Vector> = self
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
                cols.extend(length_cols);
                let dense = RowVector::new_with_rows(
                    Arc::clone(&self.morsel.output_schema),
                    cols,
                    active_rows.len(),
                )
                .map_err(IoError::from_vector);
                match dense {
                    Ok(b) => (b, false),
                    Err(e) => {
                        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                        return Err(e);
                    }
                }
            } else {
                let mut cols: Vec<Vector> = self
                    .morsel
                    .projection
                    .iter()
                    .map(|&i| decoded_cols[i].as_ref().expect("decoded column").clone())
                    .collect();
                cols.extend(length_cols);
                let res =
                    RowVector::new_with_rows(Arc::clone(&self.morsel.output_schema), cols, p_rows)
                        .map_err(IoError::from_vector);
                let mut batch = match res {
                    Ok(b) => b,
                    Err(e) => {
                        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                        return Err(e);
                    }
                };
                let mut direct = false;
                if let Some(s) = sel
                    && s.active_count() < p_rows
                {
                    batch = batch.with_selection(s);
                    direct = true;
                }
                (batch, direct)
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
}

fn char_count(bytes: &[u8]) -> usize {
    if bytes.is_ascii() {
        bytes.len()
    } else {
        bytes.iter().filter(|b| *b & 0xC0 != 0x80).count()
    }
}

/// Derives an `Int32` length vector from a decoded `Utf8`/`Binary` vector (fallback path).
fn lengths_from_string_vector(vec: &Vector, kind: LengthKind) -> Result<Vector, IoError> {
    let flat = vec.to_flat();
    let n = flat.len();
    let mut out = MutableBuffer::<i32>::with_capacity(n);
    out.resize(n, 0);
    let nulls = match &flat {
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            is_ascii,
        } => {
            for (i, dst) in out.as_mut_slice().iter_mut().enumerate() {
                if nulls.as_ref().is_some_and(|bm| !bm.is_set(i)) {
                    continue;
                }
                let view = &views.as_slice()[i];
                let len = match kind {
                    LengthKind::Byte => view.len,
                    LengthKind::Char => {
                        if *is_ascii {
                            view.len
                        } else {
                            char_count(view.as_bytes(buffers)) as u32
                        }
                    }
                };
                *dst = i32::try_from(len)
                    .map_err(|_| IoError::overflow("String length exceeds INT"))?;
            }
            nulls.clone()
        }
        FlatVector::Binary {
            views,
            buffers: _,
            nulls,
        } => {
            if kind == LengthKind::Char {
                exn::bail!(IoError::internal(
                    "Character length requested for a binary fallback column"
                ));
            }
            for (i, dst) in out.as_mut_slice().iter_mut().enumerate() {
                if nulls.as_ref().is_some_and(|bm| !bm.is_set(i)) {
                    continue;
                }
                let len = views.as_slice()[i].0.len;
                *dst = i32::try_from(len)
                    .map_err(|_| IoError::overflow("String length exceeds INT"))?;
            }
            nulls.clone()
        }
        other => {
            exn::bail!(IoError::internal(format!(
                "Cannot derive string lengths from {:?}",
                other.data_type()
            )));
        }
    };
    Ok(Vector::Flat(FlatVector::Int32 {
        values: out.freeze(),
        nulls,
    }))
}
