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

//! Sub-column (`ByteLen`, `CharLen`, `IsValid`) filter and offsets/metadata helpers for
//! [`crate::goose_db::scan::cursor::GooseMorselCursor`].

use bytes::Bytes;
use exn::Result;
use fastant::Instant;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::eval_early_predicates;
use goose_ir::ColumnProjection;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::ConstantVector;
use goose_vector::ScanByteBudget;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_sub_column;

use crate::IoError;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::paged::ColumnDecodeContext;
use crate::goose_db::paged::DecodedPageOffsets;
use crate::goose_db::paged::DecodedPageOffsetsExt as _;
use crate::goose_db::paged::PageCodec;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageDecompressor;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::PageEntry;
use crate::goose_db::paged::PagePredicates;
use crate::goose_db::paged::StripeDecomp;
use crate::goose_db::paged::decode_null_header_is_valid;
use crate::goose_db::paged::decode_page;
use crate::goose_db::paged::decode_sub_blocks;
use crate::goose_db::paged::eval_dict_sub_column_predicates;
use crate::goose_db::scan::SharedColMeta;
use crate::goose_db::scan::cursor::GooseCursorPhase;
use crate::goose_db::scan::cursor::GooseMorselCursor;
use crate::goose_db::scan::cursor::PayloadSlotData;
use crate::goose_db::scan::tautology::page_always_true_in_index;

impl GooseMorselCursor {
    pub(crate) fn matching_sub_output_slots(
        &self,
        local_col: usize,
        proj: ColumnProjection,
    ) -> Vec<usize> {
        if self.morsel.pushed_agg.is_some() || proj == ColumnProjection::Full {
            return Vec::new();
        }
        self.morsel
            .projection
            .iter()
            .enumerate()
            .filter_map(|(slot, &lc)| {
                (lc == local_col && self.morsel.output_projection(slot) == proj).then_some(slot)
            })
            .collect()
    }

    pub(crate) fn col_has_unevaluated_output(&self, local_col: usize) -> bool {
        if !self.cols[local_col].output_needed {
            return false;
        }
        if self.morsel.pushed_agg.is_some() || !self.morsel.has_sub_columns() {
            return !self.cols[local_col].evaluated;
        }
        self.morsel
            .projection
            .iter()
            .enumerate()
            .any(|(slot, &lc)| {
                if lc != local_col {
                    return false;
                }
                match self.morsel.output_projection(slot) {
                    ColumnProjection::Full => !self.cols[local_col].evaluated,
                    _ => !self
                        .sub_output_evaluated
                        .get(slot)
                        .copied()
                        .unwrap_or(false),
                }
            })
    }

    pub(crate) fn col_needs_payload_for_page(
        &self,
        col_idx: usize,
        entry: &PageEntry,
        has_offsets: bool,
    ) -> bool {
        if let Some(plan) = &self.morsel.pushed_agg {
            return plan
                .aggs
                .iter()
                .zip(&plan.projections)
                .any(|(agg, &proj)| match agg.op {
                    goose_vector::ScanAggOp::CountStar => false,
                    goose_vector::ScanAggOp::CountCol { output_slot }
                    | goose_vector::ScanAggOp::SumCol { output_slot }
                    | goose_vector::ScanAggOp::MinCol { output_slot }
                    | goose_vector::ScanAggOp::MaxCol { output_slot }
                        if output_slot == col_idx =>
                    {
                        proj == ColumnProjection::Full || !has_offsets
                    }
                    goose_vector::ScanAggOp::SumAdjustedProduct {
                        left_slot,
                        right_slot,
                        ..
                    } if left_slot == col_idx || right_slot == col_idx => true,
                    _ => false,
                });
        }
        if !self.morsel.has_sub_columns() {
            return true;
        }
        for (slot, &lc) in self.morsel.projection.iter().enumerate() {
            if lc != col_idx {
                continue;
            }
            match self.morsel.output_projection(slot) {
                ColumnProjection::Full => {
                    if !self.cols[col_idx].evaluated {
                        return true;
                    }
                }
                ColumnProjection::IsValid => {
                    if !self
                        .sub_output_evaluated
                        .get(slot)
                        .copied()
                        .unwrap_or(false)
                        && !has_offsets
                        && entry.null_count != 0
                        && entry.null_count != entry.num_rows
                    {
                        return true;
                    }
                }
                ColumnProjection::ByteLen | ColumnProjection::CharLen => {
                    if !self
                        .sub_output_evaluated
                        .get(slot)
                        .copied()
                        .unwrap_or(false)
                        && !has_offsets
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    pub(crate) fn charge_col_offsets(&mut self, local_col: usize) -> Result<(), IoError> {
        let bytes_u64 = self.cols[local_col]
            .chunk
            .paged
            .offsets
            .map_or(0, |s| u64::from(s.uncompressed_len));
        let need = usize::try_from(bytes_u64)
            .ok()
            .ok_or_else(|| IoError::overflow("Goose offsets block exceeds addressable size"))?;
        if need > self.max_window_bytes.saturating_sub(self.charged_window) {
            exn::bail!(IoError::new(
                goose_ir::ErrorCode::MemoryLimitExceeded,
                "Goose stripe exceeds scan memory window"
            ));
        }
        ScanByteBudget::current().charge(need)?;
        self.charged_window += need;
        Ok(())
    }

    /// Evaluates a filter stage directly from `StreamKind::VarlenOffsets` and/or `PageIndex`
    /// nullability metadata without reading any column data pages.
    pub(crate) fn run_offsets_or_index_filter_stage(
        &mut self,
        stage_pos: usize,
        offsets_fast_path: bool,
        stage_started: Option<Instant>,
    ) -> Result<(), IoError> {
        let stage = &self.stages[stage_pos];
        let col_idx = stage.local_col;
        let orig_col = stage.orig_col;
        let stage_proj = stage.projection;
        let is_advisory = stage.is_unprojected_advisory;
        if offsets_fast_path {
            self.charge_col_offsets(col_idx)?;
        }
        let field = self.morsel.schema.field(col_idx).clone();
        let preds = self.stages[stage_pos].preds.clone();
        let matching_slots = self.matching_sub_output_slots(col_idx, stage_proj);
        let need_out = !matching_slots.is_empty();
        let active = std::mem::take(&mut self.active_pages);
        let mut next_active = Vec::with_capacity(active.len());
        let mut rows_in = 0u64;
        let mut rows_out = 0u64;
        let mut pooled = self
            .morsel
            .source_ctx
            .scratch_pool
            .lock()
            .pop()
            .unwrap_or_else(|| (PageDecodeScratch::new(), StripeDecomp::new()));
        {
            let meta = self.cols[col_idx]
                .meta
                .as_mut()
                .expect("filter column meta");
            for mut page in active {
                let p_idx = page.page_idx;
                let cur_sel = page.sel.take();
                let entry = &meta.shared.index.pages[p_idx];
                let p_in = cur_sel
                    .as_ref()
                    .map_or(entry.num_rows as usize, |s| s.active_count());
                rows_in += p_in as u64;
                if stage_proj == ColumnProjection::Full
                    && page_always_true_in_index(
                        &meta.shared.index,
                        p_idx,
                        &field.data_type,
                        &preds,
                    )
                {
                    rows_out += p_in as u64;
                    page.sel = cur_sel;
                    next_active.push(page);
                    continue;
                }
                if stage_proj == ColumnProjection::IsValid
                    && (entry.null_count == 0 || entry.null_count == entry.num_rows)
                {
                    let valid_vec = Vector::Constant(ConstantVector::new(
                        ScalarValue::Boolean(entry.null_count == 0),
                        entry.num_rows as usize,
                    ));
                    let sel = match eval_early_predicates(&preds, &valid_vec, cur_sel.as_ref()) {
                        Ok(sel) => sel,
                        Err(err) => {
                            self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                            return Err(err);
                        }
                    };
                    let p_out = sel.active_count();
                    rows_out += p_out as u64;
                    if p_out > 0 {
                        for &out_slot in &matching_slots {
                            page.decoded_sub_outputs[out_slot] = Some(valid_vec.clone());
                        }
                        page.sel = Some(sel);
                        next_active.push(page);
                    }
                    continue;
                }
                let offsets_block = meta.shared.offsets.as_deref().expect("offsets block");
                let page_offsets = match offsets_block
                    .decode_page(
                        p_idx,
                        entry.num_rows as usize,
                        entry.null_count,
                        &mut meta.decomp,
                        &mut pooled.1,
                        &mut pooled.0.tmp_u64,
                    )
                    .into_io()
                {
                    Ok(po) => po,
                    Err(err) => {
                        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                        return Err(err);
                    }
                };
                let (sel, opt_vec) = match stage_proj {
                    ColumnProjection::Full => (
                        page_offsets
                            .eval_predicates(&preds, &field.data_type, cur_sel.as_ref())
                            .expect("offsets-supported predicates"),
                        None,
                    ),
                    ColumnProjection::ByteLen | ColumnProjection::CharLen => {
                        match page_offsets.eval_length_predicates(
                            stage_proj == ColumnProjection::CharLen,
                            &preds,
                            cur_sel.as_ref(),
                            need_out,
                        ) {
                            Ok(pair) => pair,
                            Err(err) => {
                                self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                                return Err(err);
                            }
                        }
                    }
                    ColumnProjection::IsValid => {
                        match page_offsets.eval_is_valid_predicates(
                            &preds,
                            cur_sel.as_ref(),
                            need_out,
                        ) {
                            Ok(pair) => pair,
                            Err(err) => {
                                self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                                return Err(err);
                            }
                        }
                    }
                };
                let p_out = sel.active_count();
                rows_out += p_out as u64;
                if p_out > 0 {
                    if let Some(v) = opt_vec {
                        for &out_slot in &matching_slots {
                            page.decoded_sub_outputs[out_slot] = Some(v.clone());
                        }
                    }
                    page.sel = Some(sel);
                    next_active.push(page);
                }
            }
        }
        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
        if need_out {
            for &out_slot in &matching_slots {
                self.sub_output_evaluated[out_slot] = true;
            }
        }
        if let (Some(fb), Some(t0)) = (self.morsel.filter_feedback.as_deref(), stage_started) {
            fb.record(
                orig_col,
                rows_in,
                rows_out,
                t0.elapsed().as_nanos() as u64,
                is_advisory,
            );
        }
        self.active_pages = next_active;
        self.phase = GooseCursorPhase::FilterStage {
            stage_pos: stage_pos + 1,
            read_page_indices: Vec::new(),
            dict_mask: None,
            stage_started: None,
        };
        Ok(())
    }
}

/// Evaluates a non-`Full` (`ByteLen`, `CharLen`, or `IsValid`) filter stage on one fetched page,
/// dispatching to `DictBitPack` `O(|D|)` dictionary evaluation or null-header decoding whenever
/// possible, and optionally retaining the page payload when sibling columns still need it.
#[expect(
    clippy::too_many_arguments,
    reason = "Page-level sub-column filter evaluation passes borrowed cursor scratch and retention state directly without heap indirection"
)]
pub(crate) fn eval_non_full_filter_page(
    shared: &SharedColMeta,
    decomp: &mut PageDecompressor,
    bytes: &Bytes,
    p_idx: usize,
    entry: &PageEntry,
    field: &Field,
    stage_proj: ColumnProjection,
    preds: &[EarlyPredicate],
    dict_mask: Option<&[bool]>,
    cur_sel: Option<&SelectivityVector>,
    page_offsets: Option<&DecodedPageOffsets>,
    need_out: bool,
    retain: bool,
    retained: &mut Vec<(usize, PayloadSlotData)>,
    pooled: &mut (PageDecodeScratch, StripeDecomp),
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    if entry.encoding() == PageEncoding::SubBlocks {
        let base = decode_sub_blocks(
            bytes,
            entry,
            field,
            page_offsets,
            decomp,
            &mut pooled.1,
            &mut pooled.0,
        )?;
        let sub_vec = eval_sub_column(&base, stage_proj)?;
        let sel = eval_early_predicates(preds, &sub_vec, cur_sel)?;
        if retain && sel.active_count() > 0 {
            retained.push((p_idx, PayloadSlotData::FullPage(bytes.clone())));
        }
        let keep = need_out && sel.active_count() > 0;
        return Ok((sel, keep.then_some(sub_vec)));
    }

    let raw = decomp
        .decompress(
            bytes,
            entry.uncompressed_len as usize,
            entry.codec(),
            &mut pooled.1,
        )
        .into_io()?;
    let (sel, opt_vec) = if matches!(
        entry.encoding(),
        PageEncoding::DictBitPack | PageEncoding::DictRle
    ) && matches!(
        stage_proj,
        ColumnProjection::ByteLen | ColumnProjection::CharLen
    ) && let Some(dict) = shared.dict.as_ref()
    {
        eval_dict_sub_column_predicates(
            raw,
            entry,
            dict,
            stage_proj == ColumnProjection::CharLen,
            PagePredicates {
                preds,
                dict_match_mask: dict_mask,
                initial_active: cur_sel,
                need_output_vector: need_out,
            },
            &mut pooled.0,
        )?
    } else if stage_proj == ColumnProjection::IsValid
        && matches!(
            entry.encoding(),
            PageEncoding::DictBitPack
                | PageEncoding::DictRle
                | PageEncoding::Plain
                | PageEncoding::ForBitPack
                | PageEncoding::PforFastLanes1024
                | PageEncoding::Fsst
                | PageEncoding::ByteStreamSplit
        )
    {
        let vec = decode_null_header_is_valid(raw, entry.num_rows as usize, None)?;
        let sel = eval_early_predicates(preds, &vec, cur_sel)?;
        let keep = need_out && sel.active_count() > 0;
        (sel, keep.then_some(vec))
    } else {
        let eff_dict = shared
            .dict
            .as_ref()
            .filter(|dv| dv.data_type() == field.data_type);
        let decode_ctx = ColumnDecodeContext {
            field,
            physical_type: shared.physical_type,
            emit_narrow_i64: false,
            dict: eff_dict,
            fsst: shared.fsst.as_deref(),
            page_offsets,
        };
        let base = decode_page(raw, entry, decode_ctx, &mut pooled.0)?;
        let sub_vec = eval_sub_column(&base, stage_proj)?;
        let sel = eval_early_predicates(preds, &sub_vec, cur_sel)?;
        let keep = need_out && sel.active_count() > 0;
        (sel, keep.then_some(sub_vec))
    };
    if retain && sel.active_count() > 0 {
        let kept = if entry.codec() == PageCodec::None {
            bytes.clone()
        } else {
            Bytes::copy_from_slice(raw)
        };
        retained.push((p_idx, PayloadSlotData::Decompressed(kept)));
    }
    Ok((sel, opt_vec))
}
