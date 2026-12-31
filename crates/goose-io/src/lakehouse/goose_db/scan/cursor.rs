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

//! Cooperative, batch-at-a-time non-blocking `.goose` morsel cursor ([`MorselBatchCursor`]).
//!
//! Advances one [`RowVector`] batch per [`MorselBatchCursor::poll_next_batch`] step so drivers
//! honor `2.5ms` quantum preemption and `LIMIT` early-stop at single-page granularity, while
//! yielding [`MorselPoll::PendingIo`] via [`AsyncIoFutureSlot`] on remote object-store reads
//! without ever blocking an executor worker thread on `run_io`.

pub mod aggregate;
mod decode;
mod meta;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use aggregate::build_empty_pushed_agg_batch;
use bytes::Bytes;
use exn::Result;
use fastant::Instant;
use goose_function::predicate::eval_early_predicates;
use goose_ir::ColumnProjection;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::IoMorsel;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_sub_column;

use crate::IoError;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::schema::goose_field_from_ir;
use crate::goose_db::paged::ColumnDecodeContext;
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
use crate::goose_db::paged::eval_page_predicates;
use crate::goose_db::paged::predicates_supported_by_offsets;
use crate::goose_db::scan::GooseFilterStage;
use crate::goose_db::scan::GooseMorsel;
use crate::goose_db::scan::GooseMorselLease;
use crate::goose_db::scan::SharedColMeta;
use crate::goose_db::scan::coalesce::CoalescedReadPlan;
use crate::goose_db::scan::prefetch::MetaSlotSpec;
use crate::goose_db::scan::tautology::page_always_true_in_index;
use crate::goose_db::stripe::ColumnChunkMeta;
use crate::io_channel::AsyncIoFutureSlot;
use crate::io_channel::PollAsyncSlot;
use crate::pread::ColumnChunkSlice;
use crate::table_source::AdaptiveFilterFeedback;
use crate::uring::PooledUring;

struct LeaseGuard(Option<Arc<GooseMorselLease>>);

impl LeaseGuard {
    fn new(lease: Arc<GooseMorselLease>) -> Self {
        Self(Some(lease))
    }

    fn release_now(&mut self) {
        if let Some(lease) = self.0.take() {
            lease.release();
        }
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.release_now();
    }
}

struct InstantCountStarCursor {
    batch: Option<RowVector>,
    _lease: LeaseGuard,
}

impl MorselBatchCursor for InstantCountStarCursor {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        match self.batch.take() {
            Some(b) => Ok(MorselPoll::Batch(b)),
            None => Ok(MorselPoll::Done),
        }
    }
}

struct ZeroColGooseCursor {
    morsel: GooseMorsel,
    b_size: usize,
    offset: usize,
    _lease: LeaseGuard,
}

impl MorselBatchCursor for ZeroColGooseCursor {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        while self.offset < self.morsel.num_rows {
            let take = (self.morsel.num_rows - self.offset).min(self.b_size);
            let file_start = self.morsel.stripe_row_offset + self.offset as u64;
            self.offset += take;
            let live = match &self.morsel.delete_positions {
                Some(del) => {
                    take - del.range_cardinality(file_start..file_start + take as u64) as usize
                }
                None => take,
            };
            if live == 0 {
                continue;
            }
            return Ok(MorselPoll::Batch(
                RowVector::new_with_rows(Arc::clone(&self.morsel.output_schema), Vec::new(), live)
                    .map_err(IoError::from_vector)?,
            ));
        }
        Ok(MorselPoll::Done)
    }
}

pub(crate) struct PendingAsyncRanges {
    pub(crate) plan: CoalescedReadPlan,
    pub(crate) slot: AsyncIoFutureSlot<Result<Vec<Bytes>, IoError>>,
}

pub(crate) enum FetchStep {
    Ready(Vec<Bytes>),
    Pending {
        signal: Arc<dyn goose_vector::IoWakeSignal>,
        observed: u64,
    },
}

/// Dictionaries at or below this serialized size decode directly without hashing or locking the
/// global `decoded_cache` (small low-cardinality dictionaries such as `l_returnflag` or
/// `l_discount` decode in sub-microsecond time locally, whereas hashing + mutex contention across
/// scan threads dominates).
pub(crate) const MIN_CACHED_DICT_BYTES: usize = 4096;

pub(crate) struct V2ColMeta {
    pub(crate) shared: Arc<SharedColMeta>,
    pub(crate) decomp: PageDecompressor,
    pub(crate) prefetched_data: Option<Bytes>,
}

pub(crate) enum PayloadSlotData {
    FullPage(Bytes),
    SubBlocks(Vec<(usize, Bytes)>),
    /// A checksum-verified, decompressed page kept from the filter stage that read it.
    Decompressed(Bytes),
}

/// Matches pages kept by a filter stage to the pages that survived every stage, in page order.
pub(crate) fn take_retained_slots(
    retained: Vec<(usize, PayloadSlotData)>,
    active_pages: &[ActiveV2Page],
) -> Option<Vec<PayloadSlotData>> {
    let mut retained = retained.into_iter();
    active_pages
        .iter()
        .map(|page| {
            retained
                .find(|(kept, _)| *kept == page.page_idx)
                .map(|(_, data)| data)
        })
        .collect()
}

pub(crate) struct ActiveV2Page {
    pub(crate) page_idx: usize,
    pub(crate) sel: Option<SelectivityVector>,
    pub(crate) decoded_cols: Vec<Option<Vector>>,
    pub(crate) decoded_sub_outputs: Vec<Option<Vector>>,
}
pub(crate) type PlannedMetaFetch = (Vec<(u64, usize)>, Vec<MetaSlotSpec>);

pub(crate) enum PrefetchedColData {
    Shared(Bytes),
    Local(Bytes),
}

pub(crate) struct DecodedColMetaBytes {
    pub(crate) idx: Bytes,
    pub(crate) dict: Option<Bytes>,
    pub(crate) fsst: Option<Bytes>,
    pub(crate) zdict: Option<Bytes>,
    pub(crate) offsets: Option<Bytes>,
    pub(crate) page_dict_masks: Option<Bytes>,
    pub(crate) prefetched: Option<PrefetchedColData>,
}

pub(crate) struct ColScanState {
    pub(crate) chunk: ColumnChunkMeta,
    pub(crate) output_needed: bool,
    pub(crate) evaluated: bool,
    pub(crate) meta: Option<V2ColMeta>,
    pub(crate) payload_raw: Option<Vec<PayloadSlotData>>,
    /// Surviving pages of a filter column whose values the payload phase still decodes.
    pub(crate) retained_pages: Option<Vec<(usize, PayloadSlotData)>>,
}

pub(crate) enum GooseCursorPhase {
    WaitPrefetch,
    LoadInitialMetas {
        initial_cols: Vec<usize>,
        meta_slots: Vec<MetaSlotSpec>,
        pending: Option<PendingAsyncRanges>,
    },
    FilterStage {
        stage_pos: usize,
        read_page_indices: Vec<usize>,
        dict_mask: Option<Vec<bool>>,
        stage_started: Option<Instant>,
        pending: Option<PendingAsyncRanges>,
    },
    LoadPayloadMetas {
        payload_cols: Vec<usize>,
        meta_slots: Vec<MetaSlotSpec>,
        pending: Option<PendingAsyncRanges>,
    },
    LoadPayloadData {
        payload_cols: Vec<usize>,
        range_targets: Vec<(usize, usize, Option<usize>)>,
        pending: Option<PendingAsyncRanges>,
    },
    EmitPushedAgg {
        payload_cols: Vec<usize>,
    },
    EmitPages {
        payload_cols: Vec<usize>,
        slot_cursor: usize,
    },
    EmitSlice {
        payload_cols: Vec<usize>,
        next_slot_cursor: usize,
        batch: RowVector,
        offset: usize,
    },
    EmitEmptyPushedAgg,
    Done,
}

pub(crate) fn open_goose_morsel_cursor(
    morsel: &IoMorsel,
    local_prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    local_uring: Option<Arc<parking_lot::Mutex<PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    let Some(gm) = morsel.downcast_custom::<GooseMorsel>() else {
        return Ok(None);
    };
    let mut lease = LeaseGuard::new(Arc::clone(&gm.lease));
    if gm.num_rows == 0 {
        lease.release_now();
        if let Some(plan) = &gm.pushed_agg {
            let batch = build_empty_pushed_agg_batch(plan)?;
            return Ok(Some(Box::new(InstantCountStarCursor {
                batch: Some(batch),
                _lease: lease,
            })));
        }
        return Ok(Some(Box::new(crate::table_source::EmptyCursor)));
    }
    if gm.is_instant_count_star() {
        let plan = gm.pushed_agg.as_ref().expect("instant count star plan");
        let deleted = gm.delete_positions.as_ref().map_or(0, |d| {
            d.range_cardinality(gm.stripe_row_offset..gm.stripe_row_offset + gm.num_rows as u64)
        });
        let count = (gm.num_rows as u64).saturating_sub(deleted) as i64;
        let cols = plan
            .aggs
            .iter()
            .map(|_| {
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&[count]),
                    nulls: None,
                })
            })
            .collect();
        let batch = RowVector::new_with_rows(Arc::clone(&plan.partial_schema), cols, 1)
            .map_err(IoError::from_vector)?;
        lease.release_now();
        return Ok(Some(Box::new(InstantCountStarCursor {
            batch: Some(batch),
            _lease: lease,
        })));
    }

    let active_out_cols = gm.active_output_local_cols();
    if active_out_cols.is_empty()
        && gm.stages.is_empty()
        && gm.pushed_agg.is_none()
        && gm.page_range.is_none()
    {
        return Ok(Some(Box::new(ZeroColGooseCursor {
            morsel: gm.clone(),
            b_size: batch_size.max(1),
            offset: 0,
            _lease: lease,
        })));
    }

    let sv = gm.file.stripe(gm.stripe_idx)?;
    let mut cols = Vec::with_capacity(gm.needed_cols.len());
    for (local_i, &stripe_col_i) in gm.needed_cols.iter().enumerate() {
        let cv = sv.column(stripe_col_i).into_io()?;
        let format_field = goose_field_from_ir((stripe_col_i + 1) as u32, gm.schema.field(local_i));
        cv.validate_for_field(&format_field).into_io()?;
        cols.push(ColScanState {
            chunk: cv.to_owned_meta().into_io()?,
            output_needed: false,
            evaluated: false,
            meta: None,
            payload_raw: None,
            retained_pages: None,
        });
    }

    let mut stages = gm.stages.clone();
    reorder_goose_stages(&mut stages, gm.filter_feedback.as_deref());

    for &lc in &active_out_cols {
        if let Some(col) = cols.get_mut(lc) {
            col.output_needed = true;
        }
    }

    let initial_phase = if gm.prefetch().is_some() {
        GooseCursorPhase::WaitPrefetch
    } else {
        GooseCursorPhase::LoadInitialMetas {
            initial_cols: Vec::new(),
            meta_slots: Vec::new(),
            pending: None,
        }
    };

    let sub_output_evaluated = if gm.has_sub_columns() {
        vec![false; gm.projection.len()]
    } else {
        Vec::new()
    };

    Ok(Some(Box::new(GooseMorselCursor {
        morsel: gm.clone(),
        cols,
        sub_output_evaluated,
        stages,
        page_row_starts: Vec::new(),
        p_start: 0,
        p_end: 0,
        active_pages: Vec::new(),
        pred_dict_masks: Vec::new(),
        pred_dict_pages: Vec::new(),
        local_prefetched,
        remote_prefetched: None,
        local_uring,
        b_size: batch_size.max(1),
        max_window_bytes,
        charged_window: 0,
        phase: initial_phase,
        lease,
    })))
}

fn reorder_goose_stages(
    stages: &mut [GooseFilterStage],
    feedback: Option<&AdaptiveFilterFeedback>,
) {
    if stages.len() < 2 {
        return;
    }
    let Some(fb) = feedback else {
        return;
    };
    if !stages
        .iter()
        .all(|s| fb.cost_per_eliminated_ns(s.orig_col).is_some())
    {
        return;
    }
    stages.sort_by_key(|s| {
        let is_empty = s.est_selectivity == 0.0;
        let score = fb
            .cost_per_eliminated_ns(s.orig_col)
            .unwrap_or(u64::MAX / 2);
        (if is_empty { 0u8 } else { 1u8 }, score, s.orig_col)
    });
}

pub(crate) struct GooseMorselCursor {
    morsel: GooseMorsel,
    cols: Vec<ColScanState>,
    sub_output_evaluated: Vec<bool>,
    stages: Vec<GooseFilterStage>,
    page_row_starts: Vec<(usize, usize)>,
    p_start: usize,
    p_end: usize,
    active_pages: Vec<ActiveV2Page>,
    pred_dict_masks: Vec<Option<Vec<bool>>>,
    pred_dict_pages: Vec<Option<Vec<bool>>>,
    local_prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    remote_prefetched: Option<Arc<HashMap<usize, ColumnChunkSlice>>>,
    local_uring: Option<Arc<parking_lot::Mutex<PooledUring>>>,
    b_size: usize,
    max_window_bytes: usize,
    charged_window: usize,
    phase: GooseCursorPhase,
    lease: LeaseGuard,
}

impl GooseMorselCursor {
    fn matching_sub_output_slots(&self, local_col: usize, proj: ColumnProjection) -> Vec<usize> {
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
        if self.morsel.pushed_agg.is_some() || !self.morsel.has_sub_columns() {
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

    fn finish_empty_scan(&mut self) {
        self.phase = if self.morsel.pushed_agg.is_some() {
            GooseCursorPhase::EmitEmptyPushedAgg
        } else {
            GooseCursorPhase::Done
        };
    }

    pub(crate) fn get_prefetched_slice(&self, local_col: usize) -> Option<&ColumnChunkSlice> {
        let orig_col = *self.morsel.needed_cols.get(local_col)?;
        if let Some(s) = self
            .local_prefetched
            .as_ref()
            .and_then(|m| m.get(&orig_col))
        {
            return Some(s);
        }
        self.remote_prefetched
            .as_ref()
            .and_then(|m| m.get(&orig_col))
    }

    fn charge_col_offsets(&mut self, local_col: usize) -> Result<(), IoError> {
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

    fn charge_col(&mut self, local_col: usize) -> Result<(), IoError> {
        let col = &self.cols[local_col];
        let eff = col.chunk.effective_bytes();
        let per_page = eff.div_ceil(u64::from(col.chunk.paged.page_count.max(1)));
        let total_need_u64 = match self.morsel.page_range {
            Some((s, e)) => per_page
                .saturating_mul((e.saturating_sub(s)) as u64)
                .min(eff),
            None => eff,
        };
        // The logical estimate still covers compact encodings. A skewed page can
        // require a larger decode buffer than the per-page average.
        let pages = &col
            .meta
            .as_ref()
            .ok_or_else(|| IoError::internal("Missing column page index"))?
            .shared
            .index
            .pages;
        let mut largest = per_page;
        let mut decoded = 0u64;
        for page in &pages[self.p_start..self.p_end] {
            let bytes = u64::from(page.uncompressed_len);
            largest = largest.max(bytes);
            decoded += bytes;
        }
        let total_need = usize::try_from(total_need_u64.max(decoded))
            .ok()
            .ok_or_else(|| IoError::overflow("Goose column exceeds addressable size"))?;
        let window_need = usize::try_from(largest)
            .ok()
            .ok_or_else(|| IoError::overflow("Goose column exceeds addressable size"))?;
        if window_need > self.max_window_bytes.saturating_sub(self.charged_window) {
            exn::bail!(IoError::new(
                ErrorCode::MemoryLimitExceeded,
                "Goose stripe exceeds scan memory window"
            ));
        }
        ScanByteBudget::current().charge(total_need)?;
        self.charged_window += window_need;
        Ok(())
    }

    pub(crate) fn concat_projected_batches(
        &self,
        batches: &[RowVector],
    ) -> Result<RowVector, IoError> {
        RowVector::concat_preserving_narrow(Arc::clone(&self.morsel.output_schema), batches)
            .map_err(IoError::from_vector)
    }
}

impl MorselBatchCursor for GooseMorselCursor {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        loop {
            match &mut self.phase {
                GooseCursorPhase::Done => {
                    self.lease.release_now();
                    return Ok(MorselPoll::Done);
                }
                GooseCursorPhase::EmitEmptyPushedAgg => {
                    let plan = self
                        .morsel
                        .pushed_agg
                        .as_ref()
                        .expect("pushed aggregate plan");
                    let batch = build_empty_pushed_agg_batch(plan)?;
                    self.phase = GooseCursorPhase::Done;
                    self.lease.release_now();
                    return Ok(MorselPoll::Batch(batch));
                }
                GooseCursorPhase::WaitPrefetch => {
                    if let Some(ticket) = self.morsel.prefetch() {
                        match ticket.poll_chunks()? {
                            PollAsyncSlot::Pending { signal, observed } => {
                                return Ok(MorselPoll::PendingIo { signal, observed });
                            }
                            PollAsyncSlot::Ready(chunks) => {
                                self.remote_prefetched = chunks;
                            }
                        }
                    }
                    self.phase = GooseCursorPhase::LoadInitialMetas {
                        initial_cols: Vec::new(),
                        meta_slots: Vec::new(),
                        pending: None,
                    };
                }
                GooseCursorPhase::LoadInitialMetas { .. } => {
                    let GooseCursorPhase::LoadInitialMetas {
                        mut initial_cols,
                        mut meta_slots,
                        mut pending,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };

                    let is_unfiltered = self.stages.is_empty();
                    let ranges = if pending.is_none() && initial_cols.is_empty() {
                        let col_count = self.cols.len();
                        let mut dummy_index_only = false;
                        if is_unfiltered {
                            for (i, col) in self.cols.iter().enumerate() {
                                if col.output_needed {
                                    initial_cols.push(i);
                                }
                            }
                            if initial_cols.is_empty() && col_count > 0 {
                                initial_cols.push(0);
                                dummy_index_only = true;
                            }
                        } else {
                            for st in &self.stages {
                                if !initial_cols.contains(&st.local_col) {
                                    initial_cols.push(st.local_col);
                                }
                            }
                            for i in 0..col_count {
                                if self.cols[i].output_needed
                                    && self.get_prefetched_slice(i).is_some()
                                    && !initial_cols.contains(&i)
                                {
                                    initial_cols.push(i);
                                }
                            }
                            if initial_cols.is_empty() && col_count > 0 {
                                initial_cols.push(0);
                                dummy_index_only = true;
                            }
                        }
                        let (r, s) = self.plan_missing_col_metas(
                            &initial_cols,
                            is_unfiltered && !dummy_index_only,
                        )?;
                        meta_slots = s;
                        r
                    } else {
                        Vec::new()
                    };

                    match self.fetch_ranges(&ranges, false, &mut pending)? {
                        FetchStep::Pending { signal, observed } => {
                            self.phase = GooseCursorPhase::LoadInitialMetas {
                                initial_cols,
                                meta_slots,
                                pending,
                            };
                            return Ok(MorselPoll::PendingIo { signal, observed });
                        }
                        FetchStep::Ready(bytes_list) => {
                            if !meta_slots.is_empty() {
                                self.apply_fetched_col_metas(
                                    &initial_cols,
                                    meta_slots,
                                    bytes_list,
                                )?;
                            }
                            self.init_surviving_pages()?;
                            if self.active_pages.is_empty() {
                                self.finish_empty_scan();
                            } else if is_unfiltered {
                                self.phase = GooseCursorPhase::LoadPayloadMetas {
                                    payload_cols: Vec::new(),
                                    meta_slots: Vec::new(),
                                    pending: None,
                                };
                            } else {
                                self.phase = GooseCursorPhase::FilterStage {
                                    stage_pos: 0,
                                    read_page_indices: Vec::new(),
                                    dict_mask: None,
                                    stage_started: None,
                                    pending: None,
                                };
                            }
                        }
                    }
                }
                GooseCursorPhase::FilterStage { .. } => {
                    let GooseCursorPhase::FilterStage {
                        stage_pos,
                        mut read_page_indices,
                        mut dict_mask,
                        mut stage_started,
                        mut pending,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };

                    if stage_pos >= self.stages.len() {
                        self.phase = GooseCursorPhase::LoadPayloadMetas {
                            payload_cols: Vec::new(),
                            meta_slots: Vec::new(),
                            pending: None,
                        };
                        continue;
                    }
                    if self.active_pages.is_empty() {
                        self.finish_empty_scan();
                        continue;
                    }

                    let col_idx = self.stages[stage_pos].local_col;
                    let orig_col = self.stages[stage_pos].orig_col;
                    let is_advisory = self.stages[stage_pos].is_unprojected_advisory;
                    if pending.is_none()
                        && is_advisory
                        && self
                            .morsel
                            .filter_feedback
                            .as_deref()
                            .is_some_and(|fb| fb.should_skip_advisory(orig_col))
                    {
                        self.phase = GooseCursorPhase::FilterStage {
                            stage_pos: stage_pos + 1,
                            read_page_indices: Vec::new(),
                            dict_mask: None,
                            stage_started: None,
                            pending: None,
                        };
                        continue;
                    }

                    let stage_proj = self.stages[stage_pos].projection;
                    let offsets_fast_path = {
                        let col_dt = &self.morsel.schema.field(col_idx).data_type;
                        let stage_preds = &self.stages[stage_pos].preds;
                        self.cols[col_idx]
                            .meta
                            .as_ref()
                            .is_some_and(|m| m.shared.offsets.is_some())
                            && (stage_proj != ColumnProjection::Full
                                || predicates_supported_by_offsets(stage_preds, col_dt))
                    };
                    let index_only_is_valid = stage_proj == ColumnProjection::IsValid
                        && self.cols[col_idx].meta.as_ref().is_some_and(|m| {
                            self.active_pages.iter().all(|p| {
                                let e = &m.shared.index.pages[p.page_idx];
                                e.null_count == 0 || e.null_count == e.num_rows
                            })
                        });

                    if pending.is_none() {
                        stage_started = Some(Instant::now());
                    }

                    if pending.is_none() && (offsets_fast_path || index_only_is_valid) {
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
                                    let sel = match eval_early_predicates(
                                        &preds,
                                        &valid_vec,
                                        cur_sel.as_ref(),
                                    ) {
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
                                            page.decoded_sub_outputs[out_slot] =
                                                Some(valid_vec.clone());
                                        }
                                        page.sel = Some(sel);
                                        next_active.push(page);
                                    }
                                    continue;
                                }
                                let offsets_block =
                                    meta.shared.offsets.as_deref().expect("offsets block");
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
                                            .eval_predicates(
                                                &preds,
                                                &field.data_type,
                                                cur_sel.as_ref(),
                                            )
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
                                                self.morsel
                                                    .source_ctx
                                                    .scratch_pool
                                                    .lock()
                                                    .push(pooled);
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
                                                self.morsel
                                                    .source_ctx
                                                    .scratch_pool
                                                    .lock()
                                                    .push(pooled);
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
                        if let (Some(fb), Some(t0)) =
                            (self.morsel.filter_feedback.as_deref(), stage_started)
                        {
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
                            pending: None,
                        };
                        continue;
                    }

                    let ranges = if pending.is_none() {
                        if stage_proj == ColumnProjection::Full {
                            self.cols[col_idx].evaluated = true;
                        }
                        dict_mask = self.pred_dict_masks[stage_pos].take();
                        if dict_mask.as_deref().is_some_and(|m| !m.iter().any(|&b| b)) {
                            let meta = self.cols[col_idx]
                                .meta
                                .as_ref()
                                .ok_or_else(|| IoError::internal("Missing filter column meta"))?;
                            let pages = &meta.shared.index.pages;
                            let before = self.active_pages.len();
                            self.active_pages.retain(|page| {
                                let entry = &pages[page.page_idx];
                                entry.encoding() != PageEncoding::DictBitPack
                                    && entry.null_count < entry.num_rows
                            });
                            self.morsel.source_ctx.scan_metrics.pruned_pages.fetch_add(
                                (before - self.active_pages.len()) as u64,
                                Ordering::Relaxed,
                            );
                            if self.active_pages.is_empty() {
                                self.finish_empty_scan();
                                continue;
                            }
                        }
                        self.charge_col(col_idx)?;
                        let meta = self.cols[col_idx]
                            .meta
                            .as_ref()
                            .ok_or_else(|| IoError::internal("Missing filter column meta"))?;
                        let pure_filter_col = !self.cols[col_idx].output_needed;
                        let col_dt = &self.morsel.schema.field(col_idx).data_type;
                        let stage_preds = &self.stages[stage_pos].preds;
                        read_page_indices = self
                            .active_pages
                            .iter()
                            .map(|p| p.page_idx)
                            .filter(|&p_idx| {
                                if stage_proj == ColumnProjection::IsValid {
                                    let e = &meta.shared.index.pages[p_idx];
                                    if e.null_count == 0 || e.null_count == e.num_rows {
                                        return false;
                                    }
                                }
                                !(stage_proj == ColumnProjection::Full
                                    && pure_filter_col
                                    && page_always_true_in_index(
                                        &meta.shared.index,
                                        p_idx,
                                        col_dt,
                                        stage_preds,
                                    ))
                            })
                            .collect();
                        if meta.prefetched_data.is_some() {
                            Vec::new()
                        } else {
                            let data_off = self.cols[col_idx].chunk.paged.data_offset;
                            read_page_indices
                                .iter()
                                .map(|&p_idx| {
                                    let e = &meta.shared.index.pages[p_idx];
                                    (
                                        data_off + u64::from(e.rel_offset),
                                        e.compressed_len as usize,
                                    )
                                })
                                .collect()
                        }
                    } else {
                        Vec::new()
                    };

                    let split_morsel = self.morsel.page_range.is_some();
                    match self.fetch_ranges(&ranges, split_morsel, &mut pending)? {
                        FetchStep::Pending { signal, observed } => {
                            self.phase = GooseCursorPhase::FilterStage {
                                stage_pos,
                                read_page_indices,
                                dict_mask,
                                stage_started,
                                pending,
                            };
                            return Ok(MorselPoll::PendingIo { signal, observed });
                        }
                        FetchStep::Ready(fetched_bytes) => {
                            let page_bytes: Vec<Bytes> = {
                                let meta = self.cols[col_idx]
                                    .meta
                                    .as_ref()
                                    .expect("filter column meta");
                                if let Some(pre) = &meta.prefetched_data {
                                    read_page_indices
                                        .iter()
                                        .map(|&p_idx| {
                                            let e = &meta.shared.index.pages[p_idx];
                                            let s = e.rel_offset as usize;
                                            pre.slice(s..s + e.compressed_len as usize)
                                        })
                                        .collect()
                                } else {
                                    fetched_bytes
                                }
                            };

                            let mut pooled = self
                                .morsel
                                .source_ctx
                                .scratch_pool
                                .lock()
                                .pop()
                                .unwrap_or_else(|| (PageDecodeScratch::new(), StripeDecomp::new()));

                            let field = self.morsel.schema.field(col_idx).clone();
                            let matching_slots =
                                self.matching_sub_output_slots(col_idx, stage_proj);
                            let full_output_needed =
                                self.morsel
                                    .projection
                                    .iter()
                                    .enumerate()
                                    .any(|(slot, &lc)| {
                                        lc == col_idx
                                            && self.morsel.output_projection(slot)
                                                == ColumnProjection::Full
                                    });
                            let need_out = if stage_proj == ColumnProjection::Full {
                                full_output_needed
                                    && self.morsel.pushed_agg.is_none()
                                    && !self
                                        .morsel
                                        .narrow_decimal_cols
                                        .get(col_idx)
                                        .copied()
                                        .unwrap_or(false)
                            } else {
                                !matching_slots.is_empty()
                            };
                            // The payload phase decodes a narrow-decimal, pushed-aggregate, or
                            // sibling sub-column output on the final surviving rows only, from
                            // the pages kept here.
                            let has_other_unevaluated = self.cols[col_idx].output_needed
                                && if stage_proj == ColumnProjection::Full {
                                    !need_out
                                        || self.morsel.projection.iter().enumerate().any(
                                            |(slot, &lc)| {
                                                lc == col_idx
                                                    && self.morsel.output_projection(slot)
                                                        != ColumnProjection::Full
                                            },
                                        )
                                } else {
                                    self.morsel
                                        .projection
                                        .iter()
                                        .enumerate()
                                        .any(|(slot, &lc)| {
                                            lc == col_idx
                                                && self.morsel.output_projection(slot) != stage_proj
                                        })
                                };
                            let retain = has_other_unevaluated;
                            if stage_proj == ColumnProjection::Full && !need_out {
                                self.cols[col_idx].evaluated = false;
                            }
                            let mut retained = Vec::new();
                            let preds = self.stages[stage_pos].preds.clone();
                            let active = std::mem::take(&mut self.active_pages);
                            let mut next_active = Vec::with_capacity(active.len());
                            let mut rows_in = 0u64;
                            let mut rows_out = 0u64;

                            {
                                let meta = self.cols[col_idx]
                                    .meta
                                    .as_mut()
                                    .expect("filter column meta");
                                let mut read_iter =
                                    read_page_indices.iter().copied().zip(page_bytes);
                                let mut next_read = read_iter.next();
                                for mut page in active {
                                    let p_idx = page.page_idx;
                                    let cur_sel = page.sel.take();
                                    let entry = &meta.shared.index.pages[p_idx];
                                    let p_in = cur_sel
                                        .as_ref()
                                        .map_or(entry.num_rows as usize, |s| s.active_count());
                                    rows_in += p_in as u64;
                                    let Some((_, bytes)) =
                                        next_read.take_if(|(rp, _)| *rp == p_idx)
                                    else {
                                        if stage_proj == ColumnProjection::IsValid
                                            && (entry.null_count == 0
                                                || entry.null_count == entry.num_rows)
                                        {
                                            let valid_vec = Vector::Constant(ConstantVector::new(
                                                ScalarValue::Boolean(entry.null_count == 0),
                                                entry.num_rows as usize,
                                            ));
                                            let sel = match eval_early_predicates(
                                                &preds,
                                                &valid_vec,
                                                cur_sel.as_ref(),
                                            ) {
                                                Ok(sel) => sel,
                                                Err(err) => {
                                                    self.morsel
                                                        .source_ctx
                                                        .scratch_pool
                                                        .lock()
                                                        .push(pooled);
                                                    return Err(err);
                                                }
                                            };
                                            let p_out = sel.active_count();
                                            rows_out += p_out as u64;
                                            if p_out > 0 {
                                                for &out_slot in &matching_slots {
                                                    page.decoded_sub_outputs[out_slot] =
                                                        Some(valid_vec.clone());
                                                }
                                                page.sel = Some(sel);
                                                next_active.push(page);
                                            }
                                            continue;
                                        }
                                        // Certified Always-True page on an unprojected filter
                                        // column: zero I/O, zero CRC/decompress, zero decode.
                                        rows_out += p_in as u64;
                                        page.sel = cur_sel;
                                        next_active.push(page);
                                        continue;
                                    };
                                    next_read = read_iter.next();
                                    if crc32fast::hash(&bytes) != entry.crc32 {
                                        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                                        exn::bail!(IoError::data_corruption(
                                            "Invalid Goose page checksum"
                                        ));
                                    }
                                    let page_offsets = if let Some(offsets_block) =
                                        meta.shared.offsets.as_deref()
                                    {
                                        match offsets_block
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
                                            Ok(po) => Some(po),
                                            Err(err) => {
                                                self.morsel
                                                    .source_ctx
                                                    .scratch_pool
                                                    .lock()
                                                    .push(pooled);
                                                return Err(err);
                                            }
                                        }
                                    } else {
                                        None
                                    };
                                    let (sel, opt_vec) = if stage_proj == ColumnProjection::Full {
                                        if entry.encoding() == PageEncoding::SubBlocks {
                                            let vec = decode_sub_blocks(
                                                &bytes,
                                                entry,
                                                &field,
                                                page_offsets.as_ref(),
                                                &mut meta.decomp,
                                                &mut pooled.1,
                                                &mut pooled.0,
                                            )?;
                                            let sel = eval_early_predicates(
                                                &preds,
                                                &vec,
                                                cur_sel.as_ref(),
                                            )?;
                                            if retain && sel.active_count() > 0 {
                                                retained.push((
                                                    p_idx,
                                                    PayloadSlotData::FullPage(bytes.clone()),
                                                ));
                                            }
                                            let keep = need_out && sel.active_count() > 0;
                                            (sel, keep.then_some(vec))
                                        } else {
                                            let raw = meta
                                                .decomp
                                                .decompress(
                                                    &bytes,
                                                    entry.uncompressed_len as usize,
                                                    entry.codec(),
                                                    &mut pooled.1,
                                                )
                                                .into_io()?;
                                            let eff_dict = meta
                                                .shared
                                                .dict
                                                .as_ref()
                                                .filter(|dv| dv.data_type() == field.data_type);
                                            let decode_ctx = ColumnDecodeContext {
                                                field: &field,
                                                physical_type: meta.shared.physical_type,
                                                emit_narrow_i64: false,
                                                dict: eff_dict,
                                                fsst: meta.shared.fsst.as_deref(),
                                                page_offsets: page_offsets.as_ref(),
                                            };
                                            let (sel, opt_vec) = eval_page_predicates(
                                                raw,
                                                entry,
                                                decode_ctx,
                                                PagePredicates {
                                                    preds: &preds,
                                                    dict_match_mask: dict_mask.as_deref(),
                                                    initial_active: cur_sel.as_ref(),
                                                    need_output_vector: need_out,
                                                },
                                                &mut pooled.0,
                                            )?;
                                            if retain && sel.active_count() > 0 {
                                                let kept = if entry.codec() == PageCodec::None {
                                                    bytes.clone()
                                                } else {
                                                    Bytes::copy_from_slice(raw)
                                                };
                                                retained.push((
                                                    p_idx,
                                                    PayloadSlotData::Decompressed(kept),
                                                ));
                                            }
                                            (sel, opt_vec)
                                        }
                                    } else if entry.encoding() == PageEncoding::SubBlocks {
                                        let base = decode_sub_blocks(
                                            &bytes,
                                            entry,
                                            &field,
                                            page_offsets.as_ref(),
                                            &mut meta.decomp,
                                            &mut pooled.1,
                                            &mut pooled.0,
                                        )?;
                                        let sub_vec = eval_sub_column(&base, stage_proj)?;
                                        let sel = eval_early_predicates(
                                            &preds,
                                            &sub_vec,
                                            cur_sel.as_ref(),
                                        )?;
                                        if retain && sel.active_count() > 0 {
                                            retained.push((
                                                p_idx,
                                                PayloadSlotData::FullPage(bytes.clone()),
                                            ));
                                        }
                                        let keep = need_out && sel.active_count() > 0;
                                        (sel, keep.then_some(sub_vec))
                                    } else {
                                        let raw = meta
                                            .decomp
                                            .decompress(
                                                &bytes,
                                                entry.uncompressed_len as usize,
                                                entry.codec(),
                                                &mut pooled.1,
                                            )
                                            .into_io()?;
                                        let (sel, opt_vec) = if entry.encoding()
                                            == PageEncoding::DictBitPack
                                            && matches!(
                                                stage_proj,
                                                ColumnProjection::ByteLen
                                                    | ColumnProjection::CharLen
                                            )
                                            && let Some(dict) = meta.shared.dict.as_ref()
                                        {
                                            eval_dict_sub_column_predicates(
                                                raw,
                                                entry,
                                                dict,
                                                stage_proj == ColumnProjection::CharLen,
                                                PagePredicates {
                                                    preds: &preds,
                                                    dict_match_mask: dict_mask.as_deref(),
                                                    initial_active: cur_sel.as_ref(),
                                                    need_output_vector: need_out,
                                                },
                                                &mut pooled.0,
                                            )?
                                        } else if stage_proj == ColumnProjection::IsValid
                                            && matches!(
                                                entry.encoding(),
                                                PageEncoding::DictBitPack
                                                    | PageEncoding::Plain
                                                    | PageEncoding::ForBitPack
                                                    | PageEncoding::PforFastLanes1024
                                                    | PageEncoding::Fsst
                                                    | PageEncoding::ByteStreamSplit
                                            )
                                        {
                                            let vec = decode_null_header_is_valid(
                                                raw,
                                                entry.num_rows as usize,
                                                None,
                                            )?;
                                            let sel = eval_early_predicates(
                                                &preds,
                                                &vec,
                                                cur_sel.as_ref(),
                                            )?;
                                            let keep = need_out && sel.active_count() > 0;
                                            (sel, keep.then_some(vec))
                                        } else {
                                            let eff_dict = meta
                                                .shared
                                                .dict
                                                .as_ref()
                                                .filter(|dv| dv.data_type() == field.data_type);
                                            let decode_ctx = ColumnDecodeContext {
                                                field: &field,
                                                physical_type: meta.shared.physical_type,
                                                emit_narrow_i64: false,
                                                dict: eff_dict,
                                                fsst: meta.shared.fsst.as_deref(),
                                                page_offsets: page_offsets.as_ref(),
                                            };
                                            let base =
                                                decode_page(raw, entry, decode_ctx, &mut pooled.0)?;
                                            let sub_vec = eval_sub_column(&base, stage_proj)?;
                                            let sel = eval_early_predicates(
                                                &preds,
                                                &sub_vec,
                                                cur_sel.as_ref(),
                                            )?;
                                            let keep = need_out && sel.active_count() > 0;
                                            (sel, keep.then_some(sub_vec))
                                        };
                                        if retain && sel.active_count() > 0 {
                                            let kept = if entry.codec() == PageCodec::None {
                                                bytes.clone()
                                            } else {
                                                Bytes::copy_from_slice(raw)
                                            };
                                            retained
                                                .push((p_idx, PayloadSlotData::Decompressed(kept)));
                                        }
                                        (sel, opt_vec)
                                    };
                                    let p_out = sel.active_count();
                                    rows_out += p_out as u64;
                                    if p_out > 0 {
                                        if let Some(v) = opt_vec {
                                            if stage_proj == ColumnProjection::Full {
                                                if let Err(err) = decode::reject_unexpected_nulls(
                                                    &v,
                                                    field.nullable,
                                                ) {
                                                    self.morsel
                                                        .source_ctx
                                                        .scratch_pool
                                                        .lock()
                                                        .push(pooled);
                                                    return Err(err);
                                                }
                                                page.decoded_cols[col_idx] = Some(v);
                                            } else {
                                                for &out_slot in &matching_slots {
                                                    page.decoded_sub_outputs[out_slot] =
                                                        Some(v.clone());
                                                }
                                            }
                                        }
                                        page.sel = Some(sel);
                                        next_active.push(page);
                                    }
                                }
                            }
                            self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                            if stage_proj != ColumnProjection::Full && need_out {
                                for &out_slot in &matching_slots {
                                    self.sub_output_evaluated[out_slot] = true;
                                }
                            }
                            self.cols[col_idx].retained_pages = retain.then_some(retained);
                            if let (Some(fb), Some(t0)) =
                                (self.morsel.filter_feedback.as_deref(), stage_started)
                            {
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
                                pending: None,
                            };
                        }
                    }
                }
                GooseCursorPhase::LoadPayloadMetas { .. } => {
                    let GooseCursorPhase::LoadPayloadMetas {
                        mut payload_cols,
                        mut meta_slots,
                        mut pending,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };

                    let ranges = if pending.is_none() && payload_cols.is_empty() {
                        self.apply_deletes_to_active_pages();
                        if self.active_pages.is_empty() {
                            self.finish_empty_scan();
                            continue;
                        }
                        for i in 0..self.cols.len() {
                            if self.col_has_unevaluated_output(i) {
                                payload_cols.push(i);
                            }
                        }
                        let page_count = self.page_row_starts.len().max(1);
                        let coalesce_whole = self.morsel.page_range.is_none()
                            && self.active_pages.len().saturating_mul(2) >= page_count;
                        let (r, s) = self.plan_missing_col_metas(&payload_cols, coalesce_whole)?;
                        meta_slots = s;
                        r
                    } else {
                        Vec::new()
                    };

                    match self.fetch_ranges(&ranges, false, &mut pending)? {
                        FetchStep::Pending { signal, observed } => {
                            self.phase = GooseCursorPhase::LoadPayloadMetas {
                                payload_cols,
                                meta_slots,
                                pending,
                            };
                            return Ok(MorselPoll::PendingIo { signal, observed });
                        }
                        FetchStep::Ready(bytes_list) => {
                            if !meta_slots.is_empty() {
                                self.apply_fetched_col_metas(
                                    &payload_cols,
                                    meta_slots,
                                    bytes_list,
                                )?;
                            }
                            for &col_idx in &payload_cols {
                                let has_offsets = self.cols[col_idx]
                                    .meta
                                    .as_ref()
                                    .is_some_and(|m| m.shared.offsets.is_some());
                                if self.morsel.is_col_offsets_only(col_idx, has_offsets) {
                                    self.charge_col_offsets(col_idx)?;
                                } else {
                                    let needs_any_page =
                                        self.cols[col_idx].meta.as_ref().is_none_or(|meta| {
                                            self.active_pages.iter().any(|p| {
                                                self.col_needs_payload_for_page(
                                                    col_idx,
                                                    &meta.shared.index.pages[p.page_idx],
                                                    has_offsets,
                                                )
                                            })
                                        });
                                    if needs_any_page {
                                        self.charge_col(col_idx)?;
                                    }
                                }
                            }
                            self.phase = GooseCursorPhase::LoadPayloadData {
                                payload_cols,
                                range_targets: Vec::new(),
                                pending: None,
                            };
                        }
                    }
                }
                GooseCursorPhase::LoadPayloadData { .. } => {
                    let GooseCursorPhase::LoadPayloadData {
                        payload_cols,
                        range_targets,
                        pending,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };
                    if let Some(poll) =
                        self.step_load_payload_data(payload_cols, range_targets, pending)?
                    {
                        return Ok(poll);
                    }
                }
                GooseCursorPhase::EmitPushedAgg { .. } => {
                    let GooseCursorPhase::EmitPushedAgg { payload_cols } =
                        std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };
                    let batch = self.compute_pushed_agg_batch(&payload_cols)?;
                    self.lease.release_now();
                    return Ok(MorselPoll::Batch(batch));
                }
                GooseCursorPhase::EmitSlice { .. } => {
                    let GooseCursorPhase::EmitSlice {
                        payload_cols,
                        next_slot_cursor,
                        batch,
                        offset,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };
                    let rem = batch.num_rows.saturating_sub(offset);
                    if rem == 0 {
                        self.phase = GooseCursorPhase::EmitPages {
                            payload_cols,
                            slot_cursor: next_slot_cursor,
                        };
                        continue;
                    }
                    let take = rem.min(self.b_size);
                    let out = batch.slice(offset, take);
                    if offset + take < batch.num_rows {
                        self.phase = GooseCursorPhase::EmitSlice {
                            payload_cols,
                            next_slot_cursor,
                            batch,
                            offset: offset + take,
                        };
                    } else {
                        self.phase = GooseCursorPhase::EmitPages {
                            payload_cols,
                            slot_cursor: next_slot_cursor,
                        };
                    }
                    if out.active_rows() > 0 {
                        return Ok(MorselPoll::Batch(out));
                    }
                }
                GooseCursorPhase::EmitPages { .. } => {
                    let GooseCursorPhase::EmitPages {
                        payload_cols,
                        slot_cursor,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };
                    return self.step_emit_pages(payload_cols, slot_cursor);
                }
            }
        }
    }
}
