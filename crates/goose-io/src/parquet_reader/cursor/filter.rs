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

//! Late-materialization filter stages and payload prefetching for [`ParquetMorselCursor`].

use std::ops::ControlFlow;
use std::ops::Range;
use std::sync::Arc;

use goose_parquet::pruning::page_index::decode_pages;
use goose_parquet::pruning::page_index::offset_range;
use goose_vector::MorselPoll;

use crate::IoError;
use crate::io_channel::AsyncIoFutureSlot;
use crate::io_channel::PollAsyncSlot;
use crate::object_store::CoalesceOptions;
use crate::parquet_decoder::CachedFilterCol;
use crate::parquet_decoder::MorselWindow;
use crate::parquet_decoder::dictionary_may_match;
use crate::parquet_decoder::filter_column_morsel_with_loader;
use crate::parquet_decoder::supports_native_col;
use crate::parquet_reader::cursor::CursorBackend;
use crate::parquet_reader::cursor::CursorPhase;
use crate::parquet_reader::cursor::ParquetMorselCursor;
use crate::parquet_reader::cursor::object_fetch::FetchedPayloadCol;
use crate::parquet_reader::cursor::object_fetch::PayloadRequest;
use crate::parquet_reader::cursor::object_fetch::PendingPayloadIo;
use crate::parquet_reader::cursor::object_fetch::spawn_object_chunk_fetch;
use crate::parquet_reader::cursor::object_fetch::spawn_object_ranges_fetch;
use crate::parquet_reader::cursor::object_fetch::spawn_payload_fetch;
use crate::parquet_reader::filter::defer_sparse_stage;
use crate::parquet_reader::filter::is_unprojected_advisory_stage;
use crate::parquet_reader::morsel::dictionary_first_range;
use crate::parquet_reader::morsel::init_delete_active;
use crate::parquet_reader::morsel::join_page_bytes;
use crate::parquet_reader::morsel::window_rows_for_budget;
use crate::parquet_reader::page_index::PageScanPlan;
use crate::parquet_reader::page_index::dictionary_bytes;
use crate::parquet_reader::prefetch::ObjectStoreScanMode;
use crate::pread::ColumnChunkSlice;
use crate::table_source::ParquetMorsel;

pub(crate) enum PendingFilterIo {
    Offsets {
        cols: Vec<usize>,
        slot: AsyncIoFutureSlot<exn::Result<Vec<bytes::Bytes>, IoError>>,
    },
    Dict(AsyncIoFutureSlot<exn::Result<ColumnChunkSlice, IoError>>),
    Sparse {
        slot: AsyncIoFutureSlot<exn::Result<Vec<bytes::Bytes>, IoError>>,
        rows: Vec<Range<usize>>,
    },
    Whole {
        col_idx: usize,
        slot: AsyncIoFutureSlot<exn::Result<ColumnChunkSlice, IoError>>,
    },
}

pub(crate) struct FilterPhaseState {
    pub(crate) stage_idx: usize,
    pub(crate) outcome_recorded: bool,
    pub(crate) active: Option<Vec<u32>>,
    pub(crate) cached_cols: Vec<Option<CachedFilterCol>>,
    pub(crate) checked_dict: bool,
    pub(crate) stage_sparse_slice: Option<ColumnChunkSlice>,
    pub(crate) stage_start: Option<fastant::Instant>,
    pub(crate) pending_io: Option<PendingFilterIo>,
}

pub(crate) fn init_filter_phase(
    morsel: &ParquetMorsel,
    pages: Option<&PageScanPlan>,
    proj_len: usize,
) -> Option<FilterPhaseState> {
    let ControlFlow::Continue(mut active) = init_delete_active(morsel) else {
        return None;
    };
    let span = morsel.start_row_in_rg..morsel.start_row_in_rg + morsel.num_rows;
    if let Some(pruned) = pages.and_then(|p| p.candidates(span)) {
        active = Some(match active {
            Some(act) => act
                .into_iter()
                .filter(|row| pruned.binary_search(row).is_ok())
                .collect(),
            None => pruned,
        });
        if active.as_ref().is_some_and(Vec::is_empty) {
            return None;
        }
    }
    Some(FilterPhaseState {
        stage_idx: 0,
        outcome_recorded: false,
        active,
        cached_cols: (0..proj_len).map(|_| None).collect(),
        checked_dict: false,
        stage_sparse_slice: None,
        stage_start: None,
        pending_io: None,
    })
}

impl ParquetMorselCursor {
    /// Unpruned row-group row share represented by this morsel, aligned with the full-RG
    /// `self.rg_rows` multiplier used by `RgPrefetchPlan::resolve_columns`.
    ///
    /// Static `PageIndex` pruning shrinks `morsel.num_rows` to surviving page spans and
    /// positional deletes shrink `fp.active`; dividing `rows_out` by the pruned subset would
    /// inflate `observed_morsel_pass_rate()` and falsely promote `sparse_deferred_cols` on
    /// subsequent unpruned row groups.
    fn unpruned_morsel_rows(&self) -> u64 {
        let base = self.morsel.num_rows as u128;
        let Some(pages) = self.pages.as_deref().filter(|_| !self.late_offset_probed) else {
            return base as u64;
        };
        let page_rows: u128 = pages.rows.iter().map(|r| r.len() as u128).sum();
        if page_rows == 0 {
            return base as u64;
        }
        let rg_rows = self.morsel.rg_rows.max(self.morsel.num_rows) as u128;
        ((rg_rows * base) / page_rows).clamp(base, rg_rows) as u64
    }

    fn record_morsel_outcome(&self, fp: &mut FilterPhaseState, rows_out: u64) {
        if !fp.outcome_recorded && !self.stages.is_empty() {
            fp.outcome_recorded = true;
            if let Some(f) = self.morsel.filter_feedback.as_deref() {
                f.record_morsel_outcome(self.unpruned_morsel_rows(), rows_out);
            }
        }
    }
    pub(crate) fn step_filter_stages(
        &mut self,
        mut fp: FilterPhaseState,
    ) -> exn::Result<Option<MorselPoll>, IoError> {
        if let Some(pending) = fp.pending_io.take() {
            match pending {
                PendingFilterIo::Offsets { cols, slot } => match slot.poll() {
                    PollAsyncSlot::Pending { signal, observed } => {
                        fp.pending_io = Some(PendingFilterIo::Offsets { cols, slot });
                        self.phase = CursorPhase::FilterStages(fp);
                        return Ok(Some(MorselPoll::PendingIo { signal, observed }));
                    }
                    PollAsyncSlot::Ready(res) => {
                        let CursorBackend::Object { ctx, .. } = &self.backend else {
                            unreachable!()
                        };
                        let rows = self.morsel.rg_rows;
                        let columns = cols
                            .into_iter()
                            .zip(res?)
                            .filter_map(|(col, bytes)| {
                                let pages = decode_pages(
                                    self.rg_meta().column(col),
                                    &bytes,
                                    rows,
                                    ctx.file_len,
                                )?;
                                (pages.len() > 1).then_some((col, pages))
                            })
                            .collect();
                        self.pages = Some(Arc::new(PageScanPlan {
                            rows: std::iter::once(0..rows).collect(),
                            columns,
                        }));
                        self.late_offset_probed = true;
                    }
                },
                PendingFilterIo::Dict(slot) => match slot.poll() {
                    PollAsyncSlot::Pending { signal, observed } => {
                        fp.pending_io = Some(PendingFilterIo::Dict(slot));
                        self.phase = CursorPhase::FilterStages(fp);
                        return Ok(Some(MorselPoll::PendingIo { signal, observed }));
                    }
                    PollAsyncSlot::Ready(res) => {
                        let dictionary = res?;
                        let stage = &self.stages[fp.stage_idx];
                        let idx = stage.col_idx;
                        let dt = &self.morsel.full_schema.field(idx).data_type;
                        let column = self.meta.row_group(self.morsel.row_group_idx).column(idx);
                        let matched =
                            dictionary_may_match(column, dt, &stage.preds, dictionary.data())?;
                        if let Some(f) = self.morsel.filter_feedback.as_deref() {
                            f.record_dict_probe(idx, !matched);
                        }
                        if !matched {
                            if let (Some(f), Some(t0)) =
                                (self.morsel.filter_feedback.as_deref(), fp.stage_start)
                            {
                                let rows_in =
                                    fp.active.as_ref().map_or(self.morsel.num_rows, Vec::len)
                                        as u64;
                                f.record(
                                    idx,
                                    rows_in,
                                    0,
                                    t0.elapsed().as_nanos() as u64,
                                    is_unprojected_advisory_stage(stage),
                                );
                            }
                            self.record_morsel_outcome(&mut fp, 0);
                            return Ok(Some(self.finish_done()));
                        }
                        fp.checked_dict = true;
                    }
                },
                PendingFilterIo::Sparse { slot, rows } => match slot.poll() {
                    PollAsyncSlot::Pending { signal, observed } => {
                        fp.pending_io = Some(PendingFilterIo::Sparse { slot, rows });
                        self.phase = CursorPhase::FilterStages(fp);
                        return Ok(Some(MorselPoll::PendingIo { signal, observed }));
                    }
                    PollAsyncSlot::Ready(res) => {
                        let data = join_page_bytes(res?)?;
                        let file_len = match &self.backend {
                            CursorBackend::Object { ctx, .. } => ctx.file_len,
                            CursorBackend::Local { pread, .. } => {
                                parquet::file::reader::Length::len(pread)
                            }
                        };
                        fp.stage_sparse_slice = Some(
                            ColumnChunkSlice::from_bytes(data, 0, file_len).with_indexed_rows(rows),
                        );
                    }
                },
                PendingFilterIo::Whole { col_idx, slot } => match slot.poll() {
                    PollAsyncSlot::Pending { signal, observed } => {
                        fp.pending_io = Some(PendingFilterIo::Whole { col_idx, slot });
                        self.phase = CursorPhase::FilterStages(fp);
                        return Ok(Some(MorselPoll::PendingIo { signal, observed }));
                    }
                    PollAsyncSlot::Ready(res) => {
                        self.whole_fetched.insert(col_idx, res?);
                    }
                },
            }
        }

        if fp.stage_idx >= self.stages.len() {
            let rows = fp.active.as_ref().map_or(self.morsel.num_rows, Vec::len);
            self.record_morsel_outcome(&mut fp, rows as u64);
            if rows == 0 {
                return Ok(Some(self.finish_done()));
            }
            // Unordered predicate pages can all overlap the literal, yet
            // exact filtering may leave only a handful of payload pages.
            let fb = self.morsel.filter_feedback.as_deref();
            if self.pages.is_none()
                && rows.saturating_mul(crate::parquet_reader::prefetch::SPARSE_ROW_FACTOR)
                    < self.morsel.num_rows
                && let CursorBackend::Object { ctx, .. } = &self.backend
                && ctx.opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
            {
                let mut cols = Vec::new();
                let mut ranges = Vec::new();
                for (pos, &col) in self.proj_indices.iter().enumerate() {
                    if fp.cached_cols[pos].is_none()
                        && !self.has_prefetched_chunk(col)
                        && !fb.is_some_and(|f| f.should_skip_sparse_defer(col))
                        && !cols.contains(&col)
                        && supports_native_col(
                            self.rg_meta(),
                            col,
                            &self.proj_schema.field(pos).data_type,
                        )
                        && let Some(range) = offset_range(self.rg_meta().column(col), ctx.file_len)
                    {
                        cols.push(col);
                        ranges.push(range);
                    }
                }
                if !ranges.is_empty() {
                    let slot = spawn_object_ranges_fetch(
                        &self.io,
                        ctx,
                        &self.morsel.file_key,
                        ranges,
                        ctx.opts.coalesce,
                    )?;
                    fp.pending_io = Some(PendingFilterIo::Offsets { cols, slot });
                    self.phase = CursorPhase::FilterStages(fp);
                    return Ok(None);
                }
            }
            self.phase = CursorPhase::PrefetchPayload {
                active: fp.active,
                cached: fp.cached_cols,
                pending_io: None,
            };
            return Ok(None);
        }

        let stage = &self.stages[fp.stage_idx];
        let fb = self.morsel.filter_feedback.as_deref();
        let can_disable_advisory = is_unprojected_advisory_stage(stage);
        if fp.stage_start.is_none() {
            if (can_disable_advisory && fb.is_some_and(|f| f.should_skip_advisory(stage.col_idx)))
                || defer_sparse_stage(stage, fp.active.as_deref())
            {
                fp.stage_idx += 1;
                self.phase = CursorPhase::FilterStages(fp);
                return Ok(None);
            }
            if fb.is_some() {
                fp.stage_start = Some(fastant::Instant::now());
            }
        }

        let idx = stage.col_idx;
        let dt = self.morsel.full_schema.field(idx).data_type.clone();
        if let CursorBackend::Object { ctx, .. } = &self.backend
            && !self.has_prefetched_chunk(idx)
            && fp.stage_sparse_slice.is_none()
        {
            let rg = self.meta.row_group(self.morsel.row_group_idx);
            let column = rg.column(idx);
            if !fp.checked_dict {
                if !fb.is_some_and(|f| f.should_skip_dict_first(idx))
                    && let Some(range) =
                        dictionary_first_range(column, &dt, ctx.file_len, ctx.opts.coalesce)
                {
                    let slot = spawn_object_chunk_fetch(
                        &self.io,
                        ctx,
                        &self.morsel.file_key,
                        range.start,
                        range.len,
                    )?;
                    fp.pending_io = Some(PendingFilterIo::Dict(slot));
                    self.phase = CursorPhase::FilterStages(fp);
                    return Ok(None);
                }
                fp.checked_dict = true;
            }
            let bounds =
                self.morsel.start_row_in_rg..self.morsel.start_row_in_rg + self.morsel.num_rows;
            if let Some((ranges, rows)) = self.pages.as_ref().and_then(|p| {
                p.plan_sparse_column(idx, column, bounds, fp.active.as_deref(), ctx.file_len)
            }) {
                let sparse_opts = CoalesceOptions {
                    max_gap_bytes: 0,
                    ..ctx.opts.coalesce
                };
                let slot = spawn_object_ranges_fetch(
                    &self.io,
                    ctx,
                    &self.morsel.file_key,
                    ranges,
                    sparse_opts,
                )?;
                fp.pending_io = Some(PendingFilterIo::Sparse { slot, rows });
                self.phase = CursorPhase::FilterStages(fp);
                return Ok(None);
            }
            let (start, len) = self.checked_col_byte_range(idx)?;
            let slot = spawn_object_chunk_fetch(&self.io, ctx, &self.morsel.file_key, start, len)?;
            fp.pending_io = Some(PendingFilterIo::Whole { col_idx: idx, slot });
            self.phase = CursorPhase::FilterStages(fp);
            return Ok(None);
        }

        let rows_in = fp.active.as_ref().map_or(self.morsel.num_rows, Vec::len) as u64;
        let stage_preds = stage.preds.clone();
        let keep_values = stage.output_pos.is_some();
        let output_pos = stage.output_pos;
        let sparse_ref = fp.stage_sparse_slice.as_ref();
        let active_ref = fp.active.as_deref();
        let outcome = filter_column_morsel_with_loader(
            self.rg_meta(),
            idx,
            &dt,
            MorselWindow {
                start: self.morsel.start_row_in_rg,
                rows: self.morsel.num_rows,
                active: active_ref,
            },
            &stage_preds,
            keep_values,
            |start, len| self.load_resident_or_local(idx, active_ref, start, len, sparse_ref),
        )?;
        let Some((new_active, cached_opt)) = outcome else {
            self.phase = CursorPhase::PrepareFallback { pending_io: None };
            return Ok(None);
        };
        if let (Some(f), Some(t0)) = (self.morsel.filter_feedback.as_deref(), fp.stage_start) {
            f.record(
                idx,
                rows_in,
                new_active.len() as u64,
                t0.elapsed().as_nanos() as u64,
                can_disable_advisory,
            );
        }
        if new_active.is_empty() {
            self.record_morsel_outcome(&mut fp, 0);
            return Ok(Some(self.finish_done()));
        }
        fp.active = Some(new_active);
        if let Some(pos) = output_pos {
            fp.cached_cols[pos] = cached_opt;
        }
        fp.stage_idx += 1;
        fp.checked_dict = false;
        fp.stage_sparse_slice = None;
        fp.stage_start = None;
        self.phase = CursorPhase::FilterStages(fp);
        Ok(None)
    }

    pub(crate) fn step_prefetch_payload(
        &mut self,
        active: Option<Vec<u32>>,
        cached: Vec<Option<CachedFilterCol>>,
        mut pending_io: Option<PendingPayloadIo>,
    ) -> exn::Result<Option<MorselPoll>, IoError> {
        if let Some(slot) = pending_io.take() {
            match slot.poll() {
                PollAsyncSlot::Pending { signal, observed } => {
                    self.phase = CursorPhase::PrefetchPayload {
                        active,
                        cached,
                        pending_io: Some(slot),
                    };
                    return Ok(Some(MorselPoll::PendingIo { signal, observed }));
                }
                PollAsyncSlot::Ready(res) => {
                    for fetched in res? {
                        match fetched {
                            FetchedPayloadCol::Whole(col, chunk) => {
                                self.whole_fetched.insert(col, chunk);
                            }
                            FetchedPayloadCol::Sparse(col, chunk) => {
                                self.sparse_payload_fetched.insert(col, chunk);
                            }
                        }
                    }
                }
            }
        } else {
            let rows = active.as_ref().map_or(self.morsel.num_rows, Vec::len);
            let win_rows = window_rows_for_budget(
                self.max_window_bytes,
                self.rg_meta(),
                &self.proj_indices,
                &self.proj_schema,
            );
            let multi_window = rows > win_rows;

            match &self.backend {
                CursorBackend::Local {
                    pread,
                    prefetched,
                    ring: Some(ring_arc),
                    ..
                } if self.pages.is_none() => {
                    let mut reqs: Vec<crate::uring::ColumnRangeReq> = Vec::new();
                    for (pos, &col_idx) in self.proj_indices.iter().enumerate() {
                        if cached[pos].is_some()
                            || prefetched
                                .as_ref()
                                .is_some_and(|m| m.contains_key(&col_idx))
                            || self.whole_fetched.contains_key(&col_idx)
                            || reqs.iter().any(|r| r.col_idx == col_idx)
                        {
                            continue;
                        }
                        let (start, len) = self.checked_col_byte_range(col_idx)?;
                        reqs.push(crate::uring::ColumnRangeReq {
                            col_idx,
                            start,
                            len,
                        });
                    }
                    if !reqs.is_empty() {
                        let first_offset = reqs.iter().map(|r| r.start).min().unwrap_or(0);
                        let mut ring = ring_arc.lock();
                        if ring.should_use_uring(pread, first_offset) {
                            let resident: usize = self
                                .whole_fetched
                                .values()
                                .map(|c| c.data().len())
                                .chain(
                                    prefetched
                                        .iter()
                                        .flat_map(|m| m.values().map(|c| c.data().len())),
                                )
                                .fold(0usize, usize::saturating_add);
                            let budget = if self.max_window_bytes == usize::MAX {
                                0
                            } else {
                                self.max_window_bytes.saturating_sub(resident)
                            };
                            if self.max_window_bytes == usize::MAX || budget > 0 {
                                let fetched =
                                    ring.read_ranges_blocking(pread, reqs, budget, false)?;
                                self.whole_fetched.extend(fetched);
                            }
                        }
                    }
                }
                CursorBackend::Local { .. } => {}
                CursorBackend::Object { ctx, .. } => {
                    let bounds = self.morsel.start_row_in_rg
                        ..self.morsel.start_row_in_rg + self.morsel.num_rows;
                    let fb =
                        self.morsel.filter_feedback.as_deref().filter(|_| {
                            ctx.opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
                        });
                    let mut reqs: Vec<PayloadRequest> = Vec::new();
                    let mut probed_cols: Vec<usize> = Vec::new();
                    for (pos, &col_idx) in self.proj_indices.iter().enumerate() {
                        if cached[pos].is_some()
                            || self.has_prefetched_chunk(col_idx)
                            || reqs.iter().any(|r| r.column() == col_idx)
                        {
                            continue;
                        }
                        let dt = &self.proj_schema.field(pos).data_type;
                        let is_native = supports_native_col(self.rg_meta(), col_idx, dt);
                        let sparse_plan = if is_native {
                            self.pages.as_ref().and_then(|p| {
                                p.plan_sparse_column(
                                    col_idx,
                                    self.rg_meta().column(col_idx),
                                    bounds.clone(),
                                    active.as_deref(),
                                    ctx.file_len,
                                )
                            })
                        } else {
                            None
                        };
                        if self.late_offset_probed
                            && let (Some(fb), Some(plan)) = (fb, self.pages.as_deref())
                            && is_native
                            && !fb.should_skip_sparse_defer(col_idx)
                            && !probed_cols.contains(&col_idx)
                        {
                            probed_cols.push(col_idx);
                            let col_meta = self.rg_meta().column(col_idx);
                            let (_, full_len) = col_meta.byte_range();
                            let baseline_bytes = sparse_probe_baseline_bytes(
                                plan,
                                col_idx,
                                col_meta,
                                bounds.clone(),
                                self.morsel.rg_rows,
                                ctx.file_len,
                                full_len,
                            );
                            let sparse_bytes =
                                sparse_plan.as_ref().map_or(baseline_bytes, |(r, _)| {
                                    r.iter()
                                        .fold(0u64, |acc, b| acc.saturating_add(b.len as u64))
                                });
                            fb.record_sparse_probe(col_idx, baseline_bytes, sparse_bytes);
                        }
                        if multi_window && self.is_indexed_payload_col(col_idx, dt) {
                            continue;
                        }
                        if let Some((ranges, sparse_rows)) = sparse_plan {
                            reqs.push(PayloadRequest::Sparse {
                                col_idx,
                                ranges,
                                rows: sparse_rows,
                            });
                        } else {
                            let (start, len) = self.checked_col_byte_range(col_idx)?;
                            reqs.push(PayloadRequest::Whole {
                                col_idx,
                                start,
                                len,
                            });
                        }
                    }
                    if !reqs.is_empty() {
                        let slot = spawn_payload_fetch(&self.io, ctx, &self.morsel.file_key, reqs)?;
                        self.phase = CursorPhase::PrefetchPayload {
                            active,
                            cached,
                            pending_io: Some(slot),
                        };
                        return Ok(None);
                    }
                }
            }
        }

        let rows = active.as_ref().map_or(self.morsel.num_rows, Vec::len);
        let win_rows = window_rows_for_budget(
            self.max_window_bytes,
            self.rg_meta(),
            &self.proj_indices,
            &self.proj_schema,
        );
        if rows > win_rows {
            let win_state = self.build_native_window_state(active, cached)?;
            self.phase = CursorPhase::EmitNativeWindows(win_state);
        } else {
            let proj_len = self.proj_indices.len();
            self.phase = CursorPhase::GatherSingleWindow {
                active,
                cached,
                built: vec![None; proj_len],
                pending_whole: None,
            };
        }
        Ok(None)
    }
}

/// Computes the wire-byte baseline for an on-demand sparse payload probe of `col_idx`.
///
/// For whole-row-group morsels this is the full compressed column chunk (`full_len`).
/// For sub-row-group morsels (`bounds.len() < rg_rows`) it sums the pages overlapping
/// `bounds` (plus any dictionary page) so splitting a row group across morsels does not
/// falsely look like sparse page savings when every page inside the morsel survives.
fn sparse_probe_baseline_bytes(
    plan: &PageScanPlan,
    col_idx: usize,
    col_meta: &parquet::file::metadata::ColumnChunkMetaData,
    bounds: Range<usize>,
    rg_rows: usize,
    file_len: u64,
    full_len: u64,
) -> u64 {
    if bounds.len() >= rg_rows {
        return full_len;
    }
    let Some(pages) = plan.columns.get(&col_idx) else {
        return full_len;
    };
    let mut baseline = if col_meta.dictionary_page_offset().is_some() {
        dictionary_bytes(col_meta, file_len).map_or(0u64, |r| r.len as u64)
    } else {
        0u64
    };
    let first = pages.partition_point(|page| page.rows.end <= bounds.start);
    for page in &pages[first..] {
        if page.rows.start >= bounds.end {
            break;
        }
        baseline = baseline.saturating_add(page.bytes.len as u64);
    }
    if baseline == 0 {
        full_len
    } else {
        baseline.min(full_len)
    }
}
