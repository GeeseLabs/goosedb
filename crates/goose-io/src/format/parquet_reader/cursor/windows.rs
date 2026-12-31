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

//! Windowed native payload decoding, indexed page slicing, and sequential fallback decoding
//! for [`ParquetMorselCursor`].

use std::ops::Range;
use std::sync::Arc;

use goose_ir::DataType;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parquet::file::reader::ChunkReader;

use crate::IoError;
use crate::io_channel::AsyncIoFutureSlot;
use crate::io_channel::PollAsyncSlot;
use crate::parquet_decoder::CachedFilterCol;
use crate::parquet_decoder::MorselWindow;
use crate::parquet_decoder::eval_early_predicates;
use crate::parquet_decoder::gather_payload_column_cached;
use crate::parquet_decoder::supports_native_col;
use crate::parquet_reader::cursor::CursorBackend;
use crate::parquet_reader::cursor::CursorPhase;
use crate::parquet_reader::cursor::ParquetMorselCursor;
use crate::parquet_reader::cursor::object_fetch::PayloadDictionary;
use crate::parquet_reader::cursor::object_fetch::PendingIndexedWindowIo;
use crate::parquet_reader::cursor::object_fetch::spawn_object_chunk_fetch;
use crate::parquet_reader::morsel::ColSlot;
use crate::parquet_reader::morsel::DecodeScratch;
use crate::parquet_reader::morsel::PayloadColumn;
use crate::parquet_reader::morsel::WindowBudget;
use crate::parquet_reader::morsel::WindowColumnSpec;
use crate::parquet_reader::morsel::build_delete_selectivity;
use crate::parquet_reader::morsel::decode_column_chunk;
use crate::parquet_reader::morsel::decode_fallback_payload_column;
use crate::parquet_reader::morsel::flatten_decimal_dictionaries;
use crate::parquet_reader::morsel::skip_column_records;
use crate::parquet_reader::morsel::try_build_native_window_column;
use crate::parquet_reader::morsel::window_rows_for_budget;
use crate::pread::ColumnChunkSlice;

pub(crate) fn take_window_rows(
    batch: &RowVector,
    offset: usize,
    max_rows: usize,
    max_bytes: usize,
) -> usize {
    let mut n = (batch.num_rows - offset).min(max_rows.max(1));
    if max_bytes < usize::MAX {
        while n > 1 {
            let bytes = batch.decoded_bytes_in_range(offset..offset + n);
            if bytes <= max_bytes {
                break;
            }
            n = (((n as u128 * max_bytes as u128) / bytes as u128) as usize).clamp(1, n - 1);
        }
    }
    n
}

pub(crate) struct NativeWindowState {
    pub(crate) active: Option<Vec<u32>>,
    pub(crate) columns: Vec<PayloadColumn>,
    pub(crate) window_vecs: Box<[Option<Vector>]>,
    pub(crate) total: usize,
    pub(crate) width_rows: usize,
    pub(crate) per_page: usize,
    pub(crate) start: usize,
    pub(crate) cursor: usize,
    pub(crate) scratch: DecodeScratch,
    pub(crate) pending_io: Option<PendingIndexedWindowIo>,
    pub(crate) pending_batch: Option<(RowVector, usize)>,
}

pub(crate) struct FallbackState {
    pub(crate) slots: Vec<ColSlot>,
    pub(crate) stage_slot_idxs: Vec<usize>,
    pub(crate) scratch: DecodeScratch,
    pub(crate) b_size: usize,
    pub(crate) read_so_far: usize,
    pub(crate) pending_batch: Option<(RowVector, usize)>,
}

impl ParquetMorselCursor {
    pub(crate) fn is_indexed_payload_col(&self, col_idx: usize, dt: &DataType) -> bool {
        let rg = self.rg_meta();
        self.pages
            .as_ref()
            .is_some_and(|p| p.columns.contains_key(&col_idx))
            && crate::parquet_reader::is_direct_fixed_storage(rg.column(col_idx).column_descr(), dt)
            && rg.column(col_idx).dictionary_page_offset().is_none()
            && supports_native_col(rg, col_idx, dt)
    }

    pub(crate) fn build_native_window_state(
        &self,
        active: Option<Vec<u32>>,
        cached: Vec<Option<CachedFilterCol>>,
    ) -> exn::Result<NativeWindowState, IoError> {
        let rg = self.rg_meta();
        let per_page = self.max_window_bytes / self.proj_indices.len().max(1) / 4;
        let col_budget = self.max_window_bytes / self.proj_indices.len().max(1);
        let scratch_budget = self.max_window_bytes / 3;
        let mut columns = Vec::with_capacity(self.proj_indices.len());
        for (pos, (cached_col, &col)) in cached.into_iter().zip(&self.proj_indices).enumerate() {
            let dt = &self.proj_schema.field(pos).data_type;
            columns.push(if let Some(values) = cached_col {
                PayloadColumn::Cached(
                    values.narrow_to(
                        active
                            .as_deref()
                            .ok_or_else(|| IoError::internal("Missing filter selection"))?,
                        dt,
                    )?,
                )
            } else if let Some(chunk) = self
                .sparse_payload_fetched
                .get(&col)
                .cloned()
                .or_else(|| self.get_prefetched_sparse_chunk(col))
            {
                // Reuse the dictionary and selected page runs across output windows.
                PayloadColumn::Native {
                    chunk,
                    rows: 1,
                    block: None,
                }
            } else if self.is_indexed_payload_col(col, dt) {
                PayloadColumn::Indexed(None)
            } else if let Some(column) = try_build_native_window_column(
                &WindowColumnSpec {
                    group: rg,
                    has_pages: self.pages.is_some(),
                    morsel_rows: self.morsel.num_rows,
                    col,
                    dt,
                    active: active.as_deref(),
                },
                WindowBudget {
                    column: col_budget,
                    scratch: scratch_budget,
                    batch_size: self.b_size,
                },
                |start, len| self.load_resident_or_local(col, active.as_deref(), start, len, None),
            )? {
                column
            } else {
                PayloadColumn::Sequential(Box::new(
                    self.open_column_reader_at(col, self.morsel.start_row_in_rg)?,
                ))
            });
        }
        let total = active.as_deref().map_or(self.morsel.num_rows, <[u32]>::len);
        let mut width_rows = window_rows_for_budget(
            self.max_window_bytes,
            rg,
            &self.proj_indices,
            &self.proj_schema,
        );
        if columns
            .iter()
            .any(|c| matches!(c, PayloadColumn::Indexed(_)))
        {
            width_rows = (width_rows / 2).max(1);
        }
        width_rows = width_rows.min(self.b_size);
        let num_cols = columns.len();
        Ok(NativeWindowState {
            active,
            columns,
            window_vecs: vec![None; num_cols].into_boxed_slice(),
            total,
            width_rows,
            per_page,
            start: 0,
            cursor: 0,
            scratch: DecodeScratch::default(),
            pending_io: None,
            pending_batch: None,
        })
    }

    fn ensure_indexed_window_io(
        &self,
        col_idx: usize,
        dt: &DataType,
        active: Option<&[u32]>,
        window: Range<usize>,
        page_budget: usize,
        cached: &Option<(Range<usize>, Vector)>,
    ) -> exn::Result<Option<PendingIndexedWindowIo>, IoError> {
        let CursorBackend::Object { ctx, .. } = &self.backend else {
            return Ok(None);
        };
        if self.has_whole_chunk(col_idx) {
            return Ok(None);
        }
        let Some(pages) = self.pages.as_ref().and_then(|p| p.columns.get(&col_idx)) else {
            let (start, len) = self.checked_col_byte_range(col_idx)?;
            return Ok(Some(PendingIndexedWindowIo::Whole {
                col_idx,
                slot: spawn_object_chunk_fetch(&self.io, ctx, &self.morsel.file_key, start, len)?,
            }));
        };
        let base = self.morsel.start_row_in_rg;
        let physical = |i| base + active.map_or(i, |a| a[i] as usize);
        let mut at = window.start;
        while at < window.end {
            let first = physical(at);
            if let Some((span, _)) = cached.as_ref().filter(|(span, _)| span.contains(&first)) {
                let count = active.map_or_else(
                    || (span.end - first).min(window.end - at),
                    |a| a[at..window.end].partition_point(|&r| base + (r as usize) < span.end),
                );
                at += count;
                continue;
            }
            let Some(page) = pages
                .get(pages.partition_point(|p| p.rows.end <= first))
                .filter(|p| p.rows.contains(&first))
            else {
                let (start, len) = self.checked_col_byte_range(col_idx)?;
                return Ok(Some(PendingIndexedWindowIo::Whole {
                    col_idx,
                    slot: spawn_object_chunk_fetch(
                        &self.io,
                        ctx,
                        &self.morsel.file_key,
                        start,
                        len,
                    )?,
                }));
            };
            let decoded = page
                .rows
                .len()
                .saturating_mul(dt.nominal_byte_width().max(1) + 1);
            if decoded.saturating_add(page.bytes.len) > page_budget {
                let (start, len) = self.checked_col_byte_range(col_idx)?;
                return Ok(Some(PendingIndexedWindowIo::Whole {
                    col_idx,
                    slot: spawn_object_chunk_fetch(
                        &self.io,
                        ctx,
                        &self.morsel.file_key,
                        start,
                        len,
                    )?,
                }));
            }
            let range = page.bytes;
            if !self
                .indexed_page_fetched
                .contains_key(&(col_idx, range.start))
            {
                return Ok(Some(PendingIndexedWindowIo::Page {
                    col_idx,
                    page_start: range.start,
                    slot: spawn_object_chunk_fetch(
                        &self.io,
                        ctx,
                        &self.morsel.file_key,
                        range.start,
                        range.len,
                    )?,
                }));
            }
            let count = active.map_or_else(
                || (page.rows.end - first).min(window.end - at),
                |a| a[at..window.end].partition_point(|&r| base + (r as usize) < page.rows.end),
            );
            at += count;
        }
        Ok(None)
    }

    fn decode_indexed_window(
        &self,
        col_idx: usize,
        dt: &DataType,
        active: Option<&[u32]>,
        window: Range<usize>,
        page_budget: usize,
        cached: &mut Option<(Range<usize>, Vector)>,
    ) -> exn::Result<Option<Vector>, IoError> {
        let Some(pages) = self.pages.as_ref().and_then(|p| p.columns.get(&col_idx)) else {
            return Ok(None);
        };
        let rg = self.rg_meta();
        let base = self.morsel.start_row_in_rg;
        let physical = |i| base + active.map_or(i, |a| a[i] as usize);
        let mut at = window.start;
        let mut pieces = Vec::new();
        while at < window.end {
            let first = physical(at);
            if cached
                .as_ref()
                .is_none_or(|(span, _)| !span.contains(&first))
            {
                *cached = None;
                let Some(page) = pages
                    .get(pages.partition_point(|p| p.rows.end <= first))
                    .filter(|p| p.rows.contains(&first))
                else {
                    return Ok(None);
                };
                let decoded = page
                    .rows
                    .len()
                    .saturating_mul(dt.nominal_byte_width().max(1) + 1);
                if decoded.saturating_add(page.bytes.len) > page_budget {
                    return Ok(None);
                }
                let range = page.bytes;
                let slice = if let Some(chunk) = self.get_whole_chunk(col_idx) {
                    let bytes = chunk
                        .get_bytes(range.start, range.len)
                        .map_err(crate::object_store::parquet_error_to_io)?;
                    let file_len = match &self.backend {
                        CursorBackend::Local { pread, .. } => {
                            parquet::file::reader::Length::len(pread)
                        }
                        CursorBackend::Object { ctx, .. } => ctx.file_len,
                    };
                    ColumnChunkSlice::from_bytes(bytes, range.start, file_len)
                } else if let Some(page_slice) =
                    self.indexed_page_fetched.get(&(col_idx, range.start))
                {
                    page_slice.clone()
                } else {
                    match &self.backend {
                        CursorBackend::Local { pread, .. } => {
                            pread.read_column_chunk(range.start, range.len)?
                        }
                        CursorBackend::Object { .. } => {
                            return Err(exn::Exn::new(IoError::internal(
                                "Missing resident object-store page slice",
                            )));
                        }
                    }
                }
                .with_indexed_rows(vec![page.rows.clone()]);
                let Some(vector) = gather_payload_column_cached(
                    rg,
                    col_idx,
                    dt,
                    MorselWindow {
                        start: page.rows.start,
                        rows: page.rows.len(),
                        active: None,
                    },
                    |_, _| Ok(slice),
                    Some(&PayloadDictionary {
                        cursor: self,
                        col: col_idx,
                        dt,
                    }),
                )?
                else {
                    return Ok(None);
                };
                *cached = Some((page.rows.clone(), vector));
            }
            let (span, vector) = cached.as_ref().unwrap();
            let count = active.map_or_else(
                || (span.end - first).min(window.end - at),
                |a| a[at..window.end].partition_point(|&r| base + (r as usize) < span.end),
            );
            let last = physical(at + count - 1);
            pieces.push(if last - first + 1 == count && count == window.len() {
                vector.slice(first - span.start, count)
            } else {
                let indices = (at..at + count)
                    .map(|i| (physical(i) - span.start) as u32)
                    .collect::<Vec<_>>();
                vector.take(&indices)
            });
            at += count;
        }
        if pieces.len() == 1 {
            Ok(pieces.pop())
        } else {
            Ok(Some(
                Vector::concat(dt, &pieces.iter().collect::<Vec<_>>())
                    .map_err(IoError::from_vector)?,
            ))
        }
    }

    pub(crate) fn build_fallback_state(&self) -> exn::Result<FallbackState, IoError> {
        let rg = self.rg_meta();
        let out_col_count = self.proj_indices.len();
        let mut slots: Vec<ColSlot> = Vec::with_capacity(out_col_count + self.stages.len());
        for &col_idx in &self.proj_indices {
            let dt = self.morsel.full_schema.field(col_idx).data_type.clone();
            let col_reader = self.open_column_reader(col_idx)?;
            slots.push(ColSlot {
                reader: col_reader,
                descr: rg.column(col_idx).column_descr_ptr(),
                dt,
                pending_skip: self.morsel.start_row_in_rg,
            });
        }
        let mut stage_slot_idxs = Vec::with_capacity(self.stages.len());
        for stage in &self.stages {
            if let Some(pos) = stage.output_pos {
                stage_slot_idxs.push(pos);
            } else {
                let slot_idx = slots.len();
                let col_idx = stage.col_idx;
                let dt = self.morsel.full_schema.field(col_idx).data_type.clone();
                let col_reader = self.open_column_reader(col_idx)?;
                slots.push(ColSlot {
                    reader: col_reader,
                    descr: rg.column(col_idx).column_descr_ptr(),
                    dt,
                    pending_skip: self.morsel.start_row_in_rg,
                });
                stage_slot_idxs.push(slot_idx);
            }
        }
        let b_size = self.b_size.min(window_rows_for_budget(
            self.max_window_bytes,
            rg,
            &self.proj_indices,
            &self.proj_schema,
        ));
        Ok(FallbackState {
            slots,
            stage_slot_idxs,
            scratch: DecodeScratch::default(),
            b_size,
            read_so_far: 0,
            pending_batch: None,
        })
    }

    pub(crate) fn step_gather_single_window(
        &mut self,
        active: Option<Vec<u32>>,
        mut cached: Vec<Option<CachedFilterCol>>,
        mut built: Vec<Option<Vector>>,
        mut pending_whole: Option<(
            usize,
            AsyncIoFutureSlot<exn::Result<ColumnChunkSlice, IoError>>,
        )>,
    ) -> exn::Result<Option<MorselPoll>, IoError> {
        if let Some((col_idx, slot)) = pending_whole.take() {
            match slot.poll() {
                PollAsyncSlot::Pending { signal, observed } => {
                    self.phase = CursorPhase::GatherSingleWindow {
                        active,
                        cached,
                        built,
                        pending_whole: Some((col_idx, slot)),
                    };
                    return Ok(Some(MorselPoll::PendingIo { signal, observed }));
                }
                PollAsyncSlot::Ready(res) => {
                    self.whole_fetched.insert(col_idx, res?);
                }
            }
        }

        let active_ref = active.as_deref();
        let rows = active_ref.map_or(self.morsel.num_rows, <[u32]>::len);
        let mut need_whole_fetch: Option<usize> = None;
        for (pos, &idx) in self.proj_indices.iter().enumerate() {
            if built[pos].is_some() {
                continue;
            }
            let dt = &self.proj_schema.field(pos).data_type;
            if let Some(col) = cached[pos].take() {
                let v = col.narrow_to(
                    active_ref.ok_or_else(|| {
                        IoError::internal("Internal error: cached filter col without active rows")
                    })?,
                    dt,
                )?;
                built[pos] = Some(v);
                continue;
            }
            let gathered = gather_payload_column_cached(
                self.rg_meta(),
                idx,
                dt,
                MorselWindow {
                    start: self.morsel.start_row_in_rg,
                    rows: self.morsel.num_rows,
                    active: active_ref,
                },
                |start, len| self.load_resident_or_local(idx, active_ref, start, len, None),
                Some(&PayloadDictionary {
                    cursor: self,
                    col: idx,
                    dt,
                }),
            )?;
            match gathered {
                Some(v) => {
                    built[pos] = Some(v);
                }
                None => {
                    if matches!(self.backend, CursorBackend::Object { .. })
                        && !self.has_whole_chunk(idx)
                    {
                        need_whole_fetch = Some(idx);
                        break;
                    }
                    let v = decode_fallback_payload_column(
                        self.open_column_reader(idx)?,
                        self.rg_meta().column(idx).column_descr(),
                        dt,
                        self.morsel.start_row_in_rg,
                        self.morsel.num_rows,
                        active_ref,
                    )?;
                    built[pos] = Some(v);
                }
            }
        }

        if let Some(missing_idx) = need_whole_fetch {
            let CursorBackend::Object { ctx, .. } = &self.backend else {
                unreachable!();
            };
            let (start, len) = self.checked_col_byte_range(missing_idx)?;
            let slot = spawn_object_chunk_fetch(&self.io, ctx, &self.morsel.file_key, start, len)?;
            self.phase = CursorPhase::GatherSingleWindow {
                active,
                cached,
                built,
                pending_whole: Some((missing_idx, slot)),
            };
            return Ok(None);
        }

        let vectors: Vec<Vector> = built
            .into_iter()
            .map(|v| v.expect("built column"))
            .collect();
        let batch = RowVector::new_with_rows(self.proj_schema.clone(), vectors, rows)
            .map_err(IoError::from_vector)?;
        self.phase = CursorPhase::EmitSliceWindow { batch, offset: 0 };
        Ok(None)
    }

    pub(crate) fn step_emit_native_windows(
        &mut self,
        mut ws: NativeWindowState,
    ) -> exn::Result<Option<MorselPoll>, IoError> {
        if let Some((batch, offset)) = ws.pending_batch.take() {
            let n = take_window_rows(&batch, offset, ws.width_rows, self.max_window_bytes);
            let slice = batch.slice(offset, n);
            let next = offset + n;
            if next < batch.num_rows {
                ws.pending_batch = Some((batch, next));
                self.phase = CursorPhase::EmitNativeWindows(ws);
            } else if ws.start >= ws.total {
                self.release.release_now();
                self.phase = CursorPhase::Done;
            } else {
                self.phase = CursorPhase::EmitNativeWindows(ws);
            }
            return Ok(Some(MorselPoll::Batch(slice)));
        }

        if let Some(pending) = ws.pending_io.take() {
            match pending {
                PendingIndexedWindowIo::Page {
                    col_idx,
                    page_start,
                    slot,
                } => match slot.poll() {
                    PollAsyncSlot::Pending { signal, observed } => {
                        ws.pending_io = Some(PendingIndexedWindowIo::Page {
                            col_idx,
                            page_start,
                            slot,
                        });
                        self.phase = CursorPhase::EmitNativeWindows(ws);
                        return Ok(Some(MorselPoll::PendingIo { signal, observed }));
                    }
                    PollAsyncSlot::Ready(res) => {
                        self.indexed_page_fetched
                            .insert((col_idx, page_start), res?);
                    }
                },
                PendingIndexedWindowIo::Whole { col_idx, slot } => match slot.poll() {
                    PollAsyncSlot::Pending { signal, observed } => {
                        ws.pending_io = Some(PendingIndexedWindowIo::Whole { col_idx, slot });
                        self.phase = CursorPhase::EmitNativeWindows(ws);
                        return Ok(Some(MorselPoll::PendingIo { signal, observed }));
                    }
                    PollAsyncSlot::Ready(res) => {
                        self.whole_fetched.insert(col_idx, res?);
                    }
                },
            }
        }

        if ws.start >= ws.total {
            return Ok(Some(self.finish_done()));
        }

        let end = ws.start.saturating_add(ws.width_rows).min(ws.total);
        let mut found_io_req = None;
        for (pos, col) in ws.columns.iter().enumerate() {
            if ws.window_vecs[pos].is_some() {
                continue;
            }
            if let PayloadColumn::Indexed(cached_page) = col {
                let col_idx = self.proj_indices[pos];
                let dt = &self.proj_schema.field(pos).data_type;
                if let Some(io_req) = self.ensure_indexed_window_io(
                    col_idx,
                    dt,
                    ws.active.as_deref(),
                    ws.start..end,
                    ws.per_page,
                    cached_page,
                )? {
                    found_io_req = Some(io_req);
                    break;
                }
            }
        }
        if let Some(io_req) = found_io_req {
            ws.pending_io = Some(io_req);
            self.phase = CursorPhase::EmitNativeWindows(ws);
            return Ok(None);
        }

        let mut need_fallback_whole: Option<usize> = None;
        let active_ref = ws.active.as_deref();
        let start = ws.start;
        let total = ws.total;
        let width_rows = ws.width_rows;
        let per_page = ws.per_page;
        let cursor_row = ws.cursor;

        for (pos, col) in ws.columns.iter_mut().enumerate() {
            if ws.window_vecs[pos].is_some() {
                continue;
            }
            let col_idx = self.proj_indices[pos];
            let dt = self.proj_schema.field(pos).data_type.clone();
            if let PayloadColumn::Native { chunk, rows, block } = col {
                if block.as_ref().is_none_or(|(from, v)| end > from + v.len()) {
                    *block = None;
                    let stop = start
                        .saturating_add((*rows / width_rows).max(1) * width_rows)
                        .min(total);
                    let (base, count, selected) = match active_ref {
                        Some(a) => (
                            self.morsel.start_row_in_rg,
                            self.morsel.num_rows,
                            Some(&a[start..stop]),
                        ),
                        None => (self.morsel.start_row_in_rg + start, stop - start, None),
                    };
                    let chunk_clone = chunk.clone();
                    *block = gather_payload_column_cached(
                        self.rg_meta(),
                        col_idx,
                        &dt,
                        MorselWindow {
                            start: base,
                            rows: count,
                            active: selected,
                        },
                        |_, _| Ok(chunk_clone),
                        Some(&PayloadDictionary {
                            cursor: self,
                            col: col_idx,
                            dt: &dt,
                        }),
                    )?
                    .map(|v| (start, v));
                }
                if let Some((from, v)) = block {
                    ws.window_vecs[pos] = Some(v.slice(start - *from, end - start));
                    continue;
                }
                if matches!(self.backend, CursorBackend::Object { .. })
                    && !self.has_whole_chunk(col_idx)
                {
                    need_fallback_whole = Some(col_idx);
                    break;
                }
                *col = PayloadColumn::Sequential(Box::new(
                    self.open_column_reader_at(col_idx, self.morsel.start_row_in_rg + cursor_row)?,
                ));
            }
            if let PayloadColumn::Indexed(page) = col {
                if let Some(vector) = self.decode_indexed_window(
                    col_idx,
                    &dt,
                    active_ref,
                    start..end,
                    per_page,
                    page,
                )? {
                    ws.window_vecs[pos] = Some(vector);
                    continue;
                }
                if matches!(self.backend, CursorBackend::Object { .. })
                    && !self.has_whole_chunk(col_idx)
                {
                    need_fallback_whole = Some(col_idx);
                    break;
                }
                *col = PayloadColumn::Sequential(Box::new(
                    self.open_column_reader_at(col_idx, self.morsel.start_row_in_rg + cursor_row)?,
                ));
            }
            let vec = match col {
                PayloadColumn::Native { .. } | PayloadColumn::Indexed(_) => unreachable!(),
                PayloadColumn::Cached(v) => v.slice(start, end - start),
                PayloadColumn::Sequential(reader) => {
                    let descr = self.rg_meta().column(col_idx).column_descr();
                    if let Some(rows) = active_ref {
                        let mut pieces = Vec::new();
                        let mut at = start;
                        let mut prev = cursor_row;
                        while at < end {
                            let first = rows[at] as usize;
                            if first > prev {
                                skip_column_records(reader, first - prev)?;
                            }
                            let n = rows[at..end]
                                .partition_point(|&r| (r as usize) - first < width_rows);
                            let raw = rows[at + n - 1] as usize + 1 - first;
                            let decoded =
                                decode_column_chunk(reader, descr, &dt, raw, &mut ws.scratch)?;
                            pieces.push(if raw == n {
                                decoded
                            } else {
                                decoded.take(
                                    &rows[at..at + n]
                                        .iter()
                                        .map(|r| *r - first as u32)
                                        .collect::<Vec<_>>(),
                                )
                            });
                            prev = first + raw;
                            at += n;
                        }
                        if pieces.len() == 1 {
                            pieces.pop().unwrap()
                        } else {
                            Vector::concat(&dt, &pieces.iter().collect::<Vec<_>>())
                                .map_err(IoError::from_vector)?
                        }
                    } else {
                        decode_column_chunk(reader, descr, &dt, end - start, &mut ws.scratch)?
                    }
                }
            };
            ws.window_vecs[pos] = Some(vec);
        }

        if let Some(missing_col) = need_fallback_whole {
            let CursorBackend::Object { ctx, .. } = &self.backend else {
                unreachable!();
            };
            let (c_start, c_len) = self.checked_col_byte_range(missing_col)?;
            let slot =
                spawn_object_chunk_fetch(&self.io, ctx, &self.morsel.file_key, c_start, c_len)?;
            ws.pending_io = Some(PendingIndexedWindowIo::Whole {
                col_idx: missing_col,
                slot,
            });
            self.phase = CursorPhase::EmitNativeWindows(ws);
            return Ok(None);
        }

        let vecs = ws
            .window_vecs
            .iter_mut()
            .map(|slot| slot.take().expect("all window columns populated"))
            .collect();
        self.indexed_page_fetched.clear();
        ws.cursor = active_ref.map_or(end, |r| r[end - 1] as usize + 1);
        let mut batch = RowVector::new_with_rows(self.proj_schema.clone(), vecs, end - start)
            .map_err(IoError::from_vector)?;
        flatten_decimal_dictionaries(&mut batch)?;
        ws.width_rows = ws.width_rows.min(
            (self.max_window_bytes / batch.decoded_bytes().div_ceil(end - start).max(1)).max(1),
        );
        ws.start = end;
        if self.max_window_bytes < usize::MAX
            && batch.num_rows > 1
            && batch.decoded_bytes() > self.max_window_bytes
        {
            let n = take_window_rows(&batch, 0, ws.width_rows, self.max_window_bytes);
            if n < batch.num_rows {
                let slice = batch.slice(0, n);
                ws.pending_batch = Some((batch, n));
                self.phase = CursorPhase::EmitNativeWindows(ws);
                return Ok(Some(MorselPoll::Batch(slice)));
            }
        }
        if ws.start >= ws.total {
            self.release.release_now();
            self.phase = CursorPhase::Done;
        } else {
            self.phase = CursorPhase::EmitNativeWindows(ws);
        }
        Ok(Some(MorselPoll::Batch(batch)))
    }

    pub(crate) fn step_emit_fallback(
        &mut self,
        mut fb: FallbackState,
    ) -> exn::Result<MorselPoll, IoError> {
        if let Some((batch, offset)) = fb.pending_batch.take() {
            let n = take_window_rows(&batch, offset, fb.b_size, self.max_window_bytes);
            let slice = batch.slice(offset, n);
            let next = offset + n;
            if next < batch.num_rows {
                fb.pending_batch = Some((batch, next));
                self.phase = CursorPhase::EmitFallback(fb);
            } else if fb.read_so_far >= self.morsel.num_rows {
                self.release.release_now();
                self.phase = CursorPhase::Done;
            } else {
                self.phase = CursorPhase::EmitFallback(fb);
            }
            return Ok(MorselPoll::Batch(slice));
        }

        let out_col_count = self.proj_indices.len();
        while fb.read_so_far < self.morsel.num_rows {
            let chunk = (self.morsel.num_rows - fb.read_so_far).min(fb.b_size);

            let mut sel: Option<SelectivityVector> = None;
            if let Some(del_set) = &self.morsel.delete_positions {
                let batch_file_start = self.morsel.rg_file_row_offset
                    + (self.morsel.start_row_in_rg + fb.read_so_far) as u64;
                if let Some(ds) =
                    build_delete_selectivity(chunk, batch_file_start, del_set.as_ref())
                {
                    if ds.active_count() == 0 {
                        for s in &mut fb.slots {
                            s.pending_skip += chunk;
                        }
                        fb.read_so_far += chunk;
                        continue;
                    }
                    sel = Some(ds);
                }
            }

            let mut decoded: Vec<Option<Vector>> = vec![None; fb.slots.len()];
            let mut all_filtered_out = false;

            for (stage, &slot_idx) in self.stages.iter().zip(fb.stage_slot_idxs.iter()) {
                let slot = &mut fb.slots[slot_idx];
                if slot.pending_skip > 0 {
                    skip_column_records(&mut slot.reader, slot.pending_skip)?;
                    slot.pending_skip = 0;
                }
                let vec = decode_column_chunk(
                    &mut slot.reader,
                    &slot.descr,
                    &slot.dt,
                    chunk,
                    &mut fb.scratch,
                )?;
                let next_sel = eval_early_predicates(&stage.preds, &vec, sel.as_ref())?;
                decoded[slot_idx] = Some(vec);
                if next_sel.active_count() == 0 {
                    all_filtered_out = true;
                    break;
                }
                sel = Some(next_sel);
            }

            if all_filtered_out {
                for (pos, slot) in fb.slots.iter_mut().enumerate() {
                    if decoded[pos].is_none() {
                        slot.pending_skip += chunk;
                    }
                }
                fb.read_so_far += chunk;
                continue;
            }

            let mut cols = Vec::with_capacity(out_col_count);
            for (pos, slot) in fb.slots.iter_mut().take(out_col_count).enumerate() {
                if let Some(vec) = decoded[pos].take() {
                    cols.push(vec);
                } else {
                    if slot.pending_skip > 0 {
                        skip_column_records(&mut slot.reader, slot.pending_skip)?;
                        slot.pending_skip = 0;
                    }
                    let vec = decode_column_chunk(
                        &mut slot.reader,
                        &slot.descr,
                        &slot.dt,
                        chunk,
                        &mut fb.scratch,
                    )?;
                    cols.push(vec);
                }
            }

            let mut batch = RowVector::new_with_rows(Arc::clone(&self.proj_schema), cols, chunk)
                .map_err(IoError::from_vector)?;
            if let Some(s) = sel {
                let active_cnt = s.active_count();
                batch = batch.with_selection(s);
                if active_cnt * 4 < chunk {
                    batch = batch.compact();
                }
            }
            fb.read_so_far += chunk;
            let active_rows = batch.active_rows();
            if active_rows > 0 {
                fb.b_size = fb.b_size.min(
                    (self.max_window_bytes / batch.decoded_bytes().div_ceil(active_rows).max(1))
                        .max(1),
                );
                if self.max_window_bytes < usize::MAX
                    && active_rows > 1
                    && batch.decoded_bytes() > self.max_window_bytes
                {
                    if batch.selection.is_some() {
                        batch = batch.compact();
                    }
                    let n = take_window_rows(&batch, 0, fb.b_size, self.max_window_bytes);
                    if n < batch.num_rows {
                        let slice = batch.slice(0, n);
                        fb.pending_batch = Some((batch, n));
                        self.phase = CursorPhase::EmitFallback(fb);
                        return Ok(MorselPoll::Batch(slice));
                    }
                }
                if fb.read_so_far >= self.morsel.num_rows {
                    self.release.release_now();
                    self.phase = CursorPhase::Done;
                } else {
                    self.phase = CursorPhase::EmitFallback(fb);
                }
                return Ok(MorselPoll::Batch(batch));
            }
        }
        Ok(self.finish_done())
    }
}
