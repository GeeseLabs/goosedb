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

//! Parquet format decoder driver plugged into the shared non-blocking
//! [`crate::scan_cursor::ScanCursor`].

mod filter;
mod object_fetch;
mod windows;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use filter::FilterPhaseState;
use filter::init_filter_phase;
use goose_ir::Schema;
use goose_vector::MorselBatchCursor;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
use goose_vector::runtime_filter::RuntimeFilterKind;
use object_fetch::FetchedPayloadCol;
use object_fetch::ParquetAsyncResult;
use object_fetch::PayloadRequest;
use object_fetch::spawn_payload_fetch;
use parking_lot::Mutex;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use windows::FallbackState;
use windows::NativeWindowState;

use crate::IoError;
use crate::parquet_decoder::CachedFilterCol;
use crate::parquet_reader::align_parquet_batch;
use crate::parquet_reader::filter::FilterStage;
use crate::parquet_reader::filter::collect_early_stages;
use crate::parquet_reader::filter::reorder_stages_with_feedback;
use crate::parquet_reader::morsel::can_use_native_morsel;
use crate::parquet_reader::morsel::select_local_prefetch_ranges;
use crate::parquet_reader::morsel::validate_morsel_projection;
use crate::parquet_reader::page_index::PageScanPlan;
use crate::parquet_reader::prefetch::PrefetchMorselTicket;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::scan_cursor::GeneratorCursor;
use crate::scan_cursor::MappingCursor;
use crate::scan_cursor::ScanCursor;
use crate::scan_cursor::ScanDriverStep;
use crate::scan_cursor::ScanFormatDriver;
use crate::scan_cursor::SingleBatchCursor;
use crate::scan_cursor::ZeroColumnCursor;
use crate::scan_cursor::take_window_rows;
use crate::table_source::IoMorsel;
use crate::table_source::ObjectStoreMorselContext;
use crate::table_source::ParquetMorsel;

struct TicketReleaseOnDrop(Option<Arc<PrefetchMorselTicket>>);

impl TicketReleaseOnDrop {
    fn from_morsel(morsel: &ParquetMorsel) -> Self {
        Self(
            morsel
                .object_store
                .as_ref()
                .and_then(|ctx| ctx.prefetch_ticket.clone()),
        )
    }

    fn release_now(&mut self) {
        if let Some(ticket) = self.0.take() {
            ticket.release();
        }
    }
}

impl Drop for TicketReleaseOnDrop {
    fn drop(&mut self) {
        self.release_now();
    }
}

pub fn open_parquet_or_hive_cursor(
    morsel: &IoMorsel,
    local_prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    local_uring: Option<Arc<Mutex<crate::uring::PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    open_parquet_or_hive_cursor_in(
        None,
        morsel,
        local_prefetched,
        local_uring,
        batch_size,
        max_window_bytes,
    )
}

pub(crate) fn open_parquet_or_hive_cursor_in(
    io: Option<Arc<crate::IoGlobalContext>>,
    morsel: &IoMorsel,
    local_prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    local_uring: Option<Arc<Mutex<crate::uring::PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    if let Some(row) = morsel.downcast_custom::<crate::parquet_reader::aggregates::FooterRow>() {
        return Ok(Some(Box::new(SingleBatchCursor::new(row.0.clone(), ()))));
    }
    let Some(pm) = morsel.downcast_custom::<ParquetMorsel>() else {
        return Err(exn::Exn::new(IoError::data_corruption(
            "ParquetTableSource received non-Parquet morsel",
        )));
    };
    let plan = pm.plan.as_deref();
    let pages = plan.and_then(|p| p.pages.clone());
    let arrow_cache = plan.and_then(|p| p.arrow_cache.as_deref());
    let alignment = plan.and_then(|p| p.alignment.as_ref());
    let inner = open_planned_parquet_cursor_in(
        io,
        pm.clone(),
        pages,
        arrow_cache,
        local_prefetched,
        local_uring,
        batch_size,
        max_window_bytes,
    )?;
    if let Some(hm) = alignment {
        let out_schema = Arc::new(
            hm.full_schema
                .project(&hm.full_projection)
                .map_err(IoError::from)?,
        );
        let alignment = Arc::clone(hm);
        return Ok(Some(Box::new(MappingCursor::new(inner, move |batch| {
            align_parquet_batch(batch, &alignment, &out_schema)
        }))));
    }
    Ok(Some(inner))
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal cursor constructor forwards optional IoGlobalContext alongside morsel, page plan, arrow cache, and local prefetch state"
)]
pub(crate) fn open_planned_parquet_cursor_in(
    io: Option<Arc<crate::IoGlobalContext>>,
    morsel: ParquetMorsel,
    pages: Option<Arc<PageScanPlan>>,
    arrow_cache: Option<&crate::parquet_variant::ArrowScanCache>,
    local_prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    local_uring: Option<Arc<Mutex<crate::uring::PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Box<dyn MorselBatchCursor>, IoError> {
    let mut release = TicketReleaseOnDrop::from_morsel(&morsel);
    if morsel
        .runtime_filters
        .iter()
        .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
        || morsel.num_rows == 0
    {
        release.release_now();
        return Ok(Box::new(crate::table_source::EmptyCursor));
    }

    let b_size = batch_size.max(1);
    let proj_indices: Vec<usize> = match &morsel.projection {
        Some(idxs) => idxs.to_vec(),
        None => (0..morsel.full_schema.len()).collect(),
    };
    let proj_schema = Arc::new(
        morsel
            .full_schema
            .project(&proj_indices)
            .map_err(IoError::from)?,
    );

    if proj_indices.is_empty()
        && morsel.scan_filters.is_empty()
        && morsel.runtime_filters.is_empty()
    {
        release.release_now();
        return Ok(Box::new(ZeroColumnCursor::new(
            proj_schema,
            morsel.num_rows,
            morsel.rg_file_row_offset + morsel.start_row_in_rg as u64,
            b_size,
            morsel.delete_positions,
            (),
        )));
    }

    let io = io
        .or_else(|| {
            morsel
                .object_store
                .as_deref()
                .and_then(|ctx| ctx.prefetch_ticket.as_ref())
                .map(|ticket| Arc::clone(ticket.io()))
        })
        .unwrap_or_else(crate::parquet_reader::ambient_io);

    let (meta, local_state) = if let Some(os_ctx) = morsel.object_store.as_deref() {
        (Arc::clone(&os_ctx.file_metadata), None)
    } else {
        let pread = match &morsel.pread_file {
            Some(p) => p.clone(),
            None => PreadFile::open_for_context(&io, Path::new(&*morsel.file_key))?,
        };
        let meta = if let Some(meta) = &morsel.cached_metadata {
            Arc::clone(meta)
        } else {
            crate::parquet_reader::metadata::read_local_parquet_metadata_in(
                &io,
                &pread,
                Path::new(&*morsel.file_key),
            )?
        };
        (meta, Some(pread))
    };

    validate_morsel_projection(&morsel, &proj_indices, &meta)?;

    let (morsel, proj_indices, pages) = if crate::parquet_variant::has_nested_parquet_fields(&meta)
    {
        if let Some((native_morsel, native_indices)) =
            crate::parquet_variant::native_scalar_layout(&meta, &morsel, &proj_indices)
        {
            (native_morsel, native_indices, pages)
        } else {
            let mut reader = crate::parquet_variant::open_arrow_rows(
                &morsel,
                &goose_parquet::variant::ArrowReadSpec {
                    metadata: &meta,
                    cache: arrow_cache,
                    proj_indices: &proj_indices,
                    proj_schema: &proj_schema,
                    batch_size: b_size,
                    selected: None,
                },
                max_window_bytes,
            )?;
            let deletes = morsel.delete_positions;
            let mut pending: Option<(RowVector, usize, EvalScratchGuard)> = None;
            return Ok(Box::new(GeneratorCursor::new(
                move || loop {
                    let (batch, offset, mut charge) = if let Some(p) = pending.take() {
                        p
                    } else {
                        let deleted = |row| deletes.as_ref().is_some_and(|set| set.contains(row));
                        let Some((batch, charge)) = reader.next_batch(
                            deletes.as_ref().map(|_| &deleted as &dyn Fn(u64) -> bool),
                        )?
                        else {
                            return Ok(None);
                        };
                        (batch, 0, charge)
                    };
                    let n = take_window_rows(&batch, offset, batch.num_rows, max_window_bytes);
                    let window = if n == batch.num_rows {
                        charge.transfer_to_scope();
                        batch
                    } else {
                        let slice = batch.slice(offset, n);
                        if offset + n < batch.num_rows {
                            pending = Some((batch, offset + n, charge));
                        }
                        slice
                    };
                    if window.active_rows() != 0 {
                        return Ok(Some(window));
                    }
                },
                release,
            )));
        }
    } else {
        (morsel, proj_indices, pages)
    };

    let rg_meta = meta.row_group(morsel.row_group_idx);
    let mut stages = collect_early_stages(
        &proj_indices,
        &morsel.full_schema,
        rg_meta,
        Some(meta.file_metadata()),
        &morsel.runtime_filters,
        &morsel.scan_filters,
    );
    reorder_stages_with_feedback(&mut stages, morsel.filter_feedback.as_deref());
    let use_native = can_use_native_morsel(&stages, rg_meta, &proj_indices, &morsel.full_schema);

    if let Some(os_ctx) = morsel.object_store.clone() {
        let has_ticket = os_ctx.prefetch_ticket.is_some();
        let backend = CursorBackend::Object {
            ctx: os_ctx,
            prefetched: None,
        };
        let initial_phase = if has_ticket {
            CursorPhase::WaitPrefetch
        } else if use_native {
            match init_filter_phase(&morsel, pages.as_deref(), proj_indices.len()) {
                Some(fp) => CursorPhase::FilterStages(fp),
                None => {
                    release.release_now();
                    CursorPhase::Done
                }
            }
        } else {
            CursorPhase::PrepareFallback { fetched: false }
        };
        return Ok(Box::new(ScanCursor::new(ParquetMorselCursor {
            io,
            morsel,
            meta,
            pages,
            late_offset_probed: false,
            proj_indices,
            proj_schema,
            stages,
            use_native,
            b_size,
            max_window_bytes,
            backend,
            whole_fetched: HashMap::new(),
            sparse_payload_fetched: HashMap::new(),
            indexed_page_fetched: HashMap::new(),
            phase: initial_phase,
            release,
        })));
    }

    let pread = local_state.expect("local morsel state");
    let mut whole_fetched = HashMap::new();
    if use_native
        && pages.is_none()
        && let Some(ring_arc) = &local_uring
    {
        let mut reqs = select_local_prefetch_ranges(rg_meta, &proj_indices, &stages, &morsel)?;
        if let Some(pf) = &local_prefetched {
            reqs.retain(|r| !pf.contains_key(&r.col_idx));
        }
        let first_offset = reqs.iter().map(|r| r.start).min().unwrap_or(0);
        if !reqs.is_empty() {
            let mut ring = ring_arc.lock();
            if ring.should_use_uring(&pread, first_offset) {
                let budget = if max_window_bytes == usize::MAX {
                    0
                } else {
                    max_window_bytes
                };
                whole_fetched = ring.read_ranges_blocking(&pread, reqs, budget, false)?;
            }
        }
    }

    let initial_phase = if use_native {
        match init_filter_phase(&morsel, pages.as_deref(), proj_indices.len()) {
            Some(fp) => CursorPhase::FilterStages(fp),
            None => {
                release.release_now();
                CursorPhase::Done
            }
        }
    } else {
        CursorPhase::PrepareFallback { fetched: false }
    };

    Ok(Box::new(ScanCursor::new(ParquetMorselCursor {
        io,
        morsel,
        meta,
        pages,
        late_offset_probed: false,
        proj_indices,
        proj_schema,
        stages,
        use_native,
        b_size,
        max_window_bytes,
        backend: CursorBackend::Local {
            pread,
            prefetched: local_prefetched,
            ring: local_uring,
        },
        whole_fetched,
        sparse_payload_fetched: HashMap::new(),
        indexed_page_fetched: HashMap::new(),
        phase: initial_phase,
        release,
    })))
}

pub(crate) enum CursorBackend {
    Local {
        pread: PreadFile,
        prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
        ring: Option<Arc<Mutex<crate::uring::PooledUring>>>,
    },
    Object {
        ctx: Box<ObjectStoreMorselContext>,
        prefetched: Option<Arc<HashMap<usize, ColumnChunkSlice>>>,
    },
}

pub(crate) enum CursorPhase {
    WaitPrefetch,
    FilterStages(FilterPhaseState),
    PrefetchPayload {
        active: Option<Vec<u32>>,
        cached: Vec<Option<CachedFilterCol>>,
        fetched: bool,
    },
    GatherSingleWindow {
        active: Option<Vec<u32>>,
        cached: Vec<Option<CachedFilterCol>>,
        built: Vec<Option<Vector>>,
    },
    EmitNativeWindows(NativeWindowState),
    PrepareFallback {
        fetched: bool,
    },
    EmitFallback(FallbackState),
    Done,
}

pub(crate) struct ParquetMorselCursor {
    pub(crate) io: Arc<crate::IoGlobalContext>,
    pub(crate) morsel: ParquetMorsel,
    pub(crate) meta: Arc<ParquetMetaData>,
    pub(crate) pages: Option<Arc<PageScanPlan>>,
    pub(crate) late_offset_probed: bool,
    pub(crate) proj_indices: Vec<usize>,
    pub(crate) proj_schema: Arc<Schema>,
    pub(crate) stages: Vec<FilterStage>,
    pub(crate) use_native: bool,
    pub(crate) b_size: usize,
    pub(crate) max_window_bytes: usize,
    pub(crate) backend: CursorBackend,
    pub(crate) whole_fetched: HashMap<usize, ColumnChunkSlice>,
    pub(crate) sparse_payload_fetched: HashMap<usize, ColumnChunkSlice>,
    pub(crate) indexed_page_fetched: HashMap<(usize, u64), ColumnChunkSlice>,
    pub(crate) phase: CursorPhase,
    release: TicketReleaseOnDrop,
}

impl ParquetMorselCursor {
    pub(crate) fn rg_meta(&self) -> &RowGroupMetaData {
        self.meta.row_group(self.morsel.row_group_idx)
    }

    pub(crate) fn finish_done(&mut self) -> ScanDriverStep<ParquetAsyncResult> {
        self.release.release_now();
        self.phase = CursorPhase::Done;
        ScanDriverStep::Done
    }

    fn begin_after_prefetch(&mut self) {
        if self.use_native {
            match init_filter_phase(&self.morsel, self.pages.as_deref(), self.proj_indices.len()) {
                Some(fp) => self.phase = CursorPhase::FilterStages(fp),
                None => {
                    self.release.release_now();
                    self.phase = CursorPhase::Done;
                }
            }
        } else {
            self.phase = CursorPhase::PrepareFallback { fetched: false };
        }
    }
}

impl ScanFormatDriver for ParquetMorselCursor {
    type AsyncPayload = ParquetAsyncResult;

    fn step(&mut self) -> exn::Result<ScanDriverStep<ParquetAsyncResult>, IoError> {
        let phase = std::mem::replace(&mut self.phase, CursorPhase::Done);
        match phase {
            CursorPhase::Done => Ok(ScanDriverStep::Done),

            CursorPhase::WaitPrefetch => {
                if let CursorBackend::Object { ctx, .. } = &self.backend
                    && let Some(ticket) = &ctx.prefetch_ticket
                {
                    return Ok(ScanDriverStep::WaitPrefetch(Arc::clone(ticket)));
                }
                self.begin_after_prefetch();
                Ok(ScanDriverStep::Continue)
            }

            CursorPhase::FilterStages(fp) => self.step_filter_stages(fp),

            CursorPhase::PrefetchPayload {
                active,
                cached,
                fetched,
            } => self.step_prefetch_payload(active, cached, fetched),

            CursorPhase::GatherSingleWindow {
                active,
                cached,
                built,
            } => self.step_gather_single_window(active, cached, built),

            CursorPhase::EmitNativeWindows(ws) => self.step_emit_native_windows(ws),

            CursorPhase::PrepareFallback { fetched } => {
                if !fetched && let CursorBackend::Object { ctx, .. } = &self.backend {
                    let mut needed: Vec<usize> = Vec::new();
                    for &col_idx in self
                        .proj_indices
                        .iter()
                        .chain(self.stages.iter().map(|s| &s.col_idx))
                    {
                        if !self.has_whole_chunk(col_idx) && !needed.contains(&col_idx) {
                            needed.push(col_idx);
                        }
                    }
                    if !needed.is_empty() {
                        let mut reqs = Vec::with_capacity(needed.len());
                        for col_idx in needed {
                            let (start, len) = self.checked_col_byte_range(col_idx)?;
                            reqs.push(PayloadRequest::Whole {
                                col_idx,
                                start,
                                len,
                            });
                        }
                        let slot = spawn_payload_fetch(&self.io, ctx, &self.morsel.file_key, reqs)?;
                        self.phase = CursorPhase::PrepareFallback { fetched: true };
                        return Ok(ScanDriverStep::AwaitSlot(slot));
                    }
                }
                let fb_state = self.build_fallback_state()?;
                self.phase = CursorPhase::EmitFallback(fb_state);
                Ok(ScanDriverStep::Continue)
            }

            CursorPhase::EmitFallback(fb) => self.step_emit_fallback(fb),
        }
    }

    fn on_prefetch_ready(
        &mut self,
        chunks: Option<Arc<HashMap<usize, ColumnChunkSlice>>>,
    ) -> exn::Result<(), IoError> {
        if let CursorBackend::Object { prefetched, .. } = &mut self.backend {
            *prefetched = chunks;
        }
        self.begin_after_prefetch();
        Ok(())
    }

    fn on_async_ready(&mut self, payload: ParquetAsyncResult) -> exn::Result<(), IoError> {
        match payload {
            ParquetAsyncResult::Offsets { cols, bytes } => {
                self.apply_filter_offsets(cols, bytes);
            }
            ParquetAsyncResult::Dict(dictionary) => {
                self.apply_filter_dict(dictionary)?;
            }
            ParquetAsyncResult::Sparse { bytes, rows } => {
                self.apply_filter_sparse(bytes, rows)?;
            }
            ParquetAsyncResult::Whole(col_idx, chunk) => {
                self.whole_fetched.insert(col_idx, chunk);
            }
            ParquetAsyncResult::Payload(fetched) => {
                for item in fetched {
                    match item {
                        FetchedPayloadCol::Whole(col, chunk) => {
                            self.whole_fetched.insert(col, chunk);
                        }
                        FetchedPayloadCol::Sparse(col, chunk) => {
                            self.sparse_payload_fetched.insert(col, chunk);
                        }
                    }
                }
            }
            ParquetAsyncResult::IndexedPage {
                col_idx,
                page_start,
                chunk,
            } => {
                self.indexed_page_fetched
                    .insert((col_idx, page_start), chunk);
            }
        }
        Ok(())
    }

    fn release(&mut self) {
        self.release.release_now();
    }

    fn decorate_error(&self, err: exn::Exn<IoError>) -> exn::Exn<IoError> {
        if err.code == goose_ir::ErrorCode::DataCorruption && !self.morsel.file_key.is_empty() {
            let redacted = crate::redact_uri(&self.morsel.file_key);
            if !err.message.contains(&redacted) && !err.message.contains(&*self.morsel.file_key) {
                let mut detail = (*err).clone();
                detail.message = format!("{redacted}: {}", detail.message);
                return err.raise(detail);
            }
        }
        err
    }
}
