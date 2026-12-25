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

//! Cooperative, batch-at-a-time Parquet morsel state machine ([`MorselBatchCursor`]).
//!
//! Unlike monolithic `read_morsel_streaming` (which decodes an entire RowGroup morsel and blocks
//! executor OS threads on `run_io` during two-phase late materialization), [`ParquetMorselCursor`]
//! advances one `RowVector` batch per [`MorselBatchCursor::poll_next_batch`] step and yields
//! [`MorselPoll::PendingIo`] with a race-free [`goose_vector::IoWakeSignal`] whenever remote
//! column/page bytes are still in flight on `goose-io`.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::ops::ControlFlow;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Schema;
use goose_parquet::pruning::page_index::decode_pages;
use goose_parquet::pruning::page_index::offset_range;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parking_lot::Mutex;
use parquet::column::reader::ColumnReader;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::FileReader;

use super::ParquetAlignment;
use super::PlannedParquetMorsel;
use super::align_parquet_batch;
use super::filter::FilterStage;
use super::filter::collect_early_stages;
use super::filter::defer_sparse_stage;
use super::filter::is_unprojected_advisory_stage;
use super::filter::reorder_stages_with_feedback;
use super::morsel::ColSlot;
use super::morsel::DecodeScratch;
use super::morsel::PayloadColumn;
use super::morsel::build_delete_selectivity;
use super::morsel::can_use_native_morsel;
use super::morsel::decode_column_chunk;
use super::morsel::decode_fallback_payload_column;
use super::morsel::dictionary_first_range;
use super::morsel::flatten_decimal_dictionaries;
use super::morsel::init_delete_active;
use super::morsel::join_page_bytes;
use super::morsel::open_slice_column_reader;
use super::morsel::select_local_prefetch_ranges;
use super::morsel::skip_column_records;
use super::morsel::try_build_native_window_column;
use super::morsel::validate_morsel_projection;
use super::morsel::window_rows_for_budget;
use super::page_index::PageScanPlan;
use crate::error::IoError;
use crate::io_channel::AsyncIoFutureSlot;
use crate::io_channel::PollAsyncSlot;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::validate_range_batch;
use crate::object_store::validate_range_len;
use crate::parquet_decoder::CachedFilterCol;
use crate::parquet_decoder::MorselWindow;
use crate::parquet_decoder::dictionary_may_match;
use crate::parquet_decoder::eval_early_predicates;
use crate::parquet_decoder::filter_column_morsel_with_loader;
use crate::parquet_decoder::gather_payload_column_cached;
use crate::parquet_decoder::supports_native_col;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::prefetch::ObjectStoreScanMode;
use crate::prefetch::PrefetchMorselTicket;
use crate::runtime_filter::RuntimeFilterKind;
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

struct EmptyCursor;

impl MorselBatchCursor for EmptyCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        Ok(MorselPoll::Done)
    }
}

struct VecBatchCursor {
    batches: VecDeque<RowVector>,
    _release: TicketReleaseOnDrop,
}

impl MorselBatchCursor for VecBatchCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        if let Some(batch) = self.batches.pop_front() {
            Ok(MorselPoll::Batch(batch))
        } else {
            self._release.release_now();
            Ok(MorselPoll::Done)
        }
    }
}

struct ZeroColumnCursor {
    morsel: ParquetMorsel,
    proj_schema: Arc<Schema>,
    b_size: usize,
    offset: usize,
}

impl MorselBatchCursor for ZeroColumnCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        while self.offset < self.morsel.num_rows {
            let chunk = (self.morsel.num_rows - self.offset).min(self.b_size);
            let mut batch = RowVector::new_with_rows(Arc::clone(&self.proj_schema), vec![], chunk)
                .map_err(IoError::from_vector)?;
            if let Some(del_set) = &self.morsel.delete_positions {
                let batch_file_start = self.morsel.rg_file_row_offset
                    + (self.morsel.start_row_in_rg + self.offset) as u64;
                if let Some(sel) = build_delete_selectivity(chunk, batch_file_start, del_set) {
                    batch = batch.with_selection(sel);
                }
            }
            self.offset += chunk;
            if batch.active_rows() > 0 {
                return Ok(MorselPoll::Batch(batch));
            }
        }
        Ok(MorselPoll::Done)
    }
}

struct AlignedParquetCursor {
    inner: Box<dyn MorselBatchCursor>,
    alignment: Arc<ParquetAlignment>,
    out_schema: Arc<Schema>,
}

impl MorselBatchCursor for AlignedParquetCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        loop {
            match self.inner.poll_next_batch()? {
                MorselPoll::PendingIo { signal, observed } => {
                    return Ok(MorselPoll::PendingIo { signal, observed });
                }
                MorselPoll::Done => return Ok(MorselPoll::Done),
                MorselPoll::Batch(batch) => {
                    if let Some(aligned) =
                        align_parquet_batch(batch, &self.alignment, &self.out_schema)?
                    {
                        return Ok(MorselPoll::Batch(aligned));
                    }
                }
            }
        }
    }
}

struct ThreadSignalWaker {
    thread: std::thread::Thread,
    woken: std::sync::atomic::AtomicBool,
}

impl goose_vector::IoSignalWaker for ThreadSignalWaker {
    fn wake(&self) {
        self.woken.store(true, std::sync::atomic::Ordering::Release);
        self.thread.unpark();
    }
}

/// Drives any [`MorselBatchCursor`] synchronously to completion (or early stop),
/// parking on the cursor's [`goose_vector::IoWakeSignal`] whenever remote I/O is pending.
pub(crate) fn drive_cursor_blocking(
    mut cursor: Box<dyn MorselBatchCursor>,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    loop {
        match cursor.poll_next_batch()? {
            MorselPoll::Batch(batch) => {
                if !on_batch(batch)? {
                    return Ok(());
                }
            }
            MorselPoll::Done => return Ok(()),
            MorselPoll::PendingIo { signal, observed } => {
                let waker = Arc::new(ThreadSignalWaker {
                    thread: std::thread::current(),
                    woken: std::sync::atomic::AtomicBool::new(false),
                });
                if signal.subscribe(
                    Arc::clone(&waker) as Arc<dyn goose_vector::IoSignalWaker>,
                    observed,
                ) {
                    while !waker.woken.load(std::sync::atomic::Ordering::Acquire) {
                        std::thread::park();
                    }
                }
            }
        }
    }
}

pub(crate) fn open_parquet_or_hive_cursor(
    morsel: &IoMorsel,
    local_prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    local_uring: Option<Arc<Mutex<crate::uring::PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    if let Some(row) = morsel.downcast_custom::<super::aggregates::FooterRow>() {
        return Ok(Some(Box::new(VecBatchCursor {
            batches: VecDeque::from([row.0.clone()]),
            _release: TicketReleaseOnDrop(None),
        })));
    }
    if let Some(planned) = morsel.downcast_custom::<PlannedParquetMorsel>() {
        let inner = open_planned_parquet_cursor(
            planned.inner.clone(),
            planned.pages.clone(),
            planned.arrow_cache.as_deref(),
            local_prefetched,
            local_uring,
            batch_size,
            max_window_bytes,
        )?;
        if let Some(hm) = &planned.alignment {
            let out_schema = Arc::new(
                hm.full_schema
                    .project(&hm.full_projection)
                    .map_err(IoError::from)?,
            );
            return Ok(Some(Box::new(AlignedParquetCursor {
                inner,
                alignment: Arc::clone(hm),
                out_schema,
            })));
        }
        return Ok(Some(inner));
    }
    let Some(pm) = morsel.downcast_custom::<ParquetMorsel>() else {
        return Err(exn::Exn::new(IoError::data_corruption(
            "ParquetTableSource received non-Parquet morsel",
        )));
    };
    Ok(Some(open_planned_parquet_cursor(
        pm.clone(),
        None,
        None,
        local_prefetched,
        local_uring,
        batch_size,
        max_window_bytes,
    )?))
}

pub(super) fn open_planned_parquet_cursor(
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
        return Ok(Box::new(EmptyCursor));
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
        return Ok(Box::new(ZeroColumnCursor {
            morsel,
            proj_schema,
            b_size,
            offset: 0,
        }));
    }

    let (meta, local_state) = if let Some(os_ctx) = morsel.object_store.as_deref() {
        (Arc::clone(&os_ctx.file_metadata), None)
    } else {
        let pread = match &morsel.pread_file {
            Some(p) => p.clone(),
            None => PreadFile::open(Path::new(&*morsel.file_key))?,
        };
        let meta = if let Some(meta) = &morsel.cached_metadata {
            Arc::clone(meta)
        } else if let Some(reader) = &morsel.cached_reader {
            Arc::new(reader.metadata().clone())
        } else {
            super::metadata::read_local_parquet_metadata(&pread, Path::new(&*morsel.file_key))?
        };
        (meta, Some(pread))
    };

    validate_morsel_projection(&morsel, &proj_indices, &meta)?;

    let (morsel, proj_indices, pages) = if crate::parquet_variant::has_nested_parquet_fields(&meta)
    {
        if let Some((native_morsel, native_indices)) =
            crate::parquet_variant::native_scalar_layout(&meta, &morsel, &proj_indices)
        {
            (native_morsel, native_indices, None)
        } else {
            let batches = crate::parquet_variant::read_nested_parquet_morsel(
                &morsel,
                &meta,
                arrow_cache,
                &proj_indices,
                &proj_schema,
                b_size,
            )?;
            return Ok(Box::new(VecBatchCursor {
                batches: batches.into(),
                _release: release,
            }));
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
            CursorPhase::PrepareFallback { pending_io: None }
        };
        return Ok(Box::new(ParquetMorselCursor {
            morsel,
            meta,
            pages,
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
        }));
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
        CursorPhase::PrepareFallback { pending_io: None }
    };

    Ok(Box::new(ParquetMorselCursor {
        morsel,
        meta,
        pages,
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
    }))
}

fn init_filter_phase(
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
        active,
        cached_cols: (0..proj_len).map(|_| None).collect(),
        checked_dict: false,
        stage_sparse_slice: None,
        stage_start: None,
        pending_io: None,
    })
}

enum CursorBackend {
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

enum PendingFilterIo {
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

struct FilterPhaseState {
    stage_idx: usize,
    active: Option<Vec<u32>>,
    cached_cols: Vec<Option<CachedFilterCol>>,
    checked_dict: bool,
    stage_sparse_slice: Option<ColumnChunkSlice>,
    stage_start: Option<fastant::Instant>,
    pending_io: Option<PendingFilterIo>,
}

enum PayloadRequest {
    Whole {
        col_idx: usize,
        start: u64,
        len: usize,
    },
    Sparse {
        col_idx: usize,
        ranges: Vec<ByteRange>,
        rows: Vec<Range<usize>>,
    },
}

impl PayloadRequest {
    fn column(&self) -> usize {
        match self {
            Self::Whole { col_idx, .. } | Self::Sparse { col_idx, .. } => *col_idx,
        }
    }
}

enum FetchedPayloadCol {
    Whole(usize, ColumnChunkSlice),
    Sparse(usize, ColumnChunkSlice),
}

type PendingPayloadIo = AsyncIoFutureSlot<exn::Result<Vec<FetchedPayloadCol>, IoError>>;

enum PendingIndexedWindowIo {
    Page {
        col_idx: usize,
        page_start: u64,
        slot: AsyncIoFutureSlot<exn::Result<ColumnChunkSlice, IoError>>,
    },
    Whole {
        col_idx: usize,
        slot: AsyncIoFutureSlot<exn::Result<ColumnChunkSlice, IoError>>,
    },
}

fn take_window_rows(batch: &RowVector, offset: usize, max_rows: usize, max_bytes: usize) -> usize {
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

struct NativeWindowState {
    active: Option<Vec<u32>>,
    columns: Vec<PayloadColumn>,
    window_vecs: Box<[Option<Vector>]>,
    total: usize,
    width_rows: usize,
    per_page: usize,
    start: usize,
    cursor: usize,
    scratch: DecodeScratch,
    pending_io: Option<PendingIndexedWindowIo>,
    pending_batch: Option<(RowVector, usize)>,
}

struct FallbackState {
    slots: Vec<ColSlot>,
    stage_slot_idxs: Vec<usize>,
    scratch: DecodeScratch,
    b_size: usize,
    read_so_far: usize,
    pending_batch: Option<(RowVector, usize)>,
}

enum CursorPhase {
    WaitPrefetch,
    FilterStages(FilterPhaseState),
    PrefetchPayload {
        active: Option<Vec<u32>>,
        cached: Vec<Option<CachedFilterCol>>,
        pending_io: Option<PendingPayloadIo>,
    },
    GatherSingleWindow {
        active: Option<Vec<u32>>,
        cached: Vec<Option<CachedFilterCol>>,
        built: Vec<Option<Vector>>,
        pending_whole: Option<(
            usize,
            AsyncIoFutureSlot<exn::Result<ColumnChunkSlice, IoError>>,
        )>,
    },
    EmitSliceWindow {
        batch: RowVector,
        offset: usize,
    },
    EmitNativeWindows(NativeWindowState),
    PrepareFallback {
        pending_io: Option<PendingPayloadIo>,
    },
    EmitFallback(FallbackState),
    Done,
}

struct ParquetMorselCursor {
    morsel: ParquetMorsel,
    meta: Arc<ParquetMetaData>,
    pages: Option<Arc<PageScanPlan>>,
    proj_indices: Vec<usize>,
    proj_schema: Arc<Schema>,
    stages: Vec<FilterStage>,
    use_native: bool,
    b_size: usize,
    max_window_bytes: usize,
    backend: CursorBackend,
    whole_fetched: HashMap<usize, ColumnChunkSlice>,
    sparse_payload_fetched: HashMap<usize, ColumnChunkSlice>,
    indexed_page_fetched: HashMap<(usize, u64), ColumnChunkSlice>,
    phase: CursorPhase,
    release: TicketReleaseOnDrop,
}

/// Dictionaries at or below this compressed size decode directly without hashing or locking the
/// global `decoded_cache` (small low-cardinality dictionaries such as `o_orderpriority`,
/// `c_mktsegment`, or `l_returnflag` decode in sub-microsecond time locally, whereas BLAKE3
/// hashing and mutex contention across scan threads dominate).
const MIN_CACHED_DICT_BYTES: usize = 4096;

struct PayloadDictionary<'a> {
    cursor: &'a ParquetMorselCursor,
    col: usize,
    dt: &'a DataType,
}

impl crate::parquet_decoder::DictionaryCache for PayloadDictionary<'_> {
    fn get_or_decode(
        &self,
        page: &crate::parquet_decoder::PendingDict<'_>,
        decode: &mut dyn FnMut() -> exn::Result<Vector, IoError>,
    ) -> exn::Result<Vector, IoError> {
        if page.compressed.len() <= MIN_CACHED_DICT_BYTES {
            return decode();
        }
        use crate::decoded_cache::Cache;
        use crate::decoded_cache::Key;
        let m = &self.cursor.morsel;
        let len = match &self.cursor.backend {
            CursorBackend::Local { pread, .. } => parquet::file::reader::Length::len(pread),
            CursorBackend::Object { ctx, .. } => ctx.file_len,
        };
        let column = self.cursor.rg_meta().column(self.col);
        let key = Key::new(
            &m.file_key,
            len,
            page.compressed,
            (
                "parquet",
                m.row_group_idx,
                self.col,
                self.dt,
                std::mem::discriminant(&column.compression()),
                page.num_values,
                page.uncompressed_size,
            ),
        );
        if let Some(hit) = Cache::<Vector>::current().get(key) {
            return Ok(hit);
        }
        let values = decode()?;
        crate::decoded_cache::insert_dictionary(key, &values);
        Ok(values)
    }
}

impl ParquetMorselCursor {
    fn rg_meta(&self) -> &RowGroupMetaData {
        self.meta.row_group(self.morsel.row_group_idx)
    }

    fn has_whole_chunk(&self, col_idx: usize) -> bool {
        if self.whole_fetched.contains_key(&col_idx) {
            return true;
        }
        match &self.backend {
            CursorBackend::Local { prefetched, .. } => prefetched
                .as_ref()
                .is_some_and(|m| m.contains_key(&col_idx)),
            CursorBackend::Object { prefetched, .. } => prefetched
                .as_ref()
                .is_some_and(|m| m.contains_key(&col_idx)),
        }
    }

    fn get_whole_chunk(&self, col_idx: usize) -> Option<ColumnChunkSlice> {
        let pref = match &self.backend {
            CursorBackend::Local { prefetched, .. } => {
                prefetched.as_ref().and_then(|m| m.get(&col_idx))
            }
            CursorBackend::Object { prefetched, .. } => {
                prefetched.as_ref().and_then(|m| m.get(&col_idx))
            }
        };
        pref.or_else(|| self.whole_fetched.get(&col_idx)).cloned()
    }

    fn load_resident_or_local(
        &self,
        col_idx: usize,
        active: Option<&[u32]>,
        start: u64,
        len: usize,
        override_sparse: Option<&ColumnChunkSlice>,
    ) -> exn::Result<ColumnChunkSlice, IoError> {
        if let Some(chunk) = self.get_whole_chunk(col_idx) {
            return Ok(chunk);
        }
        if let Some(sparse) = override_sparse.or_else(|| self.sparse_payload_fetched.get(&col_idx))
        {
            return Ok(sparse.clone());
        }
        match &self.backend {
            CursorBackend::Local { pread, .. } => {
                let col_meta = self.rg_meta().column(col_idx);
                if let Some(plan) = self.pages.as_deref() {
                    let bounds = self.morsel.start_row_in_rg
                        ..self.morsel.start_row_in_rg + self.morsel.num_rows;
                    if let Some(slice) = plan.read_column(
                        col_idx,
                        col_meta,
                        bounds,
                        active,
                        parquet::file::reader::Length::len(pread),
                        |ranges| {
                            if let Some(first) = ranges.first().filter(|_| {
                                ranges.windows(2).all(|p| p[0].end() == Some(p[1].start))
                            }) {
                                let end = ranges.last().unwrap().checked_end()?;
                                let bytes = usize::try_from(end - first.start).map_err(|_| {
                                    IoError::overflow("Parquet page span exceeds address space")
                                })?;
                                pread.read_bytes_at(first.start, bytes)
                            } else {
                                join_page_bytes(
                                    ranges
                                        .iter()
                                        .map(|r| pread.read_bytes_at(r.start, r.len))
                                        .collect::<exn::Result<Vec<_>, IoError>>()?,
                                )
                            }
                        },
                    )? {
                        return Ok(slice);
                    }
                }
                pread.read_column_chunk(start, len)
            }
            CursorBackend::Object { .. } => Err(exn::Exn::new(IoError::internal(format!(
                "Missing resident object-store slice for Parquet column {col_idx}"
            )))),
        }
    }

    fn open_column_reader(&self, col_idx: usize) -> exn::Result<ColumnReader, IoError> {
        let rg = self.rg_meta();
        goose_parquet::decoder::fallback::charge_column(rg, col_idx)?;
        if let Some(chunk) = self.get_whole_chunk(col_idx) {
            return open_slice_column_reader(rg, col_idx, chunk);
        }
        match &self.backend {
            CursorBackend::Local { pread, .. } => {
                let (start, len) = self.checked_col_byte_range(col_idx)?;
                open_slice_column_reader(rg, col_idx, pread.read_column_chunk(start, len)?)
            }
            CursorBackend::Object { .. } => Err(exn::Exn::new(IoError::internal(format!(
                "Missing resident object-store chunk for Parquet reader column {col_idx}"
            )))),
        }
    }

    fn open_column_reader_at(
        &self,
        col_idx: usize,
        row: usize,
    ) -> exn::Result<ColumnReader, IoError> {
        let mut reader = self.open_column_reader(col_idx)?;
        if row > 0 {
            skip_column_records(&mut reader, row)?;
        }
        Ok(reader)
    }

    fn is_indexed_payload_col(&self, col_idx: usize, dt: &DataType) -> bool {
        let rg = self.rg_meta();
        self.pages
            .as_ref()
            .is_some_and(|p| p.columns.contains_key(&col_idx))
            && super::is_direct_fixed_storage(rg.column(col_idx).column_descr(), dt)
            && rg.column(col_idx).dictionary_page_offset().is_none()
            && supports_native_col(rg, col_idx, dt)
    }

    fn build_native_window_state(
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
            } else if let Some(chunk) = self.sparse_payload_fetched.get(&col) {
                // Reuse the dictionary and selected page runs across output windows.
                PayloadColumn::Native {
                    chunk: chunk.clone(),
                    rows: 1,
                    block: None,
                }
            } else if self.is_indexed_payload_col(col, dt) {
                PayloadColumn::Indexed(None)
            } else if let Some(column) = try_build_native_window_column(
                rg,
                self.pages.is_some(),
                self.morsel.num_rows,
                col,
                dt,
                active.as_deref(),
                col_budget,
                scratch_budget,
                self.b_size,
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
                slot: spawn_object_chunk_fetch(ctx, &self.morsel.file_key, start, len)?,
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
                    slot: spawn_object_chunk_fetch(ctx, &self.morsel.file_key, start, len)?,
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
                    slot: spawn_object_chunk_fetch(ctx, &self.morsel.file_key, start, len)?,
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

    fn checked_col_byte_range(&self, col_idx: usize) -> exn::Result<(u64, usize), IoError> {
        let (start, len) = self.rg_meta().column(col_idx).byte_range();
        let len = usize::try_from(len).map_err(|_| {
            IoError::data_corruption("Parquet column chunk exceeds addressable size")
        })?;
        Ok((start, len))
    }

    fn build_fallback_state(&self) -> exn::Result<FallbackState, IoError> {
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

    fn finish_done(&mut self) -> MorselPoll {
        self.release.release_now();
        self.phase = CursorPhase::Done;
        MorselPoll::Done
    }

    fn poll_next_batch_inner(&mut self) -> exn::Result<MorselPoll, IoError> {
        loop {
            let phase = std::mem::replace(&mut self.phase, CursorPhase::Done);
            match phase {
                CursorPhase::Done => return Ok(MorselPoll::Done),

                CursorPhase::WaitPrefetch => {
                    let poll = match &self.backend {
                        CursorBackend::Object { ctx, .. } => match &ctx.prefetch_ticket {
                            Some(ticket) => ticket.poll_chunks()?,
                            None => PollAsyncSlot::Ready(None),
                        },
                        CursorBackend::Local { .. } => PollAsyncSlot::Ready(None),
                    };
                    match poll {
                        PollAsyncSlot::Pending { signal, observed } => {
                            self.phase = CursorPhase::WaitPrefetch;
                            return Ok(MorselPoll::PendingIo { signal, observed });
                        }
                        PollAsyncSlot::Ready(chunks_opt) => {
                            if let CursorBackend::Object { prefetched, .. } = &mut self.backend {
                                *prefetched = chunks_opt;
                            }
                            if self.use_native {
                                match init_filter_phase(
                                    &self.morsel,
                                    self.pages.as_deref(),
                                    self.proj_indices.len(),
                                ) {
                                    Some(fp) => self.phase = CursorPhase::FilterStages(fp),
                                    None => return Ok(self.finish_done()),
                                }
                            } else {
                                self.phase = CursorPhase::PrepareFallback { pending_io: None };
                            }
                        }
                    }
                }

                CursorPhase::FilterStages(mut fp) => {
                    if let Some(pending) = fp.pending_io.take() {
                        match pending {
                            PendingFilterIo::Offsets { cols, slot } => match slot.poll() {
                                PollAsyncSlot::Pending { signal, observed } => {
                                    fp.pending_io = Some(PendingFilterIo::Offsets { cols, slot });
                                    self.phase = CursorPhase::FilterStages(fp);
                                    return Ok(MorselPoll::PendingIo { signal, observed });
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
                                }
                            },
                            PendingFilterIo::Dict(slot) => match slot.poll() {
                                PollAsyncSlot::Pending { signal, observed } => {
                                    fp.pending_io = Some(PendingFilterIo::Dict(slot));
                                    self.phase = CursorPhase::FilterStages(fp);
                                    return Ok(MorselPoll::PendingIo { signal, observed });
                                }
                                PollAsyncSlot::Ready(res) => {
                                    let dictionary = res?;
                                    let stage = &self.stages[fp.stage_idx];
                                    let idx = stage.col_idx;
                                    let dt = &self.morsel.full_schema.field(idx).data_type;
                                    let column =
                                        self.meta.row_group(self.morsel.row_group_idx).column(idx);
                                    let matched = dictionary_may_match(
                                        column,
                                        dt,
                                        &stage.preds,
                                        dictionary.data(),
                                    )?;
                                    if let Some(f) = self.morsel.filter_feedback.as_deref() {
                                        f.record_dict_probe(idx, !matched);
                                    }
                                    if !matched {
                                        if let (Some(f), Some(t0)) =
                                            (self.morsel.filter_feedback.as_deref(), fp.stage_start)
                                        {
                                            let rows_in = fp
                                                .active
                                                .as_ref()
                                                .map_or(self.morsel.num_rows, Vec::len)
                                                as u64;
                                            f.record(
                                                idx,
                                                rows_in,
                                                0,
                                                t0.elapsed().as_nanos() as u64,
                                                is_unprojected_advisory_stage(stage),
                                            );
                                        }
                                        return Ok(self.finish_done());
                                    }
                                    fp.checked_dict = true;
                                }
                            },
                            PendingFilterIo::Sparse { slot, rows } => match slot.poll() {
                                PollAsyncSlot::Pending { signal, observed } => {
                                    fp.pending_io = Some(PendingFilterIo::Sparse { slot, rows });
                                    self.phase = CursorPhase::FilterStages(fp);
                                    return Ok(MorselPoll::PendingIo { signal, observed });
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
                                        ColumnChunkSlice::from_bytes(data, 0, file_len)
                                            .with_indexed_rows(rows),
                                    );
                                }
                            },
                            PendingFilterIo::Whole { col_idx, slot } => match slot.poll() {
                                PollAsyncSlot::Pending { signal, observed } => {
                                    fp.pending_io = Some(PendingFilterIo::Whole { col_idx, slot });
                                    self.phase = CursorPhase::FilterStages(fp);
                                    return Ok(MorselPoll::PendingIo { signal, observed });
                                }
                                PollAsyncSlot::Ready(res) => {
                                    self.whole_fetched.insert(col_idx, res?);
                                }
                            },
                        }
                    }

                    if fp.stage_idx >= self.stages.len() {
                        let rows = fp.active.as_ref().map_or(self.morsel.num_rows, Vec::len);
                        if rows == 0 {
                            return Ok(self.finish_done());
                        }
                        // Unordered predicate pages can all overlap the literal, yet
                        // exact filtering may leave only a handful of payload pages.
                        if self.pages.is_none()
                            && rows.saturating_mul(crate::prefetch::SPARSE_ROW_FACTOR)
                                < self.morsel.num_rows
                            && let CursorBackend::Object { ctx, .. } = &self.backend
                            && ctx.opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
                        {
                            let mut cols = Vec::new();
                            let mut ranges = Vec::new();
                            for (pos, &col) in self.proj_indices.iter().enumerate() {
                                if fp.cached_cols[pos].is_none()
                                    && !self.has_whole_chunk(col)
                                    && !cols.contains(&col)
                                    && supports_native_col(
                                        self.rg_meta(),
                                        col,
                                        &self.proj_schema.field(pos).data_type,
                                    )
                                    && let Some(range) =
                                        offset_range(self.rg_meta().column(col), ctx.file_len)
                                {
                                    cols.push(col);
                                    ranges.push(range);
                                }
                            }
                            if !ranges.is_empty() {
                                let slot = spawn_object_ranges_fetch(
                                    ctx,
                                    &self.morsel.file_key,
                                    ranges,
                                    ctx.opts.coalesce,
                                )?;
                                fp.pending_io = Some(PendingFilterIo::Offsets { cols, slot });
                                self.phase = CursorPhase::FilterStages(fp);
                                continue;
                            }
                        }
                        self.phase = CursorPhase::PrefetchPayload {
                            active: fp.active,
                            cached: fp.cached_cols,
                            pending_io: None,
                        };
                        continue;
                    }

                    let stage = &self.stages[fp.stage_idx];
                    let fb = self.morsel.filter_feedback.as_deref();
                    let can_disable_advisory = is_unprojected_advisory_stage(stage);
                    if fp.stage_start.is_none() {
                        if (can_disable_advisory
                            && fb.is_some_and(|f| f.should_skip_advisory(stage.col_idx)))
                            || defer_sparse_stage(stage, fp.active.as_deref())
                        {
                            fp.stage_idx += 1;
                            self.phase = CursorPhase::FilterStages(fp);
                            continue;
                        }
                        if fb.is_some() {
                            fp.stage_start = Some(fastant::Instant::now());
                        }
                    }

                    let idx = stage.col_idx;
                    let dt = self.morsel.full_schema.field(idx).data_type.clone();
                    if let CursorBackend::Object { ctx, .. } = &self.backend
                        && !self.has_whole_chunk(idx)
                        && fp.stage_sparse_slice.is_none()
                    {
                        let rg = self.meta.row_group(self.morsel.row_group_idx);
                        let column = rg.column(idx);
                        if !fp.checked_dict {
                            if !fb.is_some_and(|f| f.should_skip_dict_first(idx))
                                && let Some(range) = dictionary_first_range(
                                    column,
                                    &dt,
                                    ctx.file_len,
                                    ctx.opts.coalesce,
                                )
                            {
                                let slot = spawn_object_chunk_fetch(
                                    ctx,
                                    &self.morsel.file_key,
                                    range.start,
                                    range.len,
                                )?;
                                fp.pending_io = Some(PendingFilterIo::Dict(slot));
                                self.phase = CursorPhase::FilterStages(fp);
                                continue;
                            }
                            fp.checked_dict = true;
                        }
                        let bounds = self.morsel.start_row_in_rg
                            ..self.morsel.start_row_in_rg + self.morsel.num_rows;
                        if let Some((ranges, rows)) = self.pages.as_ref().and_then(|p| {
                            p.plan_sparse_column(
                                idx,
                                column,
                                bounds,
                                fp.active.as_deref(),
                                ctx.file_len,
                            )
                        }) {
                            let sparse_opts = CoalesceOptions {
                                max_gap_bytes: 0,
                                ..ctx.opts.coalesce
                            };
                            let slot = spawn_object_ranges_fetch(
                                ctx,
                                &self.morsel.file_key,
                                ranges,
                                sparse_opts,
                            )?;
                            fp.pending_io = Some(PendingFilterIo::Sparse { slot, rows });
                            self.phase = CursorPhase::FilterStages(fp);
                            continue;
                        }
                        let (start, len) = self.checked_col_byte_range(idx)?;
                        let slot =
                            spawn_object_chunk_fetch(ctx, &self.morsel.file_key, start, len)?;
                        fp.pending_io = Some(PendingFilterIo::Whole { col_idx: idx, slot });
                        self.phase = CursorPhase::FilterStages(fp);
                        continue;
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
                        |start, len| {
                            self.load_resident_or_local(idx, active_ref, start, len, sparse_ref)
                        },
                    )?;
                    let Some((new_active, cached_opt)) = outcome else {
                        self.phase = CursorPhase::PrepareFallback { pending_io: None };
                        continue;
                    };
                    if let (Some(f), Some(t0)) =
                        (self.morsel.filter_feedback.as_deref(), fp.stage_start)
                    {
                        f.record(
                            idx,
                            rows_in,
                            new_active.len() as u64,
                            t0.elapsed().as_nanos() as u64,
                            can_disable_advisory,
                        );
                    }
                    if new_active.is_empty() {
                        return Ok(self.finish_done());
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
                }

                CursorPhase::PrefetchPayload {
                    active,
                    cached,
                    mut pending_io,
                } => {
                    if let Some(slot) = pending_io.take() {
                        match slot.poll() {
                            PollAsyncSlot::Pending { signal, observed } => {
                                self.phase = CursorPhase::PrefetchPayload {
                                    active,
                                    cached,
                                    pending_io: Some(slot),
                                };
                                return Ok(MorselPoll::PendingIo { signal, observed });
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
                                    let first_offset =
                                        reqs.iter().map(|r| r.start).min().unwrap_or(0);
                                    let mut ring = ring_arc.lock();
                                    if ring.should_use_uring(pread, first_offset) {
                                        let budget = if self.max_window_bytes == usize::MAX {
                                            0
                                        } else {
                                            self.max_window_bytes
                                        };
                                        let fetched =
                                            ring.read_ranges_blocking(pread, reqs, budget, false)?;
                                        self.whole_fetched.extend(fetched);
                                    }
                                }
                            }
                            CursorBackend::Local { .. } => {}
                            CursorBackend::Object { ctx, .. } => {
                                let bounds = self.morsel.start_row_in_rg
                                    ..self.morsel.start_row_in_rg + self.morsel.num_rows;
                                let mut reqs: Vec<PayloadRequest> = Vec::new();
                                for (pos, &col_idx) in self.proj_indices.iter().enumerate() {
                                    if cached[pos].is_some()
                                        || self.has_whole_chunk(col_idx)
                                        || reqs.iter().any(|r| r.column() == col_idx)
                                    {
                                        continue;
                                    }
                                    let dt = &self.proj_schema.field(pos).data_type;
                                    if multi_window && self.is_indexed_payload_col(col_idx, dt) {
                                        continue;
                                    }
                                    if supports_native_col(self.rg_meta(), col_idx, dt)
                                        && let Some((ranges, sparse_rows)) =
                                            self.pages.as_ref().and_then(|p| {
                                                p.plan_sparse_column(
                                                    col_idx,
                                                    self.rg_meta().column(col_idx),
                                                    bounds.clone(),
                                                    active.as_deref(),
                                                    ctx.file_len,
                                                )
                                            })
                                    {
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
                                    let slot =
                                        spawn_payload_fetch(ctx, &self.morsel.file_key, reqs)?;
                                    self.phase = CursorPhase::PrefetchPayload {
                                        active,
                                        cached,
                                        pending_io: Some(slot),
                                    };
                                    continue;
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
                }

                CursorPhase::GatherSingleWindow {
                    active,
                    mut cached,
                    mut built,
                    mut pending_whole,
                } => {
                    if let Some((col_idx, slot)) = pending_whole.take() {
                        match slot.poll() {
                            PollAsyncSlot::Pending { signal, observed } => {
                                self.phase = CursorPhase::GatherSingleWindow {
                                    active,
                                    cached,
                                    built,
                                    pending_whole: Some((col_idx, slot)),
                                };
                                return Ok(MorselPoll::PendingIo { signal, observed });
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
                                    IoError::internal(
                                        "Internal error: cached filter col without active rows",
                                    )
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
                            |start, len| {
                                self.load_resident_or_local(idx, active_ref, start, len, None)
                            },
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
                        let slot =
                            spawn_object_chunk_fetch(ctx, &self.morsel.file_key, start, len)?;
                        self.phase = CursorPhase::GatherSingleWindow {
                            active,
                            cached,
                            built,
                            pending_whole: Some((missing_idx, slot)),
                        };
                        continue;
                    }

                    let vectors: Vec<Vector> = built
                        .into_iter()
                        .map(|v| v.expect("built column"))
                        .collect();
                    let batch = RowVector::new_with_rows(self.proj_schema.clone(), vectors, rows)
                        .map_err(IoError::from_vector)?;
                    self.phase = CursorPhase::EmitSliceWindow { batch, offset: 0 };
                }

                CursorPhase::EmitSliceWindow { batch, mut offset } => {
                    while offset < batch.num_rows {
                        let chunk =
                            take_window_rows(&batch, offset, self.b_size, self.max_window_bytes);
                        if offset == 0 && chunk == batch.num_rows {
                            let mut out = batch;
                            flatten_decimal_dictionaries(&mut out)?;
                            self.release.release_now();
                            self.phase = CursorPhase::Done;
                            return if out.active_rows() > 0 {
                                Ok(MorselPoll::Batch(out))
                            } else {
                                Ok(MorselPoll::Done)
                            };
                        }
                        let mut slice = batch.slice(offset, chunk);
                        offset += chunk;
                        if slice.active_rows() > 0 {
                            flatten_decimal_dictionaries(&mut slice)?;
                            if offset >= batch.num_rows {
                                self.release.release_now();
                                self.phase = CursorPhase::Done;
                            } else {
                                self.phase = CursorPhase::EmitSliceWindow { batch, offset };
                            }
                            return Ok(MorselPoll::Batch(slice));
                        }
                    }
                    return Ok(self.finish_done());
                }

                CursorPhase::EmitNativeWindows(mut ws) => {
                    if let Some((batch, offset)) = ws.pending_batch.take() {
                        let n =
                            take_window_rows(&batch, offset, ws.width_rows, self.max_window_bytes);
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
                        return Ok(MorselPoll::Batch(slice));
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
                                    return Ok(MorselPoll::PendingIo { signal, observed });
                                }
                                PollAsyncSlot::Ready(res) => {
                                    self.indexed_page_fetched
                                        .insert((col_idx, page_start), res?);
                                }
                            },
                            PendingIndexedWindowIo::Whole { col_idx, slot } => match slot.poll() {
                                PollAsyncSlot::Pending { signal, observed } => {
                                    ws.pending_io =
                                        Some(PendingIndexedWindowIo::Whole { col_idx, slot });
                                    self.phase = CursorPhase::EmitNativeWindows(ws);
                                    return Ok(MorselPoll::PendingIo { signal, observed });
                                }
                                PollAsyncSlot::Ready(res) => {
                                    self.whole_fetched.insert(col_idx, res?);
                                }
                            },
                        }
                    }

                    if ws.start >= ws.total {
                        return Ok(self.finish_done());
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
                        continue;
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
                                    None => {
                                        (self.morsel.start_row_in_rg + start, stop - start, None)
                                    }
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
                            *col =
                                PayloadColumn::Sequential(Box::new(self.open_column_reader_at(
                                    col_idx,
                                    self.morsel.start_row_in_rg + cursor_row,
                                )?));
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
                            *col =
                                PayloadColumn::Sequential(Box::new(self.open_column_reader_at(
                                    col_idx,
                                    self.morsel.start_row_in_rg + cursor_row,
                                )?));
                        }
                        let vec = match col {
                            PayloadColumn::Native { .. } | PayloadColumn::Indexed(_) => {
                                unreachable!()
                            }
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
                                        let n = rows[at..end].partition_point(|&r| {
                                            (r as usize) - first < width_rows
                                        });
                                        let raw = rows[at + n - 1] as usize + 1 - first;
                                        let decoded = decode_column_chunk(
                                            reader,
                                            descr,
                                            &dt,
                                            raw,
                                            &mut ws.scratch,
                                        )?;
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
                                    decode_column_chunk(
                                        reader,
                                        descr,
                                        &dt,
                                        end - start,
                                        &mut ws.scratch,
                                    )?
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
                            spawn_object_chunk_fetch(ctx, &self.morsel.file_key, c_start, c_len)?;
                        ws.pending_io = Some(PendingIndexedWindowIo::Whole {
                            col_idx: missing_col,
                            slot,
                        });
                        self.phase = CursorPhase::EmitNativeWindows(ws);
                        continue;
                    }

                    let vecs = ws
                        .window_vecs
                        .iter_mut()
                        .map(|slot| slot.take().expect("all window columns populated"))
                        .collect();
                    self.indexed_page_fetched.clear();
                    ws.cursor = active_ref.map_or(end, |r| r[end - 1] as usize + 1);
                    let mut batch =
                        RowVector::new_with_rows(self.proj_schema.clone(), vecs, end - start)
                            .map_err(IoError::from_vector)?;
                    flatten_decimal_dictionaries(&mut batch)?;
                    ws.width_rows = ws.width_rows.min(
                        (self.max_window_bytes
                            / batch.decoded_bytes().div_ceil(end - start).max(1))
                        .max(1),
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
                            return Ok(MorselPoll::Batch(slice));
                        }
                    }
                    if ws.start >= ws.total {
                        self.release.release_now();
                        self.phase = CursorPhase::Done;
                    } else {
                        self.phase = CursorPhase::EmitNativeWindows(ws);
                    }
                    return Ok(MorselPoll::Batch(batch));
                }

                CursorPhase::PrepareFallback { mut pending_io } => {
                    if let Some(slot) = pending_io.take() {
                        match slot.poll() {
                            PollAsyncSlot::Pending { signal, observed } => {
                                self.phase = CursorPhase::PrepareFallback {
                                    pending_io: Some(slot),
                                };
                                return Ok(MorselPoll::PendingIo { signal, observed });
                            }
                            PollAsyncSlot::Ready(res) => {
                                for fetched in res? {
                                    if let FetchedPayloadCol::Whole(col, chunk) = fetched {
                                        self.whole_fetched.insert(col, chunk);
                                    }
                                }
                            }
                        }
                    } else if let CursorBackend::Object { ctx, .. } = &self.backend {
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
                            let slot = spawn_payload_fetch(ctx, &self.morsel.file_key, reqs)?;
                            self.phase = CursorPhase::PrepareFallback {
                                pending_io: Some(slot),
                            };
                            continue;
                        }
                    }

                    let fb_state = self.build_fallback_state()?;
                    self.phase = CursorPhase::EmitFallback(fb_state);
                }

                CursorPhase::EmitFallback(mut fb) => {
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
                                build_delete_selectivity(chunk, batch_file_start, del_set)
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

                        for (stage, &slot_idx) in self.stages.iter().zip(fb.stage_slot_idxs.iter())
                        {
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

                        let mut batch =
                            RowVector::new_with_rows(Arc::clone(&self.proj_schema), cols, chunk)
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
                                (self.max_window_bytes
                                    / batch.decoded_bytes().div_ceil(active_rows).max(1))
                                .max(1),
                            );
                            if self.max_window_bytes < usize::MAX
                                && active_rows > 1
                                && batch.decoded_bytes() > self.max_window_bytes
                            {
                                if batch.selection.is_some() {
                                    batch = batch.compact();
                                }
                                let n =
                                    take_window_rows(&batch, 0, fb.b_size, self.max_window_bytes);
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
                    return Ok(self.finish_done());
                }
            }
        }
    }
}

impl MorselBatchCursor for ParquetMorselCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        self.poll_next_batch_inner().map_err(|err| {
            if err.code == goose_ir::ErrorCode::DataCorruption && !self.morsel.file_key.is_empty() {
                let redacted = crate::redact_uri(&self.morsel.file_key);
                if !err.message.contains(&redacted) && !err.message.contains(&*self.morsel.file_key)
                {
                    let mut detail = (*err).clone();
                    detail.message = format!("{redacted}: {}", detail.message);
                    return err.raise(detail);
                }
            }
            err
        })
    }
}

async fn run_permitted_object_io<T, F, Fut>(
    store: Arc<dyn crate::ObjectStore>,
    ticket: Option<Arc<PrefetchMorselTicket>>,
    bytes: u64,
    read: F,
) -> exn::Result<T, IoError>
where
    T: Send + 'static,
    F: FnOnce(Arc<dyn crate::ObjectStore>, Option<u64>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = exn::Result<T, IoError>> + Send + 'static,
{
    let planned_bytes = ticket.as_ref().map(|t| t.planned_bytes());
    let scan_budget = crate::object_store::query_scan();
    let deadline = crate::object_store::io_deadline();
    crate::object_store::query_read(&scan_budget, deadline, async move {
        match ticket {
            Some(ticket) => {
                ticket
                    .with_io_permit(bytes, read(store, planned_bytes))
                    .await
            }
            None => {
                let io = crate::IoGlobalContext::current();
                let store_for_read = Arc::clone(&store);
                io.read(store.as_ref(), bytes, read(store_for_read, None))
                    .await
            }
        }
    })
    .await
}

async fn fetch_object_ranges_async(
    store: Arc<dyn crate::ObjectStore>,
    ticket: Option<Arc<PrefetchMorselTicket>>,
    key: String,
    ranges: Vec<ByteRange>,
    options: CoalesceOptions,
) -> exn::Result<Vec<bytes::Bytes>, IoError> {
    let bytes = ranges
        .iter()
        .fold(0u64, |sum, r| sum.saturating_add(r.len as u64));
    let ranges_for_validate = ranges.clone();
    let buffers =
        run_permitted_object_io(store, ticket, bytes, move |st, planned_bytes| async move {
            match planned_bytes {
                Some(planned) if st.supports_local_replay() => {
                    st.get_prefetch_ranges(&key, &ranges, options, planned)
                        .await
                }
                _ => st.get_ranges_coalesced(&key, &ranges, options).await,
            }
        })
        .await?;
    validate_range_batch(&ranges_for_validate, &buffers)?;
    Ok(buffers)
}

async fn fetch_object_chunk_async(
    store: Arc<dyn crate::ObjectStore>,
    ticket: Option<Arc<PrefetchMorselTicket>>,
    file_len: u64,
    coalesce: CoalesceOptions,
    key: String,
    start: u64,
    len: usize,
) -> exn::Result<ColumnChunkSlice, IoError> {
    let range = ByteRange::new(start, len);
    let bytes = if ticket.is_some() && store.supports_local_replay() {
        fetch_object_ranges_async(store, ticket, key, vec![range], coalesce)
            .await?
            .pop()
            .ok_or_else(|| IoError::transport("Missing Parquet column chunk"))?
    } else {
        let bytes = run_permitted_object_io(store, ticket, len as u64, move |st, _| async move {
            st.get_range(&key, start, len).await
        })
        .await?;
        validate_range_len(range, bytes.len())?;
        bytes
    };
    Ok(ColumnChunkSlice::from_bytes(bytes, start, file_len))
}

fn spawn_object_ranges_fetch(
    ctx: &ObjectStoreMorselContext,
    key: &str,
    ranges: Vec<ByteRange>,
    options: CoalesceOptions,
) -> exn::Result<AsyncIoFutureSlot<exn::Result<Vec<bytes::Bytes>, IoError>>, IoError> {
    if ranges
        .iter()
        .any(|range| range.end().is_none_or(|end| end > ctx.file_len))
    {
        return Err(exn::Exn::new(IoError::internal(
            "On-demand column chunk exceeds the object size",
        )));
    }
    let store = Arc::clone(&ctx.store);
    let ticket = ctx.prefetch_ticket.clone();
    let key = key.to_owned();
    Ok(AsyncIoFutureSlot::spawn(async move {
        fetch_object_ranges_async(store, ticket, key, ranges, options).await
    }))
}

fn spawn_object_chunk_fetch(
    ctx: &ObjectStoreMorselContext,
    key: &str,
    start: u64,
    len: usize,
) -> exn::Result<AsyncIoFutureSlot<exn::Result<ColumnChunkSlice, IoError>>, IoError> {
    let range = ByteRange::new(start, len);
    if range.end().is_none_or(|end| end > ctx.file_len) {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet column chunk {range:?} exceeds file length {}",
            ctx.file_len
        ))));
    }
    let store = Arc::clone(&ctx.store);
    let ticket = ctx.prefetch_ticket.clone();
    let file_len = ctx.file_len;
    let coalesce = ctx.opts.coalesce;
    let key = key.to_owned();
    Ok(AsyncIoFutureSlot::spawn(async move {
        fetch_object_chunk_async(store, ticket, file_len, coalesce, key, start, len).await
    }))
}

fn spawn_payload_fetch(
    ctx: &ObjectStoreMorselContext,
    key: &str,
    reqs: Vec<PayloadRequest>,
) -> exn::Result<PendingPayloadIo, IoError> {
    let mut ranges = Vec::new();
    let mut sparse = false;
    for req in &reqs {
        match req {
            PayloadRequest::Whole { start, len, .. } => ranges.push(ByteRange::new(*start, *len)),
            PayloadRequest::Sparse { ranges: pages, .. } => {
                sparse = true;
                ranges.extend_from_slice(pages);
            }
        }
    }
    if ranges
        .iter()
        .any(|r| r.end().is_none_or(|end| end > ctx.file_len))
    {
        exn::bail!(IoError::data_corruption(
            "Parquet payload exceeds the object size"
        ));
    }
    let store = Arc::clone(&ctx.store);
    let ticket = ctx.prefetch_ticket.clone();
    let file_len = ctx.file_len;
    let mut coalesce = ctx.opts.coalesce;
    let serial = ctx.opts.mode == ObjectStoreScanMode::NaiveSerial && !sparse;
    if sparse {
        coalesce.max_gap_bytes = 0;
    }
    let key = key.to_owned();
    Ok(AsyncIoFutureSlot::spawn(async move {
        let mut out = Vec::with_capacity(reqs.len());
        if serial {
            for req in reqs {
                let PayloadRequest::Whole {
                    col_idx,
                    start,
                    len,
                } = req
                else {
                    unreachable!()
                };
                let chunk = fetch_object_chunk_async(
                    Arc::clone(&store),
                    ticket.clone(),
                    file_len,
                    coalesce,
                    key.clone(),
                    start,
                    len,
                )
                .await?;
                out.push(FetchedPayloadCol::Whole(col_idx, chunk));
            }
            return Ok(out);
        }

        // Range validation guarantees one result per range in request order.
        let mut buffers = fetch_object_ranges_async(store, ticket, key, ranges, coalesce)
            .await?
            .into_iter();
        for req in reqs {
            match req {
                PayloadRequest::Whole { col_idx, start, .. } => {
                    let bytes = buffers.next().expect("validated range batch");
                    out.push(FetchedPayloadCol::Whole(
                        col_idx,
                        ColumnChunkSlice::from_bytes(bytes, start, file_len),
                    ));
                }
                PayloadRequest::Sparse {
                    col_idx,
                    ranges,
                    rows,
                } => {
                    let data = join_page_bytes(buffers.by_ref().take(ranges.len()).collect())?;
                    out.push(FetchedPayloadCol::Sparse(
                        col_idx,
                        ColumnChunkSlice::from_bytes(data, 0, file_len).with_indexed_rows(rows),
                    ));
                }
            }
        }
        Ok(out)
    }))
}
