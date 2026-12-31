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

//! Asynchronous object-store range/chunk fetching, local resident slice loading,
//! and dictionary caching for [`ParquetMorselCursor`].

use std::ops::Range;
use std::sync::Arc;

use goose_ir::DataType;
use goose_vector::Vector;
use parquet::column::reader::ColumnReader;

use crate::IoError;
use crate::decoded_cache::Key;
use crate::io_channel::AsyncIoFutureSlot;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::validate_range_batch;
use crate::object_store::validate_range_len;
use crate::parquet_reader::cursor::CursorBackend;
use crate::parquet_reader::cursor::ParquetMorselCursor;
use crate::parquet_reader::morsel::join_page_bytes;
use crate::parquet_reader::morsel::open_slice_column_reader;
use crate::parquet_reader::morsel::skip_column_records;
use crate::parquet_reader::prefetch::ObjectStoreScanMode;
use crate::parquet_reader::prefetch::PrefetchMorselTicket;
use crate::pread::ColumnChunkSlice;
use crate::table_source::ObjectStoreMorselContext;

/// Dictionaries at or below this compressed size decode directly without hashing or locking the
/// global `decoded_cache` (small low-cardinality dictionaries such as `o_orderpriority`,
/// `c_mktsegment`, or `l_returnflag` decode in sub-microsecond time locally, whereas BLAKE3
/// hashing and mutex contention across scan threads dominate).
const MIN_CACHED_DICT_BYTES: usize = 4096;

pub(crate) struct PayloadDictionary<'a> {
    pub(crate) cursor: &'a ParquetMorselCursor,
    pub(crate) col: usize,
    pub(crate) dt: &'a DataType,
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
        if let Some(hit) = self.cursor.io.decoded.dictionaries().get(key) {
            return Ok(hit);
        }
        let values = decode()?;
        crate::decoded_cache::insert_dictionary_in(&self.cursor.io, key, &values);
        Ok(values)
    }
}

pub(crate) enum PayloadRequest {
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
    pub(crate) fn column(&self) -> usize {
        match self {
            Self::Whole { col_idx, .. } | Self::Sparse { col_idx, .. } => *col_idx,
        }
    }
}

pub(crate) enum FetchedPayloadCol {
    Whole(usize, ColumnChunkSlice),
    Sparse(usize, ColumnChunkSlice),
}

pub(crate) enum ParquetAsyncResult {
    Offsets {
        cols: Vec<usize>,
        bytes: Vec<bytes::Bytes>,
    },
    Dict(ColumnChunkSlice),
    Sparse {
        bytes: Vec<bytes::Bytes>,
        rows: Vec<Range<usize>>,
    },
    Whole(usize, ColumnChunkSlice),
    Payload(Vec<FetchedPayloadCol>),
    IndexedPage {
        col_idx: usize,
        page_start: u64,
        chunk: ColumnChunkSlice,
    },
}

pub(crate) type ParquetAsyncSlot = AsyncIoFutureSlot<exn::Result<ParquetAsyncResult, IoError>>;

impl ParquetMorselCursor {
    pub(crate) fn has_whole_chunk(&self, col_idx: usize) -> bool {
        if self.whole_fetched.contains_key(&col_idx) {
            return true;
        }
        match &self.backend {
            CursorBackend::Local { prefetched, .. } => prefetched
                .as_ref()
                .and_then(|m| m.get(&col_idx))
                .is_some_and(|c| c.indexed_rows().is_none()),
            CursorBackend::Object { prefetched, .. } => prefetched
                .as_ref()
                .and_then(|m| m.get(&col_idx))
                .is_some_and(|c| c.indexed_rows().is_none()),
        }
    }

    pub(crate) fn get_whole_chunk(&self, col_idx: usize) -> Option<ColumnChunkSlice> {
        let pref = match &self.backend {
            CursorBackend::Local { prefetched, .. } => prefetched
                .as_ref()
                .and_then(|m| m.get(&col_idx))
                .filter(|c| c.indexed_rows().is_none()),
            CursorBackend::Object { prefetched, .. } => prefetched
                .as_ref()
                .and_then(|m| m.get(&col_idx))
                .filter(|c| c.indexed_rows().is_none()),
        };
        pref.or_else(|| self.whole_fetched.get(&col_idx)).cloned()
    }

    pub(crate) fn get_prefetched_sparse_chunk(&self, col_idx: usize) -> Option<ColumnChunkSlice> {
        match &self.backend {
            CursorBackend::Local { prefetched, .. } => prefetched
                .as_ref()
                .and_then(|m| m.get(&col_idx))
                .filter(|c| c.indexed_rows().is_some())
                .cloned(),
            CursorBackend::Object { prefetched, .. } => prefetched
                .as_ref()
                .and_then(|m| m.get(&col_idx))
                .filter(|c| c.indexed_rows().is_some())
                .cloned(),
        }
    }

    pub(crate) fn has_prefetched_chunk(&self, col_idx: usize) -> bool {
        self.has_whole_chunk(col_idx) || self.get_prefetched_sparse_chunk(col_idx).is_some()
    }

    pub(crate) fn load_resident_or_local(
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
        if let Some(sparse) = override_sparse
            .or_else(|| self.sparse_payload_fetched.get(&col_idx))
            .cloned()
            .or_else(|| self.get_prefetched_sparse_chunk(col_idx))
        {
            return Ok(sparse);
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

    pub(crate) fn open_column_reader(&self, col_idx: usize) -> exn::Result<ColumnReader, IoError> {
        let rg = self.rg_meta();
        goose_parquet::decoder::fallback::charge_column(rg, col_idx)?;
        if let Some(chunk) = self.get_whole_chunk(col_idx) {
            return open_slice_column_reader(rg, col_idx, chunk);
        }
        match &self.backend {
            CursorBackend::Local { pread, .. } => {
                let (start, len) = self.checked_col_byte_range(col_idx)?;
                // Under a bounded scan window, stream large local column chunks one page at a
                // time via `PreadFile` instead of pinning the full compressed chunk in RAM across
                // every concurrent driver.
                let col_budget =
                    (self.max_window_bytes / self.proj_indices.len().max(1)).max(256 * 1024);
                if self.max_window_bytes < usize::MAX && len > col_budget {
                    return goose_parquet::decoder::fallback::open_chunk_reader_column(
                        rg,
                        col_idx,
                        Arc::new(pread.clone()),
                    );
                }
                open_slice_column_reader(rg, col_idx, pread.read_column_chunk(start, len)?)
            }
            CursorBackend::Object { .. } => Err(exn::Exn::new(IoError::internal(format!(
                "Missing resident object-store chunk for Parquet reader column {col_idx}"
            )))),
        }
    }

    pub(crate) fn open_column_reader_at(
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

    pub(crate) fn checked_col_byte_range(
        &self,
        col_idx: usize,
    ) -> exn::Result<(u64, usize), IoError> {
        let (start, len) = self.rg_meta().column(col_idx).byte_range();
        let len = usize::try_from(len).map_err(|_| {
            IoError::data_corruption("Parquet column chunk exceeds addressable size")
        })?;
        Ok((start, len))
    }
}

async fn run_permitted_object_io<T, F, Fut>(
    io: Arc<crate::IoGlobalContext>,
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
    let request = crate::object_store::IoRequestContext::for_poll().await;
    crate::object_store::query_read(&request.budget, request.deadline, async move {
        match ticket {
            Some(ticket) => {
                ticket
                    .with_io_permit(bytes, read(store, planned_bytes))
                    .await
            }
            None => {
                let store_for_read = Arc::clone(&store);
                io.read(store.as_ref(), bytes, read(store_for_read, None))
                    .await
            }
        }
    })
    .await
}

async fn fetch_object_ranges_async(
    io: Arc<crate::IoGlobalContext>,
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
    let buffers = run_permitted_object_io(
        io,
        store,
        ticket,
        bytes,
        move |st, planned_bytes| async move {
            match planned_bytes {
                Some(planned) if st.supports_local_replay() => {
                    st.get_prefetch_ranges(&key, &ranges, options, planned)
                        .await
                }
                _ => st.get_ranges_coalesced(&key, &ranges, options).await,
            }
        },
    )
    .await?;
    validate_range_batch(&ranges_for_validate, &buffers)?;
    Ok(buffers)
}

struct ObjectChunkFetch {
    io: Arc<crate::IoGlobalContext>,
    store: Arc<dyn crate::ObjectStore>,
    ticket: Option<Arc<PrefetchMorselTicket>>,
    file_len: u64,
    coalesce: CoalesceOptions,
    key: String,
    range: ByteRange,
}

async fn fetch_object_chunk_async(req: ObjectChunkFetch) -> exn::Result<ColumnChunkSlice, IoError> {
    let ObjectChunkFetch {
        io,
        store,
        ticket,
        file_len,
        coalesce,
        key,
        range,
    } = req;
    let bytes = if ticket.is_some() && store.supports_local_replay() {
        fetch_object_ranges_async(io, store, ticket, key, vec![range], coalesce)
            .await?
            .pop()
            .ok_or_else(|| IoError::transport("Missing Parquet column chunk"))?
    } else {
        let bytes = run_permitted_object_io(
            io,
            store,
            ticket,
            range.len as u64,
            move |st, _| async move { st.get_range(&key, range.start, range.len).await },
        )
        .await?;
        validate_range_len(range, bytes.len())?;
        bytes
    };
    Ok(ColumnChunkSlice::from_bytes(bytes, range.start, file_len))
}

pub(crate) fn spawn_object_ranges_fetch(
    io: &Arc<crate::IoGlobalContext>,
    ctx: &ObjectStoreMorselContext,
    key: &str,
    ranges: Vec<ByteRange>,
    options: CoalesceOptions,
    map: impl FnOnce(Vec<bytes::Bytes>) -> ParquetAsyncResult + Send + 'static,
) -> exn::Result<ParquetAsyncSlot, IoError> {
    if ranges
        .iter()
        .any(|range| range.end().is_none_or(|end| end > ctx.file_len))
    {
        return Err(exn::Exn::new(IoError::internal(
            "On-demand column chunk exceeds the object size",
        )));
    }
    let io = Arc::clone(io);
    let store = Arc::clone(&ctx.store);
    let ticket = ctx.prefetch_ticket.clone();
    let key = key.to_owned();
    Ok(AsyncIoFutureSlot::spawn(async move {
        let bytes = fetch_object_ranges_async(io, store, ticket, key, ranges, options).await?;
        Ok(map(bytes))
    }))
}

pub(crate) fn spawn_object_chunk_fetch(
    io: &Arc<crate::IoGlobalContext>,
    ctx: &ObjectStoreMorselContext,
    key: &str,
    start: u64,
    len: usize,
    map: impl FnOnce(ColumnChunkSlice) -> ParquetAsyncResult + Send + 'static,
) -> exn::Result<ParquetAsyncSlot, IoError> {
    let range = ByteRange::new(start, len);
    if range.end().is_none_or(|end| end > ctx.file_len) {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet column chunk {range:?} exceeds file length {}",
            ctx.file_len
        ))));
    }
    let io = Arc::clone(io);
    let store = Arc::clone(&ctx.store);
    let ticket = ctx.prefetch_ticket.clone();
    let file_len = ctx.file_len;
    let coalesce = ctx.opts.coalesce;
    let key = key.to_owned();
    Ok(AsyncIoFutureSlot::spawn(async move {
        let chunk = fetch_object_chunk_async(ObjectChunkFetch {
            io,
            store,
            ticket,
            file_len,
            coalesce,
            key,
            range,
        })
        .await?;
        Ok(map(chunk))
    }))
}

pub(crate) fn spawn_payload_fetch(
    io: &Arc<crate::IoGlobalContext>,
    ctx: &ObjectStoreMorselContext,
    key: &str,
    reqs: Vec<PayloadRequest>,
) -> exn::Result<ParquetAsyncSlot, IoError> {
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
    let io = Arc::clone(io);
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
                let chunk = fetch_object_chunk_async(ObjectChunkFetch {
                    io: Arc::clone(&io),
                    store: Arc::clone(&store),
                    ticket: ticket.clone(),
                    file_len,
                    coalesce,
                    key: key.clone(),
                    range: ByteRange::new(start, len),
                })
                .await?;
                out.push(FetchedPayloadCol::Whole(col_idx, chunk));
            }
            return Ok(ParquetAsyncResult::Payload(out));
        }

        // Range validation guarantees one result per range in request order.
        let mut buffers = fetch_object_ranges_async(io, store, ticket, key, ranges, coalesce)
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
        Ok(ParquetAsyncResult::Payload(out))
    }))
}
