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

use std::fmt;
use std::future::Future;
use std::io;
use std::io::BufRead;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_vector::QueryDeadline;
use goose_vector::ScanByteBudget;
use parking_lot::Mutex;
use parquet::errors::ParquetError;
use parquet::errors::Result as ParquetResult;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;

use crate::ByteRange;
use crate::CacheHint;
use crate::CoalesceOptions;
use crate::IoError;
use crate::ObjectReadMetadata;
use crate::ObjectStore;
use crate::credentials::StorageCredentials;
use crate::object_store::before_deadline;
use crate::object_store::io_deadline;
use crate::object_store::run_io_for_host;
use crate::object_store::scope_io_for_host;
use crate::object_store::validate_range_batch;
use crate::object_store::verify_pinned_ranges;

/// Range coalescing, stream refill sizing, and the optional full-object read limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadOptions {
    pub coalesce: CoalesceOptions,
    pub stream_buffer_bytes: usize,
    pub max_read_all_bytes: Option<usize>,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            coalesce: CoalesceOptions::default(),
            stream_buffer_bytes: 64 * 1024,
            max_read_all_bytes: None,
        }
    }
}

/// Selects the query budget charged for logical byte requests.
#[derive(Debug, Clone, Default)]
pub enum ScanBudgetMode {
    #[default]
    Ambient,
    Explicit(ScanByteBudget),
    Disabled,
}

/// A policy-checked, cache-aware reader for one object.
///
/// Clones share the logical byte counter and any explicit scan budget.
#[derive(Clone)]
pub struct CachedObjectReader {
    io: Arc<crate::IoGlobalContext>,
    store: Arc<dyn ObjectStore>,
    location: Arc<str>,
    default_hint: CacheHint,
    read_options: ReadOptions,
    scan_budget: ScanBudgetMode,
    captured_budget: ScanByteBudget,
    pinned: Option<ObjectReadMetadata>,
    bytes_read: Arc<AtomicU64>,
}

impl fmt::Debug for CachedObjectReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedObjectReader")
            .field("location", &crate::redact_uri(&self.location))
            .field("default_hint", &self.default_hint)
            .field("read_options", &self.read_options)
            .field("scan_budget", &self.scan_budget)
            .field("bytes_read", &self.bytes_read())
            .finish_non_exhaustive()
    }
}

impl CachedObjectReader {
    /// Constructs a reader without issuing object requests.
    pub fn new(store: Arc<dyn ObjectStore>, location: impl Into<Arc<str>>) -> Self {
        Self::new_in(crate::object_store::default_io(), store, location)
    }

    pub fn new_in(
        io: Arc<crate::IoGlobalContext>,
        store: Arc<dyn ObjectStore>,
        location: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            io,
            store,
            location: location.into(),
            default_hint: CacheHint::ScanColumn,
            read_options: ReadOptions::default(),
            scan_budget: ScanBudgetMode::Ambient,
            captured_budget: ScanByteBudget::current(),
            pinned: None,
            bytes_read: Arc::default(),
        }
    }

    /// Checks location policy and configures a store without reading object metadata or bytes.
    pub fn open(
        location: impl Into<Arc<str>>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_for_host(crate::object_store::default_host(), location, credentials)
    }

    pub fn open_for_host(
        host: Arc<goose_ir::GlobalContext>,
        location: impl Into<Arc<str>>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let location = location.into();
        let policy = credentials.location_policy();
        policy.check_read_path(&location)?;
        let io = crate::IoGlobalContext::of(&host);
        let store = crate::opendal_store::open_reader_store_for_host(host, &location, credentials)?;
        Ok(Self::new_in(io, store, location))
    }

    pub fn open_in(
        io: Arc<crate::IoGlobalContext>,
        location: impl Into<Arc<str>>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let location = location.into();
        let policy = credentials.location_policy();
        policy.check_read_path(&location)?;
        let store = crate::opendal_store::open_reader_store_in(&io, &location, credentials)?;
        Ok(Self::new_in(io, store, location))
    }

    pub fn with_cache_hint(mut self, hint: CacheHint) -> Self {
        self.default_hint = hint;
        self
    }

    pub fn with_scan_byte_budget(mut self, budget: ScanByteBudget) -> Self {
        self.scan_budget = ScanBudgetMode::Explicit(budget);
        self
    }

    pub fn without_scan_byte_budget(mut self) -> Self {
        self.scan_budget = ScanBudgetMode::Disabled;
        self
    }

    /// Pins the reader to the supplied object length and version.
    pub fn with_pinned_metadata(mut self, metadata: ObjectReadMetadata) -> Self {
        self.pinned = Some(metadata);
        self
    }

    pub fn with_read_options(mut self, options: ReadOptions) -> Self {
        self.read_options = options;
        self
    }

    pub fn with_shared_bytes_read(mut self, bytes_read: Arc<AtomicU64>) -> Self {
        self.bytes_read = bytes_read;
        self
    }

    /// Successful logical bytes returned, including reads satisfied by a cache.
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read.load(Ordering::Relaxed)
    }

    fn resolve_host_and_io(&self) -> (Arc<goose_ir::GlobalContext>, Arc<crate::IoGlobalContext>) {
        if let Some(entered) = goose_ir::GlobalContext::entered()
            && !Arc::ptr_eq(&entered, self.io.host())
        {
            let io = crate::IoGlobalContext::of(&entered);
            return (entered, io);
        }
        (Arc::clone(self.io.host()), Arc::clone(&self.io))
    }

    fn pinned_or_fetch<'a, T: 'a, F>(
        &'a self,
        from_pinned: impl FnOnce(ObjectReadMetadata) -> T + Send + 'a,
        fetch: impl FnOnce(&'a dyn ObjectStore, &'a str) -> F + Send + 'a,
    ) -> impl Future<Output = exn::Result<T, IoError>> + Send + 'a
    where
        F: Future<Output = exn::Result<T, IoError>> + Send + 'a,
    {
        let deadline = io_deadline();
        let (host, io) = self.resolve_host_and_io();
        scope_io_for_host(
            host,
            io,
            deadline,
            before_deadline(deadline, async move {
                if let Some(metadata) = self.pinned {
                    self.store.authorize_read(&self.location)?;
                    return Ok(from_pinned(metadata));
                }
                fetch(self.store.as_ref(), &self.location).await
            }),
        )
    }

    pub fn file_len(&self) -> impl Future<Output = exn::Result<u64, IoError>> + Send + '_ {
        self.pinned_or_fetch(|m| m.length, |store, loc| store.file_len(loc))
    }

    pub fn file_len_sync(&self) -> exn::Result<u64, IoError> {
        let reader = self.clone();
        let (host, io) = self.resolve_host_and_io();
        run_io_for_host(&host, &io, async move { reader.file_len().await })
    }

    /// Returns the object length and stable version together when the store exposes them.
    pub fn version(
        &self,
    ) -> impl Future<Output = exn::Result<Option<(u64, u64)>, IoError>> + Send + '_ {
        self.pinned_or_fetch(
            |m| m.version.map(|v| (m.length, v)),
            |store, loc| store.version(loc),
        )
    }

    pub fn version_sync(&self) -> exn::Result<Option<(u64, u64)>, IoError> {
        let reader = self.clone();
        let (host, io) = self.resolve_host_and_io();
        run_io_for_host(&host, &io, async move { reader.version().await })
    }

    pub fn file_metadata(
        &self,
    ) -> impl Future<Output = exn::Result<ObjectReadMetadata, IoError>> + Send + '_ {
        self.pinned_or_fetch(|m| m, |store, loc| store.file_metadata(loc))
    }

    pub fn file_metadata_sync(&self) -> exn::Result<ObjectReadMetadata, IoError> {
        let reader = self.clone();
        let (host, io) = self.resolve_host_and_io();
        run_io_for_host(&host, &io, async move { reader.file_metadata().await })
    }

    async fn file_metadata_inner(
        &self,
        deadline: QueryDeadline,
    ) -> exn::Result<ObjectReadMetadata, IoError> {
        before_deadline(deadline, async {
            if let Some(metadata) = self.pinned {
                self.store.authorize_read(&self.location)?;
                return Ok(metadata);
            }
            self.store.file_metadata(&self.location).await
        })
        .await
    }

    pub fn read_range(
        &self,
        start: u64,
        len: usize,
    ) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + '_ {
        self.read_range_with_hint(start, len, self.default_hint)
    }

    pub fn read_range_sync(&self, start: u64, len: usize) -> exn::Result<Bytes, IoError> {
        self.read_range_with_hint_sync(start, len, self.default_hint)
    }

    fn read_range_with_hint(
        &self,
        start: u64,
        len: usize,
        hint: CacheHint,
    ) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + '_ {
        let deadline = io_deadline();
        let budget = self.budget();
        let (host, io) = self.resolve_host_and_io();
        scope_io_for_host(
            host,
            io,
            deadline,
            self.read_range_inner(ByteRange::new(start, len), hint, deadline, budget),
        )
    }

    pub fn read_range_with_hint_sync(
        &self,
        start: u64,
        len: usize,
        hint: CacheHint,
    ) -> exn::Result<Bytes, IoError> {
        let deadline = io_deadline();
        let budget = self.budget();
        let reader = self.clone();
        let (host, io) = self.resolve_host_and_io();
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        run_io_for_host(&host, &io, async move {
            reader
                .read_range_inner(ByteRange::new(start, len), hint, deadline, budget)
                .await
        })
    }

    pub fn read_ranges<'a>(
        &'a self,
        ranges: &'a [ByteRange],
    ) -> impl Future<Output = exn::Result<Vec<Bytes>, IoError>> + Send + 'a {
        self.read_ranges_with_hint(ranges, self.default_hint)
    }

    pub fn read_ranges_sync(&self, ranges: &[ByteRange]) -> exn::Result<Vec<Bytes>, IoError> {
        self.read_ranges_with_hint_sync(ranges, self.default_hint)
    }

    pub fn read_ranges_with_hint<'a>(
        &'a self,
        ranges: &'a [ByteRange],
        hint: CacheHint,
    ) -> impl Future<Output = exn::Result<Vec<Bytes>, IoError>> + Send + 'a {
        let deadline = io_deadline();
        let budget = self.budget();
        let (host, io) = self.resolve_host_and_io();
        scope_io_for_host(
            host,
            io,
            deadline,
            self.read_ranges_inner(ranges, hint, deadline, budget),
        )
    }

    fn read_ranges_with_hint_sync(
        &self,
        ranges: &[ByteRange],
        hint: CacheHint,
    ) -> exn::Result<Vec<Bytes>, IoError> {
        let deadline = io_deadline();
        let budget = self.budget();
        let reader = self.clone();
        let ranges = ranges.to_vec();
        let (host, io) = self.resolve_host_and_io();
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        run_io_for_host(&host, &io, async move {
            reader
                .read_ranges_inner(&ranges, hint, deadline, budget)
                .await
        })
    }

    pub fn read_all(&self) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + '_ {
        self.read_all_with_hint(self.default_hint)
    }

    pub fn read_all_sync(&self) -> exn::Result<Bytes, IoError> {
        self.read_all_with_hint_sync(self.default_hint)
    }

    pub fn read_all_with_hint(
        &self,
        hint: CacheHint,
    ) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + '_ {
        let deadline = io_deadline();
        let budget = self.budget();
        let (host, io) = self.resolve_host_and_io();
        scope_io_for_host(
            host,
            io,
            deadline,
            self.read_all_inner(hint, deadline, budget),
        )
    }

    fn read_all_with_hint_sync(&self, hint: CacheHint) -> exn::Result<Bytes, IoError> {
        let deadline = io_deadline();
        let budget = self.budget();
        let reader = self.clone();
        let (host, io) = self.resolve_host_and_io();
        run_io_for_host(&host, &io, async move {
            reader.read_all_inner(hint, deadline, budget).await
        })
    }

    /// Opens a buffered stream at the beginning of the object.
    pub fn stream(&self) -> exn::Result<CachedObjectStream, IoError> {
        let (reader, length) = self.for_stream()?;
        Ok(CachedObjectStream::new(reader, length))
    }

    /// Opens a Parquet chunk reader with the current object length.
    pub fn chunk_reader(&self) -> exn::Result<CachedChunkReader, IoError> {
        let (reader, length) = self.for_stream()?;
        Ok(CachedChunkReader::new(reader, length))
    }

    fn for_stream(&self) -> exn::Result<(Self, u64), IoError> {
        let metadata = self.file_metadata_sync()?;
        let mut reader = self.clone().with_pinned_metadata(metadata);
        if let Some(current) = ScanByteBudget::current_entered() {
            reader.captured_budget = current;
        }
        Ok((reader, metadata.length))
    }

    fn budget(&self) -> ScanByteBudget {
        match &self.scan_budget {
            ScanBudgetMode::Ambient => {
                ScanByteBudget::current_entered().unwrap_or_else(|| self.captured_budget.clone())
            }
            ScanBudgetMode::Explicit(budget) => budget.clone(),
            ScanBudgetMode::Disabled => ScanByteBudget::default(),
        }
    }

    async fn read_range_inner(
        &self,
        range: ByteRange,
        hint: CacheHint,
        deadline: QueryDeadline,
        budget: ScanByteBudget,
    ) -> exn::Result<Bytes, IoError> {
        let mut buffers = self
            .read_ranges_inner(std::slice::from_ref(&range), hint, deadline, budget)
            .await?;
        Ok(buffers.pop().expect("validated single range"))
    }

    async fn read_ranges_inner(
        &self,
        ranges: &[ByteRange],
        hint: CacheHint,
        deadline: QueryDeadline,
        budget: ScanByteBudget,
    ) -> exn::Result<Vec<Bytes>, IoError> {
        let mut nonempty = 0;
        let mut total = 0usize;
        for &range in ranges {
            range.checked_end()?;
            nonempty += usize::from(range.len != 0);
            total = total
                .checked_add(range.len)
                .ok_or_else(|| IoError::overflow("Logical range byte count overflow"))?;
        }
        before_deadline(deadline, async {
            if nonempty == 0 || nonempty != ranges.len() {
                self.store.authorize_read(&self.location)?;
                if let Some(expected) = self.pinned {
                    verify_pinned_ranges(ranges, expected)?;
                }
            }
            if nonempty == 0 {
                return Ok(vec![Bytes::new(); ranges.len()]);
            }
            let filtered;
            let requested = if nonempty == ranges.len() {
                ranges
            } else {
                filtered = ranges
                    .iter()
                    .copied()
                    .filter(|range| range.len != 0)
                    .collect::<Vec<_>>();
                &filtered
            };
            budget.charge(total)?;
            let io = &self.io;
            let buffers = if let Some(expected) = self.pinned {
                io.read(
                    self.store.as_ref(),
                    total as u64,
                    self.store.get_ranges_pinned_with_hint(
                        &self.location,
                        requested,
                        self.read_options.coalesce,
                        hint,
                        expected,
                    ),
                )
                .await?
            } else if requested.len() == 1 {
                let r = requested[0];
                vec![
                    io.read(
                        self.store.as_ref(),
                        r.len as u64,
                        self.store
                            .get_with_hint(&self.location, r.start, r.len, hint),
                    )
                    .await?,
                ]
            } else {
                io.read(
                    self.store.as_ref(),
                    total as u64,
                    self.store.get_ranges_coalesced_with_hint(
                        &self.location,
                        requested,
                        self.read_options.coalesce,
                        hint,
                    ),
                )
                .await?
            };
            validate_range_batch(requested, &buffers)?;
            self.bytes_read.fetch_add(total as u64, Ordering::Relaxed);
            if nonempty == ranges.len() {
                return Ok(buffers);
            }
            let mut buffers = buffers.into_iter();
            Ok(ranges
                .iter()
                .map(|range| {
                    if range.len == 0 {
                        Bytes::new()
                    } else {
                        buffers.next().expect("validated range batch")
                    }
                })
                .collect())
        })
        .await
    }

    async fn read_all_inner(
        &self,
        hint: CacheHint,
        deadline: QueryDeadline,
        budget: ScanByteBudget,
    ) -> exn::Result<Bytes, IoError> {
        let metadata = self.file_metadata_inner(deadline).await?;
        let len = usize::try_from(metadata.length)
            .map_err(|_| IoError::overflow("Object length exceeds addressable size"))?;
        if let Some(max) = self
            .read_options
            .max_read_all_bytes
            .filter(|max| len > *max)
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Object length {len} exceeds full-read limit {max}"
            )));
        }
        self.clone()
            .with_pinned_metadata(metadata)
            .read_range_inner(ByteRange::new(0, len), hint, deadline, budget)
            .await
    }
}

/// Buffered, seekable synchronous stream backed by logical range reads.
pub struct CachedObjectStream {
    reader: CachedObjectReader,
    file_len: u64,
    position: u64,
    buffer: Bytes,
    small_chunks: Option<Arc<SmallColumnChunks>>,
}

impl CachedObjectStream {
    pub fn new(reader: CachedObjectReader, file_len: u64) -> Self {
        Self {
            reader,
            file_len,
            position: 0,
            buffer: Bytes::new(),
            small_chunks: None,
        }
    }
}

fn stream_error(error: exn::Exn<IoError>) -> io::Error {
    io::Error::other((*error).clone())
}

impl Read for CachedObjectStream {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let buffered = self.fill_buf()?;
        let count = buffered.len().min(out.len());
        out[..count].copy_from_slice(&buffered[..count]);
        self.consume(count);
        Ok(count)
    }
}

impl BufRead for CachedObjectStream {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.buffer.is_empty() && self.position < self.file_len {
            let budget = self.reader.budget();
            // Object length is already known. Refill within the allowance, or request one byte
            // at exhaustion so the budget rejects the refill before issuing a GET.
            let cap = budget.remaining().map_or(u64::MAX, |left| left.max(1));
            let chunk_limit = self
                .small_chunks
                .as_ref()
                .and_then(|chunks| chunks.remaining(self.position))
                .unwrap_or(self.reader.read_options.stream_buffer_bytes.max(1));
            let len = (self.file_len - self.position)
                .min(chunk_limit as u64)
                .min(cap) as usize;
            self.buffer = load_range_with_small_chunks(
                &self.reader,
                self.position,
                len,
                budget,
                self.small_chunks.as_deref(),
            )
            .map_err(stream_error)?;
        }
        Ok(&self.buffer)
    }

    fn consume(&mut self, count: usize) {
        let count = count.min(self.buffer.len());
        self.buffer = self.buffer.slice(count..);
        self.position += count as u64;
    }
}

impl Seek for CachedObjectStream {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let next = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => self.file_len.checked_add_signed(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Invalid object seek"))?;

        if let Some(offset) = next
            .checked_sub(self.position)
            .filter(|offset| *offset <= self.buffer.len() as u64)
        {
            self.consume(offset as usize);
        } else {
            self.buffer = Bytes::new();
            self.position = next;
        }
        Ok(next)
    }
}

struct SmallColumnChunks {
    ranges: Box<[ByteRange]>,
    recent: Mutex<Option<(u64, Bytes, goose_vector::RetainedBuffer)>>,
}

impl SmallColumnChunks {
    fn remaining(&self, offset: u64) -> Option<usize> {
        let index = self
            .ranges
            .partition_point(|range| range.start <= offset)
            .checked_sub(1)?;
        let end = self.ranges[index].end()?;
        (offset < end).then(|| (end - offset) as usize)
    }

    fn cached(&self, start: u64, length: usize) -> Option<Bytes> {
        let recent = self.recent.lock();
        let (base, data, _) = recent.as_ref()?;
        let offset = usize::try_from(start.checked_sub(*base)?).ok()?;
        let end = offset.checked_add(length)?;
        (end <= data.len()).then(|| data.slice(offset..end))
    }
}

fn load_range_with_small_chunks(
    reader: &CachedObjectReader,
    start: u64,
    len: usize,
    budget: ScanByteBudget,
    small_chunks: Option<&SmallColumnChunks>,
) -> exn::Result<Bytes, IoError> {
    if let Some(hit) = small_chunks.and_then(|chunks| chunks.cached(start, len)) {
        reader.store.authorize_read(&reader.location)?;
        return Ok(hit);
    }
    let deadline = io_deadline();
    let cloned = reader.clone();
    let hint = reader.default_hint;
    let (host, io) = reader.resolve_host_and_io();
    let bytes = run_io_for_host(&host, &io, async move {
        cloned
            .read_range_inner(ByteRange::new(start, len), hint, deadline, budget)
            .await
    })?;
    if let Some(chunks) = small_chunks.filter(|chunks| chunks.remaining(start) == Some(len)) {
        let mut recent = chunks.recent.lock();
        *recent = None;
        if let Some(lease) =
            goose_vector::ContainerMemory::try_retain_buffer(reader.io.container_memory(), len)
        {
            *recent = Some((start, bytes.clone(), lease));
        }
    }
    Ok(bytes)
}

/// Parquet's synchronous chunk interface over a cached object.
#[derive(Clone)]
pub struct CachedChunkReader {
    reader: CachedObjectReader,
    file_len: u64,
    small_chunks: Option<Arc<SmallColumnChunks>>,
}

impl fmt::Debug for CachedChunkReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedChunkReader")
            .field("reader", &self.reader)
            .field("file_len", &self.file_len)
            .finish_non_exhaustive()
    }
}

impl CachedChunkReader {
    pub fn new(reader: CachedObjectReader, file_len: u64) -> Self {
        Self {
            reader,
            file_len,
            small_chunks: None,
        }
    }

    /// A page header and its body are requested separately by the structural reader.
    /// Keep at most one buffer-sized column chunk for those two reads.
    pub fn with_small_chunks(mut self, ranges: impl Iterator<Item = ByteRange>) -> Self {
        let max_len = self.reader.read_options.stream_buffer_bytes.max(1);
        let mut ranges: Vec<_> = ranges
            .filter(|r| {
                r.len > 0 && r.len <= max_len && r.end().is_some_and(|end| end <= self.file_len)
            })
            .collect();
        if !ranges.is_empty() {
            ranges.sort_unstable_by_key(|r| r.start);
            self.small_chunks = Some(Arc::new(SmallColumnChunks {
                ranges: ranges.into_boxed_slice(),
                recent: Mutex::default(),
            }));
        }
        self
    }
}

impl Length for CachedChunkReader {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for CachedChunkReader {
    type T = CachedObjectStream;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.file_len {
            return Err(ParquetError::EOF(format!(
                "Chunk start {start} exceeds object length {}",
                self.file_len
            )));
        }
        let mut stream = CachedObjectStream::new(self.reader.clone(), self.file_len);
        stream.position = start;
        stream.small_chunks = self.small_chunks.clone();
        Ok(stream)
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let range = ByteRange::new(start, length);
        if range.end().is_none_or(|end| end > self.file_len) {
            return Err(ParquetError::EOF(format!(
                "Chunk range {range:?} exceeds object length {}",
                self.file_len
            )));
        }
        load_range_with_small_chunks(
            &self.reader,
            start,
            length,
            self.reader.budget(),
            self.small_chunks.as_deref(),
        )
        .map_err(|error| ParquetError::External(Box::new((*error).clone())))
    }
}
