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

//! Local-disk operator spill runtime (`DiskSpillRuntime`) backed by 64-byte-aligned
//! [`goose_vector::GooseFrame`] encoding, `lz4_flex` block compression, CRC32 integrity
//! verification, positional [`PreadFile`] reads, and RAII directory cleanup on `Drop`.

use std::fs::File;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::SpillWorkspace;
use goose_vector::SpillWriterCharge;
use goose_vector::WireChunkSpan;
use parking_lot::Mutex;

use crate::IoError;
use crate::local_io::IoMemoryCharge;
use crate::pread::PreadFile;

mod account;
pub(crate) mod async_writer;
mod codec;
pub mod governor;
pub mod object;
pub mod tiered;
pub mod volume;

use codec::BatchIndex;
use codec::ChunkIndex;
use governor::QuerySpillAccount;
use governor::SpillGovernor;

/// Double-buffered staging + in-flight async cap per operator spill writer (`128 KiB + 128 KiB =
/// 256 KiB`) on large non-cgroup hosts.
const SPILL_BUF_WRITER_BYTES: usize = 128 * 1024;
const SPILL_ASYNC_QUEUE_BYTES: usize = 128 * 1024;
/// Bounded async staging + in-flight queue per writer (`64 KiB + 64 KiB = 128 KiB`) inside
/// containers whose dedicated `SpillWorkspace` has at least `16 MiB` and >= 50% headroom.
const CONTAINER_ASYNC_MIN_SPILL_LIMIT_BYTES: usize = 16 * 1024 * 1024;
const CONTAINER_SPILL_BUF_WRITER_BYTES: usize = 64 * 1024;
const CONTAINER_SPILL_ASYNC_QUEUE_BYTES: usize = 64 * 1024;
/// Double-buffered staging + in-flight async cap per exchange/inbox spill shard (`32 KiB + 32 KiB =
/// 64 KiB`).
const EXCHANGE_SPILL_BUF_WRITER_BYTES: usize = 32 * 1024;
const EXCHANGE_SPILL_ASYNC_QUEUE_BYTES: usize = 32 * 1024;
/// Fallback LRU cache size of open positional readers per query spill directory when the host
/// open-file descriptor limit is unavailable.
const MAX_READ_CACHE_FDS: usize = 16;

fn read_cache_fd_limit_for_host(host: &goose_ir::GlobalContext) -> usize {
    host.open_file_limit()
        .map_or(MAX_READ_CACHE_FDS, |limit| (limit / 64).clamp(16, 128))
}
const COALESCE_MAX_GAP_BYTES: u64 = 64 * 1024;
const COALESCE_MAX_SPAN_BYTES: u64 = 8 * 1024 * 1024;

pub(crate) const SPILL_DIR_PREFIX: &str = ".goose-spill-";

struct SpillQueryDir {
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    dir: PathBuf,
    governor: Arc<SpillGovernor>,
    account: Arc<QuerySpillAccount>,
    pool: Arc<async_writer::SpillIoPool>,
    read_cache_limit: usize,
    read_cache: Mutex<Vec<(PathBuf, PreadFile)>>,
    owner: Mutex<Option<SpillOwner>>,
    bytes_spilled: AtomicU64,
    live_bytes: AtomicU64,
    files_created: AtomicU64,
    next_file_seq: AtomicU64,
}

const SPILL_MARKER: &str = ".goose-spill-owner";

struct SpillOwner {
    #[cfg(unix)]
    _lease: File,
}

impl SpillQueryDir {
    fn ensure_created(&self) -> exn::Result<(), IoError> {
        let mut owner = self.owner.lock();
        if owner.is_some() {
            return Ok(());
        }
        let root = self.dir.parent().expect("spill directory parent");
        let create = || -> std::io::Result<SpillOwner> {
            std::fs::create_dir_all(root)?;
            #[cfg(unix)]
            let _root_lease = lock_spill_directory(root)?;
            // Never reuse a directory belonging to another query or process.
            std::fs::create_dir(&self.dir)?;
            #[cfg(unix)]
            let lease = lock_spill_directory(&self.dir)?;
            if let Err(error) = File::create_new(self.dir.join(SPILL_MARKER)) {
                let _ = std::fs::remove_dir(&self.dir);
                return Err(error);
            }
            Ok(SpillOwner {
                #[cfg(unix)]
                _lease: lease,
            })
        };
        *owner = Some(create().map_err(|e| crate::local_access_error(&self.dir, e))?);
        Ok(())
    }
}

#[cfg(unix)]
fn lock_spill_directory(path: &Path) -> std::io::Result<File> {
    let file = File::open(path)?;
    file.lock()?;
    Ok(file)
}

impl Drop for SpillQueryDir {
    fn drop(&mut self) {
        if self.owner.get_mut().is_some() {
            if self.governor.has_pending_cleanup_under(&self.dir) {
                // The governor removes the empty directory after its final pending unlink.
                let _ = std::fs::remove_file(self.dir.join(SPILL_MARKER));
                let _ = std::fs::remove_dir(&self.dir);
            } else {
                let _ = std::fs::remove_dir_all(&self.dir);
            }
        }
    }
}

/// Concrete local-disk [`SpillRuntime`] rooted at `<spill_root>/.goose-spill-<run-id>/`.
///
/// The query subdirectory is created lazily on the first spilled file and recursively deleted
/// when the last reference to the runtime and its spill files drops (covering normal completion,
/// cancellation, error returns, and panic unwinds).
#[derive(Clone)]
pub struct DiskSpillRuntime {
    inner: Arc<SpillQueryDir>,
}

impl DiskSpillRuntime {
    /// Creates a new isolated per-query spill runtime under `spill_root` (typically
    /// `<scratch_dir>/spill`). Does not touch disk until `create_spill_file` is called.
    pub fn new(spill_root: impl Into<PathBuf>) -> Self {
        Self::new_with_account(spill_root, QuerySpillAccount::anonymous())
    }

    /// Creates a new isolated per-query spill runtime bound explicitly to `host` and `io`.
    pub fn new_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        spill_root: impl Into<PathBuf>,
    ) -> Self {
        Self::new_with_account_for_host(host, io, spill_root, QuerySpillAccount::anonymous())
    }

    /// Creates a new per-query spill runtime attached to a shared [`QuerySpillAccount`]
    /// and the current host [`SpillGovernor`].
    pub fn new_with_account(
        spill_root: impl Into<PathBuf>,
        account: Arc<QuerySpillAccount>,
    ) -> Self {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::new_with_account_for_host(host, io, spill_root, account)
    }

    /// Creates a new per-query spill runtime attached to `account` under explicit `host` and `io`.
    pub fn new_with_account_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        spill_root: impl Into<PathBuf>,
        account: Arc<QuerySpillAccount>,
    ) -> Self {
        let governor = Arc::clone(io.spill_governor());
        Self::with_governor_for_host(host, io, spill_root, governor, account)
    }

    /// Creates a per-query spill runtime backed by an explicit [`SpillGovernor`] and
    /// [`QuerySpillAccount`].
    pub fn with_governor(
        spill_root: impl Into<PathBuf>,
        governor: Arc<SpillGovernor>,
        account: Arc<QuerySpillAccount>,
    ) -> Self {
        let host = Arc::clone(governor.host());
        let io = crate::IoGlobalContext::of(&host);
        Self::with_governor_for_host(host, io, spill_root, governor, account)
    }

    /// Creates a per-query spill runtime backed by an explicit `host`, `io`, [`SpillGovernor`],
    /// and [`QuerySpillAccount`].
    pub fn with_governor_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        spill_root: impl Into<PathBuf>,
        governor: Arc<SpillGovernor>,
        account: Arc<QuerySpillAccount>,
    ) -> Self {
        crate::storage_provider::ensure_wire_chunk_compression();
        let dir = spill_root.into().join(format!(
            "{SPILL_DIR_PREFIX}{}",
            crate::sink::lock::new_run_id_for_host(&host)
        ));
        let pool = io.spill_io_pool();
        let read_cache_limit = read_cache_fd_limit_for_host(&host);
        Self {
            inner: Arc::new(SpillQueryDir {
                host,
                io,
                dir,
                governor,
                account,
                pool,
                read_cache_limit,
                read_cache: Mutex::default(),
                owner: Mutex::default(),
                bytes_spilled: AtomicU64::new(0),
                live_bytes: AtomicU64::new(0),
                files_created: AtomicU64::new(0),
                next_file_seq: AtomicU64::new(1),
            }),
        }
    }

    pub fn account(&self) -> &Arc<QuerySpillAccount> {
        &self.inner.account
    }

    pub fn governor(&self) -> &Arc<SpillGovernor> {
        &self.inner.governor
    }

    /// Reclaims scratch directories left by interrupted processes. Other processes can
    /// keep using the same root. Unrecognized entries and live leases stay untouched.
    pub fn reclaim_orphans(root: &Path) -> std::io::Result<()> {
        let io = crate::object_store::ambient_io();
        Self::reclaim_orphans_in(&io, root)
    }

    /// Reclaims scratch directories left by interrupted processes and initializes `io`'s spill
    /// governor on `root`.
    pub fn reclaim_orphans_in(io: &crate::IoGlobalContext, root: &Path) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            let _root_lease = match lock_spill_directory(root) {
                Ok(lease) => lease,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e),
            };
            for entry in std::fs::read_dir(root)? {
                let entry = entry?;
                let name = entry.file_name();
                let Some(id) = name.to_str().and_then(|s| s.strip_prefix(SPILL_DIR_PREFIX)) else {
                    continue;
                };
                if !crate::dataset_layout::is_generated_run_id(id) {
                    continue;
                }
                match entry.file_type() {
                    Ok(ty) if ty.is_dir() => (),
                    Ok(_) => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                }
                let path = entry.path();
                if !path
                    .join(SPILL_MARKER)
                    .symlink_metadata()
                    .is_ok_and(|m| m.is_file())
                {
                    continue;
                }
                let lease = match File::open(&path) {
                    Ok(file) => file,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                };
                match lease.try_lock() {
                    Ok(()) => match std::fs::remove_dir_all(path) {
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                        result => result?,
                    },
                    Err(std::fs::TryLockError::WouldBlock) => (),
                    Err(std::fs::TryLockError::Error(e)) => return Err(e),
                }
            }
        }
        #[cfg(not(unix))]
        let _ = root;
        let _ = io.spill_governor().initialize_root(root);
        Ok(())
    }

    /// Returns the isolated per-query directory path that will hold spill files for this query.
    pub fn query_dir(&self) -> &Path {
        &self.inner.dir
    }

    /// Creates a typed concrete [`DiskSpillFileWriter`] (useful in unit/integration tests that
    /// inspect the on-disk file path).
    pub fn create_disk_spill_file(&self, tag: &str) -> exn::Result<DiskSpillFileWriter, IoError> {
        self.inner.ensure_created()?;
        let device_id = self.inner.governor.admit_file_creation(&self.inner.dir)?;
        let file_seq = self.inner.next_file_seq.fetch_add(1, Ordering::Relaxed);
        let safe_tag: String = tag
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let path = self.inner.dir.join(format!("{safe_tag}_{file_seq}.gsf"));
        let file = File::create(&path).map_err(|e| {
            let category = if tag == "exchange" {
                "sender_retained_frame"
            } else if tag.starts_with("inbox_") {
                "receiver_batch"
            } else {
                "operator_spill"
            };
            crate::execution_log::resource_error(category, "create", &e);
            let message = format!(
                "Failed to create spill file {}: {e} [resource={category}]",
                path.display()
            );
            if crate::is_disk_full_os_error(&e) {
                exn::Exn::new(IoError::new(ErrorCode::QuotaExceeded, message))
            } else {
                exn::Exn::new(IoError::internal(message))
            }
        })?;
        let mut budget = goose_vector::ContainerMemory::current_for_host(&self.inner.host);
        let spill_workspace = budget.as_ref().map(|b| b.spill_workspace());
        // Use compact 16 KiB synchronous per-partition buffers when constrained by a
        // container cgroup or a small (<= 8 GiB) effective memory envelope (including an active
        // query `memory_limit`) so dozens of open radix writers do not bypass `SpillWorkspace`
        // into the host data pool. Large unconstrained hosts keep the full 128 KiB asynchronous
        // spill pipeline charged to the normal data pool, stepping down to a compact 16 KiB
        // synchronous writer in SpillWorkspace if saturated.
        const COMPACT_SPILL_BUDGET_LIMIT_BYTES: usize = 8 << 30;
        let compact_container_spill = budget.as_ref().is_some_and(|b| {
            self.inner.host.cgroup_memory_limit_bytes().is_some()
                || b.effective_limit() <= COMPACT_SPILL_BUDGET_LIMIT_BYTES
        });
        let (mut buffer_capacity, mut max_queued_bytes) = if compact_container_spill {
            (16 << 10, 0)
        } else if tag == "exchange" || tag.starts_with("inbox_") {
            (
                EXCHANGE_SPILL_BUF_WRITER_BYTES,
                EXCHANGE_SPILL_ASYNC_QUEUE_BYTES,
            )
        } else {
            (SPILL_BUF_WRITER_BYTES, SPILL_ASYNC_QUEUE_BYTES)
        };
        let buffers = if !compact_container_spill && budget.is_some() {
            let mut normal = IoMemoryCharge::new(budget.clone());
            if normal
                .grow_to(buffer_capacity, "Spill writer buffers")
                .is_ok()
            {
                SpillWriterBuffers::Normal { _charge: normal }
            } else {
                buffer_capacity = 16 << 10;
                max_queued_bytes = 0;
                let mut compact = SpillWriterCharge::new(spill_workspace.clone());
                compact
                    .grow_to(buffer_capacity, "Spill writer buffers")
                    .map_err(IoError::from_vector)?;
                SpillWriterBuffers::Compact { _charge: compact }
            }
        } else {
            let mut compact = SpillWriterCharge::new(spill_workspace.clone());
            let tier_bytes =
                CONTAINER_SPILL_BUF_WRITER_BYTES.saturating_add(CONTAINER_SPILL_ASYNC_QUEUE_BYTES);
            let spill_limit = budget
                .as_ref()
                .map_or(0, |b| b.spill_limit())
                .min(spill_workspace.as_ref().map_or(0, |ws| ws.total_bytes()));
            if compact_container_spill
                && spill_limit >= CONTAINER_ASYNC_MIN_SPILL_LIMIT_BYTES
                && compact.try_grow_to_within(tier_bytes, spill_limit / 2)
            {
                buffer_capacity = CONTAINER_SPILL_BUF_WRITER_BYTES;
                max_queued_bytes = CONTAINER_SPILL_ASYNC_QUEUE_BYTES;
            } else {
                compact
                    .grow_to(buffer_capacity, "Spill writer buffers")
                    .map_err(IoError::from_vector)?;
            }
            SpillWriterBuffers::Compact { _charge: compact }
        };
        let is_memory_backed = if budget.is_some() {
            crate::local_io::memory_backed(&file)
                .map_err(|error| crate::local_access_error(&path, error))?
        } else {
            false
        };
        if !is_memory_backed {
            budget = None;
        }
        let force_lz4 = is_memory_backed;
        let file = {
            let _entered = self.inner.host.enter();
            crate::local_io::AdmittedFile::new_spill(file)
                .map_err(|e| crate::local_access_error(&path, e))?
        };
        let committed_bytes = Arc::new(AtomicU64::new(0));
        let sink = async_writer::AsyncSpillFile::new(
            Arc::clone(&self.inner.host),
            Arc::clone(&self.inner.io),
            Arc::clone(&self.inner.pool),
            path.clone(),
            file,
            Arc::clone(&self.inner.governor),
            Arc::clone(&committed_bytes),
            buffer_capacity,
            max_queued_bytes,
        );
        self.inner.files_created.fetch_add(1, Ordering::Relaxed);
        Ok(DiskSpillFileWriter {
            index_chunks_bytes: 0,
            sink,
            _buffers: buffers,
            spill_workspace,
            file: SpillFile {
                query_dir: Arc::clone(&self.inner),
                path,
                device_id,
                pages: IoMemoryCharge::new(budget),
                live_bytes: 0,
                committed_bytes,
            },
            file_pos: 0,
            index: Vec::new(),
            frame_scratch: Vec::new(),
            uncompressed_bytes: 0,
            compressed_bytes: 0,
            force_lz4,
            quota_fenced: None,
        })
    }
}

impl SpillRuntime for DiskSpillRuntime {
    fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
        Ok(Box::new(self.create_disk_spill_file(tag)?))
    }

    fn bytes_spilled(&self) -> u64 {
        self.inner.bytes_spilled.load(Ordering::Relaxed)
    }

    fn files_created(&self) -> u64 {
        self.inner.files_created.load(Ordering::Relaxed)
    }

    fn live_bytes(&self) -> u64 {
        self.inner.live_bytes.load(Ordering::Relaxed)
    }

    fn local_disk_usage(&self) -> Option<(u64, u64)> {
        self.inner
            .governor
            .local_disk_usage_for_path(&self.inner.dir)
    }
}

// Keep the compressed pages charged for exactly the lifetime of the file. A
// consumed merge run or partition can free its space while other runs are live.
struct SpillFile {
    query_dir: Arc<SpillQueryDir>,
    path: PathBuf,
    device_id: u64,
    pages: IoMemoryCharge,
    live_bytes: u64,
    committed_bytes: Arc<AtomicU64>,
}

impl SpillFile {
    // Concurrent partition readers share a small bounded LRU cache of open descriptors.
    // A concurrent read holds its own Arc even if another reader evicts its cache entry.
    fn reader(&self) -> exn::Result<PreadFile, IoError> {
        let cache = &self.query_dir.read_cache;
        let lookup = |entries: &mut Vec<(PathBuf, PreadFile)>| {
            let pos = entries.iter().position(|(path, _)| path == &self.path)?;
            let entry = entries.remove(pos);
            let reader = entry.1.clone();
            entries.push(entry);
            Some(reader)
        };
        if let Some(reader) = lookup(&mut cache.lock()) {
            return Ok(reader);
        }
        let reader = {
            let _entered = self.query_dir.host.enter();
            PreadFile::open_spill(&self.path)?
        };
        let evicted = {
            let mut entries = cache.lock();
            if let Some(existing) = lookup(&mut entries) {
                return Ok(existing);
            }
            let excess = entries
                .len()
                .saturating_add(1)
                .saturating_sub(self.query_dir.read_cache_limit);
            let evicted: Vec<_> = entries.drain(..excess).collect();
            entries.push((self.path.clone(), reader.clone()));
            evicted
        };
        drop(evicted);
        Ok(reader)
    }
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        let removed = {
            let mut entries = self.query_dir.read_cache.lock();
            entries
                .iter()
                .position(|(path, _)| path == &self.path)
                .map(|pos| entries.remove(pos))
        };
        drop(removed);
        if self.live_bytes != 0 {
            let n = self.live_bytes;
            let _ =
                self.query_dir
                    .live_bytes
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                        Some(v.saturating_sub(n))
                    });
        }
        let unlink_result = self.query_dir.governor.unlink_path(&self.path);
        let committed = self.committed_bytes.load(Ordering::Acquire);
        self.query_dir.governor.release_file(
            self.device_id,
            &self.path,
            &self.query_dir.account,
            committed,
            unlink_result,
        );
    }
}

enum SpillWriterBuffers {
    Normal { _charge: IoMemoryCharge },
    Compact { _charge: SpillWriterCharge },
}

/// Sequential buffered writer compressing 64-byte-aligned [`goose_vector::GooseFrame`] batches with
/// `lz4_flex`.
pub struct DiskSpillFileWriter {
    index_chunks_bytes: usize,
    // Declared BEFORE `file` so `AsyncSpillFile::drop` drains active async writes and closes
    // the OS file descriptor before `SpillFile::drop` unlinks `&self.file.path`.
    sink: async_writer::AsyncSpillFile,
    _buffers: SpillWriterBuffers,
    spill_workspace: Option<Arc<SpillWorkspace>>,
    file: SpillFile,
    file_pos: u64,
    index: Vec<BatchIndex>,
    frame_scratch: Vec<u8>,
    uncompressed_bytes: u64,
    compressed_bytes: u64,
    force_lz4: bool,
    quota_fenced: Option<IoError>,
}

impl DiskSpillFileWriter {
    pub(crate) fn num_batches(&self) -> usize {
        self.index.len()
    }

    pub(crate) fn device_id(&self) -> u64 {
        self.file.device_id
    }

    pub fn file_path(&self) -> &Path {
        &self.file.path
    }

    pub fn uncompressed_bytes(&self) -> u64 {
        self.uncompressed_bytes
    }

    pub fn compressed_bytes(&self) -> u64 {
        self.compressed_bytes
    }

    pub fn finish_disk(self) -> exn::Result<DiskSpillFileReader, IoError> {
        let Self {
            sink, file, index, ..
        } = self;
        sink.finish()?;
        // Queued runs retain the file and index. Reads share the runtime’s bounded descriptor
        // cache.
        Ok(DiskSpillFileReader { file, index })
    }
}

impl DiskSpillFileWriter {
    fn append_block_parts(
        sink: &mut async_writer::AsyncSpillFile,
        file: &mut SpillFile,
        file_pos: &mut u64,
        bytes: &[u8],
        decoded: u32,
        crc32: u32,
    ) -> exn::Result<ChunkIndex, IoError> {
        let offset = *file_pos;
        let len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Spill block exceeds u32::MAX"))?;
        let end = offset.saturating_add(u64::from(len));
        let pages = end
            .checked_next_multiple_of(4096)
            .and_then(|b| usize::try_from(b).ok())
            .unwrap_or(usize::MAX);
        file.pages.grow_to(pages, "Memory-backed spill")?;
        let reservation = file.query_dir.governor.reserve(
            file.device_id,
            &file.path,
            &file.query_dir.account,
            u64::from(len),
        )?;
        sink.append(bytes, reservation)?;
        *file_pos = end;
        let added = u64::from(len);
        file.live_bytes = file.live_bytes.saturating_add(added);
        file.query_dir
            .live_bytes
            .fetch_add(added, Ordering::Relaxed);
        Ok(ChunkIndex {
            file_offset: offset,
            compressed_len: len,
            uncompressed_len: decoded,
            crc32,
        })
    }

    fn append_block(
        &mut self,
        bytes: &[u8],
        decoded: u32,
        crc32: u32,
    ) -> exn::Result<ChunkIndex, IoError> {
        Self::append_block_parts(
            &mut self.sink,
            &mut self.file,
            &mut self.file_pos,
            bytes,
            decoded,
            crc32,
        )
    }

    fn append(&mut self, batch: &RowVector, streaming: bool) -> exn::Result<u64, IoError> {
        if let Some(err) = &self.quota_fenced {
            return Err(exn::Exn::new(err.clone()));
        }
        let Self {
            sink,
            spill_workspace,
            file,
            file_pos,
            index,
            index_chunks_bytes,
            frame_scratch,
            uncompressed_bytes,
            compressed_bytes,
            force_lz4,
            quota_fenced,
            ..
        } = self;
        let force_lz4 = *force_lz4;
        let query_dir = Arc::clone(&file.query_dir);
        let mut emitted_blocks = 0usize;
        let mut emit_block = |compressed: &[u8], uncompressed_len: u32, crc32: u32| {
            let res =
                Self::append_block_parts(sink, file, file_pos, compressed, uncompressed_len, crc32);
            match res {
                Ok(block) => {
                    emitted_blocks += 1;
                    Ok(block)
                }
                Err(err) => {
                    if err.code == ErrorCode::QuotaExceeded {
                        // Fence further local appends without poisoning `AsyncSpillFile` so
                        // `TieredSpillFileWriter` can flush and seal all already-committed
                        // `self.index` batches before overflowing the tail to remote storage.
                        *quota_fenced = Some((*err).clone());
                    } else if emitted_blocks > 0 {
                        // Once at least one block of a multi-block batch has been appended,
                        // poison the writer so a subsequent `finish_disk()` cannot expose an
                        // incomplete physical record.
                        sink.latch_error((*err).clone());
                    }
                    Err(err)
                }
            }
        };
        let mut finish_batch = |rows: usize,
                                total_uncompressed: usize,
                                chunks: Vec<ChunkIndex>,
                                batch_compressed_bytes: u64,
                                compressed: bool| {
            *uncompressed_bytes = uncompressed_bytes.saturating_add(total_uncompressed as u64);
            *compressed_bytes = compressed_bytes.saturating_add(batch_compressed_bytes);
            goose_vector::ScanByteBudget::current().observe_spill(batch_compressed_bytes);
            query_dir
                .bytes_spilled
                .fetch_add(batch_compressed_bytes, Ordering::Relaxed);
            *index_chunks_bytes =
                index_chunks_bytes.saturating_add(chunks.capacity() * size_of::<ChunkIndex>());
            if compressed {
                index.push(BatchIndex::Rows {
                    rows,
                    total_uncompressed_len: total_uncompressed,
                    chunks,
                });
            } else {
                index.push(BatchIndex::RawRows {
                    rows,
                    total_uncompressed_len: total_uncompressed,
                    chunks,
                });
            }
        };
        let mode = if force_lz4 {
            codec::CompressionMode::ForceLz4
        } else {
            codec::CompressionMode::Adaptive
        };
        codec::encode_row_batch_with_workspace(
            batch,
            streaming,
            mode,
            frame_scratch,
            spill_workspace.as_ref(),
            &mut emit_block,
            &mut finish_batch,
        )
    }
}
impl SpillFileWriter for DiskSpillFileWriter {
    fn retained_bytes(&self) -> usize {
        self.sink
            .buffer_capacity()
            .saturating_add(self.frame_scratch.capacity())
            .saturating_add(self.index.capacity() * size_of::<BatchIndex>())
            .saturating_add(self.index_chunks_bytes)
    }

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append(batch, false)
    }

    fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append(batch, true)
    }

    fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        if let Some(err) = &self.quota_fenced {
            return Err(exn::Exn::new(err.clone()));
        }
        let len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Spill chunk exceeds u32::MAX"))?;
        let crc = crc32fast::hash(bytes);
        let block = match self.append_block(bytes, len, crc) {
            Ok(block) => block,
            Err(err) => {
                if err.code == ErrorCode::QuotaExceeded {
                    self.quota_fenced = Some((*err).clone());
                }
                return Err(err);
            }
        };
        self.index.push(BatchIndex::Wire(block));
        let written = u64::from(len);
        self.compressed_bytes += written;
        self.uncompressed_bytes += written;
        goose_vector::ScanByteBudget::current().observe_spill(written);
        self.file
            .query_dir
            .bytes_spilled
            .fetch_add(written, Ordering::Relaxed);
        Ok(written)
    }

    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
        Ok(Box::new((*self).finish_disk()?))
    }
}

/// Thread-safe random-access spill reader decompressing LZ4 blocks directly into 64B-aligned
/// [`goose_vector::AlignedSlab`]s and mounting [`RowVector`]s with zero extra payload copy.
pub struct DiskSpillFileReader {
    file: SpillFile,
    index: Vec<BatchIndex>,
}

impl DiskSpillFileReader {
    pub fn file_path(&self) -> &Path {
        &self.file.path
    }
}

impl SpillFileReader for DiskSpillFileReader {
    fn num_batches(&self) -> usize {
        self.index.len()
    }

    fn batch_rows(&self, idx: usize) -> Option<usize> {
        self.index.get(idx)?.batch_rows()
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        Some(self.index.get(idx)?.decoded_batch_bytes())
    }

    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        Some(self.index.get(idx)?.read_working_bytes())
    }

    fn read_wire_chunk(&self, idx: usize) -> exn::Result<Vec<u8>, IoError> {
        let Some(BatchIndex::Wire(block)) = self.index.get(idx) else {
            exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
        };
        let mut bytes = vec![0; block.uncompressed_len as usize];
        {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            self.file
                .reader()?
                .read_exact_at(block.file_offset, &mut bytes)?;
        }
        codec::verify_wire_chunk(&bytes, block.crc32)?;
        Ok(bytes)
    }

    fn read_wire_chunks(&self, indices: &[usize]) -> exn::Result<Vec<WireChunkSpan>, IoError> {
        if indices.len() <= 1 {
            return indices
                .iter()
                .map(|&idx| {
                    let bytes = self.read_wire_chunk(idx)?;
                    let len = bytes.len();
                    Ok(WireChunkSpan {
                        bytes,
                        ranges: std::iter::once(0..len).collect(),
                    })
                })
                .collect();
        }
        let mut blocks = Vec::with_capacity(indices.len());
        for &idx in indices {
            let Some(BatchIndex::Wire(block)) = self.index.get(idx) else {
                exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
            };
            blocks.push(((), *block));
        }
        let pread = self.file.reader()?;
        codec::read_coalesced_wire_chunks(
            &blocks,
            COALESCE_MAX_GAP_BYTES,
            COALESCE_MAX_SPAN_BYTES,
            |(), span_start, span_len| {
                let mut buf = vec![0; span_len];
                let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
                pread.read_exact_at(span_start, &mut buf)?;
                Ok(buf)
            },
        )
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
        let Some(entry) = self.index.get(idx) else {
            exn::bail!(IoError::data_corruption(format!(
                "Spill batch index {idx} out of bounds (len {})",
                self.index.len()
            )));
        };
        let pread = self.file.reader()?;
        match entry {
            BatchIndex::Rows {
                total_uncompressed_len,
                chunks,
                ..
            } => codec::decode_row_batch(
                self.file.path.display(),
                *total_uncompressed_len,
                chunks,
                |offset, dst| {
                    let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
                    pread.read_exact_at(offset, dst)
                },
            ),
            BatchIndex::RawRows {
                total_uncompressed_len,
                chunks,
                ..
            } => codec::decode_row_batch_raw(
                self.file.path.display(),
                *total_uncompressed_len,
                chunks,
                |offset, dst| {
                    let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
                    pread.read_exact_at(offset, dst)
                },
            ),
            BatchIndex::Wire(_) => exn::bail!(IoError::data_corruption("Expected a spilled batch")),
        }
    }
}
