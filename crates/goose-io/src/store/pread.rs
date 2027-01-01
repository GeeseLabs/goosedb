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

use std::cell::RefCell;
use std::fs::File;
use std::io::BufReader;
use std::io::Read;
#[cfg(not(any(unix, windows)))]
use std::io::Seek;
use std::io::{self};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(target_os = "linux")]
use std::os::unix::fs::OpenOptionsExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::MetadataExt;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use parquet::errors::ParquetError;
use parquet::errors::Result as ParquetResult;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;

use crate::IoError;
#[cfg(windows)]
use crate::windows_file::WindowsFileId;
#[cfg(windows)]
use crate::windows_file::file_handle_identity;

const MAX_POOLED_CHUNKS_PER_THREAD: usize = 12;
const MAX_POOLED_CHUNK_BYTES: usize = 16 * 1024 * 1024;

type IdleChunk = (Vec<u8>, goose_vector::RetainedBuffer);

thread_local! {
    static CHUNK_BUF_POOL: RefCell<Vec<IdleChunk>> = const { RefCell::new(Vec::new()) };
}

/// RAII pooled byte buffer owned by `bytes::Bytes` via `Bytes::from_owner`.
/// Keeps the underlying `Vec<u8>` initialized at its high-water mark when returned
/// to the thread-local pool so repeated column-chunk reads avoid zero-fill (`memset`)
/// and large-allocation `mmap`/`madvise` contention across worker threads.
struct PooledChunkBuf {
    buf: Vec<u8>,
    len: usize,
    budget: Option<goose_vector::ContainerMemory>,
}

impl PooledChunkBuf {
    fn acquire(len: usize, budget: Option<goose_vector::ContainerMemory>) -> Self {
        let mut buf = CHUNK_BUF_POOL.with(|pool| {
            let mut p = pool.borrow_mut();
            if let Some((idx, _)) = p
                .iter()
                .enumerate()
                .filter(|(_, (v, _))| v.capacity() >= len)
                .min_by_key(|(_, (v, _))| v.capacity())
            {
                p.swap_remove(idx).0
            } else if let Some((idx, _)) =
                p.iter().enumerate().max_by_key(|(_, (v, _))| v.capacity())
            {
                p.swap_remove(idx).0
            } else {
                Vec::new()
            }
        });
        if buf.len() < len {
            buf.resize(len, 0);
        }
        Self { buf, len, budget }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.buf[..self.len]
    }
}

impl AsRef<[u8]> for PooledChunkBuf {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl Drop for PooledChunkBuf {
    fn drop(&mut self) {
        let buf = std::mem::take(&mut self.buf);
        if buf.capacity() > 0 && buf.capacity() <= MAX_POOLED_CHUNK_BYTES {
            let _ = CHUNK_BUF_POOL.try_with(|pool| {
                if let Ok(mut p) = pool.try_borrow_mut()
                    && p.len() < MAX_POOLED_CHUNKS_PER_THREAD
                    && let Some(charge) = goose_vector::ContainerMemory::try_retain_buffer(
                        self.budget.take(),
                        buf.capacity(),
                    )
                {
                    p.push((buf, charge));
                }
            });
        }
    }
}

pub(crate) mod test_internal {
    #[derive(Debug)]
    pub struct CachedFd {
        pub(crate) file: std::sync::Arc<std::fs::File>,
        pub(crate) referenced: std::sync::atomic::AtomicBool,
    }

    #[cfg(target_os = "linux")]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum DirectOpenError {
        Rejected,
        TransientFdExhausted,
    }

    #[derive(Debug)]
    pub struct FdPool {
        pub entries: Vec<std::sync::Arc<CachedFd>>,
        pub(crate) clock_hand: usize,
        pub(crate) capacity: usize,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct FileIdentity {
        #[cfg(unix)]
        pub(crate) dev_ino: (u64, u64),
        #[cfg(windows)]
        pub(crate) file_id: crate::windows_file::WindowsFileId,
        #[cfg(windows)]
        pub(crate) creation_time: u64,
        pub(crate) len: u64,
        pub(crate) modified: Option<std::time::SystemTime>,
    }
}
pub(crate) use test_internal::CachedFd;
#[cfg(target_os = "linux")]
pub(crate) use test_internal::DirectOpenError;
pub(crate) use test_internal::FdPool;
pub(crate) use test_internal::FileIdentity;

impl FdPool {
    pub(crate) fn of(io: &crate::IoGlobalContext) -> Arc<parking_lot::Mutex<Self>> {
        io.services.descriptors.clone()
    }

    pub(crate) fn for_limit(limit: Option<usize>) -> Self {
        // Reserve at least 3/4 of RLIMIT_NOFILE for rings, spill files, sockets and stdio.
        Self::with_capacity(limit.map_or(128, |limit| (limit / 4).clamp(8, 512)))
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: Vec::new(),
            clock_hand: 0,
            capacity: capacity.max(1),
        }
    }

    fn is_idle(entry: &Arc<CachedFd>) -> bool {
        Arc::strong_count(entry) == 1 && Arc::strong_count(&entry.file) == 1
    }

    fn pop_evict_candidate(&mut self) -> Option<Arc<CachedFd>> {
        let len = self.entries.len();
        if len == 0 {
            return None;
        }
        // Pass 1: Clock sweep preferring idle entries with `referenced == false`.
        for _ in 0..(len * 2) {
            let idx = self.clock_hand % self.entries.len();
            self.clock_hand = (idx + 1) % self.entries.len();
            if Self::is_idle(&self.entries[idx])
                && (Arc::weak_count(&self.entries[idx]) == 0
                    || !self.entries[idx].referenced.swap(false, Ordering::Relaxed))
            {
                let evicted = self.entries.swap_remove(idx);
                if !self.entries.is_empty() {
                    self.clock_hand %= self.entries.len();
                } else {
                    self.clock_hand = 0;
                }
                return Some(evicted);
            }
        }
        // Pass 2: Any idle entry (even if recently referenced).
        for offset in 0..self.entries.len() {
            let idx = (self.clock_hand + offset) % self.entries.len();
            if Self::is_idle(&self.entries[idx]) {
                let evicted = self.entries.swap_remove(idx);
                if !self.entries.is_empty() {
                    self.clock_hand = idx % self.entries.len();
                } else {
                    self.clock_hand = 0;
                }
                return Some(evicted);
            }
        }
        // Pass 3: All cached entries are actively in-flight; evict one from the pool so the pool
        // stays bounded while in-flight readers retain their own `Arc<File>` until completion.
        let idx = self.clock_hand % self.entries.len();
        let evicted = self.entries.swap_remove(idx);
        if !self.entries.is_empty() {
            self.clock_hand = idx % self.entries.len();
        } else {
            self.clock_hand = 0;
        }
        Some(evicted)
    }

    fn make_room_if_full(&mut self) -> Vec<Arc<CachedFd>> {
        let mut evicted = Vec::new();
        while self.entries.len() >= self.capacity {
            let Some(entry) = self.pop_evict_candidate() else {
                break;
            };
            evicted.push(entry);
        }
        evicted
    }

    fn purge_idle(&mut self) -> Vec<Arc<CachedFd>> {
        let mut evicted = Vec::new();
        let mut i = 0;
        while i < self.entries.len() {
            if Self::is_idle(&self.entries[i]) {
                evicted.push(self.entries.swap_remove(i));
            } else {
                i += 1;
            }
        }
        self.clock_hand = 0;
        evicted
    }

    fn insert(&mut self, entry: Arc<CachedFd>) -> Vec<Arc<CachedFd>> {
        let evicted = self.make_room_if_full();
        self.entries.push(entry);
        evicted
    }

    pub fn remove(&mut self, target: &Arc<CachedFd>) -> Option<Arc<CachedFd>> {
        let pos = self.entries.iter().position(|e| Arc::ptr_eq(e, target))?;
        let removed = self.entries.swap_remove(pos);
        if !self.entries.is_empty() {
            self.clock_hand %= self.entries.len();
        } else {
            self.clock_hand = 0;
        }
        Some(removed)
    }
}

pub(crate) fn is_fd_exhausted(err: &io::Error) -> bool {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        matches!(err.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = err;
        false
    }
}

fn open_with_pool_retry<F>(pool: &parking_lot::Mutex<FdPool>, mut open_fn: F) -> io::Result<File>
where
    F: FnMut() -> io::Result<File>,
{
    let evicted = pool.lock().make_room_if_full();
    drop(evicted);
    match open_fn() {
        Ok(file) => Ok(file),
        Err(err) if is_fd_exhausted(&err) => {
            let evicted = pool.lock().purge_idle();
            drop(evicted);
            open_fn()
        }
        Err(err) => Err(err),
    }
}

impl FileIdentity {
    #[cfg(windows)]
    pub fn from_file(file: &File, meta: &std::fs::Metadata) -> io::Result<Self> {
        Self::from_file_with(file, meta, file_handle_identity)
    }

    #[cfg(windows)]
    pub fn from_file_with<F>(file: &File, meta: &std::fs::Metadata, fetch_id: F) -> io::Result<Self>
    where
        F: FnOnce(&File) -> io::Result<WindowsFileId>,
    {
        Ok(Self {
            file_id: fetch_id(file)?,
            creation_time: meta.creation_time(),
            len: meta.len(),
            modified: meta.modified().ok(),
        })
    }

    #[cfg(not(windows))]
    fn from_file(_file: &File, meta: &std::fs::Metadata) -> io::Result<Self> {
        Ok(Self::from_metadata(meta))
    }

    #[cfg(not(windows))]
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        let dev_ino = { (meta.dev(), meta.ino()) };
        Self {
            #[cfg(unix)]
            dev_ino,
            len: meta.len(),
            modified: meta.modified().ok(),
        }
    }
}

#[derive(Debug, Default)]
struct SlotCache {
    cached: Weak<CachedFd>,
    live_file: Weak<File>,
}

impl SlotCache {
    fn fast_upgrade(&self) -> Option<Arc<File>> {
        if let Some(cached) = self.cached.upgrade() {
            if !cached.referenced.load(Ordering::Relaxed) {
                cached.referenced.store(true, Ordering::Relaxed);
            }
            return Some(Arc::clone(&cached.file));
        }
        // If Pass 3 evicted the pool entry while an in-flight I/O still held `Arc<File>`,
        // reuse that live descriptor instead of opening a duplicate FD for the same file.
        self.live_file.upgrade()
    }
}

#[derive(Debug)]
struct PooledFileSlot {
    path: PathBuf,
    identity: FileIdentity,
    slot: parking_lot::RwLock<SlotCache>,
    pool: Arc<parking_lot::Mutex<FdPool>>,
}

impl PooledFileSlot {
    fn new(
        path: PathBuf,
        identity: FileIdentity,
        initial: File,
        pool: Arc<parking_lot::Mutex<FdPool>>,
    ) -> Self {
        let file_arc = Arc::new(initial);
        let live_file = Arc::downgrade(&file_arc);
        let cached = Arc::new(CachedFd {
            file: file_arc,
            referenced: AtomicBool::new(true),
        });
        let weak = Arc::downgrade(&cached);
        let evicted = pool.lock().insert(cached);
        drop(evicted);
        Self {
            path,
            identity,
            slot: parking_lot::RwLock::new(SlotCache {
                cached: weak,
                live_file,
            }),
            pool,
        }
    }

    fn acquire(&self) -> io::Result<Arc<File>> {
        if let Some(file) = self.slot.read().fast_upgrade() {
            return Ok(file);
        }
        // Serialize reopen for this single file under `slot.write()` (lock order: slot -> pool)
        // so concurrent misses never thundering-herd duplicate FDs into the pool.
        let mut guard = self.slot.write();
        if let Some(file) = guard.fast_upgrade() {
            return Ok(file);
        }
        let file = open_with_pool_retry(&self.pool, || File::open(&self.path))?;
        self.verify_identity(FileIdentity::from_file(&file, &file.metadata()?)?)?;
        let file_arc = Arc::new(file);
        let live_file = Arc::downgrade(&file_arc);
        let cached = Arc::new(CachedFd {
            file: Arc::clone(&file_arc),
            referenced: AtomicBool::new(true),
        });
        let weak = Arc::downgrade(&cached);
        let evicted = self.pool.lock().insert(cached);
        drop(evicted);
        guard.cached = weak;
        guard.live_file = live_file;
        Ok(file_arc)
    }

    fn verify_identity(&self, actual: FileIdentity) -> io::Result<()> {
        if self.identity != actual {
            let message = format!(
                "File {} changed identity while open (expected {:?}, got {:?})",
                self.path.display(),
                self.identity,
                actual,
            );
            #[cfg(windows)]
            let message = IoError::cas_conflict(message);
            return Err(io::Error::new(io::ErrorKind::NotFound, message));
        }
        Ok(())
    }

    pub(crate) fn version(&self) -> exn::Result<(u64, u64), IoError> {
        #[cfg(windows)]
        let file = self
            .acquire()
            .map_err(|e| crate::local_access_error(&self.path, e))?;
        #[cfg(not(windows))]
        let Some(file) = self.slot.read().fast_upgrade() else {
            // An evicted Unix descriptor can be checked with a single stat.
            let meta = std::fs::metadata(&self.path)
                .map_err(|e| crate::local_access_error(&self.path, e))?;
            self.verify_identity(FileIdentity::from_metadata(&meta))
                .map_err(|e| crate::local_access_error(&self.path, e))?;
            return crate::object_store::local::metadata_version(&meta);
        };
        crate::object_store::local::file_handle_version_for_path(&self.path, &file)
    }
}

impl Drop for PooledFileSlot {
    fn drop(&mut self) {
        if let Some(cached) = self.slot.get_mut().cached.upgrade() {
            let removed = self.pool.lock().remove(&cached);
            drop(removed);
        }
    }
}

#[derive(Debug)]
enum FdBacking {
    Pinned(Arc<File>),
    Pooled(PooledFileSlot),
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct DirectFileState {
    path: PathBuf,
    identity: FileIdentity,
    slot: parking_lot::RwLock<SlotCache>,
    pool: Arc<parking_lot::Mutex<FdPool>>,
    rejected: AtomicBool,
}

#[cfg(target_os = "linux")]
impl DirectFileState {
    fn open_direct(&self) -> Result<Arc<File>, DirectOpenError> {
        if self.rejected.load(Ordering::Relaxed) {
            return Err(DirectOpenError::Rejected);
        }
        if let Some(file) = self.slot.read().fast_upgrade() {
            return Ok(file);
        }
        let mut guard = self.slot.write();
        if self.rejected.load(Ordering::Relaxed) {
            return Err(DirectOpenError::Rejected);
        }
        if let Some(file) = guard.fast_upgrade() {
            return Ok(file);
        }

        let file = match open_with_pool_retry(&self.pool, || {
            std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECT)
                .open(&self.path)
        }) {
            Ok(file) => file,
            Err(err) => {
                if is_fd_exhausted(&err) {
                    return Err(DirectOpenError::TransientFdExhausted);
                }
                self.rejected.store(true, Ordering::Relaxed);
                return Err(DirectOpenError::Rejected);
            }
        };
        let Ok(meta) = file.metadata() else {
            self.rejected.store(true, Ordering::Relaxed);
            return Err(DirectOpenError::Rejected);
        };
        if self.identity != FileIdentity::from_metadata(&meta) {
            self.rejected.store(true, Ordering::Relaxed);
            return Err(DirectOpenError::Rejected);
        }
        let file_arc = Arc::new(file);
        let live_file = Arc::downgrade(&file_arc);
        let cached = Arc::new(CachedFd {
            file: Arc::clone(&file_arc),
            referenced: AtomicBool::new(true),
        });
        let weak = Arc::downgrade(&cached);
        let evicted = self.pool.lock().insert(cached);
        drop(evicted);
        guard.cached = weak;
        guard.live_file = live_file;
        Ok(file_arc)
    }
}

#[cfg(target_os = "linux")]
impl Drop for DirectFileState {
    fn drop(&mut self) {
        if let Some(cached) = self.slot.get_mut().cached.upgrade() {
            let removed = self.pool.lock().remove(&cached);
            drop(removed);
        }
    }
}

#[derive(Debug)]
struct PreadFileInner {
    device: crate::local_io::Device,
    memory: Option<goose_vector::ContainerMemory>,
    backing: FdBacking,
    len: u64,
    #[cfg(target_os = "linux")]
    file_id: (u64, u64),
    #[cfg(target_os = "linux")]
    direct: Option<DirectFileState>,
    #[cfg(all(not(unix), not(windows)))]
    seek_lock: Arc<parking_lot::Mutex<()>>,
}

/// Thread-safe file reader using pooled positional reads.
/// Multiple worker threads can share an `Arc<SerializedFileReader<PreadFile>>` without
/// calling `dup()`, `File::open()`, or re-parsing Parquet footers per morsel, while keeping
/// total open OS file descriptors bounded across multi-thousand-file tables.
#[derive(Clone, Debug)]
pub struct PreadFile {
    // Keep cached descriptors shareable across tenants and the default handle allocation-free.
    tenant_device: Option<Arc<crate::local_io::Device>>,
    inner: Arc<PreadFileInner>,
}

impl PreadFile {
    /// Bind admission to this reader without changing other users of the descriptor.
    pub fn with_tenant(mut self, tenant: goose_ir::TenantTag) -> Self {
        self.tenant_device =
            (!tenant.is_default()).then(|| Arc::new(self.inner.device.clone().with_tenant(tenant)));
        self
    }

    pub fn version(&self) -> exn::Result<(u64, u64), IoError> {
        match &self.inner.backing {
            FdBacking::Pinned(file) => crate::object_store::local::file_handle_version(file),
            FdBacking::Pooled(slot) => slot.version(),
        }
    }

    pub fn open(path: &Path) -> exn::Result<Self, IoError> {
        Self::open_for_kind(path, false)
    }

    pub fn open_for_context(
        io: &crate::IoGlobalContext,
        path: &Path,
    ) -> exn::Result<Self, IoError> {
        Self::open_in_context(io, path, FdPool::of(io), false)
    }

    /// Opens a spill file, whose reads may use the device's reserved spill slots.
    pub(crate) fn open_spill(path: &Path) -> exn::Result<Self, IoError> {
        Self::open_for_kind(path, true)
    }

    /// Opens a spill file, whose reads may use the device's reserved spill slots,
    /// bound to an explicit [`crate::IoGlobalContext`].
    pub fn open_spill_for_context(
        io: &crate::IoGlobalContext,
        path: &Path,
    ) -> exn::Result<Self, IoError> {
        Self::open_in_context(io, path, FdPool::of(io), true)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn open_with_pool(
        path: &Path,
        pool: Arc<parking_lot::Mutex<FdPool>>,
    ) -> exn::Result<Self, IoError> {
        let io = crate::object_store::default_io();
        Self::open_with_device(
            path,
            pool,
            io.container_memory(),
            crate::local_io::Device::for_file,
        )
    }

    fn open_for_kind(path: &Path, spill: bool) -> exn::Result<Self, IoError> {
        let io = crate::object_store::default_io();
        Self::open_in_context(&io, path, FdPool::of(&io), spill)
    }

    fn open_in_context(
        io: &crate::IoGlobalContext,
        path: &Path,
        pool: Arc<parking_lot::Mutex<FdPool>>,
        spill: bool,
    ) -> exn::Result<Self, IoError> {
        Self::open_with_device(path, pool, io.container_memory(), |metadata| {
            if spill {
                crate::local_io::Device::for_spill_file_in(io, metadata)
            } else {
                crate::local_io::Device::for_file_in(io, metadata)
            }
        })
    }

    fn open_with_device(
        path: &Path,
        pool: Arc<parking_lot::Mutex<FdPool>>,
        memory: Option<goose_vector::ContainerMemory>,
        device_for: impl FnOnce(&std::fs::Metadata) -> crate::local_io::Device,
    ) -> exn::Result<Self, IoError> {
        let file = open_with_pool_retry(&pool, || File::open(path)).map_err(|e| {
            crate::execution_log::resource_error("data_file", "open", &e);
            crate::local_access_error(path, e)
        })?;
        let metadata = file
            .metadata()
            .map_err(|e| crate::local_access_error(path, e))?;
        let identity = FileIdentity::from_file(&file, &metadata)
            .map_err(|e| crate::local_access_error(path, e))?;
        #[cfg(target_os = "linux")]
        let direct = Some(DirectFileState {
            path: path.to_path_buf(),
            identity,
            slot: parking_lot::RwLock::new(SlotCache::default()),
            pool: Arc::clone(&pool),
            rejected: AtomicBool::new(false),
        });
        let backing = FdBacking::Pooled(PooledFileSlot::new(
            path.to_path_buf(),
            identity,
            file,
            pool,
        ));
        Ok(Self {
            tenant_device: None,
            inner: Arc::new(PreadFileInner {
                device: device_for(&metadata),
                memory,
                backing,
                len: metadata.len(),
                #[cfg(target_os = "linux")]
                file_id: identity.dev_ino,
                #[cfg(target_os = "linux")]
                direct,
                #[cfg(all(not(unix), not(windows)))]
                seek_lock: Arc::new(parking_lot::Mutex::new(())),
            }),
        })
    }

    pub fn from_file(file: Arc<File>) -> exn::Result<Self, IoError> {
        let io = crate::object_store::default_io();
        Self::from_file_for_context(&io, file)
    }

    pub fn from_file_for_context(
        io: &crate::IoGlobalContext,
        file: Arc<File>,
    ) -> exn::Result<Self, IoError> {
        let metadata = file
            .metadata()
            .map_err(|e| classify_pread_io_error("Failed to stat parquet file", e))?;
        Self::from_file_with_device(
            file,
            &metadata,
            crate::local_io::Device::for_file_in(io, &metadata),
            io.container_memory(),
        )
    }

    fn from_file_with_device(
        file: Arc<File>,
        metadata: &std::fs::Metadata,
        device: crate::local_io::Device,
        memory: Option<goose_vector::ContainerMemory>,
    ) -> exn::Result<Self, IoError> {
        #[cfg(target_os = "linux")]
        let file_id = { (metadata.dev(), metadata.ino()) };
        Ok(Self {
            tenant_device: None,
            inner: Arc::new(PreadFileInner {
                device,
                memory,
                backing: FdBacking::Pinned(file),
                len: metadata.len(),
                #[cfg(target_os = "linux")]
                file_id,
                #[cfg(target_os = "linux")]
                direct: None,
                #[cfg(all(not(unix), not(windows)))]
                seek_lock: Arc::new(parking_lot::Mutex::new(())),
            }),
        })
    }

    pub fn container_memory(&self) -> Option<goose_vector::ContainerMemory> {
        self.inner.memory.clone()
    }

    pub(crate) fn buffered_handle(&self) -> io::Result<Arc<File>> {
        match &self.inner.backing {
            FdBacking::Pinned(file) => Ok(Arc::clone(file)),
            FdBacking::Pooled(slot) => slot.acquire(),
        }
    }

    fn parquet_handle(&self) -> ParquetResult<Arc<File>> {
        self.buffered_handle().map_err(|error| {
            if let Some(cause) = error.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
                return ParquetError::External(Box::new(cause.clone()));
            }
            error.into()
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn buffered_file(&self) -> io::Result<Arc<File>> {
        self.buffered_handle()
    }

    pub(crate) fn device(&self) -> &crate::local_io::Device {
        self.tenant_device.as_deref().unwrap_or(&self.inner.device)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn file_id(&self) -> (u64, u64) {
        self.inner.file_id
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn direct_file(&self) -> Result<Arc<File>, DirectOpenError> {
        self.inner
            .direct
            .as_ref()
            .ok_or(DirectOpenError::Rejected)?
            .open_direct()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn mark_direct_rejected(&self) {
        if let Some(direct) = &self.inner.direct {
            direct.rejected.store(true, Ordering::Relaxed);
        }
    }

    pub fn read_column_chunk(
        &self,
        start: u64,
        len: usize,
    ) -> exn::Result<ColumnChunkSlice, IoError> {
        self.read_bytes_at(start, len)
            .map(|bytes| ColumnChunkSlice::from_bytes(bytes, start, self.inner.len))
    }

    pub(crate) fn read_bytes_at(&self, start: u64, len: usize) -> exn::Result<Bytes, IoError> {
        self.get_bytes(start, len).map_err(|e| {
            if let ParquetError::External(err) = &e
                && let Some(io) = err.downcast_ref::<IoError>() { return io.clone(); }
            if matches!(&e, ParquetError::EOF(_)) || matches!(&e, ParquetError::External(inner) if inner.downcast_ref::<io::Error>().is_some_and(|e| e.kind() == io::ErrorKind::UnexpectedEof)) {
                return IoError::data_corruption(format!("Truncated file range at offset {start} (requested {len} bytes): {e}"));
            }
            IoError::transport(format!(
                "Failed to pread file range [{start}..+{}): {e}",
                len
            ))
        }).map_err(Into::into)
    }

    fn pread_into(&self, file: &File, start: u64, dst: &mut [u8]) -> io::Result<()> {
        #[cfg(unix)]
        {
            std::os::unix::fs::FileExt::read_exact_at(file, dst, start)
        }
        #[cfg(windows)]
        {
            read_exact_at_windows(file, start, dst)
        }
        #[cfg(all(not(unix), not(windows)))]
        {
            let _g = self.inner.seek_lock.lock();
            let mut f = file;
            io::Seek::seek(&mut f, io::SeekFrom::Start(start))?;
            f.read_exact(dst)
        }
    }

    /// Reads exactly `dst.len()` bytes starting at `start` using positional I/O without mutating
    /// any shared file cursor.
    pub fn read_exact_at(&self, start: u64, dst: &mut [u8]) -> exn::Result<(), IoError> {
        let end = start
            .checked_add(dst.len() as u64)
            .ok_or_else(|| IoError::data_corruption("PreadFile read offset overflow"))?;
        if end > self.inner.len {
            exn::bail!(IoError::data_corruption(format!(
                "PreadFile read [{start}..{end}) exceeds file length {}",
                self.inner.len
            )));
        }
        if dst.is_empty() {
            return Ok(());
        }
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        let _permit = self.device().acquire(dst.len())?;
        let file = self.buffered_handle().map_err(|e| {
            if let Some(cause) = e.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
                return exn::Exn::new(cause.clone());
            }
            exn::Exn::new(IoError::transport(format!(
                "Failed to acquire file handle for positional read at [{start}..{end}): {e}"
            )))
        })?;
        self.pread_into(file.as_ref(), start, dst).map_err(|e| {
            exn::Exn::new(classify_pread_io_error(
                &format!("Failed positional read at [{start}..{end})"),
                e,
            ))
        })
    }
}

/// Classify OS/media errors (`EIO`, `ESTALE`, `EAGAIN`, etc.) as retryable `Transport`,
/// while preserving `DataCorruption` strictly for truncation (`UnexpectedEof`).
pub(crate) fn classify_pread_io_error(context: &str, err: io::Error) -> IoError {
    if err.kind() == io::ErrorKind::UnexpectedEof {
        IoError::data_corruption(format!("{context}: {err}"))
    } else {
        IoError::transport(format!("{context}: {err}"))
    }
}

#[cfg(unix)]
fn read_at_some(file: &File, offset: u64, dst: &mut [u8]) -> io::Result<usize> {
    loop {
        match file.read_at(dst, offset) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => return other,
        }
    }
}

#[cfg(windows)]
fn read_exact_at_windows(file: &File, mut offset: u64, mut dst: &mut [u8]) -> io::Result<()> {
    while !dst.is_empty() {
        match file.seek_read(dst, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                ));
            }
            Ok(n) => {
                offset = offset.checked_add(n as u64).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "offset overflow")
                })?;
                dst = &mut dst[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub struct PreadStream {
    device: crate::local_io::Device,
    file: Arc<File>,
    pos: u64,
    end: u64,
    #[cfg(all(not(unix), not(windows)))]
    seek_lock: Arc<parking_lot::Mutex<()>>,
}

impl Read for PreadStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.end || buf.is_empty() {
            return Ok(0);
        }
        let max_len = (self.end - self.pos).min(buf.len() as u64) as usize;
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        let _permit = self
            .device
            .acquire(max_len)
            .map_err(|e| io::Error::other((*e).clone()))?;
        let slice = &mut buf[..max_len];
        #[cfg(unix)]
        let n = read_at_some(&self.file, self.pos, slice)?;
        #[cfg(windows)]
        let n = std::os::windows::fs::FileExt::seek_read(self.file.as_ref(), slice, self.pos)?;
        #[cfg(all(not(unix), not(windows)))]
        let n = {
            let _g = self.seek_lock.lock();
            let mut f = self.file.as_ref();
            f.seek(io::SeekFrom::Start(self.pos))?;
            f.read(slice)?
        };
        self.pos += n as u64;
        Ok(n)
    }
}

impl Length for PreadFile {
    fn len(&self) -> u64 {
        self.inner.len
    }
}

impl ChunkReader for PreadFile {
    type T = BufReader<PreadStream>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.inner.len {
            return Err(ParquetError::EOF(format!(
                "Read start {start} exceeds file length {}",
                self.inner.len
            )));
        }
        let file = self.parquet_handle()?;
        Ok(BufReader::with_capacity(
            512,
            PreadStream {
                device: self.device().clone(),
                file,
                pos: start,
                end: self.inner.len,
                #[cfg(all(not(unix), not(windows)))]
                seek_lock: Arc::clone(&self.inner.seek_lock),
            },
        ))
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let end = start
            .checked_add(length as u64)
            .ok_or_else(|| ParquetError::General("Byte range overflow".into()))?;
        if end > self.inner.len {
            return Err(ParquetError::EOF(format!(
                "Requested bytes [{start}..{end}) beyond file length {}",
                self.inner.len
            )));
        }
        if length == 0 {
            return Ok(Bytes::new());
        }
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        let _permit = self
            .device()
            .acquire(length)
            .map_err(|e| ParquetError::External(Box::new((*e).clone())))?;
        let file = self.parquet_handle()?;
        let mut pooled = PooledChunkBuf::acquire(length, self.inner.memory.clone());
        self.pread_into(file.as_ref(), start, pooled.as_mut_slice())?;
        Ok(Bytes::from_owner(pooled))
    }
}

pub use goose_parquet::ColumnChunkSlice;

impl goose_parquet::ChunkRangeReader for PreadFile {
    fn read_column_chunk(&self, start: u64, len: usize) -> exn::Result<ColumnChunkSlice, IoError> {
        self.read_column_chunk(start, len)
    }
}
