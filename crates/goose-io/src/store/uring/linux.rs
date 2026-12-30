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

mod batch;
mod ring_ops;
mod strategy;

use std::alloc::Layout;
use std::alloc::alloc;
use std::alloc::dealloc;
use std::alloc::handle_alloc_error;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use io_uring::IoUring;
use parking_lot::Mutex;
pub use strategy::ScanStrategyCache;
#[cfg(feature = "test-utils")]
pub use strategy::select_probe_offset;

use crate::IoError;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::uring::ColumnRangeReq;
use crate::uring::DIRECT_ALIGN;
use crate::uring::LocalIoMode;
use crate::uring::linux::ring_ops::SlotEntry;

const MAX_POOLED_ALIGNED_BUFS_PER_THREAD: usize = 16;
const MAX_POOLED_ALIGNED_BYTES: usize = 16 * 1024 * 1024;
const MAX_DIRECT_SEEN_ENTRIES: usize = 1024;

pub(crate) struct LinuxUringPool {
    idle: Mutex<Vec<LocalUring>>,
    limit: usize,
    pub(crate) direct_seen: Mutex<DirectSeenTracker>,
    pub(crate) unavailable: AtomicBool,
}

impl LinuxUringPool {
    pub(crate) fn new(cores: usize) -> Self {
        Self {
            idle: Mutex::default(),
            limit: cores.clamp(4, 256),
            direct_seen: Mutex::default(),
            unavailable: AtomicBool::new(false),
        }
    }
}

#[derive(Default)]
pub(crate) struct DirectSeenTracker {
    set: HashSet<(u64, u64)>,
    order: VecDeque<(u64, u64)>,
}

impl DirectSeenTracker {
    pub(crate) fn contains(&self, fid: (u64, u64)) -> bool {
        self.set.contains(&fid)
    }

    pub(crate) fn insert(&mut self, fid: (u64, u64)) {
        if self.set.insert(fid) {
            self.order.push_back(fid);
            while self.set.len() > MAX_DIRECT_SEEN_ENTRIES {
                if let Some(evicted) = self.order.pop_front() {
                    self.set.remove(&evicted);
                }
            }
        }
    }

    pub(crate) fn remove(&mut self, fid: (u64, u64)) {
        if self.set.remove(&fid) {
            self.order.retain(|&x| x != fid);
        }
    }
}

/// Whether an earlier `io_uring_setup` or opcode probe proved `io_uring` unusable for the
/// rest of this runtime. Local scans then read through `PreadFile`.
#[cfg(feature = "test-utils")]
pub fn uring_unavailable() -> bool {
    let io = crate::object_store::ambient_io();
    uring_unavailable_in(&io)
}

pub fn uring_unavailable_in(io: &crate::IoGlobalContext) -> bool {
    io.services.rings.unavailable.load(Ordering::Relaxed)
}

pub(crate) fn align_down_u64(v: u64, align: u64) -> u64 {
    v & !(align - 1)
}

pub(crate) fn align_up_u64(v: u64, align: u64) -> Option<u64> {
    v.checked_add(align - 1).map(|x| x & !(align - 1))
}

fn align_up_usize(v: usize, align: usize) -> Option<usize> {
    v.checked_add(align - 1).map(|x| x & !(align - 1))
}

/// 4096-byte aligned DMA buffer recycled through a thread-local pool charged to
/// `ContainerMemory`, so completed `io_uring` reads wrap into `Bytes::from_owner` with zero
/// copies.
pub(crate) struct AlignedChunkBuf {
    ptr: NonNull<u8>,
    cap: usize,
    budget: Option<goose_vector::ContainerMemory>,
}

// SAFETY: `AlignedChunkBuf` uniquely owns its heap allocation and never aliases it across
// threads. Moving it to another thread (e.g. inside `Bytes` or `InFlightSlot`) is sound.
unsafe impl Send for AlignedChunkBuf {}

struct IdleAlignedBuf {
    ptr: NonNull<u8>,
    cap: usize,
    _charge: goose_vector::RetainedBuffer,
}

impl Drop for IdleAlignedBuf {
    fn drop(&mut self) {
        if self.cap == 0 {
            return;
        }
        // SAFETY: `self.ptr` was allocated with `(self.cap, DIRECT_ALIGN)` and `self.cap > 0`.
        unsafe {
            let layout = Layout::from_size_align_unchecked(self.cap, DIRECT_ALIGN);
            dealloc(self.ptr.as_ptr(), layout);
        }
    }
}

thread_local! {
    static ALIGNED_BUF_POOL: RefCell<Vec<IdleAlignedBuf>> = const { RefCell::new(Vec::new()) };
}

impl AlignedChunkBuf {
    pub(crate) fn empty() -> Self {
        Self {
            ptr: NonNull::dangling(),
            cap: 0,
            budget: None,
        }
    }

    pub(crate) fn acquire(min_len: usize) -> exn::Result<Self, IoError> {
        let cap = align_up_usize(min_len.max(DIRECT_ALIGN), DIRECT_ALIGN)
            .ok_or_else(|| IoError::overflow("Aligned buffer size overflow"))?;
        if cap > isize::MAX as usize - DIRECT_ALIGN {
            exn::bail!(IoError::overflow("Aligned buffer exceeds address space"));
        }

        let reused = ALIGNED_BUF_POOL.with(|pool| {
            let mut p = pool.borrow_mut();
            let idx = p
                .iter()
                .enumerate()
                .filter(|(_, b)| b.cap >= cap && b.cap <= cap.saturating_mul(2))
                .min_by_key(|(_, b)| b.cap)
                .map(|(i, _)| i)?;
            let mut idle = p.swap_remove(idx);
            let ptr = idle.ptr;
            let idle_cap = idle.cap;
            // Disarm deallocation while letting `idle._charge` drop and release its retention.
            idle.cap = 0;
            drop(idle);
            Some((ptr, idle_cap))
        });

        if let Some((ptr, idle_cap)) = reused {
            return Ok(Self {
                ptr,
                cap: idle_cap,
                budget: goose_vector::ContainerMemory::current(),
            });
        }

        let layout = Layout::from_size_align(cap, DIRECT_ALIGN)
            .map_err(|_| IoError::overflow("Invalid aligned buffer layout"))?;
        // SAFETY: `cap >= DIRECT_ALIGN > 0` and `cap <= isize::MAX - DIRECT_ALIGN`.
        let raw = unsafe { alloc(layout) };
        let Some(ptr) = NonNull::new(raw) else {
            handle_alloc_error(layout);
        };
        Ok(Self {
            ptr,
            cap,
            budget: goose_vector::ContainerMemory::current(),
        })
    }

    pub(crate) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }
}

impl Drop for AlignedChunkBuf {
    fn drop(&mut self) {
        if self.cap == 0 {
            return;
        }
        let ptr = self.ptr;
        let cap = self.cap;
        self.cap = 0;
        if cap <= MAX_POOLED_ALIGNED_BYTES {
            let retained = ALIGNED_BUF_POOL.try_with(|pool| {
                if let Ok(mut p) = pool.try_borrow_mut()
                    && p.len() < MAX_POOLED_ALIGNED_BUFS_PER_THREAD
                    && let Some(charge) =
                        goose_vector::ContainerMemory::try_retain_buffer(self.budget.take(), cap)
                {
                    p.push(IdleAlignedBuf {
                        ptr,
                        cap,
                        _charge: charge,
                    });
                    return true;
                }
                false
            });
            if matches!(retained, Ok(true)) {
                return;
            }
        }
        // SAFETY: `ptr` was allocated with `(cap, DIRECT_ALIGN)` and `cap > 0`.
        unsafe {
            let layout = Layout::from_size_align_unchecked(cap, DIRECT_ALIGN);
            dealloc(ptr.as_ptr(), layout);
        }
    }
}

/// Zero-copy owner passed to `Bytes::from_owner` after the kernel has written at least
/// `head_trim + user_len` bytes into `buf`.
pub(crate) struct AlignedChunkSlice {
    pub(crate) buf: AlignedChunkBuf,
    pub(crate) head_trim: usize,
    pub(crate) user_len: usize,
}

impl AsRef<[u8]> for AlignedChunkSlice {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        debug_assert!(self.head_trim + self.user_len <= self.buf.cap);
        // SAFETY: `AlignedChunkSlice` is constructed only after verifying that kernel DMA
        // initialized at least `head_trim + user_len` bytes starting at `buf.as_ptr()`.
        unsafe { std::slice::from_raw_parts(self.buf.as_ptr().add(self.head_trim), self.user_len) }
    }
}

/// Identifier for one submitted batch of spans on a [`LocalUring`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct BatchId {
    pub(crate) ring_id: u64,
    pub(crate) sequence: u64,
}

// A handle can outlive the checkout, even when the same kernel ring is reused.
static NEXT_RING_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_ring_id() -> u64 {
    NEXT_RING_ID.fetch_add(1, Ordering::Relaxed)
}

/// Handle returned by [`PooledUring::submit_batch`] to reap or discard the batch later.
pub struct UringBatchHandle {
    pub(crate) batch_id: BatchId,
    pub(crate) file: PreadFile,
    pub(crate) file_len: u64,
    pub(crate) slot_indices: Vec<usize>,
    /// Column chunks that exceeded `MAX_URING_CHUNK_BYTES` or did not fit in speculative
    /// slots. They are simply omitted from the prefetched map and loaded on demand if
    /// needed.
    pub(crate) deferred: Vec<ColumnRangeReq>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileIoStrategy {
    DirectUring,
    BufferedUring,
    BypassToPread,
}

/// Exclusive single-owner `io_uring` instance. `Send` because no `SINGLE_ISSUER` flag is set
/// and every mutation goes through `&mut self`.
pub struct LocalUring {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) io: Arc<crate::IoGlobalContext>,
    pub(crate) ring: IoUring,
    pub(crate) slots: Vec<SlotEntry>,
    pub(crate) in_flight: usize,
    pub(crate) poisoned: bool,
    pub(crate) ring_id: u64,
    pub(crate) next_batch_id: u64,
    pub(crate) mode: LocalIoMode,
    /// Per-file `(dev, ino)` I/O strategy cached for this ring's scan checkout.
    pub(crate) strategy_cache: HashMap<(u64, u64), FileIoStrategy>,
    /// Optional per-scan cache shared across all drivers of the active table scan.
    pub(crate) shared_strategy_cache: Option<ScanStrategyCache>,
}

const _: () = {
    fn assert_send<T: Send>() {}
    let _ = assert_send::<LocalUring>;
};

impl Drop for LocalUring {
    fn drop(&mut self) {
        self.drain_all_in_flight();
    }
}

/// Checkout guard returning a [`LocalUring`] to the originating pool on drop.
pub struct PooledUring {
    pool: Arc<LinuxUringPool>,
    inner: Option<LocalUring>,
}

impl PooledUring {
    #[cfg(feature = "test-utils")]
    pub fn acquire_with_mode(mode: LocalIoMode) -> Option<Self> {
        Self::acquire_with_mode_and_cache(mode, None)
    }

    #[cfg(feature = "test-utils")]
    pub fn slot_counts(&self) -> (usize, usize) {
        let ring = self.inner.as_ref().expect("PooledUring active");
        (ring.active_slots(), ring.in_flight)
    }

    #[cfg(feature = "test-utils")]
    pub fn acquire_with_mode_and_cache(
        mode: LocalIoMode,
        shared_strategy_cache: Option<ScanStrategyCache>,
    ) -> Option<Self> {
        let host = match &shared_strategy_cache {
            Some(cache) => Arc::clone(&cache.host),
            None => crate::object_store::ambient_host(),
        };
        let io = match &shared_strategy_cache {
            Some(cache) => Arc::clone(&cache.io),
            None => crate::IoGlobalContext::of(&host),
        };
        Self::acquire_for_host(host, io, mode, shared_strategy_cache)
    }

    pub fn acquire_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        mode: LocalIoMode,
        shared_strategy_cache: Option<ScanStrategyCache>,
    ) -> Option<Self> {
        if mode == LocalIoMode::Pread {
            return None;
        }
        let pool = io.services.rings.clone();
        let idle = pool.idle.lock().pop();
        let ring = if let Some(mut ring) = idle {
            ring.reset_for_checkout(host, io, mode, shared_strategy_cache);
            ring
        } else {
            LocalUring::try_new(&pool, host, io, mode, shared_strategy_cache)?
        };
        Some(Self {
            pool,
            inner: Some(ring),
        })
    }

    pub fn should_use_uring(&mut self, file: &PreadFile, first_offset: u64) -> bool {
        self.inner
            .as_mut()
            .is_some_and(|r| r.strategy_for(file, first_offset) != FileIoStrategy::BypassToPread)
    }

    pub fn submit_batch(
        &mut self,
        file: &PreadFile,
        reqs: Vec<ColumnRangeReq>,
        speculative: bool,
        budget_bytes: usize,
    ) -> exn::Result<UringBatchHandle, IoError> {
        self.inner
            .as_mut()
            .expect("PooledUring active")
            .submit_batch(file, reqs, speculative, budget_bytes)
    }

    pub fn reap_batch(
        &mut self,
        handle: UringBatchHandle,
        include_deferred: bool,
    ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
        self.inner
            .as_mut()
            .expect("PooledUring active")
            .reap_batch(handle, include_deferred)
    }

    pub fn read_ranges_blocking(
        &mut self,
        file: &PreadFile,
        reqs: Vec<ColumnRangeReq>,
        budget_bytes: usize,
        include_deferred: bool,
    ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
        self.inner
            .as_mut()
            .expect("PooledUring active")
            .read_ranges_blocking_budgeted(file, reqs, budget_bytes, include_deferred)
    }

    pub fn discard_batch(&mut self, handle: UringBatchHandle) {
        if let Some(ring) = self.inner.as_mut() {
            ring.discard_batch(handle);
        }
    }
}

impl Drop for PooledUring {
    fn drop(&mut self) {
        if let Some(mut ring) = self.inner.take() {
            ring.drain_all_in_flight();
            if !ring.poisoned && ring.in_flight == 0 {
                ring.strategy_cache.clear();
                ring.shared_strategy_cache = None;
                let mut pool = self.pool.idle.lock();
                if pool.len() < self.pool.limit {
                    pool.push(ring);
                }
            }
        }
    }
}
