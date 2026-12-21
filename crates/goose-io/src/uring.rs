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

//! Driver-local Linux `io_uring` asynchronous file reader with optional `O_DIRECT` bypass.
//!
//! Each scan driver checks out an exclusive [`PooledUring`] (`Send`, no cross-thread locking)
//! from a bounded process-wide pool so quantum-scheduled drivers can migrate across worker
//! threads without sharing a ring or re-running `io_uring_setup` per scan.
//!
//! Safety invariants for all in-flight kernel DMA buffers:
//! - Every submitted SQE transfers ownership of its `AlignedChunkBuf`, `Arc<File>`, and
//!   `WeightedIoPermit<'static>` into a slot in `LocalUring::slots`, addressed by a
//!   generation-tagged `user_data`.
//! - Neither early `?` returns, `LIMIT` exits, `QueryDeadline` expirations, nor panics can drop an
//!   `AlignedChunkBuf` or close an `Arc<File>` while the kernel still holds an in-flight SQE:
//!   `discard_batch` and `Drop` submit `AsyncCancel` and wait for every in-flight CQE before
//!   releasing any buffer or file descriptor. If an unrecoverable ring error prevents draining, the
//!   remaining in-flight buffers are leaked rather than freed.

/// User-selectable local Parquet I/O backend mode (`GOOSE_LOCAL_IO`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalIoMode {
    /// Use `io_uring` on Linux: `O_DIRECT` for large cold files (`>= 8 MiB` when the page-cache
    /// probe reports not resident and the filesystem supports `O_DIRECT`), buffered `io_uring`
    /// for small or warm files, and automatic fallback to `PreadFile` if `io_uring` is disabled.
    Auto,
    /// Force `O_DIRECT` with `io_uring` (falls back to buffered if the filesystem rejects it).
    UringDirect,
    /// Force buffered `io_uring` (never opens or reads with `O_DIRECT`).
    UringBuffered,
    /// Disable `io_uring` and use legacy synchronous `PreadFile`.
    Pread,
}

impl LocalIoMode {
    pub(crate) fn from_env() -> Self {
        match goose_ir::GlobalContext::current().env_var("GOOSE_LOCAL_IO") {
            Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
                "" | "auto" => Self::Auto,
                "uring_direct" | "direct" => Self::UringDirect,
                "uring_buffered" | "buffered" | "uring" => Self::UringBuffered,
                "pread" | "off" | "disabled" => Self::Pread,
                _ => Self::Auto,
            },
            None => Self::Auto,
        }
    }
}

/// A single requested column-chunk byte range within a local Parquet file.
#[cfg_attr(
    all(not(target_os = "linux"), not(feature = "test-utils")),
    expect(
        dead_code,
        reason = "Range fields are consumed by the Linux io_uring backend"
    )
)]
#[derive(Debug, Clone, Copy)]
pub struct ColumnRangeReq {
    pub col_idx: usize,
    pub start: u64,
    pub len: usize,
}

/// Coalesced physical disk span covering one or more [`ColumnRangeReq`]s.
#[cfg(any(target_os = "linux", feature = "test-utils"))]
#[derive(Debug, Clone)]
pub struct CoalescedSpan {
    pub start: u64,
    pub len: usize,
    /// `(col_idx, rel_offset_in_span, col_len)` for zero-copy `Bytes::slice` extraction.
    pub slices: Vec<(usize, usize, usize)>,
}

pub const COALESCE_MAX_GAP_BYTES: u64 = 16 * 1024;
pub const DIRECT_ALIGN: usize = 4096;

/// Every coalesced span can add a partial block at either end. Each additional
/// column either starts another span or adds at most one coalescing gap.
pub fn local_read_budget(bytes: u64, columns: usize) -> u64 {
    if bytes == 0 || columns == 0 {
        return bytes;
    }
    let padding = 2 * (DIRECT_ALIGN as u64 - 1);
    bytes
        .saturating_add(padding)
        .saturating_add(((columns - 1) as u64).saturating_mul(COALESCE_MAX_GAP_BYTES.max(padding)))
}

#[cfg(any(target_os = "linux", feature = "test-utils"))]
pub const COALESCE_MAX_SPAN_BYTES: usize = 4 * 1024 * 1024;
/// Single chunks above this cap bypass `io_uring` pooling and fall back to `PreadFile`.
#[cfg(any(target_os = "linux", feature = "test-utils"))]
pub const MAX_URING_CHUNK_BYTES: usize = 16 * 1024 * 1024;
/// Minimum file size for `Auto` mode to consider `O_DIRECT` (keeps small dimension tables cached).
pub const DIRECT_MIN_FILE_BYTES: u64 = 8 * 1024 * 1024;

/// Whether an `io_uring_setup` failure with OS error `errno` holds for the life of the process.
///
/// A kernel without `io_uring` (`ENOSYS`) and a sandbox or sysctl policy that denies it (`EPERM`,
/// `EACCES`) never change while the process runs. Locked-memory or descriptor pressure (`ENOMEM`,
/// `EMFILE`, `ENFILE`) can clear, so those fail only the current checkout.
#[cfg(target_os = "linux")]
pub fn is_permanent_uring_unavailable_errno(errno: i32) -> bool {
    matches!(errno, libc::ENOSYS | libc::EPERM | libc::EACCES)
}

/// Coalesces nearby column ranges into contiguous spans while respecting the span cap.
#[cfg(any(target_os = "linux", feature = "test-utils"))]
pub fn coalesce_column_ranges(
    mut reqs: Vec<ColumnRangeReq>,
    gap_limit: u64,
) -> (Vec<CoalescedSpan>, Vec<ColumnRangeReq>) {
    let mut deferred_large = Vec::new();
    reqs.retain(|r| {
        if r.len == 0 {
            false
        } else if r.len > MAX_URING_CHUNK_BYTES {
            deferred_large.push(*r);
            false
        } else {
            true
        }
    });
    reqs.sort_unstable_by_key(|r| (r.start, r.col_idx));

    let mut spans: Vec<CoalescedSpan> = Vec::with_capacity(reqs.len());
    for req in reqs {
        let Some(req_end) = req.start.checked_add(req.len as u64) else {
            deferred_large.push(req);
            continue;
        };
        if let Some(last) = spans.last_mut() {
            let last_end = last.start + last.len as u64;
            let merged_end = last_end.max(req_end);
            let merged_len = merged_end.saturating_sub(last.start);
            if req.start <= last_end.saturating_add(gap_limit)
                && merged_len <= COALESCE_MAX_SPAN_BYTES as u64
            {
                let rel = (req.start - last.start) as usize;
                last.len = merged_len as usize;
                last.slices.push((req.col_idx, rel, req.len));
                continue;
            }
        }
        spans.push(CoalescedSpan {
            start: req.start,
            len: req.len,
            slices: vec![(req.col_idx, 0, req.len)],
        });
    }
    (spans, deferred_large)
}

#[cfg(target_os = "linux")]
pub mod imp {
    use std::alloc::Layout;
    use std::alloc::alloc;
    use std::alloc::dealloc;
    use std::alloc::handle_alloc_error;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::collections::VecDeque;
    use std::fs::File;
    use std::io;
    use std::os::fd::AsRawFd;
    use std::ptr::NonNull;
    use std::sync::Arc;
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use bytes::Bytes;
    use goose_vector::io_scheduler::WeightedIoPermit;
    use io_uring::IoUring;
    use io_uring::opcode;
    use io_uring::types;
    use parking_lot::Mutex;

    use super::COALESCE_MAX_GAP_BYTES;
    use super::CoalescedSpan;
    use super::ColumnRangeReq;
    use super::DIRECT_ALIGN;
    use super::DIRECT_MIN_FILE_BYTES;
    use super::LocalIoMode;
    use super::coalesce_column_ranges;
    use super::is_permanent_uring_unavailable_errno;
    use crate::error::IoError;
    use crate::pread::ColumnChunkSlice;
    use crate::pread::PreadFile;

    const RING_ENTRIES: u32 = 64;
    /// Reserve half the ring for demand batches so speculative lookahead never starves them.
    const MAX_SPECULATIVE_SLOTS: usize = 24;
    const MAX_POOLED_ALIGNED_BUFS_PER_THREAD: usize = 16;
    const MAX_POOLED_ALIGNED_BYTES: usize = 16 * 1024 * 1024;
    const MAX_DIRECT_SEEN_ENTRIES: usize = 1024;
    const CANCEL_USER_DATA: u64 = u64::MAX;

    /// Set once `io_uring` is known to be permanently unusable in this process, so later
    /// checkouts return `None` without issuing another failing `io_uring_setup`.
    static URING_UNAVAILABLE: AtomicBool = AtomicBool::new(false);
    static RING_POOL: OnceLock<Mutex<Vec<LocalUring>>> = OnceLock::new();
    static DIRECT_SEEN: OnceLock<Mutex<DirectSeenTracker>> = OnceLock::new();

    #[derive(Default)]
    struct DirectSeenTracker {
        set: HashSet<(u64, u64)>,
        order: VecDeque<(u64, u64)>,
    }

    impl DirectSeenTracker {
        fn contains(&self, fid: (u64, u64)) -> bool {
            self.set.contains(&fid)
        }

        fn insert(&mut self, fid: (u64, u64)) {
            if self.set.insert(fid) {
                self.order.push_back(fid);
                while self.set.len() > MAX_DIRECT_SEEN_ENTRIES {
                    if let Some(evicted) = self.order.pop_front() {
                        self.set.remove(&evicted);
                    }
                }
            }
        }

        fn remove(&mut self, fid: (u64, u64)) {
            if self.set.remove(&fid) {
                self.order.retain(|&x| x != fid);
            }
        }
    }

    fn direct_seen() -> &'static Mutex<DirectSeenTracker> {
        DIRECT_SEEN.get_or_init(|| Mutex::new(DirectSeenTracker::default()))
    }

    fn direct_cache_warm_budget_bytes() -> u64 {
        goose_ir::GlobalContext::current()
            .memory_capacity_bytes()
            .map_or(0, |bytes| (bytes as u64) / 4)
    }

    /// Resolves the final automatic I/O strategy for a probed file.
    ///
    /// First-time cold scans use `O_DIRECT` so single-shot cold-cache scans avoid
    /// page-cache churn and double copies. If a later scan in the same process sees
    /// the same file still cold and the file fits within one quarter of host RAM,
    /// promote it to buffered `io_uring` so repeated interactive queries populate
    /// the OS page cache instead of re-reading from disk on every run.
    fn resolve_auto_strategy(
        fid: (u64, u64),
        file_len: u64,
        probed: FileIoStrategy,
    ) -> FileIoStrategy {
        match probed {
            FileIoStrategy::BypassToPread => {
                direct_seen().lock().remove(fid);
                FileIoStrategy::BypassToPread
            }
            FileIoStrategy::DirectUring => {
                let budget = direct_cache_warm_budget_bytes();
                let mut seen = direct_seen().lock();
                if seen.contains(fid) {
                    if file_len <= budget {
                        FileIoStrategy::BufferedUring
                    } else {
                        FileIoStrategy::DirectUring
                    }
                } else {
                    seen.insert(fid);
                    FileIoStrategy::DirectUring
                }
            }
            FileIoStrategy::BufferedUring => FileIoStrategy::BufferedUring,
        }
    }

    /// Whether an earlier `io_uring_setup` or opcode probe proved `io_uring` unusable for the
    /// rest of the process. Local scans then read through `PreadFile`.
    pub fn uring_unavailable() -> bool {
        URING_UNAVAILABLE.load(Ordering::Relaxed)
    }

    fn ring_pool() -> &'static Mutex<Vec<LocalUring>> {
        RING_POOL.get_or_init(|| Mutex::new(Vec::new()))
    }

    fn max_pooled_rings() -> usize {
        goose_ir::GlobalContext::current()
            .available_parallelism()
            .clamp(4, 256)
    }

    fn align_down_u64(v: u64, align: u64) -> u64 {
        v & !(align - 1)
    }

    fn align_up_u64(v: u64, align: u64) -> Option<u64> {
        v.checked_add(align - 1).map(|x| x & !(align - 1))
    }

    fn align_up_usize(v: usize, align: usize) -> Option<usize> {
        v.checked_add(align - 1).map(|x| x & !(align - 1))
    }

    /// 4096-byte aligned DMA buffer recycled through a thread-local pool charged to
    /// `ContainerMemory`, so completed `io_uring` reads wrap into `Bytes::from_owner` with zero
    /// copies.
    struct AlignedChunkBuf {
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
        fn acquire(min_len: usize) -> exn::Result<Self, IoError> {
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

        fn as_mut_ptr(&mut self) -> *mut u8 {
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
                        && let Some(charge) = goose_vector::ContainerMemory::try_retain_buffer(
                            self.budget.take(),
                            cap,
                        )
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
    struct AlignedChunkSlice {
        buf: AlignedChunkBuf,
        head_trim: usize,
        user_len: usize,
    }

    impl AsRef<[u8]> for AlignedChunkSlice {
        #[inline]
        fn as_ref(&self) -> &[u8] {
            debug_assert!(self.head_trim + self.user_len <= self.buf.cap);
            // SAFETY: `AlignedChunkSlice` is constructed only after verifying that kernel DMA
            // initialized at least `head_trim + user_len` bytes starting at `buf.as_ptr()`.
            unsafe {
                std::slice::from_raw_parts(self.buf.as_ptr().add(self.head_trim), self.user_len)
            }
        }
    }

    /// Non-blocking check whether the page at `offset` is currently absent from the OS page cache.
    /// Returns `true` only when `SYS_preadv2(RWF_NOWAIT)` reports `EAGAIN` (cold on disk).
    /// Uses raw `libc::syscall` to remain compatible with older glibc and musl targets.
    pub(crate) fn probe_page_cold(file: &File, offset: u64) -> bool {
        const RWF_NOWAIT: libc::c_int = 0x0000_0008;
        let aligned = align_down_u64(offset, DIRECT_ALIGN as u64);
        let pos_l = aligned as libc::c_ulong;
        let pos_h = if std::mem::size_of::<libc::c_ulong>() >= 8 {
            0 as libc::c_ulong
        } else {
            (aligned >> 32) as libc::c_ulong
        };
        let mut byte = [0u8; 1];
        let iov = libc::iovec {
            iov_base: byte.as_mut_ptr().cast::<libc::c_void>(),
            iov_len: 1,
        };
        // SAFETY: `file.as_raw_fd()` is valid for this synchronous syscall and `iov` points to 1
        // writable byte on the stack.
        let ret = unsafe {
            libc::syscall(
                libc::SYS_preadv2,
                file.as_raw_fd(),
                &iov as *const libc::iovec,
                1 as libc::c_int,
                pos_l,
                pos_h,
                RWF_NOWAIT,
            )
        };
        if ret < 0 {
            let err = io::Error::last_os_error();
            return err.raw_os_error() == Some(libc::EAGAIN);
        }
        false
    }

    pub fn select_probe_offset(file_len: u64, hint_offset: u64) -> u64 {
        const EDGE_MARGIN: u64 = 1024 * 1024;
        if hint_offset >= EDGE_MARGIN && file_len.saturating_sub(hint_offset) > EDGE_MARGIN {
            hint_offset
        } else {
            file_len / 2
        }
    }

    /// Per-scan shared cache of per-file `(dev, ino)` I/O strategies.
    ///
    /// Every driver in a scan shares one `ScanStrategyCache` so each file is probed via
    /// `preadv2(RWF_NOWAIT)` at most once across the entire scan. This eliminates the Linux
    /// XFS/ext4 race where driver 0's `preadv2(RWF_NOWAIT)` returning `EAGAIN` triggers
    /// asynchronous kernel readahead that causes subsequent drivers probing the same file to
    /// observe a warm page and fall back to synchronous `pread`. Dropped when the scan finishes
    /// so later warm queries re-probe freshly.
    #[derive(Clone, Default)]
    pub struct ScanStrategyCache {
        entries: Arc<Mutex<HashMap<(u64, u64), FileIoStrategy>>>,
    }

    impl ScanStrategyCache {
        pub fn new() -> Self {
            Self::default()
        }

        pub(crate) fn probe_file_is_uring(&self, file: &PreadFile) -> bool {
            let len = parquet::file::reader::Length::len(file);
            self.probe_and_record(file, len / 2) != FileIoStrategy::BypassToPread
        }

        pub(crate) fn probe_and_record(
            &self,
            file: &PreadFile,
            hint_offset: u64,
        ) -> FileIoStrategy {
            self.probe_and_record_cacheable(file, hint_offset).0
        }

        pub(crate) fn probe_and_record_cacheable(
            &self,
            file: &PreadFile,
            hint_offset: u64,
        ) -> (FileIoStrategy, bool) {
            self.probe_and_record_with_cacheable(file, hint_offset, probe_page_cold)
        }

        #[cfg(feature = "test-utils")]
        pub fn probe_and_record_with(
            &self,
            file: &PreadFile,
            hint_offset: u64,
            probe_fn: impl FnOnce(&File, u64) -> bool,
        ) -> FileIoStrategy {
            self.probe_and_record_with_cacheable(file, hint_offset, probe_fn)
                .0
        }

        fn probe_and_record_with_cacheable(
            &self,
            file: &PreadFile,
            hint_offset: u64,
            probe_fn: impl FnOnce(&File, u64) -> bool,
        ) -> (FileIoStrategy, bool) {
            let len = parquet::file::reader::Length::len(file);
            if len < DIRECT_MIN_FILE_BYTES {
                return (FileIoStrategy::BypassToPread, true);
            }
            let fid = file.file_id();
            if let Some(&cached) = self.entries.lock().get(&fid) {
                return (cached, true);
            }
            // Perform blocking fd-open and `preadv2(RWF_NOWAIT)` probes outside the lock so
            // concurrent drivers opening distinct files never serialize on this mutex.
            let probe_offset = select_probe_offset(len, hint_offset);
            let (strategy, cacheable) = match file.buffered_file() {
                Ok(buffered) => {
                    if !probe_fn(&buffered, probe_offset) {
                        (FileIoStrategy::BypassToPread, true)
                    } else {
                        match file.direct_file() {
                            Ok(_) => (FileIoStrategy::DirectUring, true),
                            Err(crate::pread::DirectOpenError::Rejected) => {
                                (FileIoStrategy::BufferedUring, true)
                            }
                            Err(crate::pread::DirectOpenError::TransientFdExhausted) => {
                                (FileIoStrategy::BufferedUring, false)
                            }
                        }
                    }
                }
                Err(err) => (
                    FileIoStrategy::BypassToPread,
                    !crate::pread::is_fd_exhausted(&err),
                ),
            };
            if cacheable {
                let mut entries = self.entries.lock();
                let final_strategy = *entries
                    .entry(fid)
                    .or_insert_with(|| resolve_auto_strategy(fid, len, strategy));
                return (final_strategy, true);
            }
            (strategy, false)
        }

        pub fn downgrade_direct(&self, fid: (u64, u64)) {
            self.entries
                .lock()
                .insert(fid, FileIoStrategy::BufferedUring);
        }
    }

    /// Identifier for one submitted batch of spans on a [`LocalUring`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(crate) struct BatchId {
        ring_id: u64,
        sequence: u64,
    }

    // A handle can outlive the checkout, even when the same kernel ring is reused.
    static NEXT_RING_ID: AtomicU64 = AtomicU64::new(1);

    /// Handle returned by [`PooledUring::submit_batch`] to reap or discard the batch later.
    pub struct UringBatchHandle {
        batch_id: BatchId,
        file: PreadFile,
        file_len: u64,
        slot_indices: Vec<usize>,
        /// Column chunks that exceeded `MAX_URING_CHUNK_BYTES` or did not fit in speculative
        /// slots. They are simply omitted from the prefetched map and loaded on demand if
        /// needed.
        deferred: Vec<ColumnRangeReq>,
    }

    struct SlotEntry {
        generation: u32,
        op: Option<InFlightOp>,
    }

    struct InFlightOp {
        batch_id: BatchId,
        user_data: u64,
        /// Keeps the underlying file descriptor open for the entire kernel DMA lifetime.
        file: Arc<File>,
        /// Keeps the aligned user-space DMA target alive and pinned until the CQE is reaped.
        buf: AlignedChunkBuf,
        /// Keeps `local_io::Device` WFQ accounting accurate until every span in the batch reaps.
        permit: Option<Arc<WeightedIoPermit<'static>>>,
        direct: bool,
        pread_ref: PreadFile,
        aligned_start: u64,
        aligned_len: usize,
        head_trim: usize,
        user_start: u64,
        user_len: usize,
        expected_min_bytes: usize,
        bytes_done: usize,
        slices: Vec<(usize, usize, usize)>,
        /// `true` while an SQE is currently owned by the kernel for this slot.
        kernel_in_flight: bool,
        /// `true` once the caller discarded this batch (prevents short-read resubmission).
        cancelled: bool,
        /// Populated once the read succeeds, fails, or needs buffered fallback.
        outcome: Option<SlotOutcome>,
    }

    enum SlotOutcome {
        Ready(Bytes),
        FallbackBuffered,
        Err(io::Error),
    }

    fn encode_user_data(generation: u32, slot_idx: usize) -> u64 {
        (u64::from(generation) << 16) | (slot_idx as u64 & 0xFFFF)
    }

    fn decode_slot_idx(user_data: u64) -> usize {
        (user_data & 0xFFFF) as usize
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
        ring: IoUring,
        slots: Vec<SlotEntry>,
        in_flight: usize,
        poisoned: bool,
        ring_id: u64,
        next_batch_id: u64,
        mode: LocalIoMode,
        /// Per-file `(dev, ino)` I/O strategy cached for this ring's scan checkout.
        strategy_cache: HashMap<(u64, u64), FileIoStrategy>,
        /// Optional per-scan cache shared across all drivers of the active table scan.
        shared_strategy_cache: Option<ScanStrategyCache>,
    }

    const _: () = {
        fn assert_send<T: Send>() {}
        let _ = assert_send::<LocalUring>;
    };

    impl LocalUring {
        fn try_new(
            mode: LocalIoMode,
            shared_strategy_cache: Option<ScanStrategyCache>,
        ) -> Option<Self> {
            if mode == LocalIoMode::Pread {
                return None;
            }
            if uring_unavailable() {
                return None;
            }
            match IoUring::new(RING_ENTRIES) {
                Ok(ring) => {
                    let mut probe = io_uring::Probe::new();
                    let supported = ring.submitter().register_probe(&mut probe).is_ok()
                        && probe.is_supported(opcode::Read::CODE)
                        && probe.is_supported(opcode::AsyncCancel::CODE);
                    if !supported {
                        URING_UNAVAILABLE.store(true, Ordering::Relaxed);
                        log::debug!(
                            "io_uring lacks Read/AsyncCancel opcode support; falling back to PreadFile"
                        );
                        return None;
                    }
                    let slots = (0..RING_ENTRIES as usize)
                        .map(|_| SlotEntry {
                            generation: 1,
                            op: None,
                        })
                        .collect();
                    Some(Self {
                        ring,
                        slots,
                        in_flight: 0,
                        poisoned: false,
                        ring_id: NEXT_RING_ID.fetch_add(1, Ordering::Relaxed),
                        next_batch_id: 1,
                        mode,
                        strategy_cache: HashMap::new(),
                        shared_strategy_cache,
                    })
                }
                Err(err) => {
                    // Only permanent capability/policy denials disable io_uring process-wide.
                    // Transient `ENOMEM` (e.g. `RLIMIT_MEMLOCK` pressure under high concurrency)
                    // falls back to `PreadFile` for this acquisition without poisoning later ones.
                    if err
                        .raw_os_error()
                        .is_some_and(is_permanent_uring_unavailable_errno)
                    {
                        URING_UNAVAILABLE.store(true, Ordering::Relaxed);
                    }
                    log::debug!("io_uring unavailable ({err}); falling back to PreadFile");
                    None
                }
            }
        }

        fn reset_for_checkout(
            &mut self,
            mode: LocalIoMode,
            shared_strategy_cache: Option<ScanStrategyCache>,
        ) {
            debug_assert_eq!(self.in_flight, 0);
            self.ring_id = NEXT_RING_ID.fetch_add(1, Ordering::Relaxed);
            self.next_batch_id = 1;
            self.mode = mode;
            self.strategy_cache.clear();
            self.shared_strategy_cache = shared_strategy_cache;
        }

        fn free_slot(&mut self) -> Option<usize> {
            self.slots.iter().position(|s| s.op.is_none())
        }

        fn active_slots(&self) -> usize {
            self.slots.iter().filter(|s| s.op.is_some()).count()
        }

        pub(crate) fn strategy_for(
            &mut self,
            file: &PreadFile,
            first_offset: u64,
        ) -> FileIoStrategy {
            match self.mode {
                LocalIoMode::Pread => return FileIoStrategy::BypassToPread,
                LocalIoMode::UringBuffered => return FileIoStrategy::BufferedUring,
                LocalIoMode::UringDirect => {
                    return if file.direct_file().is_ok() {
                        FileIoStrategy::DirectUring
                    } else {
                        FileIoStrategy::BufferedUring
                    };
                }
                LocalIoMode::Auto => {}
            }
            if parquet::file::reader::Length::len(file) < DIRECT_MIN_FILE_BYTES {
                return FileIoStrategy::BypassToPread;
            }
            let fid = file.file_id();
            if let Some(&cached) = self.strategy_cache.get(&fid) {
                return cached;
            }
            let (strategy, cacheable) = if let Some(shared) = &self.shared_strategy_cache {
                shared.probe_and_record_cacheable(file, first_offset)
            } else {
                let file_len = parquet::file::reader::Length::len(file);
                let probe_offset = select_probe_offset(file_len, first_offset);
                match file.buffered_file() {
                    Ok(buffered) => {
                        if !probe_page_cold(&buffered, probe_offset) {
                            (
                                resolve_auto_strategy(fid, file_len, FileIoStrategy::BypassToPread),
                                true,
                            )
                        } else {
                            match file.direct_file() {
                                Ok(_) => (
                                    resolve_auto_strategy(
                                        fid,
                                        file_len,
                                        FileIoStrategy::DirectUring,
                                    ),
                                    true,
                                ),
                                Err(crate::pread::DirectOpenError::Rejected) => {
                                    (FileIoStrategy::BufferedUring, true)
                                }
                                Err(crate::pread::DirectOpenError::TransientFdExhausted) => {
                                    (FileIoStrategy::BufferedUring, false)
                                }
                            }
                        }
                    }
                    Err(err) => (
                        FileIoStrategy::BypassToPread,
                        !crate::pread::is_fd_exhausted(&err),
                    ),
                }
            };
            if cacheable {
                self.strategy_cache.insert(fid, strategy);
            }
            strategy
        }

        fn target_file_for_strategy(
            &mut self,
            file: &PreadFile,
            first_offset: u64,
        ) -> Option<(Arc<File>, bool)> {
            match self.strategy_for(file, first_offset) {
                FileIoStrategy::BypassToPread => None,
                FileIoStrategy::BufferedUring => file.buffered_file().ok().map(|f| (f, false)),
                FileIoStrategy::DirectUring => match file.direct_file() {
                    Ok(direct) => Some((direct, true)),
                    Err(crate::pread::DirectOpenError::Rejected) => {
                        let fid = file.file_id();
                        self.strategy_cache
                            .insert(fid, FileIoStrategy::BufferedUring);
                        if let Some(shared) = &self.shared_strategy_cache {
                            shared.downgrade_direct(fid);
                        }
                        file.buffered_file().ok().map(|f| (f, false))
                    }
                    Err(crate::pread::DirectOpenError::TransientFdExhausted) => {
                        // Transient FD pressure must not permanently poison O_DIRECT strategy.
                        file.buffered_file().ok().map(|f| (f, false))
                    }
                },
            }
        }

        fn push_read_sqe(&mut self, slot_idx: usize) -> io::Result<()> {
            let sqe = {
                let entry = &mut self.slots[slot_idx];
                let op = entry.op.as_mut().expect("slot occupied");
                let remaining = op.aligned_len - op.bytes_done;
                let req_len = u32::try_from(remaining)
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "read exceeds u32"))?;
                let fd = types::Fd(op.file.as_raw_fd());
                let offset = op.aligned_start + op.bytes_done as u64;
                // SAFETY: `op.bytes_done < op.aligned_len <= op.buf.cap`, so `ptr + bytes_done`
                // is within the allocated DMA buffer, and `op.buf` + `op.file` remain pinned
                // inside `self.slots[slot_idx]` until the kernel produces the matching CQE.
                unsafe {
                    opcode::Read::new(fd, op.buf.as_mut_ptr().add(op.bytes_done), req_len)
                        .offset(offset)
                        .build()
                        .user_data(op.user_data)
                }
            };
            // Flush SQ if full before pushing.
            loop {
                // SAFETY: `sqe` references pinned `op.buf` and `op.file` owned by `self.slots`.
                let push_res = unsafe { self.ring.submission().push(&sqe) };
                match push_res {
                    Ok(()) => {
                        let op = self.slots[slot_idx].op.as_mut().expect("slot occupied");
                        op.kernel_in_flight = true;
                        self.in_flight += 1;
                        return Ok(());
                    }
                    Err(_) => {
                        self.submit_ignoring_eintr(0)?;
                    }
                }
            }
        }

        fn submit_ignoring_eintr(&mut self, min_complete: usize) -> io::Result<usize> {
            loop {
                let res = if min_complete == 0 {
                    self.ring.submit()
                } else {
                    self.ring.submit_and_wait(min_complete)
                };
                match res {
                    Ok(n) => return Ok(n),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        }

        fn submit_wait_with_deadline(
            &mut self,
            deadline: goose_vector::QueryDeadline,
        ) -> exn::Result<(), IoError> {
            if let Some(rem_ms) = deadline.remaining_ms() {
                if rem_ms == 0 {
                    exn::bail!(IoError::new(
                        goose_ir::ErrorCode::Cancelled,
                        "I/O deadline expired while waiting on io_uring",
                    ));
                }
                let wait_ms = rem_ms.min(50);
                let ts = types::Timespec::from(Duration::from_millis(wait_ms));
                let args = types::SubmitArgs::new().timespec(&ts);
                loop {
                    match self.ring.submitter().submit_with_args(1, &args) {
                        Ok(_) => return Ok(()),
                        Err(e)
                            if e.kind() == io::ErrorKind::Interrupted
                                || e.raw_os_error() == Some(libc::ETIME) =>
                        {
                            if deadline.remaining_ms() == Some(0) {
                                exn::bail!(IoError::new(
                                    goose_ir::ErrorCode::Cancelled,
                                    "I/O deadline expired while waiting on io_uring",
                                ));
                            }
                            if e.raw_os_error() == Some(libc::ETIME) {
                                return Ok(());
                            }
                        }
                        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
                            // Older kernel without submit_with_args timespec support.
                            self.submit_ignoring_eintr(1).map_err(|err| {
                                IoError::transport(format!("io_uring wait: {err}"))
                            })?;
                            return Ok(());
                        }
                        Err(e) => {
                            exn::bail!(IoError::transport(format!("io_uring wait: {e}")));
                        }
                    }
                }
            }
            self.submit_ignoring_eintr(1)
                .map_err(|e| IoError::transport(format!("io_uring wait: {e}")))?;
            Ok(())
        }

        /// Processes all currently ready CQEs in the completion ring without blocking.
        fn reap_ready_cqes(&mut self) {
            let mut resubmits: Vec<usize> = Vec::new();
            {
                let cq = self.ring.completion();
                for cqe in cq {
                    let ud = cqe.user_data();
                    if ud == CANCEL_USER_DATA {
                        continue;
                    }
                    let slot_idx = decode_slot_idx(ud);
                    let Some(entry) = self.slots.get_mut(slot_idx) else {
                        continue;
                    };
                    let Some(op) = entry.op.as_mut() else {
                        continue;
                    };
                    if op.user_data != ud || !op.kernel_in_flight {
                        continue;
                    }
                    op.kernel_in_flight = false;
                    self.in_flight = self.in_flight.saturating_sub(1);
                    if op.cancelled {
                        op.permit = None;
                        op.outcome = Some(SlotOutcome::Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "cancelled",
                        )));
                        continue;
                    }
                    let res = cqe.result();
                    if res < 0 {
                        let errno = -res;
                        op.permit = None;
                        if op.direct && matches!(errno, libc::EINVAL | libc::EOPNOTSUPP) {
                            op.pread_ref.mark_direct_rejected();
                            let fid = op.pread_ref.file_id();
                            self.strategy_cache
                                .insert(fid, FileIoStrategy::BufferedUring);
                            if let Some(shared) = &self.shared_strategy_cache {
                                shared.downgrade_direct(fid);
                            }
                        }
                        // Delegate all io_uring read errors to synchronous PreadFile so transient
                        // kernel errors (e.g. ECANCELED on thread exit, EAGAIN, EINVAL) recover
                        // cleanly while genuine file errors surface with authoritative diagnostics.
                        op.outcome = Some(SlotOutcome::FallbackBuffered);
                        continue;
                    }
                    let n = res as usize;
                    op.bytes_done = op.bytes_done.saturating_add(n);
                    if op.bytes_done >= op.expected_min_bytes {
                        op.permit = None;
                        if op.bytes_done < op.head_trim + op.user_len {
                            op.outcome = Some(SlotOutcome::Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "Short read before requested Parquet chunk end",
                            )));
                        } else {
                            let placeholder = AlignedChunkBuf {
                                ptr: NonNull::dangling(),
                                cap: 0,
                                budget: None,
                            };
                            let buf = std::mem::replace(&mut op.buf, placeholder);
                            let bytes = Bytes::from_owner(AlignedChunkSlice {
                                buf,
                                head_trim: op.head_trim,
                                user_len: op.user_len,
                            });
                            op.outcome = Some(SlotOutcome::Ready(bytes));
                        }
                    } else if n == 0 {
                        op.permit = None;
                        op.outcome = Some(SlotOutcome::Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "Unexpected EOF during io_uring read",
                        )));
                    } else if op.direct && op.bytes_done % DIRECT_ALIGN != 0 {
                        // Unaligned short read on O_DIRECT: fall back cleanly to buffered pread.
                        op.permit = None;
                        op.outcome = Some(SlotOutcome::FallbackBuffered);
                    } else {
                        resubmits.push(slot_idx);
                    }
                }
            }
            for slot_idx in resubmits {
                if let Err(err) = self.push_read_sqe(slot_idx)
                    && let Some(op) = self.slots[slot_idx].op.as_mut()
                {
                    op.permit = None;
                    op.outcome = Some(SlotOutcome::Err(err));
                }
            }
        }

        /// Ensures this ring holds zero in-flight device permits before entering any blocking
        /// device admission or synchronous `PreadFile` call (eliminating hold-and-wait deadlocks).
        fn drain_in_flight_before_blocking(
            &mut self,
            deadline: goose_vector::QueryDeadline,
        ) -> exn::Result<(), IoError> {
            self.reap_ready_cqes();
            if self.in_flight == 0 {
                return Ok(());
            }
            let _ = self.submit_ignoring_eintr(0);
            while self.in_flight > 0 {
                self.submit_wait_with_deadline(deadline)?;
                self.reap_ready_cqes();
            }
            Ok(())
        }

        /// Submits coalesced column reads for `file` without waiting for completions.
        pub fn submit_batch(
            &mut self,
            file: &PreadFile,
            reqs: Vec<ColumnRangeReq>,
            speculative: bool,
            budget_bytes: usize,
        ) -> exn::Result<UringBatchHandle, IoError> {
            self.reap_ready_cqes();
            let file_len = parquet::file::reader::Length::len(file);
            let (spans, mut deferred) = coalesce_column_ranges(reqs, COALESCE_MAX_GAP_BYTES);
            let batch_id = BatchId {
                ring_id: self.ring_id,
                sequence: self.next_batch_id,
            };
            self.next_batch_id = self.next_batch_id.wrapping_add(1).max(1);

            if self.poisoned {
                for span in &spans {
                    self.push_span_to_deferred(span, &mut deferred);
                }
                return Ok(UringBatchHandle {
                    batch_id,
                    file: file.clone(),
                    file_len,
                    slot_indices: Vec::new(),
                    deferred,
                });
            }

            let first_offset = spans.first().map_or(0, |s| s.start);
            let Some((target_file, use_direct)) = self.target_file_for_strategy(file, first_offset)
            else {
                for span in &spans {
                    self.push_span_to_deferred(span, &mut deferred);
                }
                return Ok(UringBatchHandle {
                    batch_id,
                    file: file.clone(),
                    file_len,
                    slot_indices: Vec::new(),
                    deferred,
                });
            };

            // Pre-plan spans that fit within slot/budget limits so the entire batch acquires ONE
            // shared WeightedIoPermit (weighted by total batch bytes), eliminating intra-batch
            // hold-and-wait deadlocks.
            struct PlannedSpan {
                span: CoalescedSpan,
                aligned_start: u64,
                aligned_len: usize,
                head_trim: usize,
                expected_min_bytes: usize,
            }
            let mut planned: Vec<PlannedSpan> = Vec::with_capacity(spans.len());
            let mut total_aligned_bytes = 0usize;
            let max_slots = if speculative {
                MAX_SPECULATIVE_SLOTS.saturating_sub(self.active_slots())
            } else {
                self.slots.len().saturating_sub(self.active_slots())
            };

            for span in spans {
                let Some(span_end) = span.start.checked_add(span.len as u64) else {
                    exn::bail!(IoError::data_corruption("Parquet range offset overflow"));
                };
                if span_end > file_len {
                    exn::bail!(IoError::data_corruption(format!(
                        "Requested Parquet span [{}..{span_end}) exceeds file length {file_len}",
                        span.start
                    )));
                }
                let (aligned_start, aligned_len, head_trim, expected_min_bytes) = if use_direct {
                    let a_start = align_down_u64(span.start, DIRECT_ALIGN as u64);
                    let a_end = align_up_u64(span_end, DIRECT_ALIGN as u64)
                        .ok_or_else(|| IoError::overflow("O_DIRECT end alignment overflow"))?;
                    let a_len = usize::try_from(a_end - a_start)
                        .map_err(|_| IoError::overflow("O_DIRECT span exceeds address space"))?;
                    let trim = (span.start - a_start) as usize;
                    let avail = usize::try_from(file_len - a_start)
                        .unwrap_or(usize::MAX)
                        .min(a_len);
                    (a_start, a_len, trim, avail)
                } else {
                    (span.start, span.len, 0usize, span.len)
                };

                let over_budget = budget_bytes > 0
                    && total_aligned_bytes.saturating_add(aligned_len) > budget_bytes
                    && (speculative || !planned.is_empty());
                if planned.len() >= max_slots || over_budget {
                    self.push_span_to_deferred(&span, &mut deferred);
                    continue;
                }
                total_aligned_bytes = total_aligned_bytes.saturating_add(aligned_len);
                planned.push(PlannedSpan {
                    span,
                    aligned_start,
                    aligned_len,
                    head_trim,
                    expected_min_bytes,
                });
            }

            if planned.is_empty() {
                return Ok(UringBatchHandle {
                    batch_id,
                    file: file.clone(),
                    file_len,
                    slot_indices: Vec::new(),
                    deferred,
                });
            }

            // Acquire ONE shared device permit for the entire batch without ever blocking while
            // holding permits from another in-flight batch on this ring. Speculative lookahead
            // leaves at least one permit free so synchronous demand reads outside the ring never
            // wait on lookahead.
            let batch_permit: Arc<WeightedIoPermit<'static>> = if speculative {
                match file
                    .device()
                    .try_acquire_speculative_owned(total_aligned_bytes)
                {
                    Some(p) => Arc::new(p),
                    None => {
                        for p in planned {
                            self.push_span_to_deferred(&p.span, &mut deferred);
                        }
                        return Ok(UringBatchHandle {
                            batch_id,
                            file: file.clone(),
                            file_len,
                            slot_indices: Vec::new(),
                            deferred,
                        });
                    }
                }
            } else {
                let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
                if let Some(p) = file.device().try_acquire_owned(total_aligned_bytes) {
                    Arc::new(p)
                } else {
                    let deadline = crate::object_store::io_deadline();
                    self.drain_in_flight_before_blocking(deadline)?;
                    Arc::new(file.device().acquire_blocking_owned(total_aligned_bytes)?)
                }
            };

            let mut slot_indices = Vec::with_capacity(planned.len());
            let mut submitted_any = false;
            let mut build_error: Option<exn::Exn<IoError>> = None;

            for item in planned {
                let Some(slot_idx) = self.free_slot() else {
                    self.push_span_to_deferred(&item.span, &mut deferred);
                    continue;
                };
                let buf = match AlignedChunkBuf::acquire(item.aligned_len) {
                    Ok(b) => b,
                    Err(err) => {
                        if speculative {
                            self.push_span_to_deferred(&item.span, &mut deferred);
                            continue;
                        }
                        build_error = Some(err);
                        break;
                    }
                };
                let entry = &mut self.slots[slot_idx];
                entry.generation = entry.generation.wrapping_add(1).max(1);
                let user_data = encode_user_data(entry.generation, slot_idx);
                entry.op = Some(InFlightOp {
                    batch_id,
                    user_data,
                    file: Arc::clone(&target_file),
                    buf,
                    permit: Some(Arc::clone(&batch_permit)),
                    direct: use_direct,
                    pread_ref: file.clone(),
                    aligned_start: item.aligned_start,
                    aligned_len: item.aligned_len,
                    head_trim: item.head_trim,
                    user_start: item.span.start,
                    user_len: item.span.len,
                    expected_min_bytes: item.expected_min_bytes,
                    bytes_done: 0,
                    slices: item.span.slices,
                    kernel_in_flight: false,
                    cancelled: false,
                    outcome: None,
                });

                if let Err(err) = self.push_read_sqe(slot_idx) {
                    let removed = self.slots[slot_idx].op.take();
                    if speculative {
                        if let Some(op) = removed {
                            for (col_idx, rel, len) in op.slices {
                                deferred.push(ColumnRangeReq {
                                    col_idx,
                                    start: op.user_start + rel as u64,
                                    len,
                                });
                            }
                        }
                        continue;
                    }
                    build_error =
                        Some(IoError::transport(format!("io_uring submit push: {err}")).into());
                    break;
                }
                slot_indices.push(slot_idx);
                submitted_any = true;
            }
            drop(batch_permit);

            if let Some(err) = build_error {
                if !slot_indices.is_empty() {
                    let handle = UringBatchHandle {
                        batch_id,
                        file: file.clone(),
                        file_len,
                        slot_indices,
                        deferred,
                    };
                    self.discard_batch(handle);
                }
                return Err(err);
            }

            if submitted_any && let Err(err) = self.submit_ignoring_eintr(0) {
                let handle = UringBatchHandle {
                    batch_id,
                    file: file.clone(),
                    file_len,
                    slot_indices,
                    deferred,
                };
                self.discard_batch(handle);
                exn::bail!(IoError::transport(format!("io_uring submit: {err}")));
            }

            Ok(UringBatchHandle {
                batch_id,
                file: file.clone(),
                file_len,
                slot_indices,
                deferred,
            })
        }

        fn push_span_to_deferred(&self, span: &CoalescedSpan, deferred: &mut Vec<ColumnRangeReq>) {
            for &(col_idx, rel, len) in &span.slices {
                deferred.push(ColumnRangeReq {
                    col_idx,
                    start: span.start + rel as u64,
                    len,
                });
            }
        }

        fn owns_batch(&self, handle: &UringBatchHandle) -> bool {
            handle.batch_id.ring_id == self.ring_id
                && handle.slot_indices.iter().all(|&idx| {
                    self.slots[idx]
                        .op
                        .as_ref()
                        .is_some_and(|op| op.batch_id == handle.batch_id)
                })
        }

        /// Waits for every span in `handle` to complete and slices out each column chunk with
        /// zero copies. If `include_deferred` is `true`, any deferred ranges are loaded via
        /// `PreadFile` so all originally requested columns are guaranteed present.
        pub fn reap_batch(
            &mut self,
            handle: UringBatchHandle,
            include_deferred: bool,
        ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
            let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
            let deadline = crate::object_store::io_deadline();
            if !self.owns_batch(&handle) {
                exn::bail!(IoError::internal(
                    "io_uring batch does not belong to this driver"
                ));
            }
            let UringBatchHandle {
                batch_id,
                file,
                file_len,
                slot_indices,
                deferred,
            } = handle;

            loop {
                self.reap_ready_cqes();
                let pending = slot_indices.iter().any(|&idx| {
                    self.slots[idx]
                        .op
                        .as_ref()
                        .is_some_and(|op| op.kernel_in_flight)
                });
                if !pending {
                    break;
                }
                if let Err(err) = self.submit_wait_with_deadline(deadline) {
                    self.cancel_and_drain_slots(&slot_indices, batch_id);
                    return Err(err);
                }
            }

            struct FallbackSpan {
                start: u64,
                len: usize,
                slices: Vec<(usize, usize, usize)>,
            }
            let mut out: HashMap<usize, ColumnChunkSlice> = HashMap::new();
            let mut fallback_spans: Vec<FallbackSpan> = Vec::new();
            let mut first_err: Option<exn::Exn<IoError>> = None;

            for idx in slot_indices {
                let Some(op) = self.slots[idx].op.take_if(|op| {
                    op.batch_id == batch_id && !op.kernel_in_flight && op.outcome.is_some()
                }) else {
                    exn::bail!(IoError::internal("io_uring batch slot is not complete"));
                };
                if first_err.is_some() {
                    continue;
                }
                match op.outcome.expect("reaped slot must have outcome") {
                    SlotOutcome::Ready(span_bytes) => {
                        for (col_idx, rel, len) in op.slices {
                            let col_start = op.user_start + rel as u64;
                            let slice = span_bytes.slice(rel..rel + len);
                            out.insert(
                                col_idx,
                                ColumnChunkSlice::from_bytes(slice, col_start, file_len),
                            );
                        }
                    }
                    SlotOutcome::FallbackBuffered => {
                        fallback_spans.push(FallbackSpan {
                            start: op.user_start,
                            len: op.user_len,
                            slices: op.slices,
                        });
                    }
                    SlotOutcome::Err(e) => {
                        first_err = Some(
                            IoError::transport(format!(
                                "io_uring read [{}..+{}) failed: {e}",
                                op.user_start, op.user_len
                            ))
                            .into(),
                        );
                    }
                }
            }

            if let Some(err) = first_err {
                return Err(err);
            }

            // Before issuing any synchronous PreadFile fallback (which blocks on device.acquire),
            // drain any overlapping in-flight batches on this ring so we hold zero device permits.
            let need_sync_fallback =
                !fallback_spans.is_empty() || (include_deferred && !deferred.is_empty());
            if need_sync_fallback && self.in_flight > 0 {
                self.drain_in_flight_before_blocking(deadline)?;
            }

            for fb in fallback_spans {
                let span_bytes = file.read_bytes_at(fb.start, fb.len)?;
                for (col_idx, rel, len) in fb.slices {
                    let col_start = fb.start + rel as u64;
                    let slice = span_bytes.slice(rel..rel + len);
                    out.insert(
                        col_idx,
                        ColumnChunkSlice::from_bytes(slice, col_start, file_len),
                    );
                }
            }

            if include_deferred {
                for req in deferred {
                    let chunk = file.read_column_chunk(req.start, req.len)?;
                    out.insert(req.col_idx, chunk);
                }
            }

            Ok(out)
        }

        /// Blocking batched read of `reqs` on `file`. When `include_deferred` is `false`, any
        /// spans excluded by `budget_bytes` or ring capacity are omitted from the returned map
        /// so the caller streams them on demand without exceeding its memory window.
        pub(crate) fn read_ranges_blocking_budgeted(
            &mut self,
            file: &PreadFile,
            reqs: Vec<ColumnRangeReq>,
            budget_bytes: usize,
            include_deferred: bool,
        ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
            let handle = self.submit_batch(file, reqs, false, budget_bytes)?;
            self.reap_batch(handle, include_deferred)
        }

        /// Cancels and drains any still-in-flight SQEs belonging to `handle` so its DMA buffers
        /// and file descriptors are released only after the kernel is finished with them.
        pub fn discard_batch(&mut self, handle: UringBatchHandle) {
            // A foreign handle leaves its slots pinned until the owner drains them.
            if self.owns_batch(&handle) {
                self.cancel_and_drain_slots(&handle.slot_indices, handle.batch_id);
            }
        }

        fn cancel_and_drain_slots(&mut self, slot_indices: &[usize], batch_id: BatchId) {
            for &idx in slot_indices {
                if let Some(op) = self.slots[idx].op.as_mut()
                    && op.batch_id == batch_id
                {
                    op.cancelled = true;
                }
            }
            self.reap_ready_cqes();
            let mut cancel_targets = Vec::new();
            for &idx in slot_indices {
                if let Some(op) = self.slots[idx].op.as_ref()
                    && op.batch_id == batch_id
                    && op.kernel_in_flight
                {
                    cancel_targets.push(op.user_data);
                }
            }
            for target in cancel_targets {
                let sqe = opcode::AsyncCancel::new(target)
                    .build()
                    .user_data(CANCEL_USER_DATA);
                // SAFETY: `AsyncCancel` carries no user-space buffer pointers.
                if unsafe { self.ring.submission().push(&sqe) }.is_err() {
                    let _ = self.submit_ignoring_eintr(0);
                    let _ = unsafe { self.ring.submission().push(&sqe) };
                }
            }
            let _ = self.submit_ignoring_eintr(0);

            const MAX_BUSY_RETRIES: usize = 1024;
            let mut busy_retries = 0usize;
            loop {
                self.reap_ready_cqes();
                let still_in_flight = slot_indices.iter().any(|&idx| {
                    self.slots[idx]
                        .op
                        .as_ref()
                        .is_some_and(|op| op.batch_id == batch_id && op.kernel_in_flight)
                });
                if !still_in_flight {
                    break;
                }
                match self.submit_ignoring_eintr(1) {
                    Ok(_) => {
                        busy_retries = 0;
                    }
                    Err(e)
                        if matches!(e.raw_os_error(), Some(libc::EBUSY | libc::EAGAIN))
                            && busy_retries < MAX_BUSY_RETRIES =>
                    {
                        busy_retries += 1;
                        // CQ ring may be full or temporarily busy; reap ready CQEs and retry.
                        self.reap_ready_cqes();
                        std::thread::yield_now();
                    }
                    Err(_) => {
                        // Unrecoverable ring failure: poison the ring so it is never returned to
                        // the pool, and leak any buffer the kernel might still DMA into rather
                        // than risking a use-after-free.
                        self.poisoned = true;
                        for &idx in slot_indices {
                            if let Some(op) =
                                self.slots[idx].op.take_if(|op| op.batch_id == batch_id)
                                && op.kernel_in_flight
                            {
                                self.in_flight = self.in_flight.saturating_sub(1);
                                std::mem::forget(op.buf);
                                std::mem::forget(op.file);
                            }
                        }
                        return;
                    }
                }
            }

            for &idx in slot_indices {
                self.slots[idx]
                    .op
                    .take_if(|op| op.batch_id == batch_id && !op.kernel_in_flight);
            }
        }

        fn drain_all_in_flight(&mut self) {
            if self.in_flight == 0 {
                for entry in &mut self.slots {
                    entry.op = None;
                }
                return;
            }
            let active_batches: Vec<(BatchId, Vec<usize>)> = {
                let mut by_batch: HashMap<BatchId, Vec<usize>> = HashMap::new();
                for (idx, entry) in self.slots.iter().enumerate() {
                    if let Some(op) = entry.op.as_ref() {
                        by_batch.entry(op.batch_id).or_default().push(idx);
                    }
                }
                by_batch.into_iter().collect()
            };
            for (batch_id, indices) in active_batches {
                self.cancel_and_drain_slots(&indices, batch_id);
            }
        }
    }

    impl Drop for LocalUring {
        fn drop(&mut self) {
            self.drain_all_in_flight();
        }
    }

    /// Checkout guard returning a [`LocalUring`] to the bounded process pool on drop.
    pub struct PooledUring {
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

        pub fn acquire_with_mode_and_cache(
            mode: LocalIoMode,
            shared_strategy_cache: Option<ScanStrategyCache>,
        ) -> Option<Self> {
            if mode == LocalIoMode::Pread {
                return None;
            }
            if let Some(mut ring) = ring_pool().lock().pop() {
                ring.reset_for_checkout(mode, shared_strategy_cache);
                return Some(Self { inner: Some(ring) });
            }
            LocalUring::try_new(mode, shared_strategy_cache).map(|ring| Self { inner: Some(ring) })
        }

        pub fn should_use_uring(&mut self, file: &PreadFile, first_offset: u64) -> bool {
            self.inner.as_mut().is_some_and(|r| {
                r.strategy_for(file, first_offset) != FileIoStrategy::BypassToPread
            })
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
                    let mut pool = ring_pool().lock();
                    if pool.len() < max_pooled_rings() {
                        pool.push(ring);
                    }
                }
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod imp {
    use std::collections::HashMap;

    use super::ColumnRangeReq;
    use super::LocalIoMode;
    use crate::error::IoError;
    use crate::pread::ColumnChunkSlice;
    use crate::pread::PreadFile;

    #[derive(Clone)]
    pub struct ScanStrategyCache;

    impl ScanStrategyCache {
        pub fn new() -> Self {
            Self
        }

        pub(crate) fn probe_file_is_uring(&self, _file: &PreadFile) -> bool {
            false
        }
    }

    pub struct UringBatchHandle;
    pub struct PooledUring;

    /// `io_uring` is Linux-only, so local scans always read through `PreadFile`.
    pub fn uring_unavailable() -> bool {
        true
    }

    impl PooledUring {
        pub fn acquire_with_mode_and_cache(
            _mode: LocalIoMode,
            _shared_strategy_cache: Option<ScanStrategyCache>,
        ) -> Option<Self> {
            None
        }

        pub fn should_use_uring(&mut self, _file: &PreadFile, _first_offset: u64) -> bool {
            false
        }

        pub fn submit_batch(
            &mut self,
            _file: &PreadFile,
            _reqs: Vec<ColumnRangeReq>,
            _speculative: bool,
            _budget_bytes: usize,
        ) -> exn::Result<UringBatchHandle, IoError> {
            unreachable!("PooledUring is never constructed on non-Linux targets")
        }

        pub fn reap_batch(
            &mut self,
            _handle: UringBatchHandle,
            _include_deferred: bool,
        ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
            unreachable!("PooledUring is never constructed on non-Linux targets")
        }

        pub fn read_ranges_blocking(
            &mut self,
            _file: &PreadFile,
            _reqs: Vec<ColumnRangeReq>,
            _budget_bytes: usize,
            _include_deferred: bool,
        ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
            unreachable!("PooledUring is never constructed on non-Linux targets")
        }

        pub fn discard_batch(&mut self, _handle: UringBatchHandle) {}
    }
}

pub use imp::PooledUring;
pub use imp::ScanStrategyCache;
pub use imp::UringBatchHandle;
pub use imp::uring_unavailable;
