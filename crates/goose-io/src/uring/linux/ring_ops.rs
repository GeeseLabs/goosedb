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

//! Low-level `io_uring` ring lifecycle, SQE push, CQE reaping, and `AsyncCancel` slot draining.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use goose_vector::io_scheduler::WeightedIoPermit;
use io_uring::IoUring;
use io_uring::opcode;
use io_uring::types;

use crate::IoError;
use crate::pread::PreadFile;
use crate::uring::DIRECT_ALIGN;
use crate::uring::LocalIoMode;
use crate::uring::is_permanent_uring_unavailable_errno;
use crate::uring::linux::AlignedChunkBuf;
use crate::uring::linux::AlignedChunkSlice;
use crate::uring::linux::BatchId;
use crate::uring::linux::FileIoStrategy;
use crate::uring::linux::LinuxUringPool;
use crate::uring::linux::LocalUring;
use crate::uring::linux::ScanStrategyCache;
use crate::uring::linux::next_ring_id;

const RING_ENTRIES: u32 = 64;
const CANCEL_USER_DATA: u64 = u64::MAX;

pub(crate) struct SlotEntry {
    pub(crate) generation: u32,
    pub(crate) op: Option<InFlightOp>,
}

pub(crate) struct InFlightOp {
    pub(crate) batch_id: BatchId,
    pub(crate) user_data: u64,
    /// Keeps the underlying file descriptor open for the entire kernel DMA lifetime.
    pub(crate) file: Arc<File>,
    /// Keeps the aligned user-space DMA target alive and pinned until the CQE is reaped.
    pub(crate) buf: AlignedChunkBuf,
    /// Keeps `local_io::Device` WFQ accounting accurate until every span in the batch reaps.
    pub(crate) permit: Option<Arc<WeightedIoPermit<'static>>>,
    pub(crate) direct: bool,
    pub(crate) pread_ref: PreadFile,
    pub(crate) aligned_start: u64,
    pub(crate) aligned_len: usize,
    pub(crate) head_trim: usize,
    pub(crate) user_start: u64,
    pub(crate) user_len: usize,
    pub(crate) expected_min_bytes: usize,
    pub(crate) bytes_done: usize,
    pub(crate) slices: Vec<(usize, usize, usize)>,
    /// `true` while an SQE is currently owned by the kernel for this slot.
    pub(crate) kernel_in_flight: bool,
    /// `true` once the caller discarded this batch (prevents short-read resubmission).
    pub(crate) cancelled: bool,
    /// Populated once the read succeeds, fails, or needs buffered fallback.
    pub(crate) outcome: Option<SlotOutcome>,
}

pub(crate) enum SlotOutcome {
    Ready(Bytes),
    FallbackBuffered,
    Err(io::Error),
}

pub(crate) fn encode_user_data(generation: u32, slot_idx: usize) -> u64 {
    (u64::from(generation) << 16) | (slot_idx as u64 & 0xFFFF)
}

fn decode_slot_idx(user_data: u64) -> usize {
    (user_data & 0xFFFF) as usize
}

impl LocalUring {
    pub(crate) fn try_new(
        pool: &LinuxUringPool,
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        mode: LocalIoMode,
        shared_strategy_cache: Option<ScanStrategyCache>,
    ) -> Option<Self> {
        if pool.unavailable.load(Ordering::Relaxed) {
            return None;
        }
        match IoUring::new(RING_ENTRIES) {
            Ok(ring) => {
                let mut probe = io_uring::Probe::new();
                let supported = ring.submitter().register_probe(&mut probe).is_ok()
                    && probe.is_supported(opcode::Read::CODE)
                    && probe.is_supported(opcode::AsyncCancel::CODE);
                if !supported {
                    pool.unavailable.store(true, Ordering::Relaxed);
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
                    host,
                    io,
                    ring,
                    slots,
                    in_flight: 0,
                    poisoned: false,
                    ring_id: next_ring_id(),
                    next_batch_id: 1,
                    mode,
                    strategy_cache: HashMap::new(),
                    shared_strategy_cache,
                })
            }
            Err(err) => {
                // Only permanent capability/policy denials disable io_uring for this runtime.
                // Transient `ENOMEM` (e.g. `RLIMIT_MEMLOCK` pressure under high concurrency)
                // falls back to `PreadFile` for this acquisition without poisoning later ones.
                if err
                    .raw_os_error()
                    .is_some_and(is_permanent_uring_unavailable_errno)
                {
                    pool.unavailable.store(true, Ordering::Relaxed);
                }
                log::debug!("io_uring unavailable ({err}); falling back to PreadFile");
                None
            }
        }
    }

    pub(crate) fn reset_for_checkout(
        &mut self,
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        mode: LocalIoMode,
        shared_strategy_cache: Option<ScanStrategyCache>,
    ) {
        debug_assert_eq!(self.in_flight, 0);
        self.host = host;
        self.io = io;
        self.ring_id = next_ring_id();
        self.next_batch_id = 1;
        self.mode = mode;
        self.strategy_cache.clear();
        self.shared_strategy_cache = shared_strategy_cache;
    }

    pub(crate) fn free_slot(&mut self) -> Option<usize> {
        self.slots.iter().position(|s| s.op.is_none())
    }

    pub(crate) fn active_slots(&self) -> usize {
        self.slots.iter().filter(|s| s.op.is_some()).count()
    }

    pub(crate) fn push_read_sqe(&mut self, slot_idx: usize) -> io::Result<()> {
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

    pub(crate) fn submit_ignoring_eintr(&mut self, min_complete: usize) -> io::Result<usize> {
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

    pub(crate) fn submit_wait_with_deadline(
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
                        self.submit_ignoring_eintr(1)
                            .map_err(|err| IoError::transport(format!("io_uring wait: {err}")))?;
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
    pub(crate) fn reap_ready_cqes(&mut self) {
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
                        let placeholder = AlignedChunkBuf::empty();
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
    pub(crate) fn drain_in_flight_before_blocking(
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

    pub(crate) fn cancel_and_drain_slots(&mut self, slot_indices: &[usize], batch_id: BatchId) {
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
                        if let Some(op) = self.slots[idx].op.take_if(|op| op.batch_id == batch_id)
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

    pub(crate) fn drain_all_in_flight(&mut self) {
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
