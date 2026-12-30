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
    pub(crate) fn for_host(host: &goose_ir::GlobalContext) -> Self {
        match host.env_var("GOOSE_LOCAL_IO") {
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
pub mod linux;
#[cfg(target_os = "linux")]
pub use linux as imp;

#[cfg(not(target_os = "linux"))]
mod stub;
pub use imp::PooledUring;
pub use imp::ScanStrategyCache;
pub use imp::UringBatchHandle;
#[cfg(feature = "test-utils")]
pub use imp::uring_unavailable;
pub use imp::uring_unavailable_in;
#[cfg(not(target_os = "linux"))]
use stub as imp;
