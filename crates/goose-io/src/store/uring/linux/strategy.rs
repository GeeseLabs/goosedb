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

//! Page-cache residency probing and adaptive `O_DIRECT` / buffered `io_uring` strategy selection.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::pread::PreadFile;
use crate::uring::DIRECT_ALIGN;
use crate::uring::DIRECT_MIN_FILE_BYTES;
use crate::uring::LocalIoMode;
use crate::uring::linux::FileIoStrategy;
use crate::uring::linux::LocalUring;
use crate::uring::linux::align_down_u64;

fn direct_cache_warm_budget_bytes(host: &goose_ir::GlobalContext) -> u64 {
    host.memory_capacity_bytes()
        .map_or(0, |bytes| (bytes as u64) / 4)
}

/// Resolves the final automatic I/O strategy for a probed file.
///
/// First-time cold scans use `O_DIRECT` so single-shot cold-cache scans avoid
/// page-cache churn and double copies. If a later scan on the same host sees
/// the same file still cold and the file fits within one quarter of host RAM,
/// promote it to buffered `io_uring` so repeated interactive queries populate
/// the OS page cache instead of re-reading from disk on every run.
pub(crate) fn resolve_auto_strategy(
    host: &goose_ir::GlobalContext,
    io: &crate::IoGlobalContext,
    fid: (u64, u64),
    file_len: u64,
    probed: FileIoStrategy,
) -> FileIoStrategy {
    let tracker = &io.services.rings.direct_seen;
    match probed {
        FileIoStrategy::BypassToPread => {
            tracker.lock().remove(fid);
            FileIoStrategy::BypassToPread
        }
        FileIoStrategy::DirectUring => {
            let budget = direct_cache_warm_budget_bytes(host);
            let mut seen = tracker.lock();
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

/// Non-blocking check whether the page at `offset` is currently absent from the OS page cache.
/// Returns `true` only when `SYS_preadv2(RWF_NOWAIT)` reports `EAGAIN` (cold on disk).
/// Uses raw `libc::syscall` to remain compatible with older glibc and musl targets.
fn probe_page_cold(file: &File, offset: u64) -> bool {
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
#[derive(Clone)]
pub struct ScanStrategyCache {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) io: Arc<crate::IoGlobalContext>,
    entries: Arc<Mutex<HashMap<(u64, u64), FileIoStrategy>>>,
}

impl Default for ScanStrategyCache {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) fn probe_file_strategy(
    file: &PreadFile,
    hint_offset: u64,
    probe_fn: impl FnOnce(&File, u64) -> bool,
) -> (FileIoStrategy, bool) {
    let len = parquet::file::reader::Length::len(file);
    let probe_offset = select_probe_offset(len, hint_offset);
    match file.buffered_file() {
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
    }
}

impl ScanStrategyCache {
    pub fn new() -> Self {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::for_host(host, io)
    }

    pub fn for_host(host: Arc<goose_ir::GlobalContext>, io: Arc<crate::IoGlobalContext>) -> Self {
        Self {
            host,
            io,
            entries: Arc::default(),
        }
    }

    pub(crate) fn probe_file_is_uring(&self, file: &PreadFile) -> bool {
        let len = parquet::file::reader::Length::len(file);
        self.probe_and_record(file, len / 2) != FileIoStrategy::BypassToPread
    }

    pub(crate) fn probe_and_record(&self, file: &PreadFile, hint_offset: u64) -> FileIoStrategy {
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
        let (strategy, cacheable) = probe_file_strategy(file, hint_offset, probe_fn);
        if cacheable {
            let mut entries = self.entries.lock();
            let final_strategy = *entries
                .entry(fid)
                .or_insert_with(|| resolve_auto_strategy(&self.host, &self.io, fid, len, strategy));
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

impl LocalUring {
    pub(crate) fn strategy_for(&mut self, file: &PreadFile, first_offset: u64) -> FileIoStrategy {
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
            let (raw, cacheable) = probe_file_strategy(file, first_offset, probe_page_cold);
            let resolved = if cacheable {
                resolve_auto_strategy(&self.host, &self.io, fid, file_len, raw)
            } else {
                raw
            };
            (resolved, cacheable)
        };
        if cacheable {
            self.strategy_cache.insert(fid, strategy);
        }
        strategy
    }

    pub(crate) fn target_file_for_strategy(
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
}
