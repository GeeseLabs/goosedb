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

//! Driver-local `io_uring` rings shared by the local file scans of Parquet, `.goose` and
//! Iceberg tables.
//!
//! A scan acquires one [`LocalUringDriver`] per driver. When `GOOSE_LOCAL_IO=pread`, when the
//! host has no usable `io_uring`, when the ring pool cannot supply a ring, or when every probed
//! file is small or already in the page cache, the scan receives no driver and reads through
//! `PreadFile`. A speculative prefetch that cannot be submitted or reaped falls back the same
//! way for that split.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::IoError;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::uring::ColumnRangeReq;
use crate::uring::DIRECT_MIN_FILE_BYTES;
use crate::uring::LocalIoMode;
use crate::uring::PooledUring;
use crate::uring::ScanStrategyCache;
use crate::uring::UringBatchHandle;
use crate::uring::uring_unavailable_in;

/// Number of large files a scan probes for cold pages before choosing `io_uring` reads.
pub(crate) const LOCAL_URING_PROBED_FILES: usize = 4;

/// One scan driver's exclusive `io_uring` ring. Cursors the driver opens share the ring
/// while they are open; the ring returns to the process pool when the last holder drops.
pub struct LocalUringDriver {
    ring: Arc<Mutex<PooledUring>>,
}

impl LocalUringDriver {
    /// Acquires up to `num_drivers` rings for a scan of `files`.
    ///
    /// Returns no driver when `num_drivers` is zero, `files` is empty, `GOOSE_LOCAL_IO=pread`,
    /// or `io_uring` is unavailable. In automatic mode the scan probes up to
    /// `LOCAL_URING_PROBED_FILES` files of at least `DIRECT_MIN_FILE_BYTES` once, and every
    /// driver shares that decision; when none is cold the scan stays on `PreadFile`. Fewer
    /// drivers than requested are returned when the pool runs out of rings.
    pub fn acquire_for_files<'a>(
        files: impl IntoIterator<Item = &'a PreadFile>,
        num_drivers: usize,
    ) -> Vec<Self> {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::acquire_for_files_for_host(host, io, files, num_drivers)
    }

    pub fn acquire_for_files_for_host<'a>(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        files: impl IntoIterator<Item = &'a PreadFile>,
        num_drivers: usize,
    ) -> Vec<Self> {
        if num_drivers == 0 {
            return Vec::new();
        }
        let mode = LocalIoMode::for_host(&host);
        let mut files = files.into_iter().peekable();
        if mode == LocalIoMode::Pread || files.peek().is_none() || uring_unavailable_in(&io) {
            return Vec::new();
        }
        let shared_cache = if mode == LocalIoMode::Auto {
            let cache = ScanStrategyCache::for_host(Arc::clone(&host), Arc::clone(&io));
            // Probing each file once for the whole scan keeps a later driver from seeing the
            // readahead an earlier `preadv2(RWF_NOWAIT)` probe started.
            let has_cold_large_file = files
                .filter(|file| parquet::file::reader::Length::len(*file) >= DIRECT_MIN_FILE_BYTES)
                .take(LOCAL_URING_PROBED_FILES)
                .any(|file| cache.probe_file_is_uring(file));
            if !has_cold_large_file {
                return Vec::new();
            }
            Some(cache)
        } else {
            None
        };
        let mut drivers = Vec::with_capacity(num_drivers);
        for _ in 0..num_drivers {
            let Some(ring) = PooledUring::acquire_for_host(
                Arc::clone(&host),
                Arc::clone(&io),
                mode,
                shared_cache.clone(),
            ) else {
                break;
            };
            drivers.push(Self {
                ring: Arc::new(Mutex::new(ring)),
            });
        }
        drivers
    }

    /// The driver's ring, for a cursor that reads on demand after the split opens.
    pub(crate) fn ring_arc(&self) -> Arc<Mutex<PooledUring>> {
        Arc::clone(&self.ring)
    }

    /// Submits a speculative read of `reqs` from `pread`. Returns `None`, leaving the split to
    /// read through `PreadFile`, when the file's strategy bypasses `io_uring` or the ring
    /// rejects the batch.
    pub fn prefetch_ranges(
        &self,
        pread: &PreadFile,
        reqs: Vec<ColumnRangeReq>,
        budget_bytes: usize,
    ) -> Option<Box<dyn Any + Send>> {
        let first_offset = reqs.iter().map(|req| req.start).min()?;
        let mut ring = self.ring.lock();
        if !ring.should_use_uring(pread, first_offset) {
            return None;
        }
        match ring.submit_batch(pread, reqs, true, budget_bytes) {
            Ok(handle) => Some(Box::new(handle)),
            Err(err) => {
                log::debug!("Local io_uring prefetch not submitted ({err}); reading on demand");
                None
            }
        }
    }

    /// Waits for a prefetch [`Self::prefetch_ranges`] submitted and returns its column chunks.
    ///
    /// Returns `Ok(None)` when there is no prefetch or it failed, so the split reads on demand;
    /// only cancellation is returned as an error.
    pub fn reap_handle(
        &self,
        handle: Option<Box<dyn Any + Send>>,
    ) -> exn::Result<Option<HashMap<usize, ColumnChunkSlice>>, IoError> {
        let Some(batch) = handle.and_then(|handle| handle.downcast::<UringBatchHandle>().ok())
        else {
            return Ok(None);
        };
        match self.ring.lock().reap_batch(*batch, false) {
            Ok(chunks) => Ok(Some(chunks)),
            Err(err) if err.code == goose_ir::ErrorCode::Cancelled => Err(err),
            Err(err) => {
                log::debug!("Local io_uring prefetch failed ({err}); reading on demand");
                Ok(None)
            }
        }
    }

    /// Cancels a prefetch the scan will not read, waiting until the kernel releases its
    /// buffers.
    pub fn discard_handle(&self, handle: Box<dyn Any + Send>) {
        if let Ok(batch) = handle.downcast::<UringBatchHandle>() {
            self.ring.lock().discard_batch(*batch);
        }
    }
}
