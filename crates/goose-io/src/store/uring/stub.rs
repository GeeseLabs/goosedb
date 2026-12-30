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

use std::collections::HashMap;

use crate::IoError;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::uring::ColumnRangeReq;
use crate::uring::LocalIoMode;

#[derive(Clone, Default)]
pub struct ScanStrategyCache;

impl ScanStrategyCache {
    pub fn new() -> Self {
        Self
    }

    pub fn for_host(
        _host: std::sync::Arc<goose_ir::GlobalContext>,
        _io: std::sync::Arc<crate::IoGlobalContext>,
    ) -> Self {
        Self
    }

    pub(crate) fn probe_file_is_uring(&self, _file: &PreadFile) -> bool {
        false
    }
}

pub struct UringBatchHandle;
pub struct PooledUring;

/// `io_uring` is Linux-only, so local scans always read through `PreadFile`.
#[cfg(feature = "test-utils")]
pub fn uring_unavailable() -> bool {
    true
}

pub fn uring_unavailable_in(_io: &crate::IoGlobalContext) -> bool {
    true
}

impl PooledUring {
    #[cfg(feature = "test-utils")]
    pub fn acquire_with_mode_and_cache(
        _mode: LocalIoMode,
        _shared_strategy_cache: Option<ScanStrategyCache>,
    ) -> Option<Self> {
        None
    }

    pub fn acquire_for_host(
        _host: std::sync::Arc<goose_ir::GlobalContext>,
        _io: std::sync::Arc<crate::IoGlobalContext>,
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
        reqs: Vec<ColumnRangeReq>,
        _speculative: bool,
        _budget_bytes: usize,
    ) -> exn::Result<UringBatchHandle, IoError> {
        for r in &reqs {
            let _ = (r.col_idx, r.start, r.len);
        }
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
        reqs: Vec<ColumnRangeReq>,
        _budget_bytes: usize,
        _include_deferred: bool,
    ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
        for r in &reqs {
            let _ = (r.col_idx, r.start, r.len);
        }
        unreachable!("PooledUring is never constructed on non-Linux targets")
    }

    pub fn discard_batch(&mut self, _handle: UringBatchHandle) {}
}
