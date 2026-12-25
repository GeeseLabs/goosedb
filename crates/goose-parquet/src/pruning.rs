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

pub mod bloom;
pub mod page_index;

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::Schema;
use parquet::file::metadata::ParquetMetaData;

/// Number of consecutive unproductive metadata probes for a column before an object-store scan
/// stops issuing separate probe reads for that column.
pub const ADAPTIVE_BAILOUT_PROBES: usize = 16;

/// Non-atomic adaptive bailout counter for single-threaded pruning loops (page indexes).
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct ProbeBailout {
    probes: usize,
    pruned: usize,
}

impl ProbeBailout {
    #[inline]
    pub(crate) fn is_disabled(self, limit: usize) -> bool {
        self.probes >= limit && self.pruned == 0
    }

    #[inline]
    pub(crate) fn record(&mut self, excluded: bool) {
        self.probes += 1;
        self.pruned += usize::from(excluded);
    }
}

/// Lock-free adaptive bailout counter shared across concurrent scan workers (Bloom and
/// dictionary-first probes).
///
/// Always publishes `pruned` before `probes` with `Release` ordering and observes `probes` before
/// `pruned` with `Acquire` ordering so a concurrent reader can never observe
/// `probes >= limit && pruned == 0` when the `limit`-th probe succeeded in pruning.
#[derive(Debug, Default)]
pub(crate) struct AtomicProbeBailout {
    probes: AtomicUsize,
    pruned: AtomicUsize,
}

impl AtomicProbeBailout {
    #[inline]
    pub(crate) fn is_disabled(&self, limit: usize) -> bool {
        self.probes.load(Ordering::Acquire) >= limit && self.pruned.load(Ordering::Acquire) == 0
    }

    #[inline]
    pub(crate) fn record(&self, excluded: bool) {
        if excluded {
            self.pruned.fetch_add(1, Ordering::Release);
        }
        self.probes.fetch_add(1, Ordering::Release);
    }

    #[inline]
    pub(crate) fn probes(&self) -> usize {
        self.probes.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn pruned(&self) -> usize {
        self.pruned.load(Ordering::Acquire)
    }
}

/// Metadata shared by bloom and page-index pruning for a single file.
#[derive(Clone, Copy)]
pub struct IndexFile<'a> {
    pub file_size: u64,
    pub metadata: &'a ParquetMetaData,
    pub file_schema: &'a Schema,
}
