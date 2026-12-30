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

//! Atomic transport metrics, point-in-time snapshots, and RAII in-flight gauges for
//! [`crate::object_store::ObjectStore`] implementations.

use std::borrow::Borrow;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;

use crate::caching::CacheStats;
use crate::object_store::IoRequestContext;
use crate::object_store::ObjectStore;
use crate::object_store::WireReads;
use crate::object_store::wire_reads::WireRead;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectStoreMetricsSnapshot {
    pub get_requests: u64,
    pub bytes_requested: u64,
    pub bytes_transferred: u64,
    pub too_many_requests: u64,
    pub range_reads: u64,
    pub retries_after_429: u64,
    pub service_unavailable: u64,
    pub retries_after_503: u64,
    pub hedged_reads: u64,
    pub hedge_wins: u64,
    pub sealed_segments: u64,
    pub aborted_uploads: u64,
    pub coalesced_ranges: u64,
    pub striped_subrequests: u64,
    pub cache_hits: u64,
    pub io_wait_ns: u64,
    pub inflight_current: u64,
    pub max_inflight: u64,
}

#[derive(Debug, Default)]
pub struct ObjectStoreMetrics {
    // Keep process cache totals monotonic when an individual reader resets its diagnostics.
    retired_reads: Mutex<(u64, u64)>,
    pub get_requests: AtomicU64,
    pub bytes_requested: AtomicU64,
    pub bytes_transferred: AtomicU64,
    pub(crate) hedge_cooldown_until_ms: AtomicU64,
    pub too_many_requests: AtomicU64,
    pub range_reads: AtomicU64,
    pub retries_after_429: AtomicU64,
    pub service_unavailable: AtomicU64,
    pub retries_after_503: AtomicU64,
    pub hedged_reads: AtomicU64,
    pub hedge_wins: AtomicU64,
    pub sealed_segments: AtomicU64,
    pub aborted_uploads: AtomicU64,
    pub coalesced_ranges: AtomicU64,
    pub striped_subrequests: AtomicU64,
    pub cache_hits: AtomicU64,
    pub io_wait_ns: AtomicU64,
    pub inflight_current: AtomicU64,
    pub max_inflight: AtomicU64,
}

impl ObjectStoreMetrics {
    pub(crate) fn record_timed_get(&self, bytes: usize, started: fastant::Instant) {
        let elapsed_ns = started.elapsed().as_nanos() as u64;
        self.get_requests.fetch_add(1, Ordering::Relaxed);
        self.bytes_transferred
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.io_wait_ns.fetch_add(elapsed_ns, Ordering::Relaxed);
    }

    pub(crate) async fn record_read(&self, bytes: usize, started: fastant::Instant) {
        self.record_timed_get(bytes, started);
        IoRequestContext::for_poll()
            .await
            .budget
            .observe_s3_read(bytes as u64);
    }

    /// Snapshot the physical store and optional sparse-cache layers together.
    pub fn snapshot_for(
        store: &dyn ObjectStore,
    ) -> (ObjectStoreMetricsSnapshot, Option<CacheStats>) {
        (
            store.metrics().map(Self::snapshot).unwrap_or_default(),
            store.cache_stats(),
        )
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> ObjectStoreMetricsSnapshot {
        ObjectStoreMetricsSnapshot {
            get_requests: self.get_requests.load(Ordering::Relaxed),
            bytes_requested: self.bytes_requested.load(Ordering::Relaxed),
            bytes_transferred: self.bytes_transferred.load(Ordering::Relaxed),
            too_many_requests: self.too_many_requests.load(Ordering::Relaxed),
            range_reads: self.range_reads.load(Ordering::Relaxed),
            retries_after_429: self.retries_after_429.load(Ordering::Relaxed),
            service_unavailable: self.service_unavailable.load(Ordering::Relaxed),
            retries_after_503: self.retries_after_503.load(Ordering::Relaxed),
            hedged_reads: self.hedged_reads.load(Ordering::Relaxed),
            hedge_wins: self.hedge_wins.load(Ordering::Relaxed),
            sealed_segments: self.sealed_segments.load(Ordering::Relaxed),
            aborted_uploads: self.aborted_uploads.load(Ordering::Relaxed),
            coalesced_ranges: self.coalesced_ranges.load(Ordering::Relaxed),
            striped_subrequests: self.striped_subrequests.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            io_wait_ns: self.io_wait_ns.load(Ordering::Relaxed),
            inflight_current: self.inflight_current.load(Ordering::Relaxed),
            max_inflight: self.max_inflight.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn lifetime_reads(&self) -> (u64, u64) {
        let retired = self.retired_reads.lock();
        (
            retired.0 + self.get_requests.load(Ordering::Relaxed),
            retired.1 + self.bytes_transferred.load(Ordering::Relaxed),
        )
    }

    pub fn reset(&self) {
        {
            let mut retired = self.retired_reads.lock();
            retired.0 += self.get_requests.swap(0, Ordering::Relaxed);
            retired.1 += self.bytes_transferred.swap(0, Ordering::Relaxed);
        }
        self.bytes_requested.store(0, Ordering::Relaxed);
        self.too_many_requests.store(0, Ordering::Relaxed);
        self.range_reads.store(0, Ordering::Relaxed);
        self.retries_after_429.store(0, Ordering::Relaxed);
        self.service_unavailable.store(0, Ordering::Relaxed);
        self.retries_after_503.store(0, Ordering::Relaxed);
        self.hedged_reads.store(0, Ordering::Relaxed);
        self.hedge_wins.store(0, Ordering::Relaxed);
        self.sealed_segments.store(0, Ordering::Relaxed);
        self.aborted_uploads.store(0, Ordering::Relaxed);
        self.coalesced_ranges.store(0, Ordering::Relaxed);
        self.striped_subrequests.store(0, Ordering::Relaxed);
        self.cache_hits.store(0, Ordering::Relaxed);
        self.io_wait_ns.store(0, Ordering::Relaxed);
        // The current gauge belongs to live requests and their RAII guards.
        self.max_inflight.store(0, Ordering::Relaxed);
        self.max_inflight.fetch_max(
            self.inflight_current.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
    }

    #[inline]
    pub(crate) fn enter_inflight(&self) -> InflightGuard<&Self> {
        InflightGuard::new(self)
    }
}

pub(crate) struct InflightGuard<M: Borrow<ObjectStoreMetrics>> {
    metrics: M,
    _wire: Option<WireRead>,
}

impl<M: Borrow<ObjectStoreMetrics>> InflightGuard<M> {
    pub(crate) fn new(metrics: M) -> Self {
        let m = metrics.borrow();
        let current = m.inflight_current.fetch_add(1, Ordering::AcqRel) + 1;
        m.max_inflight.fetch_max(current, Ordering::AcqRel);
        Self {
            metrics,
            _wire: None,
        }
    }

    pub(crate) fn wire(metrics: M, reads: &Arc<WireReads>, bytes: Option<u64>) -> Self {
        let mut guard = Self::new(metrics);
        guard._wire = Some(reads.start(bytes));
        guard
    }
}

impl<M: Borrow<ObjectStoreMetrics>> Drop for InflightGuard<M> {
    fn drop(&mut self) {
        self.metrics
            .borrow()
            .inflight_current
            .fetch_sub(1, Ordering::AcqRel);
    }
}
