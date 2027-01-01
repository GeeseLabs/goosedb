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

use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;

/// Sampling stride for the process RSS safety valve (one lightweight check per 4 MiB of
/// cumulative root reservations, keeping the hot path to a single relaxed atomic add).
const RSS_CHECK_STRIDE_BYTES: usize = 4 << 20;
/// Process RSS redline relative to usable host/cgroup capacity (`86%` sits safely above the
/// default `80%` `MemoryPool` cap and `14%` below OS OOM-kill).
const RSS_REDLINE_PCT: usize = 86;
/// Upper redline ceiling when a caller explicitly configures a pool limit above `86%`.
const RSS_MAX_REDLINE_PCT: usize = 92;
/// Minimum interval between `/proc/self/statm` refreshes when cached RSS is well below redline
/// (`< 75%` of redline), avoiding procfs contention on high-core-count machines.
const RSS_HEALTHY_SAMPLE_INTERVAL_NS: u64 = 100_000_000;
/// Refresh interval when cached RSS is warm (`>= 75%` of redline) but still below redline.
const RSS_WARM_SAMPLE_INTERVAL_NS: u64 = 25_000_000;
/// Refresh interval when cached RSS is already above redline during spill/retry loops.
const RSS_PRESSURE_SAMPLE_INTERVAL_NS: u64 = 5_000_000;
/// Minimum cooldown between steady-state process-wide allocator dirty-page purges
/// (`thread.tcache.flush` + `arena.4096.purge`) when no significant memory was released.
const RSS_PURGE_COOLDOWN_NS: u64 = 500_000_000;
/// Faster cooldown (`50 ms`) for proactive dirty-page purges when an explicit query
/// `memory_limit` is active and RSS exceeds `1.25x limit_bytes`.
const RSS_QUERY_LIMIT_PURGE_COOLDOWN_NS: u64 = 50_000_000;
/// Minimum cumulative root-pool release stride (`1 MiB`) for advancing `release_epoch` on
/// small pools/containers.
const RSS_RELEASE_EPOCH_MIN_BYTES: usize = 1 << 20;
/// Maximum cumulative root-pool release stride (`8 MiB`) on large pools so steady-state
/// high-core-count workloads keep epoch updates infrequent.
const RSS_RELEASE_EPOCH_MAX_BYTES: usize = 8 << 20;
/// Debounce between consecutive single-stride release-triggered purges (`50 ms`) to prevent
/// high-frequency `MADV_DONTNEED` arena-lock churn while allowing the first post-release
/// purge immediately.
const RSS_RELEASE_PURGE_DEBOUNCE_NS: u64 = 50_000_000;
/// Shorter debounce (`10 ms`) when multiple release strides (`>= 2x` stride, e.g., back-to-back
/// spill drops in `SpillArbiter::retry`) freed substantial memory since the last purge.
const RSS_MAJOR_RELEASE_PURGE_DEBOUNCE_NS: u64 = 10_000_000;
const UNSET_NS: u64 = u64::MAX;

#[inline]
fn rss_release_epoch_bytes(limit_bytes: usize) -> usize {
    (limit_bytes / 64).clamp(RSS_RELEASE_EPOCH_MIN_BYTES, RSS_RELEASE_EPOCH_MAX_BYTES)
}

#[derive(Debug)]
#[repr(align(64))]
pub(crate) struct RssSampleState {
    last_rss_sample_ns: AtomicU64,
    last_rss_bytes: AtomicUsize,
    last_rss_release_epoch: AtomicU64,
    last_purge_release_epoch: AtomicU64,
    last_release_purge_ns: AtomicU64,
}

impl RssSampleState {
    pub(crate) fn new() -> Self {
        Self {
            last_rss_sample_ns: AtomicU64::new(UNSET_NS),
            last_rss_bytes: AtomicUsize::new(0),
            last_rss_release_epoch: AtomicU64::new(0),
            last_purge_release_epoch: AtomicU64::new(0),
            last_release_purge_ns: AtomicU64::new(UNSET_NS),
        }
    }

    fn record_sample(&self, measured: usize, release_epoch: u64) {
        self.last_rss_bytes.store(measured, Ordering::Release);
        self.last_rss_release_epoch
            .fetch_max(release_epoch, Ordering::AcqRel);
    }
}

impl MemoryPool {
    pub(crate) fn record_release_for_rss(&self, bytes: usize) {
        if !self.account.rss_pressure_active.0.load(Ordering::Relaxed) {
            return;
        }
        let stride = rss_release_epoch_bytes(self.account.limit_bytes);
        let prev_released = self
            .account
            .released_bytes
            .0
            .fetch_add(bytes, Ordering::Relaxed);
        let steps = prev_released.wrapping_add(bytes) / stride - prev_released / stride;
        let bump = if bytes >= stride {
            (bytes / stride).max(steps) as u64
        } else {
            steps as u64
        };
        if bump > 0 {
            self.account
                .release_epoch
                .0
                .fetch_add(bump, Ordering::Release);
        }
    }

    /// Periodic real-RSS safety valve on bounded root pools.
    ///
    /// Samples process RSS via lightweight `/proc/self/statm` at most once per stride and
    /// watermark-scaled time interval so high-core-count runs do not contend on procfs. When
    /// `rss + bytes` breaches the host/cgroup redline (default `86%`), invokes a cooldown-gated
    /// allocator dirty-page purge (`arena.<all>.purge`, `500 ms` cooldown) and re-checks before
    /// rejecting with `MemoryLimitExceeded` so operators spill instead of tripping OS OOM-kill.
    pub(crate) fn check_rss_safety_valve(
        &self,
        bytes: usize,
        operator: &str,
    ) -> exn::Result<(), ExecError> {
        if !self.is_bounded() {
            return Ok(());
        }
        let prev = self
            .account
            .rss_check_bytes
            .0
            .fetch_add(bytes, Ordering::Relaxed);
        let next = prev.wrapping_add(bytes);
        if bytes < RSS_CHECK_STRIDE_BYTES
            && prev / RSS_CHECK_STRIDE_BYTES == next / RSS_CHECK_STRIDE_BYTES
        {
            return Ok(());
        }
        let ambient;
        let Some(ctx) = (match self.host() {
            Some(host) => Some(host.as_ref()),
            None => {
                ambient = crate::pool::try_active_driver_host();
                ambient.as_deref()
            }
        }) else {
            return Ok(());
        };
        let Some(capacity) = ctx.memory_capacity_bytes().filter(|&c| c > 0) else {
            return Ok(());
        };
        let base_redline =
            capacity / 100 * RSS_REDLINE_PCT + capacity % 100 * RSS_REDLINE_PCT / 100;
        let max_redline =
            capacity / 100 * RSS_MAX_REDLINE_PCT + capacity % 100 * RSS_MAX_REDLINE_PCT / 100;
        let redline = base_redline.max(self.account.limit_bytes.min(max_redline));

        let now_ns = ctx.monotonic_ns();
        let release_epoch = self.account.release_epoch.0.load(Ordering::Acquire);
        let last_ns = self
            .account
            .rss_sample
            .last_rss_sample_ns
            .load(Ordering::Acquire);
        let cached_rss = self
            .account
            .rss_sample
            .last_rss_bytes
            .load(Ordering::Acquire);
        let sampled_epoch = self
            .account
            .rss_sample
            .last_rss_release_epoch
            .load(Ordering::Acquire);
        let cached_breaches = cached_rss.saturating_add(bytes) > redline;
        // Releasing memory cannot increase RSS; only bypass the sample cache when the cached
        // reading would otherwise reject and a post-sample release may have reclaimed space.
        let release_invalidated = cached_breaches && release_epoch > sampled_epoch;
        let query_purge_threshold = self
            .account
            .limit_bytes
            .saturating_add(self.account.limit_bytes / 4);
        let warm_threshold = query_purge_threshold.min(redline) / 4 * 3;
        let sample_interval_ns = if last_ns == UNSET_NS || release_invalidated {
            0
        } else if !cached_breaches {
            if cached_rss < warm_threshold {
                RSS_HEALTHY_SAMPLE_INTERVAL_NS
            } else {
                RSS_WARM_SAMPLE_INTERVAL_NS
            }
        } else {
            RSS_PRESSURE_SAMPLE_INTERVAL_NS
        };

        let mut rss = if last_ns != UNSET_NS
            && !release_invalidated
            && now_ns.saturating_sub(last_ns) < sample_interval_ns
        {
            cached_rss
        } else if self
            .account
            .rss_sample
            .last_rss_sample_ns
            .compare_exchange(last_ns, now_ns, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
            || last_ns == UNSET_NS
        {
            let Some(measured) = ctx.process_rss_bytes() else {
                return Ok(());
            };
            self.account
                .rss_sample
                .record_sample(measured, release_epoch);
            measured
        } else {
            self.account
                .rss_sample
                .last_rss_bytes
                .load(Ordering::Acquire)
        };

        if rss.saturating_add(bytes) <= redline {
            // When an explicit query `memory_limit` is smaller than the host redline (e.g.
            // `2 GiB` on a 128 GiB machine), freed spill/hash-table pages can linger in allocator
            // arenas and inflate `VmHWM` past `1.5x memory_limit`. Proactively return dirty pages
            // to the OS once RSS crosses `1.25x memory_limit` on a tight `50 ms` cooldown without
            // rejecting the query.
            if query_purge_threshold < redline
                && rss > query_purge_threshold
                && ctx.purge_allocator_dirty_pages_with_cooldown(
                    now_ns,
                    RSS_QUERY_LIMIT_PURGE_COOLDOWN_NS,
                )
                && let Some(after_purge) = ctx.process_rss_bytes()
            {
                self.account
                    .rss_sample
                    .record_sample(after_purge, release_epoch);
                self.account
                    .rss_sample
                    .last_rss_sample_ns
                    .store(ctx.monotonic_ns(), Ordering::Release);
            }
            if rss < redline / 4 * 3 && self.account.rss_pressure_active.0.load(Ordering::Relaxed) {
                self.account
                    .rss_pressure_active
                    .0
                    .store(false, Ordering::Release);
            }
            return Ok(());
        }
        if !self.account.rss_pressure_active.0.load(Ordering::Relaxed) {
            self.account
                .rss_pressure_active
                .0
                .store(true, Ordering::Release);
        }
        let mut purged =
            ctx.purge_allocator_dirty_pages_with_cooldown(now_ns, RSS_PURGE_COOLDOWN_NS);
        if purged {
            self.account
                .rss_sample
                .last_purge_release_epoch
                .fetch_max(release_epoch, Ordering::AcqRel);
        } else {
            let last_purge_epoch = self
                .account
                .rss_sample
                .last_purge_release_epoch
                .load(Ordering::Acquire);
            if release_epoch > last_purge_epoch {
                let last_rel_ns = self
                    .account
                    .rss_sample
                    .last_release_purge_ns
                    .load(Ordering::Acquire);
                let debounce_ns = if release_epoch.saturating_sub(last_purge_epoch) >= 2 {
                    RSS_MAJOR_RELEASE_PURGE_DEBOUNCE_NS
                } else {
                    RSS_RELEASE_PURGE_DEBOUNCE_NS
                };
                let debounce_ok =
                    last_rel_ns == UNSET_NS || now_ns.saturating_sub(last_rel_ns) >= debounce_ns;
                if debounce_ok
                    && self
                        .account
                        .rss_sample
                        .last_release_purge_ns
                        .compare_exchange(last_rel_ns, now_ns, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    purged = ctx.purge_allocator_dirty_pages_with_cooldown(now_ns, 0);
                    if purged {
                        self.account
                            .rss_sample
                            .last_purge_release_epoch
                            .fetch_max(release_epoch, Ordering::AcqRel);
                    } else {
                        let _ = self
                            .account
                            .rss_sample
                            .last_release_purge_ns
                            .compare_exchange(
                                now_ns,
                                last_rel_ns,
                                Ordering::AcqRel,
                                Ordering::Relaxed,
                            );
                    }
                }
            }
        }
        if purged && let Some(after_purge) = ctx.process_rss_bytes() {
            self.account
                .rss_sample
                .record_sample(after_purge, release_epoch);
            self.account
                .rss_sample
                .last_rss_sample_ns
                .store(ctx.monotonic_ns(), Ordering::Release);
            rss = after_purge;
            if rss.saturating_add(bytes) <= redline {
                if rss < redline / 4 * 3
                    && self.account.rss_pressure_active.0.load(Ordering::Relaxed)
                {
                    self.account
                        .rss_pressure_active
                        .0
                        .store(false, Ordering::Release);
                }
                return Ok(());
            }
        }
        exn::bail!(ExecError::memory_limit_exceeded(format!(
            "{operator} rejected by process RSS safety valve (rss {rss} + requested {bytes} > redline {redline} of {capacity} bytes)"
        )));
    }
}
