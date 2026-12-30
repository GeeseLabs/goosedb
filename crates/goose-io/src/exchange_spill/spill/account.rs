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

//! Spill capacity policies, pressure watermarks, reclaimer/fault hooks, and per-query spill
//! accounting for [`crate::spill::governor::SpillGovernor`].

#[cfg(feature = "test-utils")]
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::ErrorCode;
use parking_lot::Mutex;

use crate::IoError;
use crate::spill::volume::SpillVolumeSnapshot;

/// Default protected headroom floor on a dedicated scratch volume (`8 GiB`).
pub(crate) const DEFAULT_DEDICATED_RESERVE_BYTES: u64 = 8 * 1024 * 1024 * 1024;
/// Default protected headroom floor when spill shares `/` (`16 GiB`).
pub(crate) const DEFAULT_ROOT_RESERVE_BYTES: u64 = 16 * 1024 * 1024 * 1024;
/// Default protected headroom percentage on dedicated scratch volumes (`5%`).
pub(crate) const DEFAULT_DEDICATED_RESERVE_PCT: u64 = 5;
/// Default protected headroom percentage when spill shares `/` (`10%`).
pub(crate) const DEFAULT_ROOT_RESERVE_PCT: u64 = 10;
/// Floor for adaptive reserve clamping on constrained development/CI volumes (`64 MiB`).
pub(crate) const ADAPTIVE_MIN_RESERVE_BYTES: u64 = 64 * 1024 * 1024;
/// Default minimum free inodes kept available before rejecting new spill files.
pub(crate) const DEFAULT_MIN_FREE_INODES: u64 = 64;
/// Default interval between cached `fstatfs` volume refreshes.
pub(crate) const DEFAULT_PROBE_INTERVAL: Duration = Duration::from_millis(250);

/// Pressure watermark percentages against usable device headroom.
pub(crate) const GUARDED_PCT: u64 = 75;
pub(crate) const RECLAIM_PCT: u64 = 85;
pub(crate) const OVERFLOW_PCT: u64 = 90;
pub(crate) const RESUME_PCT: u64 = 65;

/// Hysteresis pressure level for a physical spill device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpillPressureState {
    Normal,
    Guarded,
    Reclaim,
    Overflow,
    Critical,
}

/// Physical bytes released by a [`SpillSpaceReclaimer`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReclaimOutcome {
    pub reclaimed_bytes: u64,
    pub still_pinned_bytes: u64,
}

/// Hook implemented by disposable local caches (such as scan-cache tiers) so spill
/// pressure can suspend fills and reclaim local storage before rejecting spill extents.
pub trait SpillSpaceReclaimer: Send + Sync {
    fn suspend_fills(&self, device_id: u64);
    fn reclaim(&self, device_id: u64, target_bytes: u64) -> exn::Result<ReclaimOutcome, IoError>;
    fn resume_fills(&self, device_id: u64);
    /// Returns `false` once a weak reclaimer's backing cache has been dropped so the governor
    /// can prune stale entries when new caches register.
    fn is_alive(&self) -> bool {
        true
    }
}

/// Deterministic I/O fault injection hooks compiled only under tests or `test-utils`.
#[cfg(feature = "test-utils")]
pub trait SpillFaultHook: Send + Sync {
    /// Called before writing `len` bytes at `offset` in `path`.
    /// Return `Ok(None)` to allow the full write, `Ok(Some(n))` to cap this syscall to `n`
    /// bytes (then invoke `before_write` again at `offset + n`), or `Err(io_err)` to inject
    /// a write failure.
    fn before_write(
        &self,
        _path: &Path,
        _offset: u64,
        _len: usize,
    ) -> std::io::Result<Option<usize>> {
        Ok(None)
    }

    fn before_flush(&self, _path: &Path) -> std::io::Result<()> {
        Ok(())
    }

    fn before_unlink(&self, _path: &Path) -> std::io::Result<()> {
        Ok(())
    }
}

/// Capacity policy enforced by [`crate::spill::governor::SpillGovernor`] on each physical
/// filesystem device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpillCapacityPolicy {
    /// Optional explicit upper bound on spill bytes accounted on a single device.
    pub max_bytes: Option<u64>,
    /// Minimum free bytes protected on dedicated scratch volumes.
    pub dedicated_reserve_bytes: u64,
    /// Minimum free bytes protected when spill shares the root filesystem (`/`).
    pub root_reserve_bytes: u64,
    /// Percentage (`0..=100`) of total volume capacity kept in reserve on dedicated volumes.
    pub dedicated_reserve_pct: u64,
    /// Percentage (`0..=100`) of total volume capacity kept in reserve on root-shared volumes.
    pub root_reserve_pct: u64,
    /// When true (default ambient policy), clamps the fixed byte reserve floor to at most
    /// `total_bytes / 4` so small container tmpfs or CI volumes remain usable.
    pub adaptive_small_volume: bool,
    /// Minimum free inodes reserved before rejecting new spill file creation.
    pub min_free_inodes: u64,
    /// Cache TTL for periodic `fstatfs` volume refreshes.
    pub probe_interval: Duration,
}

impl Default for SpillCapacityPolicy {
    fn default() -> Self {
        Self {
            max_bytes: None,
            dedicated_reserve_bytes: DEFAULT_DEDICATED_RESERVE_BYTES,
            root_reserve_bytes: DEFAULT_ROOT_RESERVE_BYTES,
            dedicated_reserve_pct: DEFAULT_DEDICATED_RESERVE_PCT,
            root_reserve_pct: DEFAULT_ROOT_RESERVE_PCT,
            adaptive_small_volume: true,
            min_free_inodes: DEFAULT_MIN_FREE_INODES,
            probe_interval: DEFAULT_PROBE_INTERVAL,
        }
    }
}

impl SpillCapacityPolicy {
    /// Builds an exact policy with no small-volume floor clamping and immediate volume probing.
    pub fn explicit(max_bytes: Option<u64>, reserve_bytes: u64) -> Self {
        Self {
            max_bytes,
            dedicated_reserve_bytes: reserve_bytes,
            root_reserve_bytes: reserve_bytes,
            dedicated_reserve_pct: 0,
            root_reserve_pct: 0,
            adaptive_small_volume: false,
            min_free_inodes: DEFAULT_MIN_FREE_INODES,
            probe_interval: Duration::ZERO,
        }
    }

    pub fn with_max_bytes(mut self, max_bytes: Option<u64>) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    pub fn with_probe_interval(mut self, interval: Duration) -> Self {
        self.probe_interval = interval;
        self
    }

    /// Computes the protected headroom reserve for a probed filesystem volume.
    ///
    /// When `adaptive_small_volume` is enabled (ambient default policy) and `baseline_available`
    /// is provided (captured once when a device is first observed), constrained containers or CI
    /// runners whose initial free space is below `2 × target_reserve` cap their fixed reserve to
    /// `max(64 MiB, baseline_available / 4)` (and at most `baseline_available / 2`) so they keep
    /// a fixed non-shrinking safety buffer without spuriously rejecting small spills.
    pub fn reserve_headroom_for_baseline(
        &self,
        snap: &SpillVolumeSnapshot,
        baseline_available: Option<u64>,
    ) -> u64 {
        let (floor, pct) = if snap.shares_root {
            (self.root_reserve_bytes, self.root_reserve_pct)
        } else {
            (self.dedicated_reserve_bytes, self.dedicated_reserve_pct)
        };
        let ratio_bytes = if pct == 0 || snap.total_bytes == 0 {
            0
        } else {
            let num = u128::from(snap.total_bytes).saturating_mul(u128::from(pct.min(100)));
            u64::try_from(num.div_ceil(100)).unwrap_or(u64::MAX)
        };
        let target = floor.max(ratio_bytes);
        if self.adaptive_small_volume {
            let baseline = baseline_available.unwrap_or(snap.available_bytes);
            if baseline < target.saturating_mul(2) {
                let adaptive = (baseline / 4)
                    .max(ADAPTIVE_MIN_RESERVE_BYTES)
                    .min(baseline / 2);
                return target.min(adaptive);
            }
        }
        target
    }

    /// Computes the protected headroom reserve for a standalone volume snapshot.
    pub fn reserve_headroom(&self, snap: &SpillVolumeSnapshot) -> u64 {
        self.reserve_headroom_for_baseline(snap, None)
    }
}

/// Storage tier targeted during deterministic Tier 4 spill victim selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpillTier {
    Local,
    Remote,
}

/// Execution lifecycle state of a query spill account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuerySpillState {
    Running,
    Shedding,
    Finished,
}

const QUERY_STATE_RUNNING: u8 = 0;
const QUERY_STATE_SHEDDING: u8 = 1;
const QUERY_STATE_FINISHED: u8 = 2;

/// Details of the single victim query selected by
/// [`crate::spill::governor::SpillGovernor::shed_heaviest_victim`].
#[derive(Debug, Clone)]
pub struct ShedVictim {
    pub query_id: String,
    pub generation: u64,
    pub reclaimable_bytes: u64,
    pub error: IoError,
}

/// Outcome of a deterministic Tier 4 victim-selection request.
#[derive(Debug, Clone)]
pub enum ShedOutcome {
    /// Atomically transitioned one query from `Running` to `Shedding`, cancelled it, and
    /// latched its terminal spill error.
    Shed(ShedVictim),
    /// Another victim is already draining; wait for capacity reconciliation before shedding more.
    AlreadyShedding { query_id: String, generation: u64 },
    /// No active `Running` query holds reclaimable spill bytes on the constrained tier.
    NoEligibleVictim,
}

/// Shared per-query spill ledger spanning local and remote runtimes for one query.
#[derive(Debug)]
pub struct QuerySpillAccount {
    pub(crate) tenant: goose_ir::TenantTag,
    query_id: String,
    generation: u64,
    quota_bytes: Option<u64>,
    quota_lock: Mutex<()>,
    state: AtomicU8,
    cancelled: Arc<AtomicBool>,
    scans: goose_vector::ScanByteBudget,
    terminal_error: Mutex<Option<IoError>>,
    local_live_bytes: AtomicU64,
    remote_live_bytes: AtomicU64,
    pending_bytes: AtomicU64,
    cleanup_pending_bytes: AtomicU64,
    bytes_spilled: AtomicU64,
}

impl QuerySpillAccount {
    pub fn new(query_id: impl Into<String>, quota_bytes: Option<u64>) -> Arc<Self> {
        Self::new_scoped(query_id, 0, quota_bytes, Arc::new(AtomicBool::new(false)))
    }

    pub fn new_scoped(
        query_id: impl Into<String>,
        generation: u64,
        quota_bytes: Option<u64>,
        cancelled: Arc<AtomicBool>,
    ) -> Arc<Self> {
        Self::for_tenant(
            Default::default(),
            query_id.into(),
            generation,
            quota_bytes,
            cancelled,
        )
    }

    pub(crate) fn for_tenant(
        tenant: goose_ir::TenantTag,
        query_id: String,
        generation: u64,
        quota_bytes: Option<u64>,
        cancelled: Arc<AtomicBool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            tenant,
            query_id,
            generation,
            quota_bytes,
            quota_lock: Mutex::new(()),
            state: AtomicU8::new(QUERY_STATE_RUNNING),
            cancelled,
            scans: goose_vector::ScanByteBudget::current(),
            terminal_error: Mutex::new(None),
            local_live_bytes: AtomicU64::new(0),
            remote_live_bytes: AtomicU64::new(0),
            pending_bytes: AtomicU64::new(0),
            cleanup_pending_bytes: AtomicU64::new(0),
            bytes_spilled: AtomicU64::new(0),
        })
    }

    pub(crate) fn upload_budget(
        &self,
        cancel: Option<Arc<AtomicBool>>,
    ) -> goose_vector::ScanByteBudget {
        let current = goose_vector::ScanByteBudget::current();
        if current.read_cancellation().is_some() {
            current
        } else if self.scans.read_cancellation().is_some() {
            self.scans.clone()
        } else {
            current.with_cancellation(cancel.unwrap_or_else(|| self.cancelled.clone()))
        }
    }

    pub fn anonymous() -> Arc<Self> {
        Self::new("anonymous", None)
    }

    pub fn query_id(&self) -> &str {
        &self.query_id
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn state(&self) -> QuerySpillState {
        match self.state.load(Ordering::Acquire) {
            QUERY_STATE_RUNNING => QuerySpillState::Running,
            QUERY_STATE_SHEDDING => QuerySpillState::Shedding,
            _ => QuerySpillState::Finished,
        }
    }

    pub fn cancelled_flag(&self) -> &Arc<AtomicBool> {
        &self.cancelled
    }

    pub fn terminal_error(&self) -> Option<IoError> {
        self.terminal_error.lock().clone()
    }

    pub fn mark_finished(&self) {
        self.state.store(QUERY_STATE_FINISHED, Ordering::Release);
    }

    /// Generation-fenced liveness check preventing late spill publications after cancellation
    /// or replacement of a query generation.
    pub fn check_active(&self, expected_generation: u64) -> exn::Result<(), IoError> {
        if self.generation != expected_generation {
            exn::bail!(IoError::new(
                ErrorCode::Cancelled,
                format!(
                    "Spill publication rejected for query '{}': generation {} replaced by {}",
                    self.query_id, expected_generation, self.generation
                ),
            ));
        }
        if let Some(err) = self.terminal_error() {
            return Err(exn::Exn::new(err));
        }
        if self.state() != QuerySpillState::Running
            || self.cancelled.load(Ordering::Acquire)
            || self
                .scans
                .read_cancellation()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            exn::bail!(IoError::new(
                ErrorCode::Cancelled,
                format!("Query '{}' is no longer active for spill", self.query_id),
            ));
        }
        Ok(())
    }

    pub(crate) fn try_begin_shedding(&self, error: IoError) -> bool {
        if self
            .state
            .compare_exchange(
                QUERY_STATE_RUNNING,
                QUERY_STATE_SHEDDING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return false;
        }
        *self.terminal_error.lock() = Some(error);
        self.cancelled.store(true, Ordering::Release);
        if let Some(cancel) = self.scans.read_cancellation() {
            cancel.store(true, Ordering::Release);
        }
        true
    }

    pub fn tier_live_bytes(&self, tier: SpillTier) -> u64 {
        match tier {
            SpillTier::Local => self.local_live_bytes(),
            SpillTier::Remote => self.remote_live_bytes(),
        }
    }

    pub fn quota_bytes(&self) -> Option<u64> {
        self.quota_bytes
    }

    pub fn local_live_bytes(&self) -> u64 {
        self.local_live_bytes.load(Ordering::Relaxed)
    }

    pub fn remote_live_bytes(&self) -> u64 {
        self.remote_live_bytes.load(Ordering::Relaxed)
    }

    pub fn pending_bytes(&self) -> u64 {
        self.pending_bytes.load(Ordering::Relaxed)
    }

    pub fn cleanup_pending_bytes(&self) -> u64 {
        self.cleanup_pending_bytes.load(Ordering::Relaxed)
    }

    pub fn bytes_spilled(&self) -> u64 {
        self.bytes_spilled.load(Ordering::Relaxed)
    }

    pub fn total_accounted_bytes(&self) -> u64 {
        self.local_live_bytes()
            .saturating_add(self.remote_live_bytes())
            .saturating_add(self.pending_bytes())
            .saturating_add(self.cleanup_pending_bytes())
    }

    pub(crate) fn try_reserve_quota(&self, bytes: u64) -> exn::Result<(), IoError> {
        self.check_active(self.generation)?;
        // A reservation moving from pending to live must never appear as
        // spare capacity to a concurrent writer on either tier.
        let _guard = self.quota_bytes.map(|_| self.quota_lock.lock());
        if let Some(quota) = self.quota_bytes {
            let used = self.total_accounted_bytes();
            if bytes > quota.saturating_sub(used) {
                exn::bail!(IoError::new(
                    ErrorCode::QuotaExceeded,
                    format!(
                        "Spill quota exceeded for query '{}': requested {bytes} bytes, accounted {used} / {quota} bytes",
                        self.query_id,
                    ),
                ));
            }
        }
        self.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn release_pending(&self, bytes: u64) {
        if bytes != 0 {
            sub_saturating(&self.pending_bytes, bytes);
        }
    }

    fn tier_live_counter(&self, tier: SpillTier) -> &AtomicU64 {
        match tier {
            SpillTier::Local => &self.local_live_bytes,
            SpillTier::Remote => &self.remote_live_bytes,
        }
    }

    fn commit_tier(&self, tier: SpillTier, reserved: u64, written: u64) {
        let _guard = self.quota_bytes.map(|_| self.quota_lock.lock());
        if reserved != 0 {
            sub_saturating(&self.pending_bytes, reserved);
        }
        if written != 0 {
            self.tier_live_counter(tier)
                .fetch_add(written, Ordering::Relaxed);
            self.bytes_spilled.fetch_add(written, Ordering::Relaxed);
        }
    }

    fn release_tier_live(&self, tier: SpillTier, bytes: u64, defer_to_cleanup: bool) {
        if bytes == 0 {
            return;
        }
        let _guard = self.quota_bytes.map(|_| self.quota_lock.lock());
        sub_saturating(self.tier_live_counter(tier), bytes);
        if defer_to_cleanup {
            self.cleanup_pending_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub(crate) fn commit_local(&self, reserved: u64, written: u64) {
        self.commit_tier(SpillTier::Local, reserved, written);
    }

    pub(crate) fn release_local_live(&self, bytes: u64, defer_to_cleanup: bool) {
        self.release_tier_live(SpillTier::Local, bytes, defer_to_cleanup);
    }

    pub(crate) fn clear_cleanup_pending(&self, bytes: u64) {
        if bytes != 0 {
            sub_saturating(&self.cleanup_pending_bytes, bytes);
        }
    }

    pub(crate) fn reserve_remote(&self, bytes: u64) -> exn::Result<(), IoError> {
        if bytes == 0 {
            return Ok(());
        }
        self.try_reserve_quota(bytes)
    }

    pub(crate) fn release_remote_pending(&self, bytes: u64) {
        self.release_pending(bytes);
    }

    pub(crate) fn commit_remote(&self, reserved: u64, written: u64) {
        self.commit_tier(SpillTier::Remote, reserved, written);
    }

    pub(crate) fn defer_remote_cleanup(&self, bytes: u64) {
        self.cleanup_pending_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn release_remote_live(&self, bytes: u64) {
        let _guard = self.quota_bytes.map(|_| self.quota_lock.lock());
        self.defer_remote_cleanup(bytes);
        sub_saturating(&self.remote_live_bytes, bytes);
    }

    pub(crate) fn clear_remote_cleanup_pending(&self, bytes: u64) {
        self.clear_cleanup_pending(bytes);
    }
}

pub(crate) fn sub_saturating(counter: &AtomicU64, delta: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        Some(cur.saturating_sub(delta))
    });
}
