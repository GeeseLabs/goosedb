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

//! Device-wide local spill capacity governance, two-phase extent reservation,
//! per-query accounting, and disposable-cache reclamation hooks.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use parking_lot::Mutex;

use crate::error::IoError;
use crate::spill::volume::OsVolumeProbe;
use crate::spill::volume::SpillVolumeProbe;
use crate::spill::volume::SpillVolumeSnapshot;

/// Default protected headroom floor on a dedicated scratch volume (`8 GiB`).
const DEFAULT_DEDICATED_RESERVE_BYTES: u64 = 8 * 1024 * 1024 * 1024;
/// Default protected headroom floor when spill shares `/` (`16 GiB`).
const DEFAULT_ROOT_RESERVE_BYTES: u64 = 16 * 1024 * 1024 * 1024;
/// Default protected headroom percentage on dedicated scratch volumes (`5%`).
const DEFAULT_DEDICATED_RESERVE_PCT: u64 = 5;
/// Default protected headroom percentage when spill shares `/` (`10%`).
const DEFAULT_ROOT_RESERVE_PCT: u64 = 10;
/// Floor for adaptive reserve clamping on constrained development/CI volumes (`64 MiB`).
const ADAPTIVE_MIN_RESERVE_BYTES: u64 = 64 * 1024 * 1024;
/// Default minimum free inodes kept available before rejecting new spill files.
const DEFAULT_MIN_FREE_INODES: u64 = 64;
/// Default interval between cached `fstatfs` volume refreshes.
const DEFAULT_PROBE_INTERVAL: Duration = Duration::from_millis(250);

/// Pressure watermark percentages against usable device headroom.
const GUARDED_PCT: u64 = 75;
const RECLAIM_PCT: u64 = 85;
const OVERFLOW_PCT: u64 = 90;
const RESUME_PCT: u64 = 65;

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
#[doc(hidden)]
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

/// Capacity policy enforced by [`SpillGovernor`] on each physical filesystem device.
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

/// Details of the single victim query selected by [`SpillGovernor::shed_heaviest_victim`].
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
    query_id: String,
    generation: u64,
    quota_bytes: Option<u64>,
    state: AtomicU8,
    cancelled: Arc<AtomicBool>,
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
        Arc::new(Self {
            query_id: query_id.into(),
            generation,
            quota_bytes,
            state: AtomicU8::new(QUERY_STATE_RUNNING),
            cancelled,
            terminal_error: Mutex::new(None),
            local_live_bytes: AtomicU64::new(0),
            remote_live_bytes: AtomicU64::new(0),
            pending_bytes: AtomicU64::new(0),
            cleanup_pending_bytes: AtomicU64::new(0),
            bytes_spilled: AtomicU64::new(0),
        })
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
        if self.state() != QuerySpillState::Running || self.cancelled.load(Ordering::Acquire) {
            exn::bail!(IoError::new(
                ErrorCode::Cancelled,
                format!("Query '{}' is no longer active for spill", self.query_id),
            ));
        }
        Ok(())
    }

    fn try_begin_shedding(&self, error: IoError) -> bool {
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

    fn try_reserve_quota(&self, bytes: u64) -> exn::Result<(), IoError> {
        if self.state() == QuerySpillState::Shedding {
            let err = self.terminal_error().unwrap_or_else(|| {
                IoError::new(
                    ErrorCode::QuotaExceeded,
                    format!(
                        "Query '{}' was shed due to spill capacity exhaustion",
                        self.query_id
                    ),
                )
            });
            return Err(exn::Exn::new(err));
        }
        let Some(quota) = self.quota_bytes else {
            self.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
            return Ok(());
        };
        loop {
            let pending = self.pending_bytes.load(Ordering::Acquire);
            let live = self
                .local_live_bytes
                .load(Ordering::Acquire)
                .saturating_add(self.remote_live_bytes.load(Ordering::Acquire))
                .saturating_add(self.cleanup_pending_bytes.load(Ordering::Acquire));
            let total = live.saturating_add(pending).saturating_add(bytes);
            if total > quota {
                exn::bail!(IoError::new(
                    ErrorCode::QuotaExceeded,
                    format!(
                        "Spill quota exceeded for query '{}': requested {bytes} bytes, accounted {} / {quota} bytes",
                        self.query_id,
                        live.saturating_add(pending)
                    ),
                ));
            }
            if self
                .pending_bytes
                .compare_exchange_weak(
                    pending,
                    pending.saturating_add(bytes),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    fn release_pending(&self, bytes: u64) {
        if bytes != 0 {
            sub_saturating(&self.pending_bytes, bytes);
        }
    }

    fn commit_local(&self, reserved: u64, written: u64) {
        if reserved != 0 {
            sub_saturating(&self.pending_bytes, reserved);
        }
        if written != 0 {
            self.local_live_bytes.fetch_add(written, Ordering::Relaxed);
            self.bytes_spilled.fetch_add(written, Ordering::Relaxed);
        }
    }

    fn release_local_live(&self, bytes: u64, defer_to_cleanup: bool) {
        if bytes == 0 {
            return;
        }
        sub_saturating(&self.local_live_bytes, bytes);
        if defer_to_cleanup {
            self.cleanup_pending_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    fn clear_cleanup_pending(&self, bytes: u64) {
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
        if reserved != 0 {
            sub_saturating(&self.pending_bytes, reserved);
        }
        if written != 0 {
            self.remote_live_bytes.fetch_add(written, Ordering::Relaxed);
            self.bytes_spilled.fetch_add(written, Ordering::Relaxed);
        }
    }

    pub(crate) fn release_remote_live(&self, bytes: u64, defer_to_cleanup: bool) {
        if bytes == 0 {
            return;
        }
        sub_saturating(&self.remote_live_bytes, bytes);
        if defer_to_cleanup {
            self.cleanup_pending_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub(crate) fn clear_remote_cleanup_pending(&self, bytes: u64) {
        self.clear_cleanup_pending(bytes);
    }
}

/// Point-in-time snapshot of a physical device's spill ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceAccountingSnapshot {
    pub device_id: u64,
    pub committed_live_bytes: u64,
    pub reserved_pending_bytes: u64,
    pub cleanup_pending_bytes: u64,
    pub pressure: SpillPressureState,
    pub fills_suspended: bool,
    pub last_volume: Option<SpillVolumeSnapshot>,
}

struct PendingCleanup {
    path: PathBuf,
    bytes: u64,
    account: Arc<QuerySpillAccount>,
}

struct DeviceLedger {
    committed_live_bytes: u64,
    reserved_pending_bytes: u64,
    cleanup_pending_bytes: u64,
    /// Bytes committed to this device since `last_probe_ns` that may not yet be reflected
    /// in `last_volume.available_bytes` while using a cached probe snapshot.
    committed_since_probe: u64,
    /// Available bytes observed on the first probe of this device (anchors adaptive small-volume
    /// reserve calculation so the protected reserve never shrinks as spill consumes space).
    baseline_available: Option<u64>,
    last_volume: Option<SpillVolumeSnapshot>,
    last_probe_ns: Option<u64>,
    pressure: SpillPressureState,
    fills_suspended: bool,
    reclaim_in_progress: bool,
    pending_cleanups: Vec<PendingCleanup>,
}

impl Default for DeviceLedger {
    fn default() -> Self {
        Self {
            committed_live_bytes: 0,
            reserved_pending_bytes: 0,
            cleanup_pending_bytes: 0,
            committed_since_probe: 0,
            baseline_available: None,
            last_volume: None,
            last_probe_ns: None,
            pressure: SpillPressureState::Normal,
            fills_suspended: false,
            reclaim_in_progress: false,
            pending_cleanups: Vec::new(),
        }
    }
}

impl DeviceLedger {
    fn total_accounted(&self) -> u64 {
        self.committed_live_bytes
            .saturating_add(self.reserved_pending_bytes)
            .saturating_add(self.cleanup_pending_bytes)
    }

    /// Bytes not yet reflected in `last_volume.available_bytes`.
    fn unreflected_bytes(&self, probe_reflects_committed: bool) -> u64 {
        if probe_reflects_committed {
            self.reserved_pending_bytes
                .saturating_add(self.committed_since_probe)
        } else {
            self.total_accounted()
        }
    }

    fn snapshot(&self, device_id: u64) -> DeviceAccountingSnapshot {
        DeviceAccountingSnapshot {
            device_id,
            committed_live_bytes: self.committed_live_bytes,
            reserved_pending_bytes: self.reserved_pending_bytes,
            cleanup_pending_bytes: self.cleanup_pending_bytes,
            pressure: self.pressure,
            fills_suspended: self.fills_suspended,
            last_volume: self.last_volume,
        }
    }
}

struct GovernorState {
    devices: HashMap<u64, DeviceLedger>,
    warned_root_devices: HashSet<u64>,
    reclaimers: Vec<Arc<dyn SpillSpaceReclaimer>>,
    queries: Vec<Weak<QuerySpillAccount>>,
}

/// Host-wide local spill capacity governor enforcing per-device reserve floors,
/// per-query spill quotas, two-phase extent reservations, and failed-unlink reconciliation.
pub struct SpillGovernor {
    policy: SpillCapacityPolicy,
    probe: Arc<dyn SpillVolumeProbe>,
    state: Mutex<GovernorState>,
    #[cfg(feature = "test-utils")]
    fault_hook: Mutex<Option<Arc<dyn SpillFaultHook>>>,
}

impl Default for SpillGovernor {
    fn default() -> Self {
        Self::new(SpillCapacityPolicy::default(), Arc::new(OsVolumeProbe))
    }
}

impl SpillGovernor {
    pub fn new(policy: SpillCapacityPolicy, probe: Arc<dyn SpillVolumeProbe>) -> Self {
        Self {
            policy,
            probe,
            state: Mutex::new(GovernorState {
                devices: HashMap::new(),
                warned_root_devices: HashSet::new(),
                reclaimers: Vec::new(),
                queries: Vec::new(),
            }),
            #[cfg(feature = "test-utils")]
            fault_hook: Mutex::new(None),
        }
    }

    pub fn with_policy(policy: SpillCapacityPolicy) -> Self {
        Self::new(policy, Arc::new(OsVolumeProbe))
    }

    pub fn with_probe(policy: SpillCapacityPolicy, probe: Arc<dyn SpillVolumeProbe>) -> Self {
        Self::new(policy, probe)
    }

    pub fn policy(&self) -> SpillCapacityPolicy {
        self.policy
    }

    pub fn register_reclaimer(&self, reclaimer: Arc<dyn SpillSpaceReclaimer>) {
        let mut state = self.state.lock();
        state.reclaimers.retain(|r| r.is_alive());
        state.reclaimers.push(reclaimer);
    }

    /// Registers an active query spill account for deterministic Tier 4 victim selection.
    pub fn register_query(&self, account: &Arc<QuerySpillAccount>) {
        let mut state = self.state.lock();
        state.queries.retain(|weak| weak.strong_count() > 0);
        if !state
            .queries
            .iter()
            .any(|weak| weak.upgrade().is_some_and(|a| Arc::ptr_eq(&a, account)))
        {
            state.queries.push(Arc::downgrade(account));
        }
    }

    /// Marks `account` finished and unregisters it from active victim selection.
    pub fn unregister_query(&self, account: &Arc<QuerySpillAccount>) {
        account.mark_finished();
        let mut state = self.state.lock();
        state.queries.retain(|weak| {
            weak.upgrade()
                .is_some_and(|existing| !Arc::ptr_eq(&existing, account))
        });
    }

    /// Deterministically selects and sheds at most one active query holding the largest
    /// reclaimable spill footprint on `tier` (tie-breaking by `pending_bytes`, then stable
    /// `query_id`).
    ///
    /// If another query is already in `Shedding`, returns [`ShedOutcome::AlreadyShedding`] so
    /// capacity is re-evaluated after that victim drains instead of cascading across healthy
    /// queries.
    pub fn shed_heaviest_victim(&self, tier: SpillTier, reason: &str) -> ShedOutcome {
        let mut state = self.state.lock();
        let mut live = Vec::new();
        state.queries.retain(|weak| {
            if let Some(account) = weak.upgrade()
                && account.state() != QuerySpillState::Finished
            {
                live.push(account);
                return true;
            }
            false
        });

        // Never cascade to a second victim while a prior victim is still shedding.
        if let Some(shedding) = live
            .iter()
            .find(|account| account.state() == QuerySpillState::Shedding)
        {
            return ShedOutcome::AlreadyShedding {
                query_id: shedding.query_id().to_owned(),
                generation: shedding.generation(),
            };
        }

        let mut candidates: Vec<(u64, u64, Arc<QuerySpillAccount>)> = live
            .into_iter()
            .filter(|account| account.state() == QuerySpillState::Running)
            .filter_map(|account| {
                let tier_bytes = account.tier_live_bytes(tier);
                let pending = account.pending_bytes();
                let reclaimable = tier_bytes.saturating_add(pending);
                (reclaimable > 0).then_some((tier_bytes, pending, account))
            })
            .collect();

        if candidates.is_empty() {
            return ShedOutcome::NoEligibleVictim;
        }

        // Primary: largest live footprint on constrained tier; secondary: pending bytes;
        // tertiary: lexicographically smallest query_id for deterministic tie-breaking.
        candidates.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| a.2.query_id().cmp(b.2.query_id()))
        });

        let (tier_bytes, pending, victim) = candidates.remove(0);
        let reclaimable = tier_bytes.saturating_add(pending);
        let tier_name = match tier {
            SpillTier::Local => "local",
            SpillTier::Remote => "remote",
        };
        let error = IoError::new(
            ErrorCode::QuotaExceeded,
            format!(
                "Query '{}' (gen {}) shed due to {tier_name} spill capacity exhaustion ({reclaimable} reclaimable bytes): {reason}",
                victim.query_id(),
                victim.generation()
            ),
        );
        if victim.try_begin_shedding(error.clone()) {
            ShedOutcome::Shed(ShedVictim {
                query_id: victim.query_id().to_owned(),
                generation: victim.generation(),
                reclaimable_bytes: reclaimable,
                error,
            })
        } else {
            ShedOutcome::AlreadyShedding {
                query_id: victim.query_id().to_owned(),
                generation: victim.generation(),
            }
        }
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn set_fault_hook(&self, hook: Option<Arc<dyn SpillFaultHook>>) {
        *self.fault_hook.lock() = hook;
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn fault_hook(&self) -> Option<Arc<dyn SpillFaultHook>> {
        self.fault_hook.lock().clone()
    }

    /// Probes a spill root once on startup/orphan-recovery, registers its physical device,
    /// and logs a clear warning if the spill root shares `/`.
    pub fn initialize_root(
        &self,
        root: &Path,
    ) -> exn::Result<Option<SpillVolumeSnapshot>, IoError> {
        let Some(snap) = self.probe.snapshot(root)? else {
            return Ok(None);
        };
        let (should_warn, reserve) = {
            let mut state = self.state.lock();
            let ledger = state.devices.entry(snap.device_id).or_default();
            let baseline = *ledger
                .baseline_available
                .get_or_insert(snap.available_bytes);
            ledger.last_volume = Some(snap);
            ledger.last_probe_ns = Some(GlobalContext::current().monotonic_ns());
            ledger.committed_since_probe = 0;
            (
                snap.shares_root && state.warned_root_devices.insert(snap.device_id),
                self.policy
                    .reserve_headroom_for_baseline(&snap, Some(baseline)),
            )
        };
        if should_warn {
            log::warn!(
                "Spill root '{}' shares the root filesystem (device {}, available {} bytes, reserve {} bytes); configure a dedicated scratch volume for heavy external spill",
                root.display(),
                snap.device_id,
                snap.available_bytes,
                reserve,
            );
        }
        Ok(Some(snap))
    }

    /// Checks free-inode headroom before creating a new local spill file and resolves the
    /// physical device ID for subsequent accounting.
    pub fn admit_file_creation(&self, path: &Path) -> exn::Result<u64, IoError> {
        let Some(snap) = self.probe.snapshot(path)? else {
            return Ok(0);
        };
        if let Some(inodes) = snap.available_inodes
            && inodes <= self.policy.min_free_inodes
        {
            exn::bail!(IoError::new(
                ErrorCode::QuotaExceeded,
                format!(
                    "Spill volume for '{}' has insufficient free inodes ({inodes} <= {})",
                    path.display(),
                    self.policy.min_free_inodes
                ),
            ));
        }
        let (should_warn, reserve) = {
            let mut state = self.state.lock();
            let ledger = state.devices.entry(snap.device_id).or_default();
            let baseline = *ledger
                .baseline_available
                .get_or_insert(snap.available_bytes);
            ledger.last_volume = Some(snap);
            ledger.last_probe_ns = Some(GlobalContext::current().monotonic_ns());
            ledger.committed_since_probe = 0;
            (
                snap.shares_root && state.warned_root_devices.insert(snap.device_id),
                self.policy
                    .reserve_headroom_for_baseline(&snap, Some(baseline)),
            )
        };
        if should_warn {
            log::warn!(
                "Spill directory '{}' shares the root filesystem (device {}, available {} bytes, reserve {} bytes)",
                path.display(),
                snap.device_id,
                snap.available_bytes,
                reserve,
            );
        }
        Ok(snap.device_id)
    }

    /// Reserves `requested` bytes for an upcoming local spill write on `device_id`.
    ///
    /// Returns an RAII [`SpillExtentReservation`] that releases any uncommitted bytes on drop.
    pub fn reserve(
        self: &Arc<Self>,
        device_id: u64,
        path: &Path,
        account: &Arc<QuerySpillAccount>,
        requested: u64,
    ) -> exn::Result<SpillExtentReservation, IoError> {
        if requested == 0 {
            return Ok(SpillExtentReservation {
                governor: Arc::clone(self),
                account: Arc::clone(account),
                device_id,
                reserved_bytes: 0,
            });
        }
        account.try_reserve_quota(requested)?;
        let result = self.reserve_device(device_id, path, requested);
        match result {
            Ok(resolved_device) => Ok(SpillExtentReservation {
                governor: Arc::clone(self),
                account: Arc::clone(account),
                device_id: resolved_device,
                reserved_bytes: requested,
            }),
            Err(err) => {
                account.release_pending(requested);
                Err(err)
            }
        }
    }

    fn reserve_device(
        &self,
        initial_device_id: u64,
        path: &Path,
        requested: u64,
    ) -> exn::Result<u64, IoError> {
        let reflects_committed = self.probe.reflects_committed_writes();
        let mut device_id = initial_device_id;
        let mut reclaimed_once = false;

        loop {
            let needs_probe = {
                let state = self.state.lock();
                match state.devices.get(&device_id) {
                    Some(ledger) => match (ledger.last_volume, ledger.last_probe_ns) {
                        (Some(snap), Some(at_ns)) => {
                            let interval_ns = u64::try_from(self.policy.probe_interval.as_nanos())
                                .unwrap_or(u64::MAX);
                            let elapsed_ns = GlobalContext::current()
                                .monotonic_ns()
                                .saturating_sub(at_ns);
                            let stale = interval_ns == 0 || elapsed_ns >= interval_ns;
                            if stale {
                                true
                            } else {
                                let reserve = self.policy.reserve_headroom_for_baseline(
                                    &snap,
                                    ledger.baseline_available,
                                );
                                let usable = snap.available_bytes.saturating_sub(reserve);
                                let unreflected = ledger.unreflected_bytes(reflects_committed);
                                unreflected.saturating_add(requested) > usable
                            }
                        }
                        _ => true,
                    },
                    None => true,
                }
            };

            let fresh_snap = if needs_probe {
                let snap = self.probe.snapshot(path)?;
                if let Some(s) = snap {
                    device_id = s.device_id;
                }
                snap
            } else {
                None
            };

            enum Decision {
                Admitted {
                    suspend_reclaimers: Vec<Arc<dyn SpillSpaceReclaimer>>,
                },
                RunReclaim {
                    reclaimers: Vec<Arc<dyn SpillSpaceReclaimer>>,
                    suspend_first: bool,
                    target_bytes: u64,
                },
                Reject(String),
            }

            let decision = {
                let mut state = self.state.lock();
                let reclaimers_snapshot = state.reclaimers.clone();
                let ledger = state.devices.entry(device_id).or_default();
                if let Some(snap) = fresh_snap {
                    ledger
                        .baseline_available
                        .get_or_insert(snap.available_bytes);
                    ledger.last_volume = Some(snap);
                    ledger.last_probe_ns = Some(GlobalContext::current().monotonic_ns());
                    ledger.committed_since_probe = 0;
                }

                // Check explicit configured device cap first.
                let total_after = ledger.total_accounted().saturating_add(requested);
                if let Some(cap) = self.policy.max_bytes
                    && total_after > cap
                {
                    Decision::Reject(format!(
                        "Local spill device {device_id} cap exceeded: requested {requested} bytes, accounted {} / {cap} bytes",
                        ledger.total_accounted()
                    ))
                } else if let Some(snap) = ledger.last_volume {
                    let reserve = self
                        .policy
                        .reserve_headroom_for_baseline(&snap, ledger.baseline_available);
                    let usable_now = snap.available_bytes.saturating_sub(reserve);
                    let unreflected = ledger.unreflected_bytes(reflects_committed);
                    let needed = unreflected.saturating_add(requested);

                    let total_usable_budget = if reflects_committed {
                        snap.available_bytes
                            .saturating_add(ledger.committed_live_bytes)
                            .saturating_add(ledger.cleanup_pending_bytes)
                            .saturating_sub(reserve)
                    } else {
                        usable_now
                    };
                    let effective_budget = self
                        .policy
                        .max_bytes
                        .map_or(total_usable_budget, |cap| cap.min(total_usable_budget));

                    if needed > usable_now {
                        if !reclaimed_once
                            && !reclaimers_snapshot.is_empty()
                            && !ledger.reclaim_in_progress
                        {
                            let deficit = needed.saturating_sub(usable_now);
                            let suspend_first = !ledger.fills_suspended;
                            ledger.fills_suspended = true;
                            ledger.reclaim_in_progress = true;
                            ledger.pressure = SpillPressureState::Reclaim;
                            Decision::RunReclaim {
                                reclaimers: reclaimers_snapshot,
                                suspend_first,
                                target_bytes: deficit,
                            }
                        } else {
                            ledger.pressure = SpillPressureState::Critical;
                            Decision::Reject(format!(
                                "Local spill volume (device {device_id}, path '{}') exhausted protected headroom: requested {requested} bytes, unreflected {unreflected} bytes, usable {usable_now} bytes (available {}, reserve {reserve})",
                                path.display(),
                                snap.available_bytes
                            ))
                        }
                    } else {
                        // Compute utilization after admitting `requested`.
                        let util_pct = if effective_budget == 0 {
                            100
                        } else {
                            let used = if reflects_committed {
                                ledger.total_accounted().saturating_add(requested)
                            } else {
                                needed
                            };
                            u64::try_from(
                                u128::from(used)
                                    .saturating_mul(100)
                                    .checked_div(u128::from(effective_budget))
                                    .unwrap_or(100),
                            )
                            .unwrap_or(100)
                        };

                        if util_pct >= RECLAIM_PCT
                            && !reclaimed_once
                            && !reclaimers_snapshot.is_empty()
                            && !ledger.reclaim_in_progress
                        {
                            let suspend_first = !ledger.fills_suspended;
                            ledger.fills_suspended = true;
                            ledger.reclaim_in_progress = true;
                            ledger.pressure = if util_pct >= OVERFLOW_PCT {
                                SpillPressureState::Overflow
                            } else {
                                SpillPressureState::Reclaim
                            };
                            Decision::RunReclaim {
                                reclaimers: reclaimers_snapshot,
                                suspend_first,
                                target_bytes: requested,
                            }
                        } else {
                            ledger.reserved_pending_bytes =
                                ledger.reserved_pending_bytes.saturating_add(requested);
                            let mut suspend_reclaimers = Vec::new();
                            if util_pct >= OVERFLOW_PCT {
                                ledger.pressure = SpillPressureState::Overflow;
                                if !ledger.fills_suspended && !reclaimers_snapshot.is_empty() {
                                    ledger.fills_suspended = true;
                                    suspend_reclaimers = reclaimers_snapshot;
                                }
                            } else if util_pct >= RECLAIM_PCT {
                                ledger.pressure = SpillPressureState::Reclaim;
                                if !ledger.fills_suspended && !reclaimers_snapshot.is_empty() {
                                    ledger.fills_suspended = true;
                                    suspend_reclaimers = reclaimers_snapshot;
                                }
                            } else if util_pct >= GUARDED_PCT {
                                ledger.pressure = SpillPressureState::Guarded;
                                if !ledger.fills_suspended && !reclaimers_snapshot.is_empty() {
                                    ledger.fills_suspended = true;
                                    suspend_reclaimers = reclaimers_snapshot;
                                }
                            }
                            Decision::Admitted { suspend_reclaimers }
                        }
                    }
                } else {
                    // Platform/probe returned no volume telemetry (e.g., Windows without statfs):
                    // still enforce explicit cap if configured and track ledger reservations.
                    ledger.reserved_pending_bytes =
                        ledger.reserved_pending_bytes.saturating_add(requested);
                    Decision::Admitted {
                        suspend_reclaimers: Vec::new(),
                    }
                }
            };

            match decision {
                Decision::Admitted { suspend_reclaimers } => {
                    for reclaimer in suspend_reclaimers {
                        reclaimer.suspend_fills(device_id);
                    }
                    return Ok(device_id);
                }
                Decision::RunReclaim {
                    reclaimers,
                    suspend_first,
                    target_bytes,
                } => {
                    reclaimed_once = true;
                    for reclaimer in &reclaimers {
                        if suspend_first {
                            reclaimer.suspend_fills(device_id);
                        }
                        let _ = reclaimer.reclaim(device_id, target_bytes);
                    }
                    {
                        let mut state = self.state.lock();
                        if let Some(ledger) = state.devices.get_mut(&device_id) {
                            ledger.reclaim_in_progress = false;
                            // Force an immediate re-probe on the next loop iteration.
                            ledger.last_probe_ns = None;
                        }
                    }
                }
                Decision::Reject(message) => {
                    exn::bail!(IoError::new(ErrorCode::QuotaExceeded, message));
                }
            }
        }
    }

    fn commit_reservation(
        &self,
        device_id: u64,
        account: &QuerySpillAccount,
        reserved: u64,
        written: u64,
    ) {
        account.commit_local(reserved, written);
        let mut state = self.state.lock();
        let ledger = state.devices.entry(device_id).or_default();
        ledger.reserved_pending_bytes = ledger.reserved_pending_bytes.saturating_sub(reserved);
        ledger.committed_live_bytes = ledger.committed_live_bytes.saturating_add(written);
        ledger.committed_since_probe = ledger.committed_since_probe.saturating_add(written);
    }

    fn cancel_reservation(&self, device_id: u64, account: &QuerySpillAccount, reserved: u64) {
        account.release_pending(reserved);
        let mut state = self.state.lock();
        if let Some(ledger) = state.devices.get_mut(&device_id) {
            ledger.reserved_pending_bytes = ledger.reserved_pending_bytes.saturating_sub(reserved);
        }
    }

    /// Reconciles local spill accounting after attempting to unlink `path`.
    ///
    /// If `unlink_result` succeeds (or returns `NotFound`), releases `committed_bytes` from
    /// live accounting immediately. Otherwise moves `committed_bytes` into cleanup-pending
    /// accounting and retains `path` until [`Self::reconcile_cleanup`] removes it.
    pub fn release_file(
        &self,
        device_id: u64,
        path: &Path,
        account: &Arc<QuerySpillAccount>,
        committed_bytes: u64,
        unlink_result: std::io::Result<()>,
    ) {
        let removed = match unlink_result {
            Ok(()) => true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
            Err(e) => {
                log::warn!(
                    "Failed to unlink spill file '{}' ({committed_bytes} bytes deferred to cleanup): {e}",
                    path.display()
                );
                false
            }
        };

        let resume_reclaimers = {
            let mut state = self.state.lock();
            let reclaimers_snapshot = state.reclaimers.clone();
            let ledger = state.devices.entry(device_id).or_default();
            ledger.committed_live_bytes =
                ledger.committed_live_bytes.saturating_sub(committed_bytes);
            if removed {
                ledger.committed_since_probe =
                    ledger.committed_since_probe.saturating_sub(committed_bytes);
                account.release_local_live(committed_bytes, false);
                self.maybe_resume_fills(ledger, &reclaimers_snapshot)
            } else {
                ledger.cleanup_pending_bytes =
                    ledger.cleanup_pending_bytes.saturating_add(committed_bytes);
                account.release_local_live(committed_bytes, true);
                if committed_bytes > 0 || path.exists() {
                    ledger.pending_cleanups.push(PendingCleanup {
                        path: path.to_path_buf(),
                        bytes: committed_bytes,
                        account: Arc::clone(account),
                    });
                }
                Vec::new()
            }
        };

        for reclaimer in resume_reclaimers {
            reclaimer.resume_fills(device_id);
        }
    }

    /// Retries deferred spill file removals whose initial `unlink` failed, releasing their
    /// `cleanup_pending_bytes` once removal succeeds. Returns the number of files reconciled.
    pub fn reconcile_cleanup(&self) -> usize {
        let pending_by_device: Vec<(u64, Vec<PendingCleanup>)> = {
            let mut state = self.state.lock();
            state
                .devices
                .iter_mut()
                .filter_map(|(&device_id, ledger)| {
                    if ledger.pending_cleanups.is_empty() {
                        None
                    } else {
                        Some((device_id, std::mem::take(&mut ledger.pending_cleanups)))
                    }
                })
                .collect()
        };

        let mut reconciled = 0usize;
        let mut to_resume: Vec<(u64, Vec<Arc<dyn SpillSpaceReclaimer>>)> = Vec::new();

        for (device_id, items) in pending_by_device {
            let mut still_pending = Vec::new();
            let mut freed_bytes = 0u64;
            for item in items {
                let res = self.unlink_path(&item.path);
                let gone = matches!(res, Ok(()))
                    || matches!(&res, Err(e) if e.kind() == std::io::ErrorKind::NotFound);
                if gone {
                    reconciled += 1;
                    freed_bytes = freed_bytes.saturating_add(item.bytes);
                    item.account.clear_cleanup_pending(item.bytes);
                    if let Some(parent) = item.path.parent()
                        && parent
                            .file_name()
                            .and_then(|n| n.to_str())
                            .is_some_and(|n| n.starts_with(crate::spill::SPILL_DIR_PREFIX))
                    {
                        let _ = std::fs::remove_dir(parent);
                    }
                } else {
                    still_pending.push(item);
                }
            }
            let mut state = self.state.lock();
            let reclaimers_snapshot = state.reclaimers.clone();
            if let Some(ledger) = state.devices.get_mut(&device_id) {
                ledger.cleanup_pending_bytes =
                    ledger.cleanup_pending_bytes.saturating_sub(freed_bytes);
                ledger.committed_since_probe =
                    ledger.committed_since_probe.saturating_sub(freed_bytes);
                ledger.pending_cleanups.extend(still_pending);
                if freed_bytes > 0 {
                    let resume = self.maybe_resume_fills(ledger, &reclaimers_snapshot);
                    if !resume.is_empty() {
                        to_resume.push((device_id, resume));
                    }
                }
            }
        }

        for (device_id, reclaimers) in to_resume {
            for reclaimer in reclaimers {
                reclaimer.resume_fills(device_id);
            }
        }
        reconciled
    }

    pub(crate) fn unlink_path(&self, path: &Path) -> std::io::Result<()> {
        #[cfg(feature = "test-utils")]
        if let Some(hook) = self.fault_hook() {
            hook.before_unlink(path)?;
        }
        std::fs::remove_file(path)
    }

    pub(crate) fn has_pending_cleanup_under(&self, dir: &Path) -> bool {
        self.state.lock().devices.values().any(|ledger| {
            ledger
                .pending_cleanups
                .iter()
                .any(|p| p.path.starts_with(dir))
        })
    }

    pub fn device_snapshot(&self, device_id: u64) -> Option<DeviceAccountingSnapshot> {
        self.state
            .lock()
            .devices
            .get(&device_id)
            .map(|ledger| ledger.snapshot(device_id))
    }

    pub fn device_pressure(&self, device_id: u64) -> SpillPressureState {
        self.state
            .lock()
            .devices
            .get(&device_id)
            .map_or(SpillPressureState::Normal, |ledger| ledger.pressure)
    }

    pub fn pressure_for_path(&self, path: &Path) -> SpillPressureState {
        let Ok(Some(snap)) = self.probe.snapshot(path) else {
            return SpillPressureState::Normal;
        };
        let state = self.state.lock();
        if let Some(ledger) = state.devices.get(&snap.device_id) {
            if matches!(
                ledger.pressure,
                SpillPressureState::Overflow | SpillPressureState::Critical
            ) {
                return ledger.pressure;
            }
            let reserve = self
                .policy
                .reserve_headroom_for_baseline(&snap, ledger.baseline_available);
            let usable = snap.available_bytes.saturating_sub(reserve);
            let unreflected = ledger.unreflected_bytes(self.probe.reflects_committed_writes());
            if unreflected >= usable {
                return SpillPressureState::Critical;
            }
            ledger.pressure
        } else {
            let reserve = self.policy.reserve_headroom(&snap);
            if snap.available_bytes <= reserve {
                SpillPressureState::Critical
            } else {
                SpillPressureState::Normal
            }
        }
    }

    /// Returns `(used_bytes, effective_budget_bytes)` for the filesystem backing `path`.
    ///
    /// Combines any explicit `policy.max_bytes` quota with the volume's usable headroom above
    /// the protected reserve so callers can switch to object storage once local disk crosses 80%.
    pub fn local_disk_usage_for_path(&self, path: &Path) -> Option<(u64, u64)> {
        let probe_path = if path.exists() {
            path
        } else {
            path.parent().unwrap_or(path)
        };
        let snap = self.probe.snapshot(probe_path).ok().flatten()?;
        let state = self.state.lock();
        let reflects_committed = self.probe.reflects_committed_writes();
        let (used, baseline, committed_and_pending) = match state.devices.get(&snap.device_id) {
            Some(ledger) => (
                ledger.total_accounted(),
                ledger.baseline_available,
                ledger
                    .committed_live_bytes
                    .saturating_add(ledger.cleanup_pending_bytes),
            ),
            None => (0, None, 0),
        };
        let reserve = self.policy.reserve_headroom_for_baseline(&snap, baseline);
        let total_usable = if reflects_committed {
            snap.available_bytes
                .saturating_add(committed_and_pending)
                .saturating_sub(reserve)
        } else {
            snap.available_bytes.saturating_sub(reserve)
        };
        let effective_budget = self
            .policy
            .max_bytes
            .map_or(total_usable, |cap| cap.min(total_usable));
        Some((used, effective_budget))
    }

    pub fn all_device_snapshots(&self) -> Vec<DeviceAccountingSnapshot> {
        self.state
            .lock()
            .devices
            .iter()
            .map(|(&device_id, ledger)| ledger.snapshot(device_id))
            .collect()
    }

    fn maybe_resume_fills(
        &self,
        ledger: &mut DeviceLedger,
        reclaimers: &[Arc<dyn SpillSpaceReclaimer>],
    ) -> Vec<Arc<dyn SpillSpaceReclaimer>> {
        if !ledger.fills_suspended {
            return Vec::new();
        }
        let Some(snap) = ledger.last_volume else {
            return Vec::new();
        };
        let reserve = self
            .policy
            .reserve_headroom_for_baseline(&snap, ledger.baseline_available);
        let reflects_committed = self.probe.reflects_committed_writes();
        let total_usable = if reflects_committed {
            snap.available_bytes
                .saturating_add(ledger.committed_live_bytes)
                .saturating_add(ledger.cleanup_pending_bytes)
                .saturating_sub(reserve)
        } else {
            snap.available_bytes.saturating_sub(reserve)
        };
        let effective_budget = self
            .policy
            .max_bytes
            .map_or(total_usable, |cap| cap.min(total_usable));
        if effective_budget == 0 {
            return Vec::new();
        }
        let used = ledger.total_accounted();
        let util_pct = u64::try_from(
            u128::from(used)
                .saturating_mul(100)
                .checked_div(u128::from(effective_budget))
                .unwrap_or(100),
        )
        .unwrap_or(100);
        if util_pct < RESUME_PCT {
            ledger.fills_suspended = false;
            ledger.pressure = SpillPressureState::Normal;
            reclaimers.to_vec()
        } else {
            Vec::new()
        }
    }
}

/// RAII extent reservation for bytes pending physical write to a local spill file.
///
/// Dropping without calling [`Self::commit`] or [`Self::commit_partial`] immediately
/// releases all reserved pending bytes from both device and query accounting.
pub struct SpillExtentReservation {
    governor: Arc<SpillGovernor>,
    account: Arc<QuerySpillAccount>,
    device_id: u64,
    reserved_bytes: u64,
}

impl SpillExtentReservation {
    pub fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes
    }

    pub fn device_id(&self) -> u64 {
        self.device_id
    }

    /// Combines another reservation for the same governor, query account, and device into `self`.
    pub fn merge(&mut self, mut other: Self) {
        debug_assert!(Arc::ptr_eq(&self.governor, &other.governor));
        debug_assert!(Arc::ptr_eq(&self.account, &other.account));
        debug_assert_eq!(self.device_id, other.device_id);
        self.reserved_bytes = self.reserved_bytes.saturating_add(other.reserved_bytes);
        other.reserved_bytes = 0;
    }

    /// Commits `actual_written` bytes as live on disk and releases any unused reservation delta.
    pub fn commit(mut self, actual_written: u64) {
        let reserved = self.reserved_bytes;
        self.reserved_bytes = 0;
        if reserved != 0 || actual_written != 0 {
            self.governor.commit_reservation(
                self.device_id,
                &self.account,
                reserved,
                actual_written,
            );
        }
    }

    /// Commits `written` bytes from a partially completed write and immediately releases
    /// the remaining uncommitted bytes.
    pub fn commit_partial(self, written: u64) {
        self.commit(written);
    }
}

impl Drop for SpillExtentReservation {
    fn drop(&mut self) {
        let reserved = self.reserved_bytes;
        self.reserved_bytes = 0;
        if reserved != 0 {
            self.governor
                .cancel_reservation(self.device_id, &self.account, reserved);
        }
    }
}

fn sub_saturating(counter: &AtomicU64, delta: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        Some(cur.saturating_sub(delta))
    });
}
