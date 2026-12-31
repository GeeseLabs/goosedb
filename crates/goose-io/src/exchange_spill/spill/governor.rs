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
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use parking_lot::Mutex;

use crate::IoError;
use crate::spill::account::GUARDED_PCT;
use crate::spill::account::OVERFLOW_PCT;
pub use crate::spill::account::QuerySpillAccount;
pub use crate::spill::account::QuerySpillState;
use crate::spill::account::RECLAIM_PCT;
use crate::spill::account::RESUME_PCT;
pub use crate::spill::account::ReclaimOutcome;
pub use crate::spill::account::ShedOutcome;
pub use crate::spill::account::ShedVictim;
pub use crate::spill::account::SpillCapacityPolicy;
#[cfg(feature = "test-utils")]
pub use crate::spill::account::SpillFaultHook;
pub use crate::spill::account::SpillPressureState;
pub use crate::spill::account::SpillSpaceReclaimer;
pub use crate::spill::account::SpillTier;
use crate::spill::object::RemoteCleanupQueue;
use crate::spill::volume::OsVolumeProbe;
use crate::spill::volume::SpillVolumeProbe;
use crate::spill::volume::SpillVolumeSnapshot;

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
    /// Monotonic counter incremented on each commit so out-of-lock release probes never
    /// clear `committed_since_probe` recorded by a concurrent commit.
    commit_seq: u64,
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
            commit_seq: 0,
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
    host: Arc<GlobalContext>,
    policy: SpillCapacityPolicy,
    probe: Arc<dyn SpillVolumeProbe>,
    state: Mutex<GovernorState>,
    query_quota: Option<u64>,
    next_generation: AtomicU64,
    pub(crate) remote: RemoteCleanupQueue,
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
        Self::new_for_host(crate::object_store::ambient_host(), policy, probe)
    }

    pub fn for_host(host: Arc<GlobalContext>) -> Self {
        Self::new_for_host(
            host,
            SpillCapacityPolicy::default(),
            Arc::new(OsVolumeProbe),
        )
    }

    pub fn new_for_host(
        host: Arc<GlobalContext>,
        policy: SpillCapacityPolicy,
        probe: Arc<dyn SpillVolumeProbe>,
    ) -> Self {
        let remote = RemoteCleanupQueue::for_host(&host);
        Self {
            host,
            policy,
            probe,
            query_quota: None,
            next_generation: AtomicU64::new(1),
            remote,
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

    pub fn with_host(mut self, host: Arc<GlobalContext>) -> Self {
        self.remote.set_io_services(host.runtime_service());
        self.host = host;
        self
    }

    pub(crate) fn with_io_services(
        mut self,
        services: Arc<crate::global::IoGlobalServices>,
    ) -> Self {
        self.remote.set_io_services(services);
        self
    }

    pub fn host(&self) -> &Arc<GlobalContext> {
        &self.host
    }

    pub fn with_policy(policy: SpillCapacityPolicy) -> Self {
        Self::new(policy, Arc::new(OsVolumeProbe))
    }

    pub fn with_probe(policy: SpillCapacityPolicy, probe: Arc<dyn SpillVolumeProbe>) -> Self {
        Self::new(policy, probe)
    }

    /// Limit each query across both tiers, independently of the device capacity.
    pub fn with_query_quota(mut self, bytes: u64) -> Self {
        self.query_quota = Some(bytes);
        self
    }

    /// The coordinator shares its provider across requests. Bind the current
    /// execution's budget here, never when constructing the provider.
    pub fn open_query(&self, cancel: Option<Arc<AtomicBool>>) -> Arc<QuerySpillAccount> {
        self.open_query_for_tenant(&goose_ir::TenantTag::default(), cancel)
    }

    pub fn open_query_for_tenant(
        &self,
        tenant: &goose_ir::TenantTag,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Arc<QuerySpillAccount> {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let scans = goose_vector::ScanByteBudget::current();
        let id = scans.distributed_execution_id().unwrap_or(generation);
        let account = QuerySpillAccount::for_tenant(
            tenant.clone(),
            format!("{}/{id}", tenant.id()),
            generation,
            self.query_quota,
            cancel.unwrap_or_default(),
        );
        self.register_query(&account);
        account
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
                // Pending writes alone hold no published remote segments.
                if tier == SpillTier::Remote && tier_bytes == 0 {
                    return None;
                }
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
    pub fn set_fault_hook(&self, hook: Option<Arc<dyn SpillFaultHook>>) {
        *self.fault_hook.lock() = hook;
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn fault_hook(&self) -> Option<Arc<dyn SpillFaultHook>> {
        self.fault_hook.lock().clone()
    }

    fn record_device_snapshot(&self, snap: SpillVolumeSnapshot) -> (bool, u64) {
        let mut state = self.state.lock();
        let ledger = state.devices.entry(snap.device_id).or_default();
        let baseline = *ledger
            .baseline_available
            .get_or_insert(snap.available_bytes);
        ledger.last_volume = Some(snap);
        ledger.last_probe_ns = Some(self.host.monotonic_ns());
        ledger.committed_since_probe = 0;
        (
            snap.shares_root && state.warned_root_devices.insert(snap.device_id),
            self.policy
                .reserve_headroom_for_baseline(&snap, Some(baseline)),
        )
    }

    fn effective_budget_for(
        &self,
        snap: &SpillVolumeSnapshot,
        baseline: Option<u64>,
        committed_and_pending: u64,
        reflects_committed: bool,
    ) -> (u64, u64) {
        let reserve = self.policy.reserve_headroom_for_baseline(snap, baseline);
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
        (reserve, effective_budget)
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
        let (should_warn, reserve) = self.record_device_snapshot(snap);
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
        let (should_warn, reserve) = self.record_device_snapshot(snap);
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
                            let elapsed_ns = self.host.monotonic_ns().saturating_sub(at_ns);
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
                    ledger.last_probe_ns = Some(self.host.monotonic_ns());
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
                    let committed_and_pending = ledger
                        .committed_live_bytes
                        .saturating_add(ledger.cleanup_pending_bytes);
                    let (reserve, effective_budget) = self.effective_budget_for(
                        &snap,
                        ledger.baseline_available,
                        committed_and_pending,
                        reflects_committed,
                    );
                    let usable_now = snap.available_bytes.saturating_sub(reserve);
                    let unreflected = ledger.unreflected_bytes(reflects_committed);
                    let needed = unreflected.saturating_add(requested);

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
                            } else if !ledger.fills_suspended {
                                ledger.pressure = SpillPressureState::Normal;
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
        ledger.commit_seq = ledger.commit_seq.wrapping_add(1);
    }

    fn cancel_reservation(&self, device_id: u64, account: &QuerySpillAccount, reserved: u64) {
        account.release_pending(reserved);
        let resume_reclaimers = {
            let mut state = self.state.lock();
            let reclaimers_snapshot = state.reclaimers.clone();
            if let Some(ledger) = state.devices.get_mut(&device_id) {
                ledger.reserved_pending_bytes =
                    ledger.reserved_pending_bytes.saturating_sub(reserved);
                self.maybe_resume_fills(ledger, &reclaimers_snapshot)
            } else {
                Vec::new()
            }
        };
        for reclaimer in resume_reclaimers {
            reclaimer.resume_fills(device_id);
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

        let mut needs_probe = None;
        let mut resume_reclaimers = {
            let mut state = self.state.lock();
            let reclaimers_snapshot = state.reclaimers.clone();
            let ledger = state.devices.entry(device_id).or_default();
            ledger.committed_live_bytes =
                ledger.committed_live_bytes.saturating_sub(committed_bytes);
            if removed {
                let reflected_freed = committed_bytes.saturating_sub(ledger.committed_since_probe);
                ledger.committed_since_probe =
                    ledger.committed_since_probe.saturating_sub(committed_bytes);
                account.release_local_live(committed_bytes, false);
                if self.probe.reflects_committed_writes()
                    && (ledger.fills_suspended || ledger.pressure != SpillPressureState::Normal)
                {
                    needs_probe = Some((ledger.commit_seq, reflected_freed));
                    Vec::new()
                } else {
                    if self.probe.reflects_committed_writes() {
                        Self::credit_unlinked_available(ledger, reflected_freed);
                    }
                    self.maybe_resume_fills(ledger, &reclaimers_snapshot)
                }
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

        if let Some((commit_seq, reflected_freed)) = needs_probe {
            let fresh_snap = self.probe.snapshot(path).ok().flatten();
            let mut state = self.state.lock();
            let reclaimers_snapshot = state.reclaimers.clone();
            if let Some(ledger) = state.devices.get_mut(&device_id) {
                self.apply_release_volume_refresh(
                    ledger,
                    device_id,
                    fresh_snap,
                    commit_seq,
                    reflected_freed,
                );
                resume_reclaimers = self.maybe_resume_fills(ledger, &reclaimers_snapshot);
            }
        }

        for reclaimer in resume_reclaimers {
            reclaimer.resume_fills(device_id);
        }
    }

    pub(crate) fn reserve_remote_segment(&self) -> bool {
        if self.remote.reserve() {
            return true;
        }
        self.remote.reconcile(None);
        if self.remote.reserve() {
            return true;
        }
        if let ShedOutcome::Shed(victim) =
            self.shed_heaviest_victim(SpillTier::Remote, "remote segment capacity exhausted")
        {
            log::warn!("{}", victim.error);
        }
        false
    }

    /// Retry both tiers on shutdown, with one deadline for all remote passes.
    pub fn drain_cleanup(&self) {
        self.reconcile_local();
        self.remote.drain();
    }

    /// Retry local unlinks and a bounded batch of deferred remote deletions.
    pub fn reconcile_cleanup(&self) -> usize {
        self.reconcile_local() + self.remote.reconcile(None)
    }

    fn reconcile_local(&self) -> usize {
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
            let mut last_freed_path = None;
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
                    last_freed_path = Some(item.path);
                } else {
                    still_pending.push(item);
                }
            }
            let pre_probe_seq = if freed_bytes > 0 && self.probe.reflects_committed_writes() {
                self.state
                    .lock()
                    .devices
                    .get(&device_id)
                    .map(|l| l.commit_seq)
            } else {
                None
            };
            let fresh_snap = if freed_bytes > 0 && self.probe.reflects_committed_writes() {
                last_freed_path
                    .as_deref()
                    .and_then(|p| self.probe.snapshot(p).ok().flatten())
            } else {
                None
            };
            let mut state = self.state.lock();
            let reclaimers_snapshot = state.reclaimers.clone();
            if let Some(ledger) = state.devices.get_mut(&device_id) {
                let reflected_freed = freed_bytes.saturating_sub(ledger.committed_since_probe);
                ledger.cleanup_pending_bytes =
                    ledger.cleanup_pending_bytes.saturating_sub(freed_bytes);
                ledger.committed_since_probe =
                    ledger.committed_since_probe.saturating_sub(freed_bytes);
                ledger.pending_cleanups.extend(still_pending);
                if freed_bytes > 0 {
                    if let Some(commit_seq) = pre_probe_seq {
                        self.apply_release_volume_refresh(
                            ledger,
                            device_id,
                            fresh_snap,
                            commit_seq,
                            reflected_freed,
                        );
                    }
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
        let (pressure, resume_reclaimers) = {
            let mut state = self.state.lock();
            let reclaimers_snapshot = state.reclaimers.clone();
            if let Some(ledger) = state.devices.get_mut(&snap.device_id) {
                let resume =
                    if ledger.fills_suspended || ledger.pressure != SpillPressureState::Normal {
                        let (_, effective_budget) = self.effective_budget_for(
                            &snap,
                            ledger.baseline_available,
                            ledger
                                .committed_live_bytes
                                .saturating_add(ledger.cleanup_pending_bytes),
                            self.probe.reflects_committed_writes(),
                        );
                        if effective_budget > 0 {
                            let used = ledger.total_accounted();
                            let util_pct = u64::try_from(
                                u128::from(used)
                                    .saturating_mul(100)
                                    .checked_div(u128::from(effective_budget))
                                    .unwrap_or(100),
                            )
                            .unwrap_or(100);
                            if util_pct < RESUME_PCT {
                                ledger.pressure = SpillPressureState::Normal;
                                if ledger.fills_suspended {
                                    ledger.fills_suspended = false;
                                    reclaimers_snapshot
                                } else {
                                    Vec::new()
                                }
                            } else {
                                Vec::new()
                            }
                        } else {
                            Vec::new()
                        }
                    } else {
                        Vec::new()
                    };
                if matches!(
                    ledger.pressure,
                    SpillPressureState::Overflow | SpillPressureState::Critical
                ) {
                    (ledger.pressure, resume)
                } else {
                    let reserve = self
                        .policy
                        .reserve_headroom_for_baseline(&snap, ledger.baseline_available);
                    let usable = snap.available_bytes.saturating_sub(reserve);
                    let unreflected =
                        ledger.unreflected_bytes(self.probe.reflects_committed_writes());
                    let pressure = if unreflected >= usable {
                        SpillPressureState::Critical
                    } else {
                        ledger.pressure
                    };
                    (pressure, resume)
                }
            } else {
                let reserve = self.policy.reserve_headroom(&snap);
                let pressure = if snap.available_bytes <= reserve {
                    SpillPressureState::Critical
                } else {
                    SpillPressureState::Normal
                };
                (pressure, Vec::new())
            }
        };
        for reclaimer in resume_reclaimers {
            reclaimer.resume_fills(snap.device_id);
        }
        pressure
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
        let (_, effective_budget) =
            self.effective_budget_for(&snap, baseline, committed_and_pending, reflects_committed);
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

    fn credit_unlinked_available(ledger: &mut DeviceLedger, reflected_freed: u64) {
        if reflected_freed == 0 {
            return;
        }
        if let Some(snap) = &mut ledger.last_volume {
            let credited = snap.available_bytes.saturating_add(reflected_freed);
            snap.available_bytes = if snap.total_bytes > 0 {
                credited.min(snap.total_bytes)
            } else {
                credited
            };
        }
    }

    fn apply_release_volume_refresh(
        &self,
        ledger: &mut DeviceLedger,
        device_id: u64,
        fresh_snap: Option<SpillVolumeSnapshot>,
        pre_probe_commit_seq: u64,
        reflected_freed: u64,
    ) {
        if let Some(snap) = fresh_snap
            && snap.device_id == device_id
        {
            ledger
                .baseline_available
                .get_or_insert(snap.available_bytes);
            ledger.last_volume = Some(snap);
            ledger.last_probe_ns = Some(self.host.monotonic_ns());
            if ledger.commit_seq == pre_probe_commit_seq {
                ledger.committed_since_probe = 0;
            }
        } else {
            Self::credit_unlinked_available(ledger, reflected_freed);
        }
    }

    fn maybe_resume_fills(
        &self,
        ledger: &mut DeviceLedger,
        reclaimers: &[Arc<dyn SpillSpaceReclaimer>],
    ) -> Vec<Arc<dyn SpillSpaceReclaimer>> {
        if !ledger.fills_suspended && ledger.pressure == SpillPressureState::Normal {
            return Vec::new();
        }
        let Some(snap) = ledger.last_volume else {
            if !ledger.fills_suspended {
                ledger.pressure = SpillPressureState::Normal;
            }
            return Vec::new();
        };
        let (_, effective_budget) = self.effective_budget_for(
            &snap,
            ledger.baseline_available,
            ledger
                .committed_live_bytes
                .saturating_add(ledger.cleanup_pending_bytes),
            self.probe.reflects_committed_writes(),
        );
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
            ledger.pressure = SpillPressureState::Normal;
            if ledger.fills_suspended {
                ledger.fills_suspended = false;
                reclaimers.to_vec()
            } else {
                Vec::new()
            }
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
    pub(crate) fn tenant(&self) -> &goose_ir::TenantTag {
        &self.account.tenant
    }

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
