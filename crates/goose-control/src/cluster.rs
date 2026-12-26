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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_exec::PhysicalPlan;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use parking_lot::RwLock;
use serde::Deserialize;
use serde::Serialize;

use crate::ControlError;
use crate::history::RoutingMode;
use crate::history::now_epoch_ms;
use crate::metrics::metric;

/// Projected scan work, including filter-only columns and pushed predicate selectivity.
pub const DEFAULT_SCALE_OUT_THRESHOLD_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_STALE_TIMEOUT_MS: u64 = 30_000;
/// Keep the last 256 retirements for diagnostics, independent of membership.
pub const DEFAULT_MAX_RETIRED_WORKERS: usize = 256;
/// Distributed wire protocol version required for worker registration.
pub const WORKER_PROTOCOL_VERSION: u32 = goose_exec::distributed::protocol::PROTOCOL_VERSION;
/// Engine version required for worker registration.
pub const ENGINE_VERSION: &str = goose_ir::ENGINE_VERSION;
/// Short Git commit SHA for this GooseDB build (or `"unknown"` outside Git).
pub const GIT_SHA: &str = goose_ir::GIT_SHA;
/// Full human-readable build version (`<engine_version> (<git_sha>)`).
pub const BUILD_VERSION: &str = goose_ir::BUILD_VERSION;

/// Build metadata reported by a worker at registration time.
#[derive(Debug, Clone, Default)]
pub(crate) struct WorkerBuildInfo {
    pub(crate) engine_version: Option<String>,
    pub(crate) git_sha: Option<String>,
    pub(crate) protocol_version: Option<u32>,
}

impl WorkerBuildInfo {
    pub(crate) fn current() -> Self {
        Self {
            engine_version: Some(ENGINE_VERSION.to_owned()),
            git_sha: Some(GIT_SHA.to_owned()),
            protocol_version: Some(WORKER_PROTOCOL_VERSION),
        }
    }

    pub(crate) fn from_registration(
        protocol_version: Option<u32>,
        engine_version: Option<String>,
        git_sha: Option<String>,
    ) -> Self {
        Self {
            engine_version: engine_version
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty()),
            git_sha: git_sha
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty()),
            protocol_version,
        }
    }
}

/// Validates that a registering worker matches this coordinator's distributed wire protocol
/// and engine version before it can receive query fragments.
pub fn validate_worker_version(
    protocol_version: Option<u32>,
    engine_version: Option<&str>,
) -> exn::Result<(), ControlError> {
    validate_worker_version_with_git_sha("", protocol_version, engine_version, None)
}

/// Validates worker `protocol_version` and `engine_version` (rejecting mismatches with 409)
/// and logs a warning when an otherwise compatible worker reports a different `git_sha`.
pub fn validate_worker_version_with_git_sha(
    worker_id: &str,
    protocol_version: Option<u32>,
    engine_version: Option<&str>,
    git_sha: Option<&str>,
) -> exn::Result<(), ControlError> {
    match protocol_version {
        None => exn::bail!(
            ControlError::invalid_request(format!(
                "Worker registration missing protocol_version (coordinator expects {WORKER_PROTOCOL_VERSION})"
            ))
            .with_hint("Upgrade or align worker and coordinator GooseDB versions.")
        ),
        Some(version) if version != WORKER_PROTOCOL_VERSION => exn::bail!(
            ControlError::conflict(format!(
                "Incompatible worker protocol_version {version} (coordinator expects {WORKER_PROTOCOL_VERSION})"
            ))
            .with_hint("Upgrade or align worker and coordinator GooseDB versions.")
        ),
        Some(_) => {}
    }
    match engine_version.map(str::trim).filter(|v| !v.is_empty()) {
        None => exn::bail!(
            ControlError::invalid_request(format!(
                "Worker registration missing engine_version (coordinator expects '{ENGINE_VERSION}')"
            ))
            .with_hint("Upgrade or align worker and coordinator GooseDB versions.")
        ),
        Some(version) if version != ENGINE_VERSION => exn::bail!(
            ControlError::conflict(format!(
                "Incompatible worker engine_version '{version}' (coordinator expects '{ENGINE_VERSION}')"
            ))
            .with_hint("Upgrade or align worker and coordinator GooseDB versions.")
        ),
        Some(_) => {}
    }
    if let Some(worker_sha) = git_sha.map(str::trim).filter(|v| !v.is_empty())
        && worker_sha != GIT_SHA
    {
        let label = if ClusterState::valid_worker_id(worker_id) {
            worker_id
        } else {
            "<unknown>"
        };
        log::warn!(
            "Worker '{label}' registered with different git_sha '{worker_sha}' (coordinator git_sha '{GIT_SHA}', engine_version '{ENGINE_VERSION}', protocol_version {WORKER_PROTOCOL_VERSION}); running mixed builds"
        );
        goose_io::execution_log::warning("worker_git_sha_mismatch", || {
            serde_json::json!({
                "worker_id": label,
                "worker_git_sha": worker_sha,
                "coordinator_git_sha": GIT_SHA,
                "engine_version": ENGINE_VERSION,
                "protocol_version": WORKER_PROTOCOL_VERSION
            })
        });
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerLifecycleState {
    Joining,
    Healthy,
    Draining,
    Offline,
}

pub(crate) struct DirectWorkerRegistration {
    pub(crate) worker_id: String,
    pub(crate) rpc_addr: String,
    pub(crate) http_addr: Option<String>,
    pub(crate) cpu_cores: usize,
    pub(crate) slot_capacity: usize,
    pub(crate) instance_id: u64,
    pub(crate) observed_generation: Option<u64>,
    pub(crate) build: WorkerBuildInfo,
}

pub(crate) struct TunnelWorkerRegistration {
    pub(crate) worker_id: String,
    pub(crate) tunnel_addr: String,
    pub(crate) direct_tcp_addr: Option<String>,
    pub(crate) http_addr: Option<String>,
    pub(crate) cpu_cores: usize,
    pub(crate) slot_capacity: usize,
    pub(crate) instance_id: u64,
    pub(crate) generation: u64,
    pub(crate) build: WorkerBuildInfo,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct WorkerShuffleReservoirStats {
    #[serde(default)]
    pub mem_bytes: usize,
    #[serde(default)]
    pub inflight_local_slots: usize,
    #[serde(default)]
    pub inflight_s3_slots: usize,
    #[serde(default)]
    pub local_spill_bytes_total: u64,
    #[serde(default)]
    pub s3_overflow_bytes_total: u64,
    #[serde(default)]
    pub s3_overflow_blocks_total: u64,
    #[serde(default)]
    pub gate_opens_total: u64,
    #[serde(default)]
    pub backpressure_waits_total: u64,
    #[serde(default)]
    pub pending_cleanup_jobs: usize,
    #[serde(default)]
    pub reconciled_cleanups_total: u64,
    #[serde(default)]
    pub coalesce_retries_total: u64,
}

impl WorkerShuffleReservoirStats {
    pub fn into_snapshot(
        self,
    ) -> goose_exec::distributed::shuffle_reservoir::ShuffleReservoirMetricsSnapshot {
        goose_exec::distributed::shuffle_reservoir::ShuffleReservoirMetricsSnapshot {
            mem_bytes: self.mem_bytes,
            inflight_local_slots: self.inflight_local_slots,
            inflight_s3_slots: self.inflight_s3_slots,
            local_spill_bytes_total: self.local_spill_bytes_total,
            s3_overflow_bytes_total: self.s3_overflow_bytes_total,
            s3_overflow_blocks_total: self.s3_overflow_blocks_total,
            gate_opens_total: self.gate_opens_total,
            backpressure_waits_total: self.backpressure_waits_total,
            pending_cleanup_jobs: self.pending_cleanup_jobs,
            reconciled_cleanups_total: self.reconciled_cleanups_total,
            coalesce_retries_total: self.coalesce_retries_total,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerEntry {
    #[serde(default)]
    pub slot_capacity: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_budget_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<goose_io::caching::CacheStats>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shuffle_reservoir: Option<WorkerShuffleReservoirStats>,
    pub worker_id: String,
    pub rpc_addr: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_tcp_addr: Option<String>,
    pub http_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol_version: Option<u32>,
    pub cpu_cores: usize,
    pub active_tasks: usize,
    pub last_heartbeat_ms: u64,
    pub registered_at_ms: u64,
    pub state: WorkerLifecycleState,
    #[serde(with = "generation_json")]
    pub generation: u64,
    #[serde(default, with = "id_json")]
    pub instance_id: u64,
    #[serde(skip)]
    pub(crate) offline_reason: Option<&'static str>,
    #[serde(skip, default = "Instant::now")]
    last_seen: Instant,
    /// Liveness on the context's monotonic clock, so worker timeouts follow virtual
    /// time under a simulation runtime. `last_seen` orders load samples only.
    #[serde(skip, default = "monotonic_now_ns")]
    seen_ns: u64,
    #[serde(skip)]
    drain_sample: Option<Instant>,
    #[serde(skip)]
    maintenance_leases: usize,
}
impl WorkerEntry {
    fn mark_offline(&mut self, reason: &'static str) {
        self.state = WorkerLifecycleState::Offline;
        self.offline_reason = Some(reason);
        goose_io::execution_log::warning("worker_offline", || {
            serde_json::json!({
                "worker_id": self.worker_id, "reason": reason, "generation": self.generation,
                "last_heartbeat_ms": self.last_heartbeat_ms
            })
        });
    }

    pub(super) fn idle_for_extra_work(&self) -> bool {
        self.active_tasks == 0 && self.maintenance_leases == 0
    }
}

/// When a heartbeat arrived: `now` orders load samples, `now_ns` decides liveness.
#[derive(Clone, Copy)]
struct HeartbeatAt {
    now: Instant,
    now_ns: u64,
}

impl HeartbeatAt {
    fn now() -> Self {
        Self {
            now: Instant::now(),
            now_ns: monotonic_now_ns(),
        }
    }
}

/// The current reading of the context's monotonic clock.
pub(crate) fn monotonic_now_ns() -> u64 {
    goose_ir::GlobalContext::current().monotonic_ns()
}

/// Whether the current context runs under a simulation runtime.
fn simulation_active() -> bool {
    goose_ir::runtime::simulation_installed()
        && goose_ir::GlobalContext::current().simulation().is_some()
}

fn duration_ns(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

impl WorkerEntry {
    fn silent_longer_than(&self, now_ns: u64, timeout: std::time::Duration) -> bool {
        now_ns.saturating_sub(self.seen_ns) > duration_ns(timeout)
    }

    fn stale_at(&self, now_ns: u64, timeout: std::time::Duration) -> bool {
        matches!(
            self.state,
            WorkerLifecycleState::Healthy | WorkerLifecycleState::Draining
        ) && self.silent_longer_than(now_ns, timeout)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterMetrics {
    pub queued_queries: usize,
    pub active_queries: usize,
    pub healthy_workers: usize,
    pub draining_workers: usize,
    pub idle_seconds: u64,
    pub scale_out_threshold_bytes: u64,
    pub total_cluster_cores: usize,
    pub queued_jobs: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterSnapshot {
    pub coordinator_id: String,
    pub mode: String,
    #[serde(default)]
    pub engine_version: String,
    #[serde(default)]
    pub git_sha: String,
    #[serde(default)]
    pub protocol_version: u32,
    pub scale_out_threshold_bytes: u64,
    pub workers: Vec<WorkerEntry>,
    pub metrics: ClusterMetrics,
}

/// Registration IDs are opaque decimal strings on the HTTP API so every u64 survives JSON.
pub(crate) mod generation_json {
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serializer;
    use serde::de::Error;

    pub fn serialize<S: Serializer>(generation: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(generation)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<u64, D::Error> {
        let value = String::deserialize(input)?;
        value.parse().map_err(D::Error::custom)
    }

    pub fn optional<'de, D: Deserializer<'de>>(input: D) -> Result<Option<u64>, D::Error> {
        Option::<String>::deserialize(input)?
            .map(|value| value.parse().map_err(D::Error::custom))
            .transpose()
    }
}

/// Emit opaque IDs as decimal strings and accept older numeric records.
pub(crate) mod id_json {
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serializer;
    use serde::de::Error;

    pub use super::generation_json::serialize;

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Id {
        Number(u64),
        Text(String),
    }

    impl Id {
        fn parse<E: Error>(self) -> Result<u64, E> {
            match self {
                Self::Number(id) => Ok(id),
                Self::Text(id) => id.parse().map_err(E::custom),
            }
        }
    }

    pub fn serialize_optional<S: Serializer>(
        id: &Option<u64>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match id {
            Some(id) => serialize(id, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<u64, D::Error> {
        Id::deserialize(input)?.parse()
    }

    pub fn optional<'de, D: Deserializer<'de>>(input: D) -> Result<Option<u64>, D::Error> {
        Option::<Id>::deserialize(input)?.map(Id::parse).transpose()
    }
}

#[derive(Default)]
struct WorkerRegistry {
    active: BTreeMap<String, WorkerEntry>,
    retired: HashMap<String, WorkerEntry>,
    retirement_order: VecDeque<(String, u64)>,
}

impl WorkerRegistry {
    fn active_snapshot(&self, timeout: std::time::Duration) -> Vec<WorkerEntry> {
        let now_ns = monotonic_now_ns();
        self.active
            .values()
            .cloned()
            .map(|mut entry| {
                if entry.stale_at(now_ns, timeout) {
                    entry.state = WorkerLifecycleState::Offline;
                    entry.offline_reason = Some("heartbeat_timeout");
                }
                entry
            })
            .collect()
    }

    fn register(&mut self, mut entry: WorkerEntry) -> exn::Result<WorkerEntry, ControlError> {
        let id = &entry.worker_id;
        if let Some(previous) = self.active.get(id).or_else(|| self.retired.get(id)) {
            // Tunnel generations are allocated before acquiring the registry lock.
            if previous.generation >= entry.generation {
                exn::bail!(ControlError::cas_conflict(
                    "Worker registration was superseded"
                ));
            }
            if previous.state == WorkerLifecycleState::Offline && !previous.idle_for_extra_work() {
                if previous.maintenance_leases != 0 || previous.instance_id != entry.instance_id {
                    exn::bail!(ControlError::cas_conflict(
                        "Offline worker is still draining"
                    ));
                }
                // A reconnecting instance keeps its load until the next heartbeat.
                entry.active_tasks = previous.active_tasks;
            }
        }
        self.retired.remove(id);
        self.active.insert(id.clone(), entry.clone());
        Ok(entry)
    }

    fn evict_stale(&mut self, now_ns: u64, timeout: std::time::Duration) -> usize {
        let mut evicted = 0;
        let drained = self.active.extract_if(.., |_, entry| {
            if entry.stale_at(now_ns, timeout) {
                entry.mark_offline("heartbeat_timeout");
                evicted += 1;
            }
            entry.state == WorkerLifecycleState::Offline && entry.idle_for_extra_work()
        });
        for (id, entry) in drained {
            // Re-registration removes the snapshot in O(1), leaving stale slots in
            // `retirement_order`. Pop until live retired count drops below the hard cap.
            while self.retired.len() >= DEFAULT_MAX_RETIRED_WORKERS {
                let Some((old, generation)) = self.retirement_order.pop_front() else {
                    break;
                };
                if self
                    .retired
                    .get(&old)
                    .is_some_and(|w| w.generation == generation)
                {
                    self.retired.remove(&old);
                }
            }
            // Drain stale front entries so repeated same-ID re-registrations cannot bloat FIFO.
            while let Some((front_id, front_gen)) = self.retirement_order.front() {
                if self
                    .retired
                    .get(front_id)
                    .is_some_and(|w| w.generation == *front_gen)
                {
                    break;
                }
                self.retirement_order.pop_front();
            }
            self.retirement_order
                .push_back((id.clone(), entry.generation));
            self.retired.insert(id, entry);
            // Amortized O(1) compaction bounds stale FIFO slots under repeated same-ID churn.
            if self.retirement_order.len() > DEFAULT_MAX_RETIRED_WORKERS * 2 {
                self.retirement_order.retain(|(wid, generation)| {
                    self.retired
                        .get(wid)
                        .is_some_and(|w| w.generation == *generation)
                });
            }
        }
        evicted
    }
}

/// Manages registered workers, heartbeats, graceful drain, stale eviction,
/// adaptive scale-up-first routing, and cluster metrics.
pub struct ClusterState {
    pub(crate) pool: std::sync::OnceLock<Arc<crate::pool::Pool>>,
    pub(super) generation: RwLock<crate::ServerGeneration>,
    workers: RwLock<WorkerRegistry>,
    coordinator_id: RwLock<String>,
    shuffle_uri: RwLock<Option<String>>,
    scale_out_threshold_bytes: AtomicU64,
    stale_timeout_ms: AtomicU64,
    worker_generation: AtomicU64,
    active_queries: AtomicUsize,
    pub(crate) tenant_queries: parking_lot::Mutex<goose_ir::WfqClock>,
    last_activity_ms: AtomicU64,
}

impl goose_exec::distributed::cluster::WorkerActivityObserver for ClusterState {
    fn observe(&self, addr: &str, instance: u64, sampled_after: Instant, active: usize) {
        // `sampled_after` is a host timestamp, so under a simulation runtime its order
        // against heartbeats would follow host timing. Load then follows heartbeats only.
        if simulation_active() {
            return;
        }
        let mut workers = self.workers.write();
        if let Some(entry) = workers.active.values_mut().find(|e| {
            e.rpc_addr == addr
                && e.instance_id == instance
                && instance != 0
                && (e.state == WorkerLifecycleState::Healthy
                    || (e.state == WorkerLifecycleState::Offline
                        && active == 0
                        && e.active_tasks > 0))
                && e.last_seen <= sampled_after
                && e.drain_sample.is_none_or(|t| t <= sampled_after)
        }) {
            // Updates load only. Registration, generation and liveness still belong to heartbeats.
            entry.active_tasks = active;
            entry.drain_sample = Some(Instant::now());
        }
    }
}

pub(crate) struct WarmWorkerLease<'a> {
    cluster: &'a ClusterState,
    entries: Vec<(String, u64, String)>,
}

impl WarmWorkerLease<'_> {
    pub(crate) fn addrs(&self) -> Vec<String> {
        self.entries
            .iter()
            .map(|(_, _, addr)| addr.clone())
            .collect()
    }
}

impl Drop for WarmWorkerLease<'_> {
    fn drop(&mut self) {
        let mut workers = self.cluster.workers.write();
        for (id, generation, _) in &self.entries {
            if let Some(entry) = workers
                .active
                .get_mut(id)
                .filter(|entry| entry.generation == *generation)
            {
                entry.maintenance_leases = entry.maintenance_leases.saturating_sub(1);
            }
        }
    }
}

impl ClusterState {
    pub fn new(scale_out_threshold_bytes: u64) -> Self {
        Self {
            pool: Default::default(),
            generation: RwLock::default(),
            workers: RwLock::default(),
            coordinator_id: RwLock::new(String::new()),
            shuffle_uri: RwLock::new(None),
            scale_out_threshold_bytes: AtomicU64::new(scale_out_threshold_bytes),
            stale_timeout_ms: AtomicU64::new(DEFAULT_STALE_TIMEOUT_MS),
            worker_generation: AtomicU64::new(
                goose_ir::GlobalContext::current()
                    .entropy_u64(goose_ir::runtime::EntropyDomain::Ids),
            ),
            active_queries: AtomicUsize::new(0),
            tenant_queries: parking_lot::Mutex::new(goose_ir::WfqClock::new(0)),
            last_activity_ms: AtomicU64::new(now_epoch_ms()),
        }
    }

    pub fn touch_activity(&self) {
        self.last_activity_ms
            .store(now_epoch_ms(), Ordering::Relaxed);
    }

    pub fn idle_elapsed_ms(&self) -> u64 {
        now_epoch_ms().saturating_sub(self.last_activity_ms.load(Ordering::Relaxed))
    }

    pub fn set_shuffle_uri(&self, uri: Option<String>) {
        *self.shuffle_uri.write() = uri;
        self.wake_pool();
    }

    pub fn shuffle_uri(&self) -> Option<String> {
        self.shuffle_uri.read().clone()
    }

    pub fn set_coordinator_id(&self, id: String) {
        *self.coordinator_id.write() = id;
    }

    pub fn coordinator_id(&self) -> String {
        self.coordinator_id.read().clone()
    }

    pub fn start_pool(
        self: &Arc<Self>,
        cfg: crate::PoolConfig,
    ) -> exn::Result<crate::PoolGuard, ControlError> {
        crate::pool::Pool::start(self, cfg)
    }
    pub(crate) fn wake_pool(&self) {
        if let Some(p) = self.pool.get() {
            p.wake();
        }
    }

    pub fn scale_out_threshold_bytes(&self) -> u64 {
        self.scale_out_threshold_bytes.load(Ordering::Relaxed)
    }

    pub fn set_scale_out_threshold_bytes(&self, bytes: u64) {
        self.scale_out_threshold_bytes
            .store(bytes, Ordering::Relaxed);
    }

    pub fn set_stale_timeout_ms(&self, timeout_ms: u64) {
        self.stale_timeout_ms
            .store(timeout_ms.max(100), Ordering::Relaxed);
    }

    pub(crate) fn valid_worker_id(id: &str) -> bool {
        !id.is_empty()
            && !matches!(id, "." | "..")
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    }

    pub(crate) fn validate_worker_endpoint(
        worker_id: &str,
        rpc_addr: &str,
    ) -> exn::Result<(), ControlError> {
        if !Self::valid_worker_id(worker_id) {
            exn::bail!(ControlError::invalid_sql(
                "Worker ID must contain only letters, digits, hyphens, underscores or dots"
            ));
        }
        if rpc_addr.trim().is_empty() {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Worker RPC address is required",
            )));
        }
        if goose_exec::distributed::transport::is_tunnel_addr(rpc_addr) {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Tunnel workers must join via /api/v1/internal/worker/channel",
            )));
        }
        Ok(())
    }

    pub(crate) fn next_worker_generation(&self) -> u64 {
        self.worker_generation.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn register_tunnel_worker(
        &self,
        reg: TunnelWorkerRegistration,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let TunnelWorkerRegistration {
            worker_id,
            tunnel_addr,
            direct_tcp_addr,
            http_addr,
            cpu_cores,
            slot_capacity,
            instance_id,
            generation,
            build,
        } = reg;
        if !Self::valid_worker_id(&worker_id) {
            exn::bail!(ControlError::invalid_sql(
                "Worker ID must contain only letters, digits, hyphens, underscores or dots"
            ));
        }
        if slot_capacity == 0 {
            exn::bail!(ControlError::invalid_sql(
                "Worker advertised zero physical slots"
            ));
        }
        let now = now_epoch_ms();
        let mut live = self.workers.write();
        live.evict_stale(monotonic_now_ns(), self.stale_timeout());
        if let Some(worker) = live.active.get(&worker_id) {
            match worker.state {
                WorkerLifecycleState::Draining if worker.instance_id == instance_id => {
                    return Err(exn::Exn::new(ControlError::cas_conflict(
                        "Worker ID is already draining",
                    )));
                }
                WorkerLifecycleState::Joining | WorkerLifecycleState::Healthy
                    if worker.instance_id != instance_id =>
                {
                    return Err(exn::Exn::new(ControlError::cas_conflict(
                        "Worker ID is already assigned to another active worker",
                    )));
                }
                _ => {}
            }
        }
        let entry = WorkerEntry {
            slot_capacity,
            memory_budget_bytes: None,
            cache: None,
            shuffle_reservoir: None,
            instance_id,
            worker_id,
            rpc_addr: tunnel_addr,
            direct_tcp_addr,
            http_addr,
            engine_version: build.engine_version,
            git_sha: build.git_sha,
            protocol_version: build.protocol_version,
            cpu_cores: cpu_cores.max(1),
            active_tasks: 0,
            last_heartbeat_ms: now,
            registered_at_ms: now,
            state: WorkerLifecycleState::Healthy,
            generation,
            offline_reason: None,
            last_seen: Instant::now(),
            seen_ns: monotonic_now_ns(),
            drain_sample: None,
            maintenance_leases: 0,
        };
        let entry = live.register(entry)?;
        drop(live);
        goose_io::execution_log::event("worker_registered", || {
            serde_json::json!({
                "worker_id": entry.worker_id,
                "generation": entry.generation,
                "instance_id": entry.instance_id,
                "transport": "tunnel"
            })
        });
        self.wake_pool();
        Ok(entry)
    }

    pub(crate) fn mark_worker_offline_if_generation(
        &self,
        worker_id: &str,
        generation: u64,
        reason: &'static str,
    ) {
        let mut live = self.workers.write();
        if let Some(entry) = live.active.get_mut(worker_id)
            && entry.generation == generation
            && entry.state != WorkerLifecycleState::Offline
        {
            entry.mark_offline(reason);
            drop(live);
            self.wake_pool();
        }
    }

    pub(crate) fn registration_snapshot(&self, worker_id: &str) -> Option<WorkerEntry> {
        self.workers.read().active.get(worker_id).cloned()
    }

    pub(crate) fn start_worker_registration(
        &self,
        reg: DirectWorkerRegistration,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let DirectWorkerRegistration {
            worker_id,
            rpc_addr,
            http_addr,
            cpu_cores,
            slot_capacity,
            instance_id,
            observed_generation,
            build,
        } = reg;
        Self::validate_worker_endpoint(&worker_id, &rpc_addr)?;
        if slot_capacity == 0 {
            exn::bail!(ControlError::invalid_sql(
                "Worker advertised zero physical slots"
            ));
        }
        let now = now_epoch_ms();
        let mut live = self.workers.write();
        // Compare the pre-probe snapshot before this registration retires stale entries.
        if live.active.get(&worker_id).map(|entry| entry.generation) != observed_generation {
            exn::bail!(ControlError::cas_conflict(
                "Worker registration changed during join"
            ));
        }
        live.evict_stale(monotonic_now_ns(), self.stale_timeout());
        if live
            .active
            .get(&worker_id)
            .is_some_and(|worker| match worker.state {
                WorkerLifecycleState::Draining => worker.instance_id == instance_id,
                WorkerLifecycleState::Offline => false,
                _ => worker.rpc_addr != rpc_addr,
            })
        {
            return Err(exn::Exn::new(ControlError::cas_conflict(
                "Worker ID is already assigned to a different or draining worker",
            )));
        }
        if live.active.values().any(|worker| {
            worker.worker_id != worker_id
                && worker.rpc_addr == rpc_addr
                && worker.state != WorkerLifecycleState::Offline
        }) {
            return Err(exn::Exn::new(ControlError::cas_conflict(
                "RPC address is already assigned to another worker",
            )));
        }
        let entry = WorkerEntry {
            slot_capacity,
            memory_budget_bytes: None,
            cache: None,
            shuffle_reservoir: None,
            instance_id,
            worker_id,
            direct_tcp_addr: Some(rpc_addr.clone()),
            rpc_addr,
            http_addr,
            engine_version: build.engine_version,
            git_sha: build.git_sha,
            protocol_version: build.protocol_version,
            cpu_cores: cpu_cores.max(1),
            active_tasks: 0,
            last_heartbeat_ms: now,
            registered_at_ms: now,
            state: WorkerLifecycleState::Joining,
            generation: self.next_worker_generation(),
            offline_reason: None,
            last_seen: Instant::now(),
            seen_ns: monotonic_now_ns(),
            drain_sample: None,
            maintenance_leases: 0,
        };
        live.register(entry)
    }

    pub(crate) fn finish_worker_registration(
        &self,
        worker: &WorkerEntry,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let mut live = self.workers.write();
        let entry = live
            .active
            .get_mut(&worker.worker_id)
            .ok_or_else(|| ControlError::internal("Worker registration disappeared"))?;
        if entry.generation != worker.generation || entry.state != WorkerLifecycleState::Joining {
            return Err(exn::Exn::new(ControlError::internal(
                "Worker registration was superseded or drained",
            )));
        }
        entry.state = WorkerLifecycleState::Healthy;
        entry.offline_reason = None;
        let now_ns = monotonic_now_ns();
        entry.last_seen = Instant::now();
        entry.seen_ns = now_ns;
        entry.last_heartbeat_ms = now_epoch_ms();
        let snapshot = entry.clone();
        drop(live);
        goose_io::execution_log::event("worker_registered", || {
            serde_json::json!({
                "worker_id":snapshot.worker_id, "generation":snapshot.generation,"instance_id":snapshot.instance_id
            })
        });
        self.wake_pool();
        Ok(snapshot)
    }

    pub(crate) fn invalidate_worker(&self, worker: &WorkerEntry) -> bool {
        let mut live = self.workers.write();
        if let Some(entry) = live.active.get_mut(&worker.worker_id)
            && entry.generation == worker.generation
            && !matches!(
                entry.state,
                WorkerLifecycleState::Draining | WorkerLifecycleState::Offline
            )
        {
            entry.mark_offline("probe_failed");
            drop(live);
            self.wake_pool();
            return true;
        }
        false
    }

    pub(crate) fn lease_warm_workers(&self) -> WarmWorkerLease<'_> {
        let timeout = self.stale_timeout();
        let mut workers = self.workers.write();
        let entries = workers
            .active
            .values_mut()
            .filter_map(|entry| {
                if entry.state != WorkerLifecycleState::Healthy
                    || entry.silent_longer_than(monotonic_now_ns(), timeout)
                {
                    return None;
                }
                entry.maintenance_leases += 1;
                Some((
                    entry.worker_id.clone(),
                    entry.generation,
                    entry.rpc_addr.clone(),
                ))
            })
            .collect();
        WarmWorkerLease {
            cluster: self,
            entries,
        }
    }

    pub(crate) fn rpc_auth(&self) -> Option<goose_exec::distributed::transport::RpcAuthToken> {
        self.generation.read().rpc_auth.clone()
    }

    /// Verify transport independently of the SQL error. A worker which replied
    /// with an application error (including a draining worker) is reachable.
    fn check_transport(&self, addr: &str) -> exn::Result<(), goose_exec::DistributedError> {
        let auth = self.rpc_auth();
        let _scope = goose_exec::distributed::transport::RpcAuthScope::enter(auth.as_ref());
        goose_exec::distributed::transport::probe_worker(addr)
    }

    pub(crate) fn evict_unreachable_workers(&self, addrs: &[String]) -> usize {
        let roster = self.healthy_workers();
        std::thread::scope(|scope| {
            for entry in roster
                .iter()
                .filter(|worker| addrs.contains(&worker.rpc_addr))
            {
                goose_exec::distributed::transport::spawn_rpc(scope, move || {
                    if let Err(e) = self.check_transport(&entry.rpc_addr) {
                        goose_io::execution_log::warning("worker_probe_failed", || {
                            serde_json::json!({
                                "worker_id":entry.worker_id,"file_category":"socket","errno":goose_io::execution_log::os_errno(&e.message),
                                "error_code":e.code.as_str()
                            })
                        });
                        self.invalidate_worker(entry);
                    }
                });
            }
        });
        let healthy = self.healthy_workers();
        addrs
            .iter()
            .map(String::as_str)
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .filter(|addr| !healthy.iter().any(|worker| worker.rpc_addr == *addr))
            .count()
    }

    pub fn heartbeat(
        &self,
        worker_id: &str,
        active_tasks: usize,
        cpu_cores: Option<usize>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.heartbeat_generation(worker_id, None, active_tasks, cpu_cores)
    }

    pub(crate) fn heartbeat_generation(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.heartbeat_with_cache(worker_id, generation, active_tasks, cpu_cores, None)
    }
    pub fn set_worker_memory_budget(&self, worker_id: &str, bytes: Option<u64>) -> bool {
        let mut live = self.workers.write();
        let Some(entry) = live.active.get_mut(worker_id) else {
            return false;
        };
        entry.memory_budget_bytes = bytes;
        drop(live);
        self.wake_pool();
        true
    }

    pub(crate) fn heartbeat_with_cache_and_memory(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
        cache: Option<goose_io::caching::CacheStats>,
        memory_budget_bytes: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let entry =
            self.heartbeat_with_cache(worker_id, generation, active_tasks, cpu_cores, cache)?;
        if memory_budget_bytes.is_some() {
            let mut guard = self.workers.write();
            if let Some(live) = guard.active.get_mut(worker_id)
                && live.generation == entry.generation
            {
                live.memory_budget_bytes = memory_budget_bytes;
                let updated = live.clone();
                drop(guard);
                self.wake_pool();
                return Ok(updated);
            }
        }
        Ok(entry)
    }

    pub(crate) fn set_worker_shuffle_reservoir(
        &self,
        worker_id: &str,
        generation: u64,
        snapshot: WorkerShuffleReservoirStats,
    ) {
        let mut guard = self.workers.write();
        if let Some(live) = guard.active.get_mut(worker_id)
            && live.generation == generation
        {
            live.shuffle_reservoir = Some(snapshot);
        }
    }

    /// Aggregates three-tier shuffle reservoir metrics across all registered non-offline workers.
    pub fn aggregate_worker_shuffle_reservoir(
        &self,
    ) -> goose_exec::distributed::shuffle_reservoir::ShuffleReservoirMetricsSnapshot {
        let mut total =
            goose_exec::distributed::shuffle_reservoir::ShuffleReservoirMetricsSnapshot::default();
        for w in self.workers.read().active.values() {
            if w.state != WorkerLifecycleState::Offline
                && let Some(snap) = w.shuffle_reservoir
            {
                total.merge_add(&snap.into_snapshot());
            }
        }
        total
    }

    pub(crate) fn heartbeat_with_cache(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
        cache: Option<goose_io::caching::CacheStats>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.heartbeat_with_cache_at(
            worker_id,
            generation,
            active_tasks,
            cpu_cores,
            cache,
            HeartbeatAt::now(),
        )
    }

    fn heartbeat_with_cache_at(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
        cache: Option<goose_io::caching::CacheStats>,
        at: HeartbeatAt,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let HeartbeatAt { now, now_ns } = at;
        let mut guard = self.workers.write();
        let entry = guard.active.get_mut(worker_id).ok_or_else(|| {
            ControlError::not_found(format!("Worker '{worker_id}' is not registered"))
        })?;
        if generation.is_some_and(|generation| generation != entry.generation) {
            return Err(ControlError::not_found(format!(
                "Worker '{worker_id}' registration is stale and must re-register"
            ))
            .into());
        }
        if entry.stale_at(now_ns, self.stale_timeout()) {
            entry.mark_offline("heartbeat_timeout");
        }
        if entry.state == WorkerLifecycleState::Offline {
            // A final, generation-fenced load report can confirm drain, but cannot renew liveness.
            if generation.is_some() && active_tasks == 0 {
                entry.active_tasks = 0;
            }
            return Err(ControlError::not_found(format!(
                "Worker '{worker_id}' registration is stale and must re-register"
            ))
            .into());
        }
        entry.last_seen = now;
        entry.seen_ns = now_ns;
        entry.last_heartbeat_ms = now_epoch_ms();
        entry.cache = cache;
        entry.active_tasks = active_tasks;
        if let Some(cores) = cpu_cores {
            entry.cpu_cores = cores.max(1);
        }
        let snapshot = entry.clone();
        drop(guard);
        self.wake_pool();
        Ok(snapshot)
    }

    pub fn drain_worker(&self, worker_id: &str) -> exn::Result<WorkerEntry, ControlError> {
        self.drain_worker_generation(worker_id, None)
    }

    pub(crate) fn drain_worker_generation(
        &self,
        worker_id: &str,
        generation: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let mut guard = self.workers.write();
        let entry = guard.active.get_mut(worker_id).ok_or_else(|| {
            ControlError::not_found(format!("Worker '{worker_id}' is not registered"))
        })?;
        if generation.is_some_and(|generation| generation != entry.generation) {
            return Err(exn::Exn::new(ControlError::not_found(format!(
                "Worker '{worker_id}' registration changed"
            ))));
        }
        if entry.state == WorkerLifecycleState::Offline {
            exn::bail!(ControlError::conflict(format!(
                "Worker '{worker_id}' is offline and must re-register"
            )));
        }
        let changed = entry.state != WorkerLifecycleState::Draining;
        entry.state = WorkerLifecycleState::Draining;
        let snapshot = entry.clone();
        drop(guard);
        if changed {
            log::info!(
                "Worker '{}' entered Draining state (generation={}, active_tasks={})",
                snapshot.worker_id,
                snapshot.generation,
                snapshot.active_tasks
            );
            goose_io::execution_log::event("worker_drained", || {
                serde_json::json!({
                    "worker_id": snapshot.worker_id,
                    "generation": snapshot.generation,
                    "active_tasks": snapshot.active_tasks
                })
            });
        }
        self.wake_pool();
        Ok(snapshot)
    }

    pub fn undrain_worker(&self, worker_id: &str) -> exn::Result<WorkerEntry, ControlError> {
        self.undrain_worker_generation(worker_id, None)
    }

    pub(crate) fn undrain_worker_generation(
        &self,
        worker_id: &str,
        generation: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let timeout = self.stale_timeout();
        let now_ns = monotonic_now_ns();
        let mut guard = self.workers.write();
        let entry = guard.active.get_mut(worker_id).ok_or_else(|| {
            ControlError::not_found(format!("Worker '{worker_id}' is not registered"))
        })?;
        if generation.is_some_and(|generation| generation != entry.generation) {
            return Err(exn::Exn::new(ControlError::not_found(format!(
                "Worker '{worker_id}' registration changed"
            ))));
        }
        if entry.stale_at(now_ns, timeout) {
            entry.mark_offline("heartbeat_timeout");
        }
        let changed = match entry.state {
            WorkerLifecycleState::Draining => {
                entry.state = WorkerLifecycleState::Healthy;
                true
            }
            WorkerLifecycleState::Healthy => false,
            WorkerLifecycleState::Offline => {
                return Err(exn::Exn::new(ControlError::conflict(format!(
                    "Worker '{worker_id}' is offline and must re-register"
                ))));
            }
            WorkerLifecycleState::Joining => {
                return Err(exn::Exn::new(ControlError::conflict(format!(
                    "Worker '{worker_id}' is still joining"
                ))));
            }
        };
        let snapshot = entry.clone();
        drop(guard);
        if changed {
            log::info!(
                "Worker '{}' restored to Healthy state (undrained, generation={}, active_tasks={})",
                snapshot.worker_id,
                snapshot.generation,
                snapshot.active_tasks
            );
            goose_io::execution_log::event("worker_undrained", || {
                serde_json::json!({
                    "worker_id": snapshot.worker_id,
                    "generation": snapshot.generation,
                    "active_tasks": snapshot.active_tasks
                })
            });
            self.wake_pool();
        }
        Ok(snapshot)
    }

    pub fn evict_stale_workers(&self) -> usize {
        self.evict_stale_workers_at(monotonic_now_ns())
    }

    fn evict_stale_workers_at(&self, now_ns: u64) -> usize {
        self.workers
            .write()
            .evict_stale(now_ns, self.stale_timeout())
    }

    fn stale_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.stale_timeout_ms.load(Ordering::Relaxed))
    }

    pub(crate) fn active_workers(&self) -> Vec<WorkerEntry> {
        self.workers.read().active_snapshot(self.stale_timeout())
    }

    pub fn list_workers(&self) -> Vec<WorkerEntry> {
        let workers = self.workers.read();
        let mut snapshot = workers.active_snapshot(self.stale_timeout());
        snapshot.extend(workers.retired.values().cloned());
        drop(workers);
        snapshot.sort_unstable_by(|a, b| a.worker_id.cmp(&b.worker_id));
        snapshot
    }

    pub fn healthy_workers(&self) -> Vec<WorkerEntry> {
        let timeout = self.stale_timeout();
        self.workers
            .read()
            .active
            .values()
            .filter(|w| {
                w.state == WorkerLifecycleState::Healthy
                    && !w.silent_longer_than(monotonic_now_ns(), timeout)
            })
            .cloned()
            .collect()
    }

    pub fn active_queries(&self) -> usize {
        self.active_queries.load(Ordering::Relaxed)
    }

    pub fn begin_query(self: &Arc<Self>) -> ActiveQueryGuard {
        self.active_queries.fetch_add(1, Ordering::Relaxed);
        self.last_activity_ms
            .store(now_epoch_ms(), Ordering::Relaxed);
        let tenant = goose_ir::TenantTag::current();
        self.tenant_queries.lock().activate(&tenant);
        ActiveQueryGuard {
            tenant,
            cluster: Arc::clone(self),
        }
    }

    /// Adaptive Scale-Up First Routing:
    /// - If estimated scan bytes `<= scale_out_threshold_bytes` OR no healthy remote workers exist,
    ///   execute locally in-process (`RoutingMode::LocalScaleUp`, zero network tax).
    /// - Otherwise dispatch distributed across all healthy workers
    ///   (`RoutingMode::DistributedCluster`).
    pub fn choose_routing(&self, estimated_scan_bytes: u64) -> (RoutingMode, Vec<String>) {
        let threshold = self.scale_out_threshold_bytes();
        let healthy = self.healthy_workers();
        if (threshold > 0 && estimated_scan_bytes <= threshold) || healthy.is_empty() {
            (RoutingMode::LocalScaleUp, vec![])
        } else {
            let addrs = healthy.into_iter().map(|w| w.rpc_addr).collect();
            (RoutingMode::DistributedCluster, addrs)
        }
    }

    pub fn cluster_metrics(&self) -> ClusterMetrics {
        self.cluster_metrics_for(&self.active_workers())
    }

    fn cluster_metrics_for(&self, workers: &[WorkerEntry]) -> ClusterMetrics {
        let healthy_workers = workers
            .iter()
            .filter(|w| w.state == WorkerLifecycleState::Healthy)
            .count();
        let draining_workers = workers
            .iter()
            .filter(|w| w.state == WorkerLifecycleState::Draining)
            .count();
        let total_cluster_cores: usize = workers
            .iter()
            .filter(|w| w.state == WorkerLifecycleState::Healthy)
            .map(|w| w.cpu_cores)
            .fold(0, usize::saturating_add);

        let active_queries = self.active_queries.load(Ordering::Relaxed);
        let pool = self.pool.get().map(|p| p.metrics());
        let queued_queries = pool.as_ref().map_or(0, |p| p.queued);
        let now = now_epoch_ms();
        let last = self.last_activity_ms.load(Ordering::Relaxed);
        let idle_seconds = if active_queries > 0 || queued_queries > 0 {
            0
        } else {
            now.saturating_sub(last) / 1000
        };

        ClusterMetrics {
            queued_jobs: queued_queries,
            queued_queries,
            active_queries,
            healthy_workers,
            draining_workers,
            idle_seconds,
            scale_out_threshold_bytes: self.scale_out_threshold_bytes(),
            total_cluster_cores,
        }
    }

    pub fn snapshot(&self, mode: &str) -> ClusterSnapshot {
        let workers = self.list_workers();
        let metrics = self.cluster_metrics_for(&workers);
        ClusterSnapshot {
            coordinator_id: self.coordinator_id(),
            mode: mode.to_string(),
            engine_version: ENGINE_VERSION.to_string(),
            git_sha: GIT_SHA.to_string(),
            protocol_version: WORKER_PROTOCOL_VERSION,
            scale_out_threshold_bytes: self.scale_out_threshold_bytes(),
            workers,
            metrics,
        }
    }

    pub fn prometheus_metrics(&self) -> String {
        self.prometheus_metrics_with_queue(0)
    }

    pub(crate) fn prometheus_metrics_with_queue(&self, queued: usize) -> String {
        let m = self.cluster_metrics();
        let mut out = format!(
            "# HELP goose_healthy_workers Currently healthy registered workers.\n\
             # TYPE goose_healthy_workers gauge\n\
             goose_healthy_workers {}\n\
             # HELP goose_draining_workers Workers currently draining.\n\
             # TYPE goose_draining_workers gauge\n\
             goose_draining_workers {}\n\
             # HELP goose_active_queries Queries currently executing.\n\
             # TYPE goose_active_queries gauge\n\
             goose_active_queries {}\n\
             # HELP goose_queued_queries Queries waiting in queue.\n\
             # TYPE goose_queued_queries gauge\n\
             goose_queued_queries {}\n\
             # HELP goose_idle_seconds Seconds since last query activity.\n\
             # TYPE goose_idle_seconds gauge\n\
             goose_idle_seconds {}\n",
            m.healthy_workers,
            m.draining_workers,
            m.active_queries,
            m.queued_queries,
            m.idle_seconds,
        );
        metric(
            &mut out,
            "goose_queued_jobs",
            "gauge",
            "Jobs waiting for admission or worker capacity.",
            m.queued_jobs.max(queued),
        );
        out
    }
}

pub struct ActiveQueryGuard {
    tenant: goose_ir::TenantTag,
    cluster: Arc<ClusterState>,
}

impl Drop for ActiveQueryGuard {
    fn drop(&mut self) {
        {
            let mut queries = self.cluster.tenant_queries.lock();
            queries.charge(&self.tenant, 1);
            queries.deactivate(&self.tenant);
        }
        self.cluster.active_queries.fetch_sub(1, Ordering::Relaxed);
        self.cluster
            .last_activity_ms
            .store(now_epoch_ms(), Ordering::Relaxed);
    }
}

pub fn estimate_logical_scan_bytes(
    plan: &LogicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u64 {
    estimate_logical_scan_bytes_with_stats(plan, catalog, None)
}

pub(crate) fn estimate_logical_scan_bytes_with_stats(
    plan: &LogicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> u64 {
    let mut bytes = 0u64;
    let Ok(()) = plan.try_visit(&mut |node| {
        if let LogicalPlan::TableScan(scan) = node {
            bytes = bytes.saturating_add(goose_exec::planner::estimate_scan_work_with_stats(
                scan, catalog, stats,
            ));
        }
        Ok::<_, std::convert::Infallible>(())
    });
    bytes
}

pub fn estimate_physical_scan_bytes(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u64 {
    let mut bytes = 0u64;
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node {
            bytes = bytes.saturating_add(goose_exec::planner::estimate_scan_work(spec, catalog));
        }
    });
    bytes
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn monotonic_now_ns_for_test() -> u64 {
    monotonic_now_ns()
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn duration_ns_for_test(duration: std::time::Duration) -> u64 {
    duration_ns(duration)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl ClusterState {
    pub fn set_worker_generation_for_test(&self, generation: u64) {
        self.worker_generation.store(generation, Ordering::Relaxed);
    }

    pub fn worker_counts_for_test(&self) -> (usize, usize) {
        let workers = self.workers.read();
        (workers.active.len(), workers.retired.len())
    }

    pub fn retirement_order_len_for_test(&self) -> usize {
        self.workers.read().retirement_order.len()
    }

    pub fn registration_snapshot_for_test(&self, worker_id: &str) -> Option<WorkerEntry> {
        self.registration_snapshot(worker_id)
    }

    pub fn start_worker_registration_for_test(
        &self,
        worker_id: String,
        rpc_addr: String,
        http_addr: Option<String>,
        capacity: (usize, usize),
        instance_id: u64,
        observed_generation: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.start_worker_registration(DirectWorkerRegistration {
            worker_id,
            rpc_addr,
            http_addr,
            cpu_cores: capacity.0,
            slot_capacity: capacity.1,
            instance_id,
            observed_generation,
            build: WorkerBuildInfo::current(),
        })
    }

    pub fn finish_worker_registration_for_test(
        &self,
        worker: &WorkerEntry,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.finish_worker_registration(worker)
    }

    pub fn invalidate_worker_for_test(&self, worker: &WorkerEntry) -> bool {
        self.invalidate_worker(worker)
    }

    pub fn lease_warm_workers_for_test(&self) -> impl Drop + '_ {
        self.lease_warm_workers()
    }

    pub fn rpc_auth_for_test(&self) -> Option<goose_exec::distributed::transport::RpcAuthToken> {
        self.rpc_auth()
    }

    pub fn evict_unreachable_workers_for_test(&self, addrs: &[String]) -> usize {
        self.evict_unreachable_workers(addrs)
    }

    pub fn heartbeat_generation_for_test(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.heartbeat_generation(worker_id, generation, active_tasks, cpu_cores)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Test bridge mirroring private heartbeat_with_cache_at"
    )]
    pub fn heartbeat_with_cache_at_for_test(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
        cache: Option<goose_io::caching::CacheStats>,
        now: Instant,
        now_ns: u64,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.heartbeat_with_cache_at(
            worker_id,
            generation,
            active_tasks,
            cpu_cores,
            cache,
            HeartbeatAt { now, now_ns },
        )
    }

    pub fn drain_worker_generation_for_test(
        &self,
        worker_id: &str,
        generation: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.drain_worker_generation(worker_id, generation)
    }

    pub fn evict_stale_workers_at_for_test(&self, now_ns: u64) -> usize {
        self.evict_stale_workers_at(now_ns)
    }

    pub fn stale_timeout_for_test(&self) -> std::time::Duration {
        self.stale_timeout()
    }
}
